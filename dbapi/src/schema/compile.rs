//! Deterministic 8-dialect DDL compiler turning [`Blueprint`] and [`SchemaOp`] ASTs into SQL statements.

use std::fmt::Write as _;

use crate::query::dialect::{SqlDialect, dialect_for};
use crate::query::render::{
    render_expr_literals, render_select_literals, write_ddl_string_literal,
};
use crate::query::{Expr, TableRef};
use crate::{DbError, Dialect, ErrorKind};

use super::blueprint::{
    AlterTable, Blueprint, ColumnDefinition, ColumnPosition, ColumnType, ColumnValue, Command,
    CreateIndex, CreateSchema, CreateTable, CreateView, Deferral, DropIndex, DropSchema, DropTable,
    DropView, EnsureExtension, ForeignKeyDefinition, IndexColumn, IndexDefinition, IndexDirection,
    IndexKind, IntegerSize, Lock, PartialIndexFallback, RenameIndex, RenameTable, SchemaOp,
    TextSize, TruncateTable, conventional_index_name, ensure_non_empty, validate_name,
    validate_sql_token, validate_table_ref,
};
use super::sqlite::{Rebuild, SqliteTask};

pub(crate) fn replaces_check(op: &SchemaOp) -> bool {
    matches!(op, SchemaOp::AlterTable(alter) if alter.blueprint.commands.iter().any(|c| matches!(c, Command::ReplaceCheck { .. })))
}

// These are fragments inside a generated CREATE TABLE, not native SQL submissions.
// Only quoted content may contain comment markers. ClickHouse quotes use backslash escapes.
fn validate_clickhouse_clause(raw: &str, engine: bool) -> Result<(), DbError> {
    let invalid = || DbError::new(ErrorKind::InvalidArgument);
    let bytes = raw.trim().as_bytes();
    if bytes.is_empty() {
        return Err(invalid());
    }
    let mut i = 0;
    let mut depth = 0usize;
    let mut engine_ident = false;
    let mut engine_finished = false;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if matches!(bytes.get(i..i + 2), Some(b"--" | b"/*" | b"//")) {
            return Err(invalid());
        }
        if c == b'\'' || c == b'"' || c == b'`' {
            if engine && depth == 0 {
                return Err(invalid());
            }
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    if i + 1 >= bytes.len() {
                        return Err(invalid());
                    }
                    i += 2;
                    continue;
                }
                if bytes[i] == c {
                    if bytes.get(i + 1) == Some(&c) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(invalid());
            }
            continue;
        }
        if c == b'(' {
            if engine && depth == 0 && (!engine_ident || engine_finished) {
                return Err(invalid());
            }
            depth += 1;
            i += 1;
            continue;
        }
        if c == b')' {
            depth = depth.checked_sub(1).ok_or_else(invalid)?;
            if engine && depth == 0 {
                engine_finished = true;
            }
            i += 1;
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if depth == 0 {
                if engine {
                    if engine_ident || engine_finished {
                        return Err(invalid());
                    }
                    engine_ident = true;
                } else if [
                    b"ORDER".as_slice(),
                    b"SETTINGS",
                    b"AS",
                    b"PRIMARY",
                    b"SAMPLE",
                    b"TTL",
                ]
                .iter()
                .any(|keyword| bytes[start..i].eq_ignore_ascii_case(keyword))
                {
                    return Err(invalid());
                }
            }
            continue;
        }
        if engine && depth == 0 {
            return Err(invalid());
        }
        i += 1;
    }
    if depth != 0 || (engine && !engine_ident) {
        return Err(invalid());
    }
    Ok(())
}

#[derive(Clone)]
#[allow(clippy::box_collection)] // Cold variants must not enlarge the ordinary 24-byte step.
pub(crate) enum Step {
    Sql(String),
    Raw(Box<String>),
    Batch(Box<String>),
    Trusted(Box<TrustedStep>),
    Sqlite(Box<SqliteTask>),
}

#[derive(Clone)]
pub(crate) struct TrustedStep {
    pub(crate) sql: String,
    pub(crate) op_index: usize,
    pub(crate) batch_isolated: bool,
}

impl std::fmt::Debug for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(_) => f.write_str("Sql([redacted])"),
            Self::Raw(_) => f.write_str("Raw([redacted])"),
            Self::Batch(_) => f.write_str("Batch([redacted])"),
            Self::Sqlite(_) => f.write_str("Sqlite([redacted])"),
            Self::Trusted(step) => f
                .debug_struct("Trusted")
                .field("op_index", &step.op_index)
                .field("batch_isolated", &step.batch_isolated)
                .finish_non_exhaustive(),
        }
    }
}

pub(crate) fn render_sql_only(dialect: Dialect, op: &SchemaOp) -> Result<Vec<String>, DbError> {
    render_sql_only_with_options(dialect, op, &super::SchemaCompileOptions::default())
}

pub(crate) fn render_sql_only_with_options(
    dialect: Dialect,
    op: &SchemaOp,
    options: &super::SchemaCompileOptions,
) -> Result<Vec<String>, DbError> {
    let steps = plan_with_options(dialect, op, options)?;
    sql_from_steps(steps)
}

fn sql_from_steps(steps: Vec<Step>) -> Result<Vec<String>, DbError> {
    steps
        .into_iter()
        .map(|step| match step {
            Step::Sql(sql) => Ok(sql),
            Step::Raw(sql) | Step::Batch(sql) => Ok(*sql),
            Step::Trusted(step) => Ok(step.sql),
            Step::Sqlite(_) => Err(DbError::new(ErrorKind::Unsupported)),
        })
        .collect()
}

pub(crate) trait Standalone {
    fn render_standalone(&self, dialect: Dialect) -> Result<Vec<String>, DbError>;
}

pub(crate) fn render_standalone<T: Standalone>(
    dialect: Dialect,
    value: &T,
) -> Result<Vec<String>, DbError> {
    value.render_standalone(dialect)
}

macro_rules! standalone {
    ($($ty:ty => $method:ident),+ $(,)?) => {$(
        impl Standalone for $ty {
            fn render_standalone(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
                let options = super::SchemaCompileOptions::default();
                let mut compiler = Compiler {
                    dialect,
                    options: &options,
                    temporary_owner: None,
                    sql_dialect: dialect_for(dialect),
                    steps: Vec::new(),
                };
                compiler.$method(self)?;
                sql_from_steps(compiler.steps)
            }
        }
    )+};
}

standalone!(
    CreateTable => compile_create_table,
    AlterTable => compile_alter_table,
    DropTable => compile_drop_table,
    RenameTable => compile_rename_table,
    TruncateTable => compile_truncate_table,
    CreateIndex => compile_create_index,
    DropIndex => compile_drop_index,
    RenameIndex => compile_rename_index,
    CreateView => compile_create_view,
    DropView => compile_drop_view,
    CreateSchema => compile_create_schema,
    DropSchema => compile_drop_schema,
    EnsureExtension => compile_ensure_extension,
    super::DropTrigger => compile_drop_trigger,
    super::DropFunction => compile_drop_function,
);

pub(crate) fn plan(dialect: Dialect, op: &SchemaOp) -> Result<Vec<Step>, DbError> {
    plan_with_options(dialect, op, &super::SchemaCompileOptions::default())
}

pub(crate) fn plan_ops(dialect: Dialect, ops: &[SchemaOp]) -> Result<Vec<Step>, DbError> {
    let mut result = Vec::new();
    for (index, op) in ops.iter().enumerate() {
        let mut steps = plan(dialect, op)?;
        for step in &mut steps {
            if let Step::Trusted(step) = step {
                step.op_index = index;
            }
        }
        result.extend(steps);
    }
    Ok(result)
}

pub(crate) fn plan_with_options(
    dialect: Dialect,
    op: &SchemaOp,
    options: &super::SchemaCompileOptions,
) -> Result<Vec<Step>, DbError> {
    let mut compiler = Compiler {
        dialect,
        options,
        temporary_owner: None,
        sql_dialect: dialect_for(dialect),
        steps: Vec::new(),
    };
    compiler.compile_op(op)?;
    Ok(compiler.steps)
}

struct IndexEmitCtx<'a> {
    table_sql: &'a str,
    quoted_name: &'a str,
    col_names: &'a [String],
    cols_sql: &'a str,
    algorithm: Option<&'a str>,
    include_clause: &'a str,
    where_clause: &'a str,
}

struct Compiler<'a> {
    dialect: Dialect,
    options: &'a super::SchemaCompileOptions,
    temporary_owner: Option<TableRef>,
    sql_dialect: &'static dyn SqlDialect,
    steps: Vec<Step>,
}

impl Compiler<'_> {
    fn sql(&mut self, sql: String) {
        self.steps.push(Step::Sql(sql));
    }

    fn batch(&mut self, sql: String) {
        self.steps.push(Step::Batch(Box::new(sql)));
    }

    fn sqlite(&mut self, task: SqliteTask) {
        self.steps.push(Step::Sqlite(Box::new(task)));
    }

    const fn is_mysql_family(&self) -> bool {
        matches!(self.dialect, Dialect::MySql | Dialect::MariaDb)
    }

    const fn is_sqlite_family(&self) -> bool {
        matches!(
            self.dialect,
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1
        )
    }

    fn quote(&self, ident: &str) -> String {
        self.sql_dialect.quote_ident(ident)
    }

    fn table_sql(&self, table: &TableRef) -> Result<String, DbError> {
        validate_table_ref(table)?;
        Ok(match self.resolved_schema(table) {
            Some(schema) => format!(
                "{}.{}",
                self.quote(schema.as_str()),
                self.quote(table.table.as_str())
            ),
            None => self.quote(table.table.as_str()),
        })
    }

    fn resolved_schema<'a>(&'a self, table: &'a TableRef) -> Option<&'a crate::query::Ident> {
        if self.temporary_owner.as_ref() == Some(table) {
            return table.schema.as_ref();
        }
        table.schema.as_ref().or_else(|| {
            self.options
                .schemas
                .iter()
                .find(|(dialect, _)| *dialect == self.dialect)
                .map(|(_, schema)| schema)
        })
    }

    fn index_in_schema(&self, table: &TableRef, index_name: &str) -> Result<String, DbError> {
        validate_table_ref(table)?;
        validate_name(index_name)?;
        Ok(match (self.resolved_schema(table), self.dialect) {
            (Some(schema), Dialect::Postgres | Dialect::Sqlite | Dialect::LibSql | Dialect::D1) => {
                format!("{}.{}", self.quote(schema.as_str()), self.quote(index_name))
            }
            _ => self.quote(index_name),
        })
    }

    fn ddl_text(&self, text: &str) -> Result<String, DbError> {
        let mut out = String::with_capacity(text.len() + 2);
        write_ddl_string_literal(&mut out, self.dialect, text)?;
        Ok(out)
    }

    fn unicode_text(&self, text: &str) -> Result<String, DbError> {
        let literal = self.ddl_text(text)?;
        Ok(if literal.starts_with('N') {
            literal
        } else {
            format!("N{literal}")
        })
    }

    fn compile_op(&mut self, op: &SchemaOp) -> Result<(), DbError> {
        if let SchemaOp::DialectSql(definition) = op {
            for sql in definition
                .0
                .resolve(self.dialect)?
                .submissions(self.dialect)?
            {
                self.steps.push(Step::Trusted(Box::new(TrustedStep {
                    sql,
                    op_index: 0,
                    batch_isolated: self.dialect == Dialect::Mssql,
                })));
            }
            return Ok(());
        }
        match op {
            SchemaOp::DropTrigger(drop) => self.compile_drop_trigger(drop),
            SchemaOp::DropFunction(drop) => self.compile_drop_function(drop),
            SchemaOp::DialectSql(_) => unreachable!(),
            SchemaOp::CreateTable(create) => self.compile_create_table(create),
            SchemaOp::AlterTable(alter) => self.compile_alter_table(alter),
            SchemaOp::DropTable(drop) => self.compile_drop_table(drop),
            SchemaOp::RenameTable(rename) => self.compile_rename_table(rename),
            SchemaOp::TruncateTable(truncate) => self.compile_truncate_table(truncate),
            SchemaOp::CreateIndex(index) => self.compile_create_index(index),
            SchemaOp::DropIndex(drop) => self.compile_drop_index(drop),
            SchemaOp::RenameIndex(rename) => self.compile_rename_index(rename),
            SchemaOp::CreateView(view) => self.compile_create_view(view),
            SchemaOp::DropView(drop) => self.compile_drop_view(drop),
            SchemaOp::CreateSchema(schema) => self.compile_create_schema(schema),
            SchemaOp::DropSchema(drop) => self.compile_drop_schema(drop),
            SchemaOp::EnsureExtension(ext) => self.compile_ensure_extension(ext),
            SchemaOp::RawSql(sql) => {
                if sql.trim().is_empty() || sql.contains('\0') {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                if self.dialect == Dialect::Mssql {
                    // Lexing cannot prove a single T-SQL statement: separators are
                    // optional. Require an explicit DialectSql trust boundary.
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                self.steps.push(Step::Raw(Box::new(sql.clone())));
                Ok(())
            }
        }
    }

    fn compile_create_table(&mut self, create: &CreateTable) -> Result<(), DbError> {
        let bp = &create.blueprint;
        if bp.options.temporary {
            self.temporary_owner = Some(bp.table.clone());
        }
        validate_table_ref(&bp.table)?;
        self.validate_blueprint(bp)?;
        if bp.columns.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        if bp.commands.iter().any(|cmd| !is_create_command(cmd))
            || bp.columns.iter().any(|col| col.change)
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        if self.dialect == Dialect::ClickHouse {
            return self.compile_clickhouse_create_table(bp);
        }

        let mut definitions = Vec::with_capacity(bp.columns.len() + bp.commands.len() + 1);
        for col in &bp.columns {
            definitions.push(self.compile_column_def(col, false)?);
        }

        let primary = collect_primary_columns(bp);
        if !primary.is_empty() {
            ensure_non_empty(&primary)?;
            definitions.push(self.compile_primary_clause(bp, &primary)?);
        }

        for cmd in &bp.commands {
            match cmd {
                Command::Foreign(fk) => {
                    definitions.push(self.compile_foreign_clause(&bp.table, fk)?);
                }
                Command::Check { name, condition } => {
                    definitions.push(self.compile_check_clause(name, condition)?);
                }
                Command::Index(_) => {}
                _ => return Err(DbError::new(ErrorKind::InvalidArgument)),
            }
        }

        let table_sql = self.table_sql(&bp.table)?;
        let opts = &bp.options;
        let temp_kw = if opts.temporary { "temporary " } else { "" };
        let if_not_exists_kw = if opts.if_not_exists && self.dialect != Dialect::Mssql {
            "if not exists "
        } else {
            ""
        };

        let mut sql = if self.dialect == Dialect::Mssql && opts.temporary && opts.if_not_exists {
            return Err(DbError::new(ErrorKind::Unsupported));
        } else if self.dialect == Dialect::Mssql && opts.if_not_exists {
            let escaped_name = self.ddl_text(&table_sql)?;
            format!("if object_id({escaped_name}, N'U') is null create table {table_sql} (")
        } else {
            format!("create {temp_kw}table {if_not_exists_kw}{table_sql} (")
        };
        sql.reserve(definitions.iter().map(String::len).sum::<usize>() + definitions.len() * 2);
        for (index, definition) in definitions.iter().enumerate() {
            if index > 0 {
                sql.push_str(", ");
            }
            sql.push_str(definition);
        }
        sql.push(')');

        self.append_create_table_suffixes(&mut sql, opts)?;
        if self.dialect == Dialect::Mssql && opts.if_not_exists {
            self.batch(sql);
        } else {
            self.sql(sql);
        }
        self.emit_post_create_statements(bp, &table_sql)
    }

    fn append_create_table_suffixes(
        &self,
        sql: &mut String,
        opts: &super::blueprint::TableOptions,
    ) -> Result<(), DbError> {
        if self.is_mysql_family() {
            if let Some(charset) = &opts.charset {
                let tok = validate_sql_token(charset)?;
                let _ = write!(sql, " default character set {tok}");
            }
            if let Some(collation) = &opts.collation {
                let tok = validate_sql_token(collation)?;
                let _ = write!(sql, " collate {tok}");
            }
            if let Some(engine) = &opts.engine {
                let tok = validate_sql_token(engine)?;
                let _ = write!(sql, " engine = {tok}");
            }
            if let Some(comment) = &opts.comment {
                let _ = write!(sql, " comment = {}", self.ddl_text(comment)?);
            }
        } else if self.is_sqlite_family() {
            let mut sqlite_opts = Vec::new();
            if opts.sqlite_without_rowid {
                sqlite_opts.push("without rowid");
            }
            if opts.sqlite_strict {
                sqlite_opts.push("strict");
            }
            if !sqlite_opts.is_empty() {
                sql.push(' ');
                sql.push_str(&sqlite_opts.join(", "));
            }
        }
        Ok(())
    }

    fn emit_post_create_statements(
        &mut self,
        bp: &Blueprint,
        table_sql: &str,
    ) -> Result<(), DbError> {
        self.emit_after_column_metadata(bp)?;

        for cmd in &bp.commands {
            if let Command::Index(index) = cmd
                && index.kind != IndexKind::Primary
            {
                self.emit_create_index(&bp.table, index, true)?;
            }
        }

        if self.dialect == Dialect::Postgres
            && let Some(comment) = &bp.options.comment
        {
            let comment_sql = format!(
                "comment on table {table_sql} is {}",
                self.ddl_text(comment)?
            );
            self.sql(comment_sql);
        }

        Ok(())
    }

    fn compile_clickhouse_create_table(&mut self, bp: &Blueprint) -> Result<(), DbError> {
        let table_sql = self.table_sql(&bp.table)?;
        let opts = &bp.options;
        for cmd in &bp.commands {
            if let Command::Foreign(_) = cmd {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            if let Command::Index(idx) = cmd
                && idx.kind != IndexKind::Primary
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
        }

        let mut defs = Vec::new();
        for col in &bp.columns {
            defs.push(self.compile_clickhouse_column(col)?);
        }
        for cmd in &bp.commands {
            if let Command::Check { name, condition } = cmd {
                defs.push(self.compile_check_clause(name, condition)?);
            }
        }

        let mut order_cols = opts
            .clickhouse_order_by
            .clone()
            .unwrap_or_else(|| collect_primary_columns(bp));
        if order_cols.is_empty() {
            for col in &bp.columns {
                if col
                    .indexes
                    .iter()
                    .any(|kind| matches!(kind, IndexKind::Primary))
                    || is_auto_increment(col)
                {
                    order_cols.push(col.name.clone());
                }
            }
        }

        let engine = match &opts.clickhouse_engine {
            Some(custom) => custom.clone(),
            None => "MergeTree()".to_owned(),
        };
        validate_clickhouse_clause(&engine, true)?;
        let (engine, _) = crate::bind::compile_raw_fragment(&engine, &[], Dialect::ClickHouse, 1)?;

        let temp_kw = if opts.temporary { "temporary " } else { "" };
        let if_not_exists = if opts.if_not_exists {
            "if not exists "
        } else {
            ""
        };
        let mut sql = format!(
            "create {temp_kw}table {if_not_exists}{table_sql} ({}) engine = {engine}",
            defs.join(", ")
        );
        if let Some(partition_by) = &opts.clickhouse_partition_by {
            validate_clickhouse_clause(partition_by, false)?;
            let (partition_by, _) =
                crate::bind::compile_raw_fragment(partition_by, &[], Dialect::ClickHouse, 1)?;
            let _ = write!(sql, " partition by {partition_by}");
        }
        if order_cols.is_empty() {
            sql.push_str(" order by tuple()");
        } else {
            ensure_non_empty(&order_cols)?;
            let _ = write!(sql, " order by ({})", self.join_quoted_columns(&order_cols));
        }
        if let Some(comment) = &opts.comment {
            let _ = write!(sql, " comment {}", self.ddl_text(comment)?);
        }
        self.sql(sql);
        Ok(())
    }

    fn compile_clickhouse_column(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        validate_name(&col.name)?;
        if let Some(msg) = &col.misuse {
            let _ = msg;
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let is_pk = is_auto_increment(col) || col.indexes.contains(&IndexKind::Primary);
        let base_type = self.clickhouse_base_type(col)?;
        let ty = if col.nullable && !is_pk {
            format!("Nullable({base_type})")
        } else {
            base_type
        };
        let mut sql = format!("{} {ty}", self.quote(&col.name));
        match &col.value {
            None => {}
            Some(
                ColumnValue::Default(_) | ColumnValue::CurrentTimestamp | ColumnValue::CurrentUuid,
            ) => {
                let _ = write!(sql, " default {}", self.default_sql(col)?);
            }
            Some(ColumnValue::Stored(expr)) => {
                let _ = write!(sql, " materialized {}", self.expr_sql(expr)?);
            }
            Some(ColumnValue::Virtual(expr)) => {
                let _ = write!(sql, " alias {}", self.expr_sql(expr)?);
            }
        }
        if let Some(comment) = &col.comment {
            let _ = write!(sql, " comment {}", self.ddl_text(comment)?);
        }
        Ok(sql)
    }

    fn clickhouse_base_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        if let ColumnType::Custom { default, overrides } = &col.kind {
            return self.resolve_custom_type(default.as_deref(), overrides);
        }
        Ok(match &col.kind {
            ColumnType::Char(len)
            | ColumnType::Binary {
                length: Some(len),
                fixed: true,
            } => format!("FixedString({len})"),
            ColumnType::String(_)
            | ColumnType::Text(_)
            | ColumnType::Ulid
            | ColumnType::IpAddress
            | ColumnType::MacAddress
            | ColumnType::Json
            | ColumnType::Jsonb
            | ColumnType::Binary { .. } => "String".into(),
            ColumnType::Integer { size, unsigned, .. } => match (size, *unsigned) {
                (IntegerSize::Tiny, false) => "Int8",
                (IntegerSize::Tiny, true) => "UInt8",
                (IntegerSize::Small, false) => "Int16",
                (IntegerSize::Small, true) => "UInt16",
                (IntegerSize::Medium | IntegerSize::Integer, false) => "Int32",
                (IntegerSize::Medium | IntegerSize::Integer, true) => "UInt32",
                (IntegerSize::Big, false) => "Int64",
                (IntegerSize::Big, true) => "UInt64",
            }
            .into(),
            ColumnType::Float(p) if *p <= 24 => "Float32".into(),
            ColumnType::Float(_) | ColumnType::Double => "Float64".into(),
            ColumnType::Decimal { total, places } => format!("Decimal({total}, {places})"),
            ColumnType::Boolean => "Bool".into(),
            ColumnType::Enum(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                let entries: Vec<String> = values
                    .iter()
                    .enumerate()
                    .map(|(i, val)| Ok(format!("{} = {}", self.ddl_text(val)?, i + 1)))
                    .collect::<Result<_, DbError>>()?;
                format!("Enum16({})", entries.join(", "))
            }
            ColumnType::Date => "Date32".into(),
            ColumnType::DateTime { precision, .. } | ColumnType::Timestamp { precision, .. } => {
                if *precision == 0 {
                    "DateTime".into()
                } else {
                    format!("DateTime64({precision}, 'UTC')")
                }
            }
            ColumnType::Uuid => "UUID".into(),
            ColumnType::Year => "UInt16".into(),
            ColumnType::Vector(dim) => format!("Array(Float32) /* vector({dim}) */"),
            ColumnType::Set(_)
            | ColumnType::Time { .. }
            | ColumnType::Geometry
            | ColumnType::Geography => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            ColumnType::Custom { .. } => unreachable!(),
        })
    }

    fn compile_alter_table(&mut self, alter: &AlterTable) -> Result<(), DbError> {
        let bp = &alter.blueprint;
        validate_table_ref(&bp.table)?;
        self.validate_blueprint(bp)?;
        let opts = &bp.options;
        if opts.temporary
            || opts.engine.is_some()
            || opts.charset.is_some()
            || opts.collation.is_some()
            || opts.sqlite_strict
            || opts.sqlite_without_rowid
            || opts.clickhouse_engine.is_some()
            || opts.clickhouse_order_by.is_some()
            || opts.clickhouse_partition_by.is_some()
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        if self.is_sqlite_family() && sqlite_needs_rebuild(bp) {
            return self.compile_sqlite_rebuild(bp);
        }

        let table_sql = self.table_sql(&bp.table)?;
        for col in &bp.columns {
            if col.change {
                self.compile_change_column(bp, col)?;
            } else if self.dialect == Dialect::ClickHouse {
                let mut sql = format!(
                    "alter table {table_sql} add column {}",
                    self.compile_clickhouse_column(col)?
                );
                match &col.position {
                    Some(ColumnPosition::First) => sql.push_str(" first"),
                    Some(ColumnPosition::After(target)) => {
                        validate_name(target)?;
                        let _ = write!(sql, " after {}", self.quote(target));
                    }
                    None => {}
                }
                self.sql(sql);
            } else {
                let kw = match self.dialect {
                    Dialect::MySql | Dialect::MariaDb | Dialect::Mssql => "add",
                    _ => "add column",
                };
                let mut sql = format!(
                    "alter table {table_sql} {kw} {}",
                    self.compile_column_def(col, false)?
                );
                self.push_mysql_algorithm(&mut sql, col.instant, col.lock);
                self.sql(sql);
            }
        }

        self.emit_after_column_metadata(bp)?;

        for cmd in &bp.commands {
            self.compile_alter_command(bp, cmd)?;
        }

        if let Some(comment) = &opts.comment {
            match self.dialect {
                Dialect::Postgres => {
                    let s = format!(
                        "comment on table {table_sql} is {}",
                        self.ddl_text(comment)?
                    );
                    self.sql(s);
                }
                Dialect::MySql | Dialect::MariaDb => {
                    let s = format!(
                        "alter table {table_sql} comment = {}",
                        self.ddl_text(comment)?
                    );
                    self.sql(s);
                }
                Dialect::ClickHouse => {
                    let s = format!(
                        "alter table {table_sql} modify comment {}",
                        self.ddl_text(comment)?
                    );
                    self.sql(s);
                }
                _ => {}
            }
        }

        Ok(())
    }

    fn compile_sqlite_rebuild(&mut self, bp: &Blueprint) -> Result<(), DbError> {
        let mut rebuild = Rebuild::new(bp.table.clone());
        for col in &bp.columns {
            let def = self.compile_column_def(col, false)?;
            if col.change {
                if matches!(
                    col.value,
                    Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_))
                ) {
                    rebuild.generated.push(col.name.clone());
                }
                rebuild.changed.push((col.name.clone(), def));
            } else {
                rebuild.added.push(def);
            }
        }
        let primary = collect_primary_columns(bp);
        if !primary.is_empty() {
            ensure_non_empty(&primary)?;
            rebuild
                .constraints
                .push(self.compile_primary_clause(bp, &primary)?);
        }
        for cmd in &bp.commands {
            if let Command::Foreign(fk) = cmd {
                rebuild
                    .constraints
                    .push(self.compile_foreign_clause(&bp.table, fk)?);
            }
        }

        let mut in_place = Vec::new();
        for cmd in &bp.commands {
            match cmd {
                Command::Check { name, condition } => {
                    rebuild
                        .constraints
                        .push(self.compile_check_clause(name, condition)?);
                }
                Command::DropPrimary => rebuild.drop_primary = true,
                Command::DropIndex {
                    kind: IndexKind::Primary,
                    name,
                } => {
                    validate_name(name)?;
                    rebuild
                        .dropped
                        .push((name.clone(), super::sqlite::ConstraintKind::Primary));
                }
                Command::ReplaceCheck { name, condition } => {
                    rebuild
                        .constraints
                        .push(self.compile_check_clause(name, condition)?);
                    rebuild
                        .dropped
                        .push((name.clone(), super::sqlite::ConstraintKind::Check));
                }
                Command::DropForeign(name) | Command::DropCheck(name) => {
                    validate_name(name)?;
                    let kind = if matches!(cmd, Command::DropCheck(_)) {
                        super::sqlite::ConstraintKind::Check
                    } else {
                        super::sqlite::ConstraintKind::Foreign
                    };
                    rebuild.dropped.push((name.clone(), kind));
                }
                c if sqlite_command_rebuilds(c) => {}
                c => in_place.push(c),
            }
        }

        self.sqlite(SqliteTask::Rebuild(rebuild));
        for cmd in in_place {
            self.compile_alter_command(bp, cmd)?;
        }
        Ok(())
    }

    fn compile_change_column(
        &mut self,
        bp: &Blueprint,
        col: &ColumnDefinition,
    ) -> Result<(), DbError> {
        validate_name(&col.name)?;
        let table_sql = self.table_sql(&bp.table)?;
        match self.dialect {
            Dialect::MySql | Dialect::MariaDb => {
                let mut sql = format!(
                    "alter table {table_sql} modify {}",
                    self.compile_column_def(col, true)?
                );
                self.push_mysql_algorithm(&mut sql, col.instant, col.lock);
                self.sql(sql);
            }
            Dialect::ClickHouse => {
                let mut sql = format!(
                    "alter table {table_sql} modify column {}",
                    self.compile_clickhouse_column(col)?
                );
                match &col.position {
                    Some(ColumnPosition::First) => sql.push_str(" first"),
                    Some(ColumnPosition::After(target)) => {
                        validate_name(target)?;
                        let _ = write!(sql, " after {}", self.quote(target));
                    }
                    None => {}
                }
                self.sql(sql);
            }
            Dialect::Mssql => {
                let col_q = self.quote(&col.name);
                let ty = self.column_type_sql(col)?;
                let nullability = if col.nullable { "null" } else { "not null" };
                self.sql(format!(
                    "alter table {table_sql} alter column {col_q} {ty} {nullability}"
                ));
                if matches!(
                    col.value,
                    Some(
                        ColumnValue::Default(_)
                            | ColumnValue::CurrentTimestamp
                            | ColumnValue::CurrentUuid
                    )
                ) {
                    let df_name = self.quote(&format!("df_{}_{}", bp.table.table, col.name));
                    let def_expr = self.default_sql(col)?;
                    self.sql(format!(
                        "alter table {table_sql} add constraint {df_name} default {def_expr} for {col_q}"
                    ));
                }
            }
            Dialect::Postgres => {
                self.compile_postgres_change_column(&table_sql, bp, col)?;
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                unreachable!("SQLite family rebuilds tables for column modification")
            }
        }
        Ok(())
    }

    fn compile_postgres_change_column(
        &mut self,
        table_sql: &str,
        bp: &Blueprint,
        col: &ColumnDefinition,
    ) -> Result<(), DbError> {
        let col_q = self.quote(&col.name);
        let change_ty = self.postgres_change_type(col)?;
        let mut clauses = vec![format!("alter column {col_q} type {change_ty}")];
        if let Some(collation) = &col.collation {
            validate_name(collation)?;
            let _ = write!(clauses[0], " collate {}", self.quote(collation));
        }
        if let Some(using) = &col.using {
            let _ = write!(clauses[0], " using {}", self.expr_sql(using)?);
        }
        if !matches!(
            col.value,
            Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_))
        ) {
            let nullability = if col.nullable {
                "drop not null"
            } else {
                "set not null"
            };
            clauses.push(format!("alter column {col_q} {nullability}"));
        }
        match &col.value {
            Some(
                ColumnValue::Default(_) | ColumnValue::CurrentTimestamp | ColumnValue::CurrentUuid,
            ) => {
                clauses.push(format!(
                    "alter column {col_q} set default {}",
                    self.default_sql(col)?
                ));
            }
            Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_)) => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            None if is_auto_increment(col) => {}
            None => clauses.push(format!("alter column {col_q} drop default")),
        }
        if let ColumnType::Enum(values) = &col.kind {
            let check = self.quote(&format!("{}_{}_check", bp.table.table, col.name));
            let list = self.quote_text_list(values)?;
            clauses.push(format!("drop constraint if exists {check}"));
            clauses.push(format!(
                "add constraint {check} check ({col_q} in ({list}))"
            ));
        }
        self.sql(format!("alter table {table_sql} {}", clauses.join(", ")));

        if let ColumnType::Integer {
            size: IntegerSize::Big,
            auto_increment: true,
            ..
        } = col.kind
        {
            let seq = self.postgres_sequence(&bp.table, &col.name)?;
            self.sql(format!("alter sequence {seq} as bigint"));
        }
        Ok(())
    }

    fn emit_after_column_metadata(&mut self, bp: &Blueprint) -> Result<(), DbError> {
        let table_sql = self.table_sql(&bp.table)?;
        for col in &bp.columns {
            if let Some(value) = col.starting_value {
                match self.dialect {
                    Dialect::Postgres => {
                        let seq = self.postgres_sequence(&bp.table, &col.name)?;
                        self.sql(format!("alter sequence {seq} restart with {value}"));
                    }
                    Dialect::MySql | Dialect::MariaDb => {
                        self.sql(format!("alter table {table_sql} auto_increment = {value}"));
                    }
                    _ => {}
                }
            }
            if self.dialect == Dialect::Postgres && (col.comment.is_some() || col.change) {
                let comment = match &col.comment {
                    Some(c) => self.ddl_text(c)?,
                    None => "null".into(),
                };
                self.sql(format!(
                    "comment on column {table_sql}.{} is {comment}",
                    self.quote(&col.name)
                ));
            }
        }
        Ok(())
    }

    fn compile_alter_command(&mut self, bp: &Blueprint, cmd: &Command) -> Result<(), DbError> {
        let table_sql = self.table_sql(&bp.table)?;
        match cmd {
            Command::Index(idx) if idx.kind == IndexKind::Primary => {
                self.compile_add_primary(&table_sql, idx)?;
            }
            Command::Index(idx) => {
                self.emit_create_index(&bp.table, idx, false)?;
            }
            Command::Foreign(fk) => {
                if self.dialect == Dialect::ClickHouse {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let mut sql = format!(
                    "alter table {table_sql} add {}",
                    self.compile_foreign_clause(&bp.table, fk)?
                );
                self.push_mysql_algorithm(&mut sql, false, fk.lock);
                self.sql(sql);
            }
            Command::Check { name, condition } => {
                if self.dialect == Dialect::ClickHouse {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql(format!(
                    "alter table {table_sql} add {}",
                    self.compile_check_clause(name, condition)?
                ));
            }
            Command::DropColumns(drop) => {
                self.compile_drop_columns_command(&table_sql, bp, drop)?;
            }
            Command::RenameColumn { from, to } => {
                validate_name(from)?;
                validate_name(to)?;
                if self.dialect == Dialect::Mssql {
                    let object = format!("{table_sql}.{}", self.quote(from));
                    let obj_lit = self.ddl_text(&object)?;
                    let to_lit = self.ddl_text(to)?;
                    self.sql(format!("exec sp_rename {obj_lit}, {to_lit}, N'COLUMN'"));
                } else {
                    self.sql(format!(
                        "alter table {table_sql} rename column {} to {}",
                        self.quote(from),
                        self.quote(to)
                    ));
                }
            }
            Command::DropPrimary => self.compile_drop_primary_command(&table_sql, bp)?,
            Command::DropIndex {
                kind: IndexKind::Primary,
                name,
            } => {
                validate_name(name)?;
                match self.dialect {
                    Dialect::Postgres | Dialect::Mssql => self.sql(format!(
                        "alter table {table_sql} drop constraint {}",
                        self.quote(name)
                    )),
                    Dialect::MySql | Dialect::MariaDb => {
                        self.sql(format!("alter table {table_sql} drop primary key"));
                    }
                    _ => return Err(DbError::new(ErrorKind::Unsupported)),
                }
            }
            Command::DropIndex { kind, name } => {
                self.emit_drop_index(&bp.table, *kind, name, false, false, false)?;
            }
            Command::DropForeign(name) => {
                self.compile_drop_foreign_command(&table_sql, name)?;
            }
            Command::DropCheck(name) => {
                self.compile_drop_check_command(&table_sql, name)?;
            }
            Command::ReplaceCheck { name, condition } => {
                let clause = self.compile_check_clause(name, condition)?;
                if self.dialect == Dialect::ClickHouse {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let keyword = if self.dialect == Dialect::MySql {
                    "check"
                } else {
                    "constraint"
                };
                let drop = format!(
                    "alter table {table_sql} drop {keyword} {}",
                    self.quote(name)
                );
                if self.dialect == Dialect::Mssql {
                    self.sql(drop);
                    self.sql(format!("alter table {table_sql} add {clause}"));
                } else {
                    self.sql(format!("{drop}, add {clause}"));
                }
            }
            Command::RenameIndex { from, to } => {
                self.emit_rename_index(&bp.table, from, to)?;
            }
        }
        Ok(())
    }

    fn compile_add_primary(
        &mut self,
        table_sql: &str,
        idx: &IndexDefinition,
    ) -> Result<(), DbError> {
        let cols: Vec<String> = idx.columns.iter().map(|c| c.name.clone()).collect();
        ensure_non_empty(&cols)?;
        match self.dialect {
            Dialect::Postgres | Dialect::MySql | Dialect::MariaDb | Dialect::Mssql => {
                let constraint = if let Some(name) = &idx.name {
                    validate_name(name)?;
                    format!("constraint {} ", self.quote(name))
                } else {
                    String::new()
                };
                self.sql(format!(
                    "alter table {table_sql} add {constraint}primary key ({})",
                    self.join_quoted_columns(&cols)
                ));
            }
            Dialect::ClickHouse => return Err(DbError::new(ErrorKind::Unsupported)),
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                unreachable!("SQLite rebuilds table to add primary key")
            }
        }
        Ok(())
    }

    fn compile_primary_clause(
        &self,
        bp: &Blueprint,
        columns: &[String],
    ) -> Result<String, DbError> {
        let name = bp.commands.iter().find_map(|command| match command {
            Command::Index(index) if index.kind == IndexKind::Primary => index.name.as_deref(),
            _ => None,
        });
        let cols = self.join_quoted_columns(columns);
        let Some(name) = name else {
            return Ok(format!("primary key ({cols})"));
        };
        validate_name(name)?;
        Ok(format!(
            "constraint {} primary key ({cols})",
            self.quote(name)
        ))
    }

    fn compile_drop_columns_command(
        &mut self,
        table_sql: &str,
        bp: &Blueprint,
        drop: &super::blueprint::DropColumns,
    ) -> Result<(), DbError> {
        ensure_non_empty(&drop.columns)?;
        if self.dialect == Dialect::Mssql {
            for column in &drop.columns {
                validate_name(column)?;
                let object = self.unicode_text(table_sql)?;
                let literal = self.unicode_text(column)?;
                self.batch(format!("{}{object}, {literal}", super::DROP_DEFAULT_PREFIX));
                let if_exists = if drop.if_exists { "if exists " } else { "" };
                self.sql(format!(
                    "alter table {table_sql} drop column {if_exists}{}",
                    self.quote(column)
                ));
            }
            return Ok(());
        }
        if self.is_sqlite_family() {
            self.sqlite(SqliteTask::DropColumns {
                table: bp.table.clone(),
                columns: drop.columns.clone(),
                if_exists: drop.if_exists,
            });
            return Ok(());
        }
        let kw = match self.dialect {
            Dialect::MySql | Dialect::MariaDb => {
                if drop.if_exists {
                    "drop if exists"
                } else {
                    "drop"
                }
            }
            Dialect::Postgres | Dialect::Mssql | Dialect::ClickHouse => {
                if drop.if_exists {
                    "drop column if exists"
                } else {
                    "drop column"
                }
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => unreachable!(),
        };
        let parts: Vec<String> = drop
            .columns
            .iter()
            .map(|c| format!("{kw} {}", self.quote(c)))
            .collect();
        let mut sql = format!("alter table {table_sql} {}", parts.join(", "));
        self.push_mysql_algorithm(&mut sql, drop.instant, drop.lock);
        self.sql(sql);
        Ok(())
    }

    fn compile_drop_primary_command(
        &mut self,
        table_sql: &str,
        bp: &Blueprint,
    ) -> Result<(), DbError> {
        match self.dialect {
            Dialect::Postgres | Dialect::Mssql => {
                let suffix = if self.dialect == Dialect::Postgres {
                    "pkey"
                } else {
                    "pk"
                };
                let name = self.quote(&format!("{}_{suffix}", bp.table.table));
                self.sql(format!("alter table {table_sql} drop constraint {name}"));
                Ok(())
            }
            Dialect::MySql | Dialect::MariaDb => {
                self.sql(format!("alter table {table_sql} drop primary key"));
                Ok(())
            }
            Dialect::ClickHouse => Err(DbError::new(ErrorKind::Unsupported)),
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                unreachable!("SQLite rebuilds table to drop primary key")
            }
        }
    }

    fn compile_drop_foreign_command(&mut self, table_sql: &str, name: &str) -> Result<(), DbError> {
        validate_name(name)?;
        let q = self.quote(name);
        match self.dialect {
            Dialect::Postgres | Dialect::Mssql => {
                self.sql(format!("alter table {table_sql} drop constraint {q}"));
                Ok(())
            }
            Dialect::MySql | Dialect::MariaDb => {
                self.sql(format!("alter table {table_sql} drop foreign key {q}"));
                Ok(())
            }
            Dialect::ClickHouse => Err(DbError::new(ErrorKind::Unsupported)),
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                unreachable!("SQLite rebuilds table to drop foreign key")
            }
        }
    }

    fn compile_drop_check_command(&mut self, table_sql: &str, name: &str) -> Result<(), DbError> {
        validate_name(name)?;
        let q = self.quote(name);
        match self.dialect {
            Dialect::ClickHouse => Err(DbError::new(ErrorKind::Unsupported)),
            Dialect::MySql => {
                self.sql(format!("alter table {table_sql} drop check {q}"));
                Ok(())
            }
            Dialect::Postgres | Dialect::MariaDb | Dialect::Mssql => {
                self.sql(format!("alter table {table_sql} drop constraint {q}"));
                Ok(())
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                unreachable!("SQLite rebuilds table to drop check")
            }
        }
    }

    fn compile_drop_table(&mut self, drop: &DropTable) -> Result<(), DbError> {
        let table_sql = self.table_sql(&drop.table)?;
        let if_exists = if drop.if_exists { "if exists " } else { "" };
        if drop.cascade {
            match self.dialect {
                Dialect::Postgres => {
                    self.sql(format!("drop table {if_exists}{table_sql} cascade"));
                    return Ok(());
                }
                _ => return Err(DbError::new(ErrorKind::Unsupported)),
            }
        }
        self.sql(format!("drop table {if_exists}{table_sql}"));
        Ok(())
    }

    fn compile_rename_table(&mut self, rename: &RenameTable) -> Result<(), DbError> {
        let same_namespace = matches!(
            self.dialect,
            Dialect::Postgres | Dialect::Mssql | Dialect::Sqlite | Dialect::LibSql | Dialect::D1
        );
        let mut from = rename.from.clone();
        if same_namespace && from.schema.is_none() {
            from.schema.clone_from(&rename.source_namespace);
        }
        let from_sql = self.table_sql(&from)?;
        validate_table_ref(&rename.to)?;
        if same_namespace
            && rename.to.schema.is_some()
            && self.resolved_schema(&from) != self.resolved_schema(&rename.to)
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        match self.dialect {
            Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
                let to_sql = self.table_sql(&rename.to)?;
                self.sql(format!("rename table {from_sql} to {to_sql}"));
            }
            Dialect::Postgres | Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                self.sql(format!(
                    "alter table {from_sql} rename to {}",
                    self.quote(rename.to.table.as_str())
                ));
            }
            Dialect::Mssql => {
                let from_lit = self.ddl_text(&from_sql)?;
                let to_lit = self.ddl_text(rename.to.table.as_str())?;
                self.sql(format!("exec sp_rename {from_lit}, {to_lit}"));
            }
        }
        Ok(())
    }

    fn compile_truncate_table(&mut self, truncate: &TruncateTable) -> Result<(), DbError> {
        let table_sql = self.table_sql(&truncate.table)?;
        match self.dialect {
            Dialect::Postgres => {
                let mut sql = format!("truncate table {table_sql}");
                if truncate.restart_identity {
                    sql.push_str(" restart identity");
                }
                if truncate.cascade {
                    sql.push_str(" cascade");
                }
                self.sql(sql);
            }
            Dialect::MySql | Dialect::MariaDb | Dialect::Mssql | Dialect::ClickHouse => {
                if truncate.cascade {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql(format!("truncate table {table_sql}"));
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                if truncate.cascade {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql(format!("delete from {table_sql}"));
                if truncate.restart_identity {
                    self.sqlite(SqliteTask::TruncateSequence(truncate.table.clone()));
                }
            }
        }
        Ok(())
    }

    fn compile_create_index(&mut self, create: &CreateIndex) -> Result<(), DbError> {
        validate_table_ref(&create.table)?;
        self.emit_create_index(&create.table, &create.index, false)
    }

    fn compile_drop_index(&mut self, drop: &DropIndex) -> Result<(), DbError> {
        validate_table_ref(&drop.table)?;
        let name = drop.index.resolve_name(&drop.table, drop.kind.suffix());
        self.emit_drop_index(
            &drop.table,
            drop.kind,
            &name,
            drop.if_exists && !(drop.auto_drop && self.dialect == Dialect::MySql),
            drop.concurrently,
            drop.cascade,
        )
    }

    fn compile_rename_index(&mut self, rename: &RenameIndex) -> Result<(), DbError> {
        validate_table_ref(&rename.table)?;
        self.emit_rename_index(&rename.table, &rename.from, &rename.to)
    }

    fn view_definition(&self, view: &CreateView) -> Result<(String, String), DbError> {
        if matches!(&view.query.0, super::blueprint::ViewQuery::Select(query) if !query.overrides.is_empty())
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        if view.or_replace && view.if_not_exists {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let mut view_sql = self.table_sql(&view.view)?;
        if let Some(columns) = &view.columns {
            ensure_non_empty(columns)?;
            let mut seen = std::collections::BTreeSet::new();
            for column in columns {
                validate_name(column)?;
                if !seen.insert(column.to_ascii_lowercase()) {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
            }
            if let super::blueprint::ViewQuery::Select(query) = &view.query.0
                && !query.items.is_empty()
                && query
                    .items
                    .iter()
                    .all(|item| matches!(item, crate::query::SelectItem::Expr { expr, .. }
                        if !matches!(expr, Expr::Raw { .. } | Expr::ByDialect { .. } | Expr::Wildcard)))
                && query.items.len() != columns.len()
            {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            // The pinned ClickHouse 24.8 grammar requires types in table properties.
            // Name-only aliases are not accepted; never silently omit the caller's list.
            if self.dialect == Dialect::ClickHouse {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            write!(view_sql, " ({})", self.join_quoted_columns(columns)).expect("String write");
        }
        let select_sql = match &view.query.0 {
            super::blueprint::ViewQuery::Select(query) => {
                render_select_literals(self.sql_dialect, query)?
            }
            super::blueprint::ViewQuery::Trusted(sql) => {
                crate::bind::compile_view_fragment(sql, self.dialect)?
            }
        };
        Ok((view_sql, select_sql))
    }

    fn compile_create_view(&mut self, view: &CreateView) -> Result<(), DbError> {
        let (view_sql, select_sql) = self.view_definition(view)?;
        match self.dialect {
            Dialect::Postgres => {
                if view.materialized && view.or_replace {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let mat = if view.materialized {
                    "materialized "
                } else {
                    ""
                };
                let or_rep = if view.or_replace { "or replace " } else { "" };
                let if_ne = if view.if_not_exists && view.materialized {
                    "if not exists "
                } else if view.if_not_exists {
                    return Err(DbError::new(ErrorKind::Unsupported));
                } else {
                    ""
                };
                self.sql(format!(
                    "create {or_rep}{mat}view {if_ne}{view_sql} as {select_sql}"
                ));
            }
            Dialect::MySql | Dialect::MariaDb => {
                if view.materialized || (view.if_not_exists && self.dialect == Dialect::MySql) {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let or_rep = if view.or_replace { "or replace " } else { "" };
                let if_ne = if view.if_not_exists {
                    "if not exists "
                } else {
                    ""
                };
                self.sql(format!(
                    "create {or_rep}view {if_ne}{view_sql} as {select_sql}"
                ));
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                if view.materialized || view.or_replace {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let if_ne = if view.if_not_exists {
                    "if not exists "
                } else {
                    ""
                };
                self.sql(format!("create view {if_ne}{view_sql} as {select_sql}"));
            }
            Dialect::Mssql => {
                if view.materialized || view.if_not_exists {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let kw = if view.or_replace {
                    "create or alter view"
                } else {
                    "create view"
                };
                self.batch(format!("{kw} {view_sql} as {select_sql}"));
            }
            Dialect::ClickHouse => {
                if view.materialized {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let or_rep = if view.or_replace { "or replace " } else { "" };
                let if_ne = if view.if_not_exists {
                    "if not exists "
                } else {
                    ""
                };
                self.sql(format!(
                    "create {or_rep}view {if_ne}{view_sql} as {select_sql}"
                ));
            }
        }
        Ok(())
    }

    fn compile_drop_trigger(&mut self, drop: &super::DropTrigger) -> Result<(), DbError> {
        if drop.duplicate_target {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        validate_table_ref(&drop.name)?;
        let guard = if drop.if_exists { "if exists " } else { "" };
        if self.dialect == Dialect::ClickHouse {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let sql = if self.dialect == Dialect::Postgres {
            if drop.name.schema.is_some() {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            let table = drop
                .table
                .as_ref()
                .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
            format!(
                "drop trigger {guard}{} on {}",
                self.quote(drop.name.table.as_str()),
                self.table_sql(table)?
            )
        } else {
            if drop.table.is_some() {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            format!("drop trigger {guard}{}", self.table_sql(&drop.name)?)
        };
        self.sql(sql);
        Ok(())
    }

    fn compile_drop_function(&mut self, drop: &super::DropFunction) -> Result<(), DbError> {
        if drop.duplicate_signature {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        validate_table_ref(&drop.name)?;
        let mut args = Vec::new();
        if let Some(signature) = &drop.signature {
            for arg in signature {
                let components = arg.name.split('.').collect::<Vec<_>>();
                if components.len() > 2 {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                for component in &components {
                    validate_name(component)?;
                    let mut chars = component.chars();
                    if !chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
                        || !chars.all(|c| c.is_alphanumeric() || c == '_' || c == '$')
                    {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                }
                let mut name = components
                    .into_iter()
                    .map(|c| self.quote(c))
                    .collect::<Vec<_>>()
                    .join(".");
                if arg.array {
                    name.push_str("[]");
                }
                args.push(name);
            }
        }
        if self.is_sqlite_family()
            || (self.dialect != Dialect::Postgres && (drop.signature.is_some() || drop.cascade))
            || (self.dialect == Dialect::ClickHouse && drop.name.schema.is_some())
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if self.dialect == Dialect::Postgres && drop.signature.is_none() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let name = if self.dialect == Dialect::ClickHouse {
            self.quote(drop.name.table.as_str())
        } else {
            self.table_sql(&drop.name)?
        };
        let signature = if self.dialect == Dialect::Postgres {
            format!("({})", args.join(", "))
        } else {
            String::new()
        };
        let guard = if drop.if_exists { "if exists " } else { "" };
        let cascade = if drop.cascade { " cascade" } else { "" };
        self.sql(format!("drop function {guard}{name}{signature}{cascade}"));
        Ok(())
    }

    fn compile_drop_view(&mut self, drop: &DropView) -> Result<(), DbError> {
        let view_sql = self.table_sql(&drop.view)?;
        let if_ex = if drop.if_exists { "if exists " } else { "" };
        if drop.materialized && self.dialect != Dialect::Postgres {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if drop.cascade && self.dialect != Dialect::Postgres {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let mat = if drop.materialized {
            "materialized "
        } else {
            ""
        };
        let casc = if drop.cascade { " cascade" } else { "" };
        self.sql(format!("drop {mat}view {if_ex}{view_sql}{casc}"));
        Ok(())
    }

    fn compile_create_schema(&mut self, schema: &CreateSchema) -> Result<(), DbError> {
        if let Some(err) = schema.error {
            return Err(err);
        }
        let name_q = self.quote(schema.name.as_str());
        match self.dialect {
            Dialect::Postgres => {
                let if_ne = if schema.if_not_exists {
                    "if not exists "
                } else {
                    ""
                };
                self.sql(format!("create schema {if_ne}{name_q}"));
            }
            Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
                let if_ne = if schema.if_not_exists {
                    "if not exists "
                } else {
                    ""
                };
                self.sql(format!("create database {if_ne}{name_q}"));
            }
            Dialect::Mssql => {
                if schema.if_not_exists {
                    self.batch(super::guarded_create_schema(schema.name.as_str()));
                } else {
                    self.batch(format!("create schema {name_q}"));
                }
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
        }
        Ok(())
    }

    fn compile_drop_schema(&mut self, schema: &DropSchema) -> Result<(), DbError> {
        if let Some(err) = schema.error {
            return Err(err);
        }
        let name_q = self.quote(schema.name.as_str());
        match self.dialect {
            Dialect::Postgres => {
                let if_ex = if schema.if_exists { "if exists " } else { "" };
                let casc = if schema.cascade { " cascade" } else { "" };
                self.sql(format!("drop schema {if_ex}{name_q}{casc}"));
            }
            Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
                if schema.cascade {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let if_ex = if schema.if_exists { "if exists " } else { "" };
                self.sql(format!("drop database {if_ex}{name_q}"));
            }
            Dialect::Mssql => {
                if schema.cascade {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let if_ex = if schema.if_exists { "if exists " } else { "" };
                self.sql(format!("drop schema {if_ex}{name_q}"));
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
        }
        Ok(())
    }

    fn compile_ensure_extension(&mut self, ext: &EnsureExtension) -> Result<(), DbError> {
        if self.dialect != Dialect::Postgres {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        validate_sql_token(&ext.name)?;
        self.sql(format!(
            "create extension if not exists {}",
            self.quote(&ext.name)
        ));
        Ok(())
    }

    fn emit_create_index(
        &mut self,
        table_ref: &TableRef,
        index: &IndexDefinition,
        from_create_table: bool,
    ) -> Result<(), DbError> {
        self.validate_index(index)?;
        if self.dialect == Dialect::ClickHouse {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if index.columns.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        for col in &index.columns {
            validate_name(&col.name)?;
        }
        for inc in &index.include {
            validate_name(inc)?;
        }

        let col_names: Vec<String> = index.columns.iter().map(|c| c.name.clone()).collect();
        let name = match &index.name {
            Some(name) => {
                validate_name(name)?;
                name.clone()
            }
            None => conventional_index_name(table_ref, &col_names, index.kind.suffix()),
        };

        if index.kind == IndexKind::Primary {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        // Resolve the name before weakening uniqueness, so reverse operations retain it.
        let fallback_index = self.fallback_index(index);
        let index = fallback_index.as_ref().unwrap_or(index);

        let table_sql = self.table_sql(table_ref)?;
        let quoted_name = self.quote(&name);
        let cols_sql = self.format_index_columns(&index.columns);
        let if_not_exists = if index.if_not_exists {
            "if not exists "
        } else {
            ""
        };

        let algorithm = match (&index.algorithm, index.kind) {
            (None, _) => None,
            (Some(alg), IndexKind::Index | IndexKind::Unique) => Some(validate_sql_token(alg)?),
            (Some(_), _) => return Err(DbError::new(ErrorKind::InvalidArgument)),
        };

        if !index.include.is_empty() && !matches!(self.dialect, Dialect::Postgres | Dialect::Mssql)
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if index.where_expr.is_some()
            && !matches!(
                self.dialect,
                Dialect::Postgres
                    | Dialect::Sqlite
                    | Dialect::LibSql
                    | Dialect::D1
                    | Dialect::Mssql
            )
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }

        let include_clause = self.include_clause(index);

        let mut where_clause = String::new();
        if let Some(pred) = &index.where_expr {
            let _ = write!(where_clause, " where {}", self.expr_sql(pred)?);
        }

        let ctx = IndexEmitCtx {
            table_sql: &table_sql,
            quoted_name: &quoted_name,
            col_names: &col_names,
            cols_sql: &cols_sql,
            algorithm,
            include_clause: &include_clause,
            where_clause: &where_clause,
        };

        let mut sql = match self.dialect {
            Dialect::Postgres => self.emit_postgres_index(&ctx, index)?,
            Dialect::MySql | Dialect::MariaDb => {
                self.emit_mysql_index(&ctx, index, from_create_table)?
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                if !matches!(index.kind, IndexKind::Unique | IndexKind::Index) {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let unique = if index.kind == IndexKind::Unique {
                    "unique "
                } else {
                    ""
                };
                let idx_name = self.index_in_schema(table_ref, &name)?;
                let tbl_name = self.quote(table_ref.table.as_str());
                format!(
                    "create {unique}index {if_not_exists}{idx_name} on {tbl_name} ({cols_sql}){where_clause}"
                )
            }
            Dialect::Mssql => self.emit_guarded_mssql_index(&ctx, index, &name)?,
            Dialect::ClickHouse => unreachable!(),
        };
        self.push_mysql_algorithm(&mut sql, false, index.lock);
        if self.dialect == Dialect::Mssql && index.if_not_exists {
            self.batch(sql);
        } else {
            self.sql(sql);
        }
        Ok(())
    }

    fn fallback_index(&self, index: &IndexDefinition) -> Option<IndexDefinition> {
        if index.where_expr.is_some()
            && self.is_mysql_family()
            && matches!(index.kind, IndexKind::Index | IndexKind::Unique)
            && index.partial_fallback == PartialIndexFallback::DropPredicateNonUnique
        {
            let mut fallback = index.clone();
            fallback.kind = IndexKind::Index;
            fallback.where_expr = None;
            Some(fallback)
        } else {
            None
        }
    }

    fn include_clause(&self, index: &IndexDefinition) -> String {
        if index.include.is_empty() {
            String::new()
        } else {
            format!(" include ({})", self.join_quoted_columns(&index.include))
        }
    }

    fn emit_guarded_mssql_index(
        &self,
        ctx: &IndexEmitCtx<'_>,
        index: &IndexDefinition,
        name: &str,
    ) -> Result<String, DbError> {
        let sql = Self::emit_mssql_index(ctx, index)?;
        if index.if_not_exists {
            let object = self.unicode_text(ctx.table_sql)?;
            let name = self.unicode_text(name)?;
            Ok(format!(
                "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID({object}, N'U') AND name = {name}) {sql}"
            ))
        } else {
            Ok(sql)
        }
    }

    fn emit_mssql_index(
        ctx: &IndexEmitCtx<'_>,
        index: &IndexDefinition,
    ) -> Result<String, DbError> {
        let table_sql = ctx.table_sql;
        let quoted_name = ctx.quoted_name;
        let cols_sql = ctx.cols_sql;
        let include_clause = ctx.include_clause;
        let where_clause = ctx.where_clause;
        match index.kind {
            IndexKind::Unique | IndexKind::Index => {
                let unique = if index.kind == IndexKind::Unique {
                    "unique "
                } else {
                    ""
                };
                Ok(format!(
                    "create {unique}index {quoted_name} on {table_sql} ({cols_sql}){include_clause}{where_clause}"
                ))
            }
            IndexKind::Spatial => Ok(format!(
                "create spatial index {quoted_name} on {table_sql} ({cols_sql})"
            )),
            _ => Err(DbError::new(ErrorKind::Unsupported)),
        }
    }

    fn emit_postgres_index(
        &mut self,
        ctx: &IndexEmitCtx<'_>,
        index: &IndexDefinition,
    ) -> Result<String, DbError> {
        let concurrently = if index.online { "concurrently " } else { "" };
        let if_not_exists = if index.if_not_exists {
            "if not exists "
        } else {
            ""
        };
        let using = ctx.algorithm.map_or_default(|alg| format!("using {alg} "));
        let table_sql = ctx.table_sql;
        let quoted_name = ctx.quoted_name;
        let cols_sql = ctx.cols_sql;
        let include_clause = ctx.include_clause;
        let where_clause = ctx.where_clause;

        Ok(match index.kind {
            IndexKind::Unique
                if index.online && index.where_expr.is_none() && index.include.is_empty() =>
            {
                if index.if_not_exists {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql(format!(
                    "create unique index concurrently {quoted_name} on {table_sql} ({cols_sql})"
                ));
                format!(
                    "alter table {table_sql} add constraint {quoted_name} unique using index {quoted_name}"
                )
            }
            IndexKind::Unique
                if index.where_expr.is_some()
                    || !index.include.is_empty()
                    || index.if_not_exists =>
            {
                format!(
                    "create unique index {concurrently}{if_not_exists}{quoted_name} on {table_sql} {using}({cols_sql}){include_clause}{where_clause}"
                )
            }
            IndexKind::Unique => {
                format!("alter table {table_sql} add constraint {quoted_name} unique ({cols_sql})")
            }
            IndexKind::Index => {
                format!(
                    "create index {concurrently}{if_not_exists}{quoted_name} on {table_sql} {using}({cols_sql}){include_clause}{where_clause}"
                )
            }
            IndexKind::FullText => {
                let lang = match &index.language {
                    Some(l) => validate_sql_token(l)?,
                    None => "english",
                };
                let vectors: Vec<String> = ctx
                    .col_names
                    .iter()
                    .map(|c| format!("to_tsvector('{lang}', coalesce({}, ''))", self.quote(c)))
                    .collect();
                format!(
                    "create index {concurrently}{if_not_exists}{quoted_name} on {table_sql} using gin (({})){where_clause}",
                    vectors.join(" || ")
                )
            }
            IndexKind::Spatial => {
                format!(
                    "create index {concurrently}{if_not_exists}{quoted_name} on {table_sql} using gist ({cols_sql}){where_clause}"
                )
            }
            IndexKind::Vector => {
                format!(
                    "create index {concurrently}{if_not_exists}{quoted_name} on {table_sql} using hnsw ({cols_sql} vector_cosine_ops){where_clause}"
                )
            }
            IndexKind::Primary => unreachable!(),
        })
    }

    fn emit_mysql_index(
        &self,
        ctx: &IndexEmitCtx<'_>,
        index: &IndexDefinition,
        from_create_table: bool,
    ) -> Result<String, DbError> {
        if index.if_not_exists && !from_create_table && self.dialect == Dialect::MySql {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let using = ctx.algorithm.map_or_default(|alg| format!(" using {alg}"));
        let if_ne = if index.if_not_exists && self.dialect == Dialect::MariaDb {
            "if not exists "
        } else {
            ""
        };
        let table_sql = ctx.table_sql;
        let quoted_name = ctx.quoted_name;
        let cols_sql = ctx.cols_sql;
        Ok(match index.kind {
            IndexKind::Unique => {
                format!(
                    "alter table {table_sql} add unique {if_ne}{quoted_name}({cols_sql}){using}"
                )
            }
            IndexKind::Index => {
                format!("alter table {table_sql} add index {if_ne}{quoted_name}({cols_sql}){using}")
            }
            IndexKind::FullText => {
                format!("alter table {table_sql} add fulltext {if_ne}{quoted_name}({cols_sql})")
            }
            IndexKind::Spatial => {
                format!(
                    "alter table {table_sql} add spatial index {if_ne}{quoted_name}({cols_sql})"
                )
            }
            IndexKind::Vector if self.dialect == Dialect::MariaDb => {
                format!(
                    "alter table {table_sql} add vector index {if_ne}{quoted_name}({cols_sql}) distance=cosine"
                )
            }
            IndexKind::Vector => return Err(DbError::new(ErrorKind::Unsupported)),
            IndexKind::Primary => unreachable!(),
        })
    }

    fn emit_drop_index(
        &mut self,
        table_ref: &TableRef,
        kind: IndexKind,
        name: &str,
        if_exists: bool,
        concurrently: bool,
        cascade: bool,
    ) -> Result<(), DbError> {
        validate_name(name)?;
        if self.dialect == Dialect::ClickHouse {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if (concurrently || cascade) && self.dialect != Dialect::Postgres {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let table_sql = self.table_sql(table_ref)?;
        let q = self.quote(name);
        let if_ex = if if_exists { "if exists " } else { "" };
        let sql = match (self.dialect, kind) {
            (Dialect::Postgres, IndexKind::Unique) if !concurrently => {
                let casc = if cascade { " cascade" } else { "" };
                format!("alter table {table_sql} drop constraint {if_ex}{q}{casc}")
            }
            (Dialect::Postgres, _) => {
                let conc = if concurrently { "concurrently " } else { "" };
                let casc = if cascade { " cascade" } else { "" };
                let idx_q = self.index_in_schema(table_ref, name)?;
                format!("drop index {conc}{if_ex}{idx_q}{casc}")
            }
            (Dialect::MySql | Dialect::MariaDb, _) => {
                if if_exists && self.dialect == Dialect::MySql {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let if_ex_maria = if if_exists { "if exists " } else { "" };
                format!("alter table {table_sql} drop index {if_ex_maria}{q}")
            }
            (Dialect::Sqlite | Dialect::LibSql | Dialect::D1, _) => {
                let idx_q = self.index_in_schema(table_ref, name)?;
                format!("drop index {if_ex}{idx_q}")
            }
            (Dialect::Mssql, _) => {
                format!("drop index {if_ex}{q} on {table_sql}")
            }
            (Dialect::ClickHouse, _) => unreachable!(),
        };
        self.sql(sql);
        Ok(())
    }

    fn emit_rename_index(
        &mut self,
        table_ref: &TableRef,
        from: &str,
        to: &str,
    ) -> Result<(), DbError> {
        validate_name(from)?;
        validate_name(to)?;
        match self.dialect {
            Dialect::Postgres => {
                let from_q = self.index_in_schema(table_ref, from)?;
                self.sql(format!("alter index {from_q} rename to {}", self.quote(to)));
            }
            Dialect::MySql | Dialect::MariaDb => {
                let table_sql = self.table_sql(table_ref)?;
                self.sql(format!(
                    "alter table {table_sql} rename index {} to {}",
                    self.quote(from),
                    self.quote(to)
                ));
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                self.sqlite(SqliteTask::RenameIndex {
                    table: table_ref.clone(),
                    from: from.to_owned(),
                    to: to.to_owned(),
                });
            }
            Dialect::Mssql => {
                let table_sql = self.table_sql(table_ref)?;
                let obj = format!("{table_sql}.{}", self.quote(from));
                let obj_lit = self.ddl_text(&obj)?;
                let to_lit = self.ddl_text(to)?;
                self.sql(format!("exec sp_rename {obj_lit}, {to_lit}, N'INDEX'"));
            }
            Dialect::ClickHouse => return Err(DbError::new(ErrorKind::Unsupported)),
        }
        Ok(())
    }

    fn compile_foreign_clause(
        &self,
        owner_table: &TableRef,
        fk: &ForeignKeyDefinition,
    ) -> Result<String, DbError> {
        ensure_non_empty(&fk.columns)?;
        ensure_non_empty(&fk.references)?;
        if fk.columns.len() != fk.references.len() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let target_table_sql = if self.is_sqlite_family() {
            if self.resolved_schema(&fk.table).is_some()
                && self.resolved_schema(owner_table) != self.resolved_schema(&fk.table)
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            validate_table_ref(&fk.table)?;
            self.quote(fk.table.table.as_str())
        } else {
            self.table_sql(&fk.table)?
        };
        let name = match &fk.name {
            Some(n) => {
                validate_name(n)?;
                n.clone()
            }
            None => conventional_index_name(owner_table, &fk.columns, "foreign"),
        };

        let mut sql = format!(
            "constraint {} foreign key ({}) references {target_table_sql} ({})",
            self.quote(&name),
            self.join_quoted_columns(&fk.columns),
            self.join_quoted_columns(&fk.references),
        );
        if let Some(action) = fk.on_delete {
            let _ = write!(sql, " on delete {}", self.action_sql(action));
        }
        if let Some(action) = fk.on_update {
            let _ = write!(sql, " on update {}", self.action_sql(action));
        }
        if matches!(
            self.dialect,
            Dialect::Postgres | Dialect::Sqlite | Dialect::LibSql | Dialect::D1
        ) {
            match fk.deferral {
                Some(Deferral::Deferrable) => sql.push_str(" deferrable"),
                Some(Deferral::InitiallyDeferred) => {
                    sql.push_str(" deferrable initially deferred");
                }
                None => {}
            }
        }
        Ok(sql)
    }

    fn action_sql(&self, action: super::ReferentialAction) -> &'static str {
        if self.dialect == Dialect::Mssql
            && self.options.mssql_restrict
            && action == super::ReferentialAction::Restrict
        {
            "no action"
        } else {
            action.sql()
        }
    }

    fn compile_check_clause(&self, name: &str, expr: &Expr) -> Result<String, DbError> {
        validate_name(name)?;
        Ok(format!(
            "constraint {} check ({})",
            self.quote(name),
            self.expr_sql(expr)?
        ))
    }

    fn compile_column_def(
        &self,
        col: &ColumnDefinition,
        in_alter_modify: bool,
    ) -> Result<String, DbError> {
        validate_name(&col.name)?;
        if col.misuse.is_some() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let generated = matches!(
            col.value,
            Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_))
        );
        let auto_inc = is_auto_increment(col);
        if col.starting_value.is_some() && !auto_inc {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        if col.using.is_some() && !col.change {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        let mut sql = format!("{} {}", self.quote(&col.name), self.column_type_sql(col)?);
        match self.dialect {
            Dialect::Postgres => {
                if let Some(collation) = &col.collation {
                    validate_name(collation)?;
                    let _ = write!(sql, " collate {}", self.quote(collation));
                }
                if !generated {
                    sql.push_str(if col.nullable { " null" } else { " not null" });
                }
                self.push_column_value(&mut sql, col)?;
                if auto_inc {
                    sql.push_str(" primary key");
                }
            }
            Dialect::MySql | Dialect::MariaDb => {
                if let Some(charset) = &col.charset {
                    let tok = validate_sql_token(charset)?;
                    let _ = write!(sql, " character set {tok}");
                }
                if let Some(collation) = &col.collation {
                    let tok = validate_sql_token(collation)?;
                    let _ = write!(sql, " collate {tok}");
                }
                if !generated {
                    sql.push_str(if col.nullable { " null" } else { " not null" });
                }
                self.push_column_value(&mut sql, col)?;
                if col.on_update_current {
                    let _ = write!(sql, " on update {}", self.current_timestamp_expr(&col.kind));
                }
                if col.invisible {
                    sql.push_str(" invisible");
                }
                if auto_inc {
                    sql.push_str(if in_alter_modify || col.change {
                        " auto_increment"
                    } else {
                        " auto_increment primary key"
                    });
                }
                if let Some(comment) = &col.comment {
                    let _ = write!(sql, " comment {}", self.ddl_text(comment)?);
                }
                match &col.position {
                    Some(ColumnPosition::First) => sql.push_str(" first"),
                    Some(ColumnPosition::After(after)) => {
                        validate_name(after)?;
                        let _ = write!(sql, " after {}", self.quote(after));
                    }
                    None => {}
                }
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
                if auto_inc {
                    sql.push_str(" primary key autoincrement");
                }
                if !generated {
                    sql.push_str(if col.nullable { " null" } else { " not null" });
                }
                if let Some(collation) = &col.collation {
                    let tok = validate_sql_token(collation)?;
                    let _ = write!(sql, " collate {tok}");
                }
                self.push_column_value(&mut sql, col)?;
            }
            Dialect::Mssql => {
                if auto_inc {
                    let start = col.starting_value.unwrap_or(1);
                    let _ = write!(sql, " identity({start}, 1) primary key");
                }
                if !generated {
                    sql.push_str(if col.nullable { " null" } else { " not null" });
                }
                if let Some(collation) = &col.collation {
                    let tok = validate_sql_token(collation)?;
                    let _ = write!(sql, " collate {tok}");
                }
                self.push_column_value(&mut sql, col)?;
            }
            Dialect::ClickHouse => unreachable!("ClickHouse handled separately"),
        }
        Ok(sql)
    }

    fn push_column_value(&self, sql: &mut String, col: &ColumnDefinition) -> Result<(), DbError> {
        match &col.value {
            None => {}
            Some(
                ColumnValue::Default(_) | ColumnValue::CurrentTimestamp | ColumnValue::CurrentUuid,
            ) => {
                let _ = write!(sql, " default {}", self.default_sql(col)?);
            }
            Some(ColumnValue::Stored(expr)) => match self.dialect {
                Dialect::Mssql => {
                    let _ = write!(sql, " as ({}) persisted", self.expr_sql(expr)?);
                }
                _ => {
                    let _ = write!(
                        sql,
                        " generated always as ({}) stored",
                        self.expr_sql(expr)?
                    );
                }
            },
            Some(ColumnValue::Virtual(expr)) => match self.dialect {
                Dialect::Mssql => {
                    let _ = write!(sql, " as ({})", self.expr_sql(expr)?);
                }
                _ => {
                    let _ = write!(
                        sql,
                        " generated always as ({}) virtual",
                        self.expr_sql(expr)?
                    );
                }
            },
        }
        Ok(())
    }

    fn default_sql(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        let expr = match &col.value {
            Some(ColumnValue::Default(expr)) => expr,
            Some(ColumnValue::CurrentTimestamp) => {
                return Ok(self.current_timestamp_expr(&col.kind));
            }
            Some(ColumnValue::CurrentUuid) => {
                return Ok(match self.dialect {
                    Dialect::Postgres => "gen_random_uuid()".into(),
                    Dialect::MariaDb => "uuid()".into(),
                    Dialect::Mssql => "newid()".into(),
                    Dialect::ClickHouse => "generateUUIDv4()".into(),
                    _ => return Err(DbError::new(ErrorKind::Unsupported)),
                });
            }
            _ => unreachable!("only defaults reach default_sql"),
        };
        let is_literal = matches!(expr, Expr::Param(_));
        let text_like = matches!(
            col.kind,
            ColumnType::Text(_)
                | ColumnType::Json
                | ColumnType::Jsonb
                | ColumnType::Binary { length: None, .. }
                | ColumnType::Geometry
                | ColumnType::Geography
        );
        let expression_only = self.dialect == Dialect::MySql && text_like;
        let sql = self.expr_sql(expr)?;
        Ok(
            if (is_literal && !expression_only) || (sql.starts_with('(') && sql.ends_with(')')) {
                sql
            } else {
                format!("({sql})")
            },
        )
    }

    fn current_timestamp_expr(&self, kind: &ColumnType) -> String {
        match (self.dialect, kind) {
            (Dialect::MySql | Dialect::MariaDb, ColumnType::Date) => "(curdate())".into(),
            (Dialect::MySql | Dialect::MariaDb, ColumnType::Time { .. }) => "(curtime())".into(),
            (_, ColumnType::Date) => "current_date".into(),
            (_, ColumnType::Time { .. }) => "current_time".into(),
            (
                Dialect::MySql | Dialect::MariaDb,
                ColumnType::DateTime { precision, .. } | ColumnType::Timestamp { precision, .. },
            ) if *precision > 0 => format!("current_timestamp({precision})"),
            (
                Dialect::Mssql,
                ColumnType::DateTime {
                    time_zone: true, ..
                }
                | ColumnType::Timestamp {
                    time_zone: true, ..
                },
            ) => "sysdatetimeoffset()".into(),
            (Dialect::Mssql, _) => "getutcdate()".into(),
            (Dialect::ClickHouse, _) => "now64()".into(),
            _ => "current_timestamp".into(),
        }
    }

    fn resolve_custom_type(
        &self,
        default: Option<&str>,
        overrides: &[(Dialect, String)],
    ) -> Result<String, DbError> {
        if let Some((_, ty)) = overrides.iter().find(|(d, _)| *d == self.dialect) {
            if ty.trim().is_empty() || ty.contains('\0') {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            return Ok(ty.clone());
        }
        match default {
            Some(ty) if !ty.trim().is_empty() && !ty.contains('\0') => Ok(ty.to_owned()),
            Some(_) => Err(DbError::new(ErrorKind::InvalidArgument)),
            None => Err(DbError::new(ErrorKind::Unsupported)),
        }
    }

    fn column_type_sql(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        if let ColumnType::Custom { default, overrides } = &col.kind {
            return self.resolve_custom_type(default.as_deref(), overrides);
        }
        match self.dialect {
            Dialect::Postgres => self.postgres_column_type(col),
            Dialect::MySql | Dialect::MariaDb => self.mysql_column_type(col),
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => self.sqlite_column_type(col),
            Dialect::Mssql => self.mssql_column_type(col),
            Dialect::ClickHouse => self.clickhouse_base_type(col),
        }
    }

    fn postgres_column_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        Ok(match &col.kind {
            ColumnType::Char(len) => format!("char({len})"),
            ColumnType::String(len) => format!("varchar({len})"),
            ColumnType::Text(_) => "text".into(),
            ColumnType::Integer {
                size,
                auto_increment: true,
                identity: false,
                ..
            } => match size {
                IntegerSize::Tiny | IntegerSize::Small => "smallserial",
                IntegerSize::Medium | IntegerSize::Integer => "serial",
                IntegerSize::Big => "bigserial",
            }
            .into(),
            ColumnType::Integer {
                size,
                identity: true,
                ..
            } => format!(
                "{} generated by default as identity",
                postgres_integer(*size)
            ),
            ColumnType::Integer { size, .. } => postgres_integer(*size).into(),
            ColumnType::Float(p) => format!("float({p})"),
            ColumnType::Double => "double precision".into(),
            ColumnType::Decimal { total, places } => format!("decimal({total}, {places})"),
            ColumnType::Boolean => "boolean".into(),
            ColumnType::Enum(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                format!(
                    "varchar(255) check ({} in ({}))",
                    self.quote(&col.name),
                    self.quote_text_list(values)?
                )
            }
            ColumnType::Set(_) => return Err(DbError::new(ErrorKind::Unsupported)),
            ColumnType::Json => "json".into(),
            ColumnType::Jsonb => "jsonb".into(),
            ColumnType::Date => "date".into(),
            ColumnType::DateTime {
                precision,
                time_zone,
            }
            | ColumnType::Timestamp {
                precision,
                time_zone,
            } => format!(
                "timestamp({precision}) {} time zone",
                if *time_zone { "with" } else { "without" }
            ),
            ColumnType::Time {
                precision,
                time_zone,
            } => format!(
                "time({precision}) {} time zone",
                if *time_zone { "with" } else { "without" }
            ),
            ColumnType::Year => "integer".into(),
            ColumnType::Binary { .. } => "bytea".into(),
            ColumnType::Uuid => "uuid".into(),
            ColumnType::Ulid => "varchar(26)".into(),
            ColumnType::IpAddress => "varchar(45)".into(),
            ColumnType::MacAddress => "varchar(17)".into(),
            ColumnType::Geometry => "geometry".into(),
            ColumnType::Geography => "geography(geometry, 4326)".into(),
            ColumnType::Vector(dim) => format!("vector({dim})"),
            ColumnType::Custom { .. } => unreachable!(),
        })
    }

    fn mysql_column_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        Ok(match &col.kind {
            ColumnType::Char(len) => format!("char({len})"),
            ColumnType::String(len) => format!("varchar({len})"),
            ColumnType::Text(sz) => match sz {
                TextSize::Tiny => "tinytext",
                TextSize::Text => "text",
                TextSize::Medium => "mediumtext",
                TextSize::Long => "longtext",
            }
            .into(),
            ColumnType::Integer { size, unsigned, .. } => {
                let base = match size {
                    IntegerSize::Tiny => "tinyint",
                    IntegerSize::Small => "smallint",
                    IntegerSize::Medium => "mediumint",
                    IntegerSize::Integer => "int",
                    IntegerSize::Big => "bigint",
                };
                if *unsigned {
                    format!("{base} unsigned")
                } else {
                    base.into()
                }
            }
            ColumnType::Float(p) => format!("float({p})"),
            ColumnType::Double => "double".into(),
            ColumnType::Decimal { total, places } => format!("decimal({total}, {places})"),
            ColumnType::Boolean => "tinyint(1)".into(),
            ColumnType::Enum(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                format!("enum({})", self.quote_text_list(values)?)
            }
            ColumnType::Set(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                format!("set({})", self.quote_text_list(values)?)
            }
            ColumnType::Json | ColumnType::Jsonb => "json".into(),
            ColumnType::Date => "date".into(),
            ColumnType::DateTime { precision, .. } | ColumnType::Timestamp { precision, .. } => {
                with_precision("datetime", *precision)
            }
            ColumnType::Time { precision, .. } => with_precision("time", *precision),
            ColumnType::Year => "year".into(),
            ColumnType::Binary {
                length: None,
                fixed: true,
            } => return Err(DbError::new(ErrorKind::InvalidArgument)),
            ColumnType::Binary { length: None, .. } => "blob".into(),
            ColumnType::Binary {
                length: Some(len),
                fixed,
            } => format!("{}binary({len})", if *fixed { "" } else { "var" }),
            ColumnType::Uuid if self.dialect == Dialect::MariaDb => "uuid".into(),
            ColumnType::Uuid => "char(36)".into(),
            ColumnType::Ulid => "char(26)".into(),
            ColumnType::IpAddress => "varchar(45)".into(),
            ColumnType::MacAddress => "varchar(17)".into(),
            ColumnType::Geometry => "geometry".into(),
            ColumnType::Geography if self.dialect == Dialect::MariaDb => {
                "geometry ref_system_id=4326".into()
            }
            ColumnType::Geography => "geometry srid 4326".into(),
            ColumnType::Vector(dim) if self.dialect == Dialect::MariaDb => format!("vector({dim})"),
            ColumnType::Vector(_) => return Err(DbError::new(ErrorKind::Unsupported)),
            ColumnType::Custom { .. } => unreachable!(),
        })
    }

    fn sqlite_column_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        Ok(match &col.kind {
            ColumnType::Char(_)
            | ColumnType::String(_)
            | ColumnType::Uuid
            | ColumnType::Ulid
            | ColumnType::IpAddress
            | ColumnType::MacAddress => "varchar".into(),
            ColumnType::Text(_) | ColumnType::Json | ColumnType::Jsonb => "text".into(),
            ColumnType::Integer { .. } | ColumnType::Year => "integer".into(),
            ColumnType::Float(_) => "float".into(),
            ColumnType::Double => "double".into(),
            ColumnType::Decimal { .. } => "numeric".into(),
            ColumnType::Boolean => "tinyint(1)".into(),
            ColumnType::Enum(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                format!(
                    "varchar check ({} in ({}))",
                    self.quote(&col.name),
                    self.quote_text_list(values)?
                )
            }
            ColumnType::Set(_) | ColumnType::Vector(_) => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            ColumnType::Date => "date".into(),
            ColumnType::DateTime { .. } | ColumnType::Timestamp { .. } => "datetime".into(),
            ColumnType::Time { .. } => "time".into(),
            ColumnType::Binary { .. } => "blob".into(),
            ColumnType::Geometry | ColumnType::Geography => "geometry".into(),
            ColumnType::Custom { .. } => unreachable!(),
        })
    }

    fn mssql_column_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        Ok(match &col.kind {
            ColumnType::Char(len) => format!("nchar({len})"),
            ColumnType::String(len) => format!(
                "nvarchar({})",
                if col.indexed_string {
                    (*len).min(450)
                } else {
                    *len
                }
            ),
            ColumnType::Text(_) | ColumnType::Json | ColumnType::Jsonb => "nvarchar(max)".into(),
            ColumnType::Integer { size, .. } => match size {
                IntegerSize::Tiny => "tinyint",
                IntegerSize::Small => "smallint",
                IntegerSize::Medium | IntegerSize::Integer => "int",
                IntegerSize::Big => "bigint",
            }
            .into(),
            ColumnType::Float(p) if *p <= 24 => "real".into(),
            ColumnType::Float(_) | ColumnType::Double => "float".into(),
            ColumnType::Decimal { total, places } => format!("decimal({total}, {places})"),
            ColumnType::Boolean => "bit".into(),
            ColumnType::Enum(values) => {
                if values.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                format!(
                    "nvarchar(255) check ({} in ({}))",
                    self.quote(&col.name),
                    self.quote_text_list(values)?
                )
            }
            ColumnType::Date => "date".into(),
            ColumnType::DateTime {
                precision,
                time_zone: true,
            }
            | ColumnType::Timestamp {
                precision,
                time_zone: true,
            } => format!("datetimeoffset({precision})"),
            ColumnType::DateTime { precision, .. } | ColumnType::Timestamp { precision, .. } => {
                format!("datetime2({precision})")
            }
            ColumnType::Time { precision, .. } => format!("time({precision})"),
            ColumnType::Year => "smallint".into(),
            ColumnType::Binary {
                length: None,
                fixed: true,
            } => return Err(DbError::new(ErrorKind::InvalidArgument)),
            ColumnType::Binary { length: None, .. } => "varbinary(max)".into(),
            ColumnType::Binary {
                length: Some(len),
                fixed,
            } => format!("{}binary({len})", if *fixed { "" } else { "var" }),
            ColumnType::Uuid => "uniqueidentifier".into(),
            ColumnType::Ulid => "varchar(26)".into(),
            ColumnType::IpAddress => "varchar(45)".into(),
            ColumnType::MacAddress => "varchar(17)".into(),
            ColumnType::Geometry => "geometry".into(),
            ColumnType::Geography => "geography".into(),
            ColumnType::Set(_) | ColumnType::Vector(_) => {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            ColumnType::Custom { .. } => unreachable!(),
        })
    }

    fn postgres_change_type(&self, col: &ColumnDefinition) -> Result<String, DbError> {
        match &col.kind {
            ColumnType::Integer { size, .. } => Ok(postgres_integer(*size).into()),
            ColumnType::Enum(_) => Ok("varchar(255)".into()),
            _ => self.column_type_sql(col),
        }
    }

    fn postgres_sequence(&self, table: &TableRef, column: &str) -> Result<String, DbError> {
        validate_name(column)?;
        self.index_in_schema(table, &format!("{}_{column}_seq", table.table))
    }

    fn push_mysql_algorithm(&self, sql: &mut String, instant: bool, lock: Option<Lock>) {
        if !self.is_mysql_family() {
            return;
        }
        if instant {
            sql.push_str(", algorithm=instant");
        }
        if let Some(lock) = lock {
            let _ = write!(sql, ", lock={}", lock.sql());
        }
    }

    fn format_index_columns(&self, columns: &[IndexColumn]) -> String {
        columns
            .iter()
            .map(|c| {
                let mut out = self.quote(&c.name);
                if let Some(length) = c.prefix_len {
                    let _ = write!(out, "({length})");
                }
                match c.direction {
                    Some(IndexDirection::Asc) => out.push_str(" asc"),
                    Some(IndexDirection::Desc) => out.push_str(" desc"),
                    None => {}
                }
                out
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn validate_blueprint(&self, bp: &Blueprint) -> Result<(), DbError> {
        let mut first_check = None;
        let mut checks = None;
        for cmd in &bp.commands {
            let (name, action) = match cmd {
                Command::Check { name, .. } => (name, 1),
                Command::DropCheck(name) => (name, 2),
                Command::ReplaceCheck { name, .. } => (name, 3),
                _ => continue,
            };
            validate_name(name)?;
            let Some((first_name, first_action)): Option<(&String, i32)> = first_check else {
                first_check = Some((name, action));
                continue;
            };
            let checks = checks.get_or_insert_with(|| {
                std::collections::BTreeMap::from([(first_name.to_ascii_lowercase(), first_action)])
            });
            let key = name.to_ascii_lowercase();
            // The only repeated target permitted is an explicit drop followed by add.
            if let Some(previous) = checks.insert(key, action)
                && !(previous == 2 && action == 1)
            {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
        for column in &bp.columns {
            validate_name(&column.name)?;
            if column.indexed_string && matches!(column.kind, ColumnType::String(0)) {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
        for cmd in &bp.commands {
            if let Command::Index(index) = cmd {
                self.validate_index(index)?;
            }
        }
        Ok(())
    }

    fn validate_index(&self, index: &IndexDefinition) -> Result<(), DbError> {
        if index.columns.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        if let Some(name) = &index.name {
            validate_name(name)?;
        }
        for name in &index.include {
            validate_name(name)?;
        }
        for col in &index.columns {
            validate_name(&col.name)?;
            if col.prefix_len == Some(0) {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
        for col in &index.columns {
            if col.prefix_len.is_some()
                && (!self.is_mysql_family()
                    || !matches!(index.kind, IndexKind::Index | IndexKind::Unique))
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
        }
        if index.kind == IndexKind::Primary && index.where_expr.is_some() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        Ok(())
    }

    fn join_quoted_columns(&self, columns: &[String]) -> String {
        columns
            .iter()
            .map(|c| self.quote(c))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn quote_text_list(&self, values: &[String]) -> Result<String, DbError> {
        values
            .iter()
            .map(|v| self.ddl_text(v))
            .collect::<Result<Vec<_>, _>>()
            .map(|list| list.join(", "))
    }

    fn expr_sql(&self, expr: &Expr) -> Result<String, DbError> {
        render_expr_literals(self.sql_dialect, expr)
    }
}

const fn postgres_integer(size: IntegerSize) -> &'static str {
    match size {
        IntegerSize::Tiny | IntegerSize::Small => "smallint",
        IntegerSize::Medium | IntegerSize::Integer => "integer",
        IntegerSize::Big => "bigint",
    }
}

fn with_precision(name: &str, precision: u8) -> String {
    if precision > 0 {
        format!("{name}({precision})")
    } else {
        name.into()
    }
}

const fn is_auto_increment(col: &ColumnDefinition) -> bool {
    matches!(
        col.kind,
        ColumnType::Integer {
            auto_increment: true,
            ..
        }
    )
}

fn collect_primary_columns(bp: &Blueprint) -> Vec<String> {
    bp.commands
        .iter()
        .flat_map(|cmd| match cmd {
            Command::Index(idx) if idx.kind == IndexKind::Primary => {
                idx.columns.iter().map(|c| c.name.clone()).collect()
            }
            _ => Vec::new(),
        })
        .collect()
}

const fn is_create_command(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Index(_) | Command::Foreign(_) | Command::Check { .. }
    )
}

fn sqlite_needs_rebuild(bp: &Blueprint) -> bool {
    bp.columns
        .iter()
        .any(|c| c.change || !sqlite_adds_in_place(c))
        || bp.commands.iter().any(sqlite_command_rebuilds)
}

fn sqlite_command_rebuilds(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Foreign(_)
            | Command::Check { .. }
            | Command::DropPrimary
            | Command::DropForeign(_)
            | Command::DropCheck(_)
            | Command::ReplaceCheck { .. }
            | Command::DropIndex {
                kind: IndexKind::Primary,
                ..
            }
    ) || matches!(cmd, Command::Index(idx) if idx.kind == IndexKind::Primary)
}

fn sqlite_adds_in_place(col: &ColumnDefinition) -> bool {
    match &col.value {
        Some(ColumnValue::Default(expr)) => matches!(expr, Expr::Param(_)),
        Some(ColumnValue::CurrentTimestamp | ColumnValue::CurrentUuid | ColumnValue::Stored(_)) => {
            false
        }
        Some(ColumnValue::Virtual(_)) | None => true,
    }
}

/// Returns whether a plan contains any PostgreSQL `CREATE INDEX CONCURRENTLY` or `DROP INDEX CONCURRENTLY`,
/// which PostgreSQL forbids inside a transaction block.
pub(crate) fn requires_non_transactional_postgres(op: &SchemaOp) -> bool {
    match op {
        SchemaOp::CreateIndex(create) => create.index.online,
        SchemaOp::DropIndex(drop) => drop.concurrently,
        SchemaOp::CreateTable(create) => create
            .blueprint
            .commands
            .iter()
            .any(|c| matches!(c, Command::Index(idx) if idx.online)),
        SchemaOp::AlterTable(alter) => alter
            .blueprint
            .commands
            .iter()
            .any(|c| matches!(c, Command::Index(idx) if idx.online)),
        _ => false,
    }
}

// An alter blueprint can contain online indexes and ordinary DDL in one op.
// Classify its typed commands rather than inspecting rendered SQL.
pub(crate) fn postgres_online_only(op: &SchemaOp) -> bool {
    match op {
        SchemaOp::CreateIndex(create) => create.index.online,
        SchemaOp::DropIndex(drop) => drop.concurrently,
        SchemaOp::AlterTable(alter) => {
            alter.blueprint.columns.is_empty()
                && !alter.blueprint.commands.is_empty()
                && alter
                    .blueprint
                    .commands
                    .iter()
                    .all(|cmd| matches!(cmd, Command::Index(index) if index.online))
        }
        _ => false,
    }
}

// Mirrors the typed origins of MSSQL batch-only steps without compiling the
// common ordinary plan twice. If the compiler gains a batch origin, add it here.
pub(crate) fn may_emit_mssql_batch(op: &SchemaOp) -> bool {
    let batch_command = |cmd: &Command| match cmd {
        Command::DropColumns(_) => true,
        Command::Index(index) => index.if_not_exists,
        _ => false,
    };
    match op {
        SchemaOp::CreateView(_) | SchemaOp::CreateSchema(_) => true,
        SchemaOp::CreateIndex(index) => index.index.if_not_exists,
        SchemaOp::CreateTable(create) => {
            create.blueprint.options.if_not_exists
                || create.blueprint.commands.iter().any(batch_command)
        }
        SchemaOp::AlterTable(alter) => alter.blueprint.commands.iter().any(batch_command),
        _ => false,
    }
}

#[cfg(test)]
mod audit_layout_tests {
    #[test]
    fn trusted_payload_does_not_enlarge_step() {
        assert_eq!(
            std::mem::size_of::<super::Step>(),
            std::mem::size_of::<String>()
        );
    }
}
