//! Deterministic SQL + parameter renderer for [`Select`], [`Insert`], [`Update`], and [`Delete`].

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Write as _;

use crate::{
    DbError, DbFuture, DbType, Dialect, ErrorKind, InvalidArgumentReason, Parameter, QueryOptions,
    Row, RowLimit, Session, Value,
};

use super::{
    ast::{
        BinOp, CastType, ConflictAction, Delete, Expr, FunctionName, Ident, Insert, JoinKind,
        OnConflict, Select, SelectItem, SetOp, TableRef, UnaryOp, Update,
    },
    dialect::{SqlDialect, dialect_for},
};

const MAX_RENDER_DEPTH: usize = 128;
// Inclusive bound shared with dbapi-mssql's restricted predicate parser.
const MAX_MERGE_PREDICATE_DEPTH: usize = 16;

// Count emitted scalar/predicate parentheses and NOT keywords, not AST nodes. Comparisons,
// additive arithmetic and IS NULL each emit one group; NOT emits a group plus a keyword.
// Singleton n-ary expressions emit no group. IN/BETWEEN/LIKE and all other variants remain
// outside the provider's restricted MERGE grammar even when their depth would fit.
fn validate_merge_expression(expr: &Expr, predicate: bool) -> Result<(), DbError> {
    let mut stack = vec![(expr, predicate, 0usize)];
    while let Some((expr, predicate, depth)) = stack.pop() {
        if depth > MAX_MERGE_PREDICATE_DEPTH {
            return Err(DbError::invalid(InvalidArgumentReason::ExpressionTooDeep));
        }
        match (predicate, expr) {
            (_, Expr::Invalid(error)) => return Err(*error),
            (false, Expr::Column(_) | Expr::Excluded(_) | Expr::Param(_) | Expr::Null) => {}
            (
                false,
                Expr::Binary {
                    left,
                    op: BinOp::Add | BinOp::Sub,
                    right,
                },
            )
            | (
                true,
                Expr::Binary {
                    left,
                    op:
                        BinOp::Eq
                        | BinOp::Ne
                        | BinOp::Lt
                        | BinOp::Le
                        | BinOp::Gt
                        | BinOp::Ge
                        | BinOp::IsDistinctFrom
                        | BinOp::IsNotDistinctFrom,
                    right,
                },
            ) => {
                stack.push((left, false, depth + 1));
                stack.push((right, false, depth + 1));
            }
            (
                true,
                Expr::Binary {
                    left,
                    op: BinOp::And | BinOp::Or,
                    right,
                },
            ) => {
                stack.push((left, true, depth + 1));
                stack.push((right, true, depth + 1));
            }
            (true, Expr::And(items) | Expr::Or(items)) if !items.is_empty() => {
                let group = usize::from(items.len() > 1);
                stack.extend(items.iter().map(|expr| (expr, true, depth + group)));
            }
            (
                true,
                Expr::Unary {
                    op: UnaryOp::IsNull | UnaryOp::IsNotNull,
                    expr,
                },
            ) => stack.push((expr, false, depth + 1)),
            // The restricted provider counts both the wrapping group and NOT.
            (
                true,
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr,
                },
            ) => stack.push((expr, true, depth + 2)),
            _ => return Err(DbError::new(ErrorKind::Unsupported)),
        }
    }
    Ok(())
}

/// Rendered dialect-specific SQL text paired with detached ordered [`Parameter`] values.
#[derive(Clone, PartialEq)]
pub struct BuiltQuery {
    dialect: Dialect,
    sql: String,
    parameters: Vec<Parameter>,
}

impl fmt::Debug for BuiltQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuiltQuery")
            .field("dialect", &self.dialect)
            .field("sql_len", &self.sql.len())
            .field("parameter_count", &self.parameters.len())
            .finish_non_exhaustive()
    }
}

impl BuiltQuery {
    /// Wraps an already rendered dialect SQL string and its positional parameter list.
    #[must_use]
    pub const fn new(dialect: Dialect, sql: String, parameters: Vec<Parameter>) -> Self {
        Self {
            dialect,
            sql,
            parameters,
        }
    }

    /// Returns the target [`Dialect`].
    #[must_use]
    pub const fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// Returns the rendered SQL text.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Returns the ordered bound parameters matching the placeholders in [`Self::sql`].
    #[must_use]
    pub fn parameters(&self) -> &[Parameter] {
        &self.parameters
    }

    /// Consumes `self` into `(sql, parameters)`.
    #[must_use]
    pub fn into_parts(self) -> (String, Vec<Parameter>) {
        (self.sql, self.parameters)
    }

    /// Consumes `self` into `(sql, options)` without cloning parameters.
    #[must_use]
    pub fn into_sql_and_options(self) -> (String, QueryOptions) {
        let options = QueryOptions::new().bind_vec(self.parameters);
        (self.sql, options)
    }

    /// Converts this rendered query into [`QueryOptions`] configured for [`Self::dialect`]'s native placeholders without cloning parameters.
    #[must_use]
    pub fn into_query_options(self) -> QueryOptions {
        QueryOptions::new().bind_vec(self.parameters)
    }

    /// Clones parameters into [`QueryOptions`] configured for [`Self::dialect`]'s native placeholders.
    #[must_use]
    pub fn to_query_options(&self) -> QueryOptions {
        QueryOptions::new().bind_all(&self.parameters)
    }

    /// Executes this query through `session`.
    pub fn execute_async<'a>(&'a self, session: &'a mut dyn Session) -> DbFuture<'a, u64> {
        if session.dialect() != Some(self.dialect) {
            return Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) });
        }
        session.execute_async(&self.sql, self.to_query_options())
    }

    /// Fetches all rows of this query through `session` bounded by `limit`.
    pub fn fetch_all_async<'a>(
        &'a self,
        session: &'a mut dyn Session,
        limit: RowLimit,
    ) -> DbFuture<'a, Vec<Row>> {
        if session.dialect() != Some(self.dialect) {
            return Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) });
        }
        session.fetch_all_async(&self.sql, self.to_query_options().row_limit(limit))
    }

    /// Fetches the single expected row of this query through `session` bounded by `limit`.
    pub fn fetch_one_async<'a>(
        &'a self,
        session: &'a mut dyn Session,
        limit: RowLimit,
    ) -> DbFuture<'a, Row> {
        if session.dialect() != Some(self.dialect) {
            return Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) });
        }
        session.fetch_one_async(&self.sql, self.to_query_options().row_limit(limit))
    }

    /// Fetches at most the first row of this query through `session` bounded by `limit`.
    pub fn fetch_first_async<'a>(
        &'a self,
        session: &'a mut dyn Session,
        limit: RowLimit,
    ) -> DbFuture<'a, Option<Row>> {
        if session.dialect() != Some(self.dialect) {
            return Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) });
        }
        session.fetch_first_async(&self.sql, self.to_query_options().row_limit(limit))
    }
}

/// Abstract query trait implemented by [`Select`], [`Insert`], [`Update`], and [`Delete`].
pub trait Query: Send + Sync {
    /// Renders this query for `dialect`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid builder state or [`ErrorKind::Unsupported`]
    /// if the dialect cannot represent an un-overridden clause.
    fn render(&self, dialect: Dialect) -> Result<BuiltQuery, DbError> {
        self.render_with(dialect_for(dialect))
    }

    /// Renders this query using a custom [`SqlDialect`] renderer.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] or [`ErrorKind::Unsupported`] on validation or
    /// capability failure.
    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError>;

    /// Renders a first-row read. Only simple SELECTs clamp SQL LIMIT; other shapes drain unchanged.
    ///
    /// # Errors
    /// Returns validation or unsupported-clause errors without dispatching.
    fn render_first_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        self.render_with(dialect)
    }

    /// Renders an existence probe for this query (defaulting to [`Self::render_with`]).
    ///
    /// [`Select`] clamps `LIMIT 1` (preserving explicit `LIMIT 0` and compound/ordering semantics)
    /// and replaces simple projections with `1`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] or [`ErrorKind::Unsupported`] on validation or
    /// capability failure.
    fn render_exists_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        self.render_with(dialect)
    }
}

// Pass already validated SQL through custom Executor query overrides without
// rendering its AST again. Never reinterpret it under another dialect.
impl Query for BuiltQuery {
    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if dialect.dialect() != self.dialect {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        Ok(self.clone())
    }
}

fn is_simple_projection_item(expr: &Expr) -> bool {
    let mut stack = vec![expr];
    let mut steps = 0usize;
    while let Some(node) = stack.pop() {
        steps += 1;
        if steps > 64 {
            return false;
        }
        match node {
            Expr::Column(_) | Expr::Wildcard | Expr::Param(_) | Expr::Null | Expr::Excluded(_) => {}
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::And(items) | Expr::Or(items) => stack.extend(items),
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Case {
                when_then,
                else_expr,
            } => {
                for (w, t) in when_then {
                    stack.push(w);
                    stack.push(t);
                }
                if let Some(e) = else_expr {
                    stack.push(e);
                }
            }
            Expr::Func { .. }
            | Expr::Subquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery { .. }
            | Expr::Raw { .. }
            | Expr::ByDialect { .. }
            | Expr::Invalid(_) => return false,
        }
    }
    true
}

impl Query for Select {
    fn render_first_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if !self.overrides.is_empty() || self.lock.is_some() || !self.set_ops.is_empty() {
            return self.render_with(dialect);
        }
        if let Some(error) = self.error {
            return Err(error);
        }
        // Keep projections, predicates and ordering intact so their validation is not skipped.
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_select_with_options(
            self,
            false,
            false,
            Some(self.limit.map_or(1, |n| n.min(1))),
        )?;
        Ok(ctx.finish())
    }

    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if let Some((_, built)) = self.overrides.iter().find(|(d, _)| *d == dialect.dialect()) {
            return Ok(built.clone());
        }
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_select(self, false)?;
        Ok(ctx.finish())
    }

    fn render_exists_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if !self.overrides.is_empty() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let can_replace_projection = !self.distinct
            && self.group_by.is_empty()
            && self.having.is_none()
            && self.set_ops.is_empty()
            && self.items.iter().all(|item| match item {
                super::ast::SelectItem::Star | super::ast::SelectItem::TableStar(_) => true,
                super::ast::SelectItem::Expr { expr, alias } => {
                    is_simple_projection_item(expr) && (self.order_by.is_empty() || alias.is_none())
                }
                super::ast::SelectItem::Invalid(_) => false,
            });
        if can_replace_projection && !self.items.is_empty() {
            let mut probe = RenderCtx::new(dialect);
            probe.render_select_items(&self.items)?;
        }
        let mssql_compound_unordered = !self.set_ops.is_empty()
            && dialect.uses_select_top()
            && self.order_by.is_empty()
            && self.offset.is_none();
        let effective_limit = if mssql_compound_unordered {
            self.limit
        } else {
            Some(self.limit.map_or(1, |n| n.min(1)))
        };
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_select_with_options(self, false, can_replace_projection, effective_limit)?;
        Ok(ctx.finish())
    }
}

impl Query for Insert {
    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if let Some((_, built)) = self.overrides.iter().find(|(d, _)| *d == dialect.dialect()) {
            return Ok(built.clone());
        }
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_insert(self)?;
        Ok(ctx.finish())
    }
}

impl Query for Update {
    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if let Some((_, built)) = self.overrides.iter().find(|(d, _)| *d == dialect.dialect()) {
            return Ok(built.clone());
        }
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_update(self)?;
        Ok(ctx.finish())
    }
}

impl Query for Delete {
    fn render_with(&self, dialect: &dyn SqlDialect) -> Result<BuiltQuery, DbError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if let Some((_, built)) = self.overrides.iter().find(|(d, _)| *d == dialect.dialect()) {
            return Ok(built.clone());
        }
        let mut ctx = RenderCtx::new(dialect);
        ctx.render_delete(self)?;
        Ok(ctx.finish())
    }
}

pub(crate) fn write_ddl_string_literal(
    out: &mut String,
    dialect: Dialect,
    text: &str,
) -> Result<(), DbError> {
    if text.contains('\0') {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    if matches!(dialect, Dialect::MySql | Dialect::MariaDb) && text.contains('\\') {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    if dialect == Dialect::Mssql && !text.is_ascii() {
        out.push('N');
    }
    out.push('\'');
    for ch in text.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    Ok(())
}

pub(crate) fn write_sql_literal(
    out: &mut String,
    dialect: Dialect,
    value: &Value,
) -> Result<(), DbError> {
    value.validate()?;
    match value {
        Value::Null(_) => out.push_str("NULL"),
        Value::Bool(b) => {
            let token = match dialect {
                Dialect::Postgres | Dialect::MySql | Dialect::MariaDb | Dialect::ClickHouse => {
                    if *b { "TRUE" } else { "FALSE" }
                }
                Dialect::Sqlite | Dialect::LibSql | Dialect::D1 | Dialect::Mssql => {
                    if *b {
                        "1"
                    } else {
                        "0"
                    }
                }
            };
            out.push_str(token);
        }
        Value::I64(n) => {
            let _ = write!(out, "{n}");
        }
        Value::F64(f) => {
            let s = f.to_string();
            out.push_str(&s);
        }
        Value::Text(s) | Value::Json(s) => write_ddl_string_literal(out, dialect, s)?,
        Value::Bytes(bytes) => match dialect {
            Dialect::Postgres => {
                out.push_str("'\\x");
                for b in bytes {
                    let _ = write!(out, "{b:02x}");
                }
                out.push_str("'::bytea");
            }
            Dialect::Mssql => {
                out.push_str("0x");
                if bytes.is_empty() {
                    out.push('0');
                } else {
                    for b in bytes {
                        let _ = write!(out, "{b:02X}");
                    }
                }
            }
            Dialect::ClickHouse => {
                out.push_str("unhex('");
                for b in bytes {
                    let _ = write!(out, "{b:02x}");
                }
                out.push_str("')");
            }
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 | Dialect::MySql | Dialect::MariaDb => {
                out.push_str("X'");
                for b in bytes {
                    let _ = write!(out, "{b:02x}");
                }
                out.push('\'');
            }
        },
        Value::Uuid(u) => {
            let formatted = crate::wire::format_uuid_bytes(u);
            write_ddl_string_literal(out, dialect, &formatted)?;
        }
        Value::Date(days) => {
            let formatted = crate::wire::format_unix_date(*days)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            write_ddl_string_literal(out, dialect, &formatted)?;
        }
        Value::Timestamp(micros) => {
            let formatted = crate::wire::format_unix_timestamp(*micros)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            write_ddl_string_literal(out, dialect, &formatted)?;
        }
        Value::TimestampTz(micros) => {
            let formatted = crate::wire::format_unix_timestamptz(*micros)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            write_ddl_string_literal(out, dialect, &formatted)?;
        }
        Value::Decimal(s) => {
            out.push_str(s);
        }
    }
    Ok(())
}

pub(crate) fn render_expr_literals(
    dialect: &dyn SqlDialect,
    expr: &Expr,
) -> Result<String, DbError> {
    let mut ctx = RenderCtx::new_literal(dialect, false);
    ctx.render_expr(expr)?;
    Ok(ctx.sql)
}

pub(crate) fn render_select_literals(
    dialect: &dyn SqlDialect,
    select: &Select,
) -> Result<String, DbError> {
    let mut ctx = RenderCtx::new_literal(dialect, true);
    ctx.render_select(select, false)?;
    Ok(ctx.sql)
}

struct RenderCtx<'d> {
    dialect: &'d dyn SqlDialect,
    sql: String,
    params: Vec<Parameter>,
    depth: usize,
    literal_mode: bool,
    allow_subquery: bool,
    merge_table: Option<(TableRef, HashMap<Ident, usize>)>,
}

impl<'d> RenderCtx<'d> {
    fn new(dialect: &'d dyn SqlDialect) -> Self {
        Self {
            dialect,
            sql: String::with_capacity(128),
            params: Vec::new(),
            depth: 0,
            literal_mode: false,
            allow_subquery: true,
            merge_table: None,
        }
    }

    fn new_literal(dialect: &'d dyn SqlDialect, allow_subquery: bool) -> Self {
        Self {
            dialect,
            sql: String::with_capacity(128),
            params: Vec::new(),
            depth: 0,
            literal_mode: true,
            allow_subquery,
            merge_table: None,
        }
    }

    fn finish(self) -> BuiltQuery {
        BuiltQuery::new(self.dialect.dialect(), self.sql, self.params)
    }

    fn enter_depth(&mut self) -> Result<(), DbError> {
        if self.depth >= MAX_RENDER_DEPTH {
            return Err(DbError::invalid(InvalidArgumentReason::ExpressionTooDeep));
        }
        self.depth += 1;
        Ok(())
    }

    fn exit_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn push_param(&mut self, value: &Value) -> Result<(), DbError> {
        if let Some(max) = self.dialect.dialect().max_parameters()
            && self.params.len() >= usize::try_from(max).unwrap_or(usize::MAX)
        {
            return Err(DbError::invalid(InvalidArgumentReason::TooManyParameters));
        }
        let idx = self.params.len() + 1;
        let param = match value {
            Value::Null(DbType::Untyped) => Parameter::null_untyped(),
            other => Parameter::new(other.db_type(), other.clone())?,
        };
        self.dialect.write_placeholder(&mut self.sql, idx, value)?;
        self.params.push(param);
        Ok(())
    }

    fn write_ident(&mut self, ident: &Ident) -> Result<(), DbError> {
        if !Ident::is_valid_name(ident.as_str()) {
            return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
        }
        self.dialect
            .write_quoted_ident(&mut self.sql, ident.as_str());
        Ok(())
    }

    fn write_table_ref(&mut self, table: &TableRef) -> Result<(), DbError> {
        if table.indexed_by.is_some() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        self.write_select_table(table)
    }

    fn write_select_table(&mut self, table: &TableRef) -> Result<(), DbError> {
        if let Some(err) = table.select_error() {
            return Err(err);
        }
        if let Some(schema) = &table.schema {
            self.write_ident(schema)?;
            self.sql.push('.');
        }
        self.write_ident(&table.table)?;
        if let Some(alias) = &table.alias {
            self.sql.push_str(" AS ");
            self.write_ident(alias)?;
        }
        if let Some(index) = &table.indexed_by {
            if self.literal_mode
                || !matches!(
                    self.dialect.dialect(),
                    Dialect::Sqlite | Dialect::LibSql | Dialect::D1
                )
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            self.sql.push_str(" INDEXED BY ");
            self.write_ident(index)?;
        }
        Ok(())
    }

    fn write_table_target(&mut self, table: &TableRef) -> Result<(), DbError> {
        if table.indexed_by.is_some() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if let Some(err) = table.error {
            return Err(err);
        }
        if let Some(schema) = &table.schema {
            self.write_ident(schema)?;
            self.sql.push('.');
        }
        self.write_ident(&table.table)
    }

    fn render_select_items(&mut self, items: &[SelectItem]) -> Result<(), DbError> {
        if items.is_empty() {
            return Err(DbError::invalid(InvalidArgumentReason::EmptyProjection));
        }
        for (idx, item) in items.iter().enumerate() {
            if idx > 0 {
                self.sql.push_str(", ");
            }
            match item {
                SelectItem::Star => self.sql.push('*'),
                SelectItem::TableStar(tbl) => {
                    self.write_ident(tbl)?;
                    self.sql.push_str(".*");
                }
                SelectItem::Expr { expr, alias } => {
                    self.render_expr(expr)?;
                    if let Some(alias) = alias {
                        self.sql.push_str(" AS ");
                        self.write_ident(alias)?;
                    }
                }
                SelectItem::Invalid(err) => return Err(*err),
            }
        }
        Ok(())
    }

    fn render_select(&mut self, select: &Select, is_subquery: bool) -> Result<(), DbError> {
        self.render_select_with_options(select, is_subquery, false, select.limit)
    }

    fn render_select_with_options(
        &mut self,
        select: &Select,
        is_subquery: bool,
        project_one: bool,
        effective_limit: Option<u64>,
    ) -> Result<(), DbError> {
        self.enter_depth()?;
        let result = self.render_select_inner(select, is_subquery, project_one, effective_limit);
        self.exit_depth();
        result
    }

    #[allow(clippy::too_many_lines)]
    fn render_select_inner(
        &mut self,
        select: &Select,
        is_subquery: bool,
        project_one: bool,
        effective_limit: Option<u64>,
    ) -> Result<(), DbError> {
        if let Some(err) = select.error {
            return Err(err);
        }
        if is_subquery && !select.overrides.is_empty() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if !select.ctes.is_empty() {
            let any_recursive = select.ctes.iter().any(|c| c.recursive);
            if any_recursive && !self.dialect.supports_with_recursive() {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            self.sql.push_str(if any_recursive {
                "WITH RECURSIVE "
            } else {
                "WITH "
            });
            for (idx, cte) in select.ctes.iter().enumerate() {
                if idx > 0 {
                    self.sql.push_str(", ");
                }
                self.write_ident(&cte.name)?;
                self.sql.push_str(" AS (");
                self.render_select(&cte.query, true)?;
                self.sql.push(')');
            }
            self.sql.push(' ');
        }

        let has_set_ops = !select.set_ops.is_empty();
        let wrap_compound = has_set_ops && self.dialect.supports_compound_parens();
        if wrap_compound {
            self.sql.push('(');
        }

        self.sql.push_str("SELECT ");
        if select.distinct {
            self.sql.push_str("DISTINCT ");
        }
        if !has_set_ops
            && self.dialect.uses_select_top()
            && select.offset.is_none()
            && let Some(limit) = effective_limit
        {
            let _ = write!(self.sql, "TOP ({limit}) ");
        }
        if project_one {
            self.sql.push('1');
        } else {
            self.render_select_items(&select.items)?;
        }

        if let Some(from) = &select.from {
            self.sql.push_str(" FROM ");
            self.write_select_table(from)?;
        } else if !select.joins.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }

        for join in &select.joins {
            if join.kind == JoinKind::Full && !self.dialect.supports_full_join() {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let kw = match join.kind {
                JoinKind::Inner => " INNER JOIN ",
                JoinKind::Left => " LEFT JOIN ",
                JoinKind::Right => " RIGHT JOIN ",
                JoinKind::Full => " FULL OUTER JOIN ",
                JoinKind::Cross => " CROSS JOIN ",
            };
            self.sql.push_str(kw);
            self.write_select_table(&join.table)?;
            match (join.kind, &join.on) {
                (JoinKind::Cross, Some(_)) => {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                (JoinKind::Cross, None) => {}
                (_, Some(on)) => {
                    self.sql.push_str(" ON ");
                    self.render_expr(on)?;
                }
                (_, None) => return Err(DbError::new(ErrorKind::InvalidArgument)),
            }
        }

        if let Some(where_expr) = &select.where_expr {
            self.sql.push_str(" WHERE ");
            self.render_expr(where_expr)?;
        }

        if !select.group_by.is_empty() {
            self.sql.push_str(" GROUP BY ");
            for (idx, expr) in select.group_by.iter().enumerate() {
                if idx > 0 {
                    self.sql.push_str(", ");
                }
                self.render_expr(expr)?;
            }
        }

        if let Some(having) = &select.having {
            self.sql.push_str(" HAVING ");
            self.render_expr(having)?;
        }

        if wrap_compound {
            self.sql.push(')');
        }
        for (op, rhs) in &select.set_ops {
            if !rhs.ctes.is_empty()
                || (!self.dialect.supports_compound_parens()
                    && (!rhs.order_by.is_empty()
                        || rhs.limit.is_some()
                        || rhs.offset.is_some()
                        || !rhs.set_ops.is_empty()))
            {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let op_str = match op {
                SetOp::Union => " UNION ",
                SetOp::UnionAll => " UNION ALL ",
                SetOp::Intersect => " INTERSECT ",
                SetOp::Except => " EXCEPT ",
            };
            self.sql.push_str(op_str);
            if wrap_compound {
                self.sql.push('(');
            }
            self.render_select(rhs, true)?;
            if wrap_compound {
                self.sql.push(')');
            }
        }

        if !select.order_by.is_empty() {
            self.sql.push_str(" ORDER BY ");
            for (idx, item) in select.order_by.iter().enumerate() {
                if idx > 0 {
                    self.sql.push_str(", ");
                }
                self.render_expr(&item.expr)?;
                self.sql.push_str(match item.dir {
                    super::ast::OrderDir::Asc => " ASC",
                    super::ast::OrderDir::Desc => " DESC",
                });
                if let Some(nulls) = item.nulls {
                    if !self.dialect.supports_nulls_order() {
                        return Err(DbError::new(ErrorKind::Unsupported));
                    }
                    self.sql.push_str(match nulls {
                        super::ast::NullsOrder::First => " NULLS FIRST",
                        super::ast::NullsOrder::Last => " NULLS LAST",
                    });
                }
            }
        }

        let trailing_offset = if has_set_ops
            && self.dialect.uses_select_top()
            && select.offset.is_none()
            && effective_limit.is_some()
        {
            Some(0)
        } else {
            select.offset
        };
        self.dialect.write_limit_offset(
            &mut self.sql,
            effective_limit,
            trailing_offset,
            !select.order_by.is_empty(),
        )?;

        if let Some(lock) = select.lock {
            if is_subquery {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            self.dialect.write_lock(&mut self.sql, lock)?;
        }

        Ok(())
    }

    fn render_insert(&mut self, insert: &Insert) -> Result<(), DbError> {
        if let Some(err) = insert.error {
            return Err(err);
        }
        if let Some(err) = insert.table.error {
            return Err(err);
        }
        if insert.rows.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let defaults =
            insert.columns.is_empty() && insert.rows.len() == 1 && insert.rows[0].is_empty();
        if defaults
            && (self.dialect.dialect() == Dialect::ClickHouse || insert.on_conflict.is_some())
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if !insert.columns.is_empty() {
            let expected = insert.columns.len();
            if insert.rows.iter().any(|row| row.len() != expected) {
                return Err(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
            }
        } else if let Some(first) = insert.rows.first()
            && !defaults
            && (first.is_empty() || insert.rows.iter().any(|row| row.len() != first.len()))
        {
            return Err(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
        }
        if self.dialect.dialect() == Dialect::Mssql
            && let Some(conflict) = &insert.on_conflict
        {
            return self.render_mssql_merge(insert, conflict);
        }
        let is_mssql_output = !insert.returning.is_empty()
            && self.dialect.dialect() == Dialect::Mssql
            && insert.on_conflict.is_none();
        if !insert.returning.is_empty() && !self.dialect.supports_returning() && !is_mssql_output {
            return Err(DbError::new(ErrorKind::Unsupported));
        }

        let insert_ignore = if let Some(conflict) = &insert.on_conflict {
            if conflict.mysql_untargeted && !self.dialect.supports_mysql_upsert() {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            if !conflict.mysql_untargeted && !self.dialect.supports_on_conflict() {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            conflict.mysql_untargeted && matches!(conflict.action, ConflictAction::DoNothing)
        } else {
            false
        };

        self.sql.push_str(if insert_ignore {
            "INSERT IGNORE INTO "
        } else {
            "INSERT INTO "
        });
        self.write_table_target(&insert.table)?;

        if !insert.columns.is_empty() {
            self.sql.push_str(" (");
            for (idx, col) in insert.columns.iter().enumerate() {
                if idx > 0 {
                    self.sql.push_str(", ");
                }
                self.write_ident(col)?;
            }
            self.sql.push(')');
        }

        if is_mssql_output {
            self.sql.push_str(" OUTPUT ");
            self.render_mssql_output_inserted(&insert.returning)?;
        }

        if defaults {
            self.sql.push_str(match self.dialect.dialect() {
                Dialect::MySql | Dialect::MariaDb => " () VALUES ()",
                _ => " DEFAULT VALUES",
            });
        } else {
            self.sql.push_str(" VALUES ");
            for (row_idx, row) in insert.rows.iter().enumerate() {
                if row_idx > 0 {
                    self.sql.push_str(", ");
                }
                self.sql.push('(');
                for (col_idx, expr) in row.iter().enumerate() {
                    if col_idx > 0 {
                        self.sql.push_str(", ");
                    }
                    self.render_expr(expr)?;
                }
                self.sql.push(')');
            }
        }

        if let Some(conflict) = &insert.on_conflict {
            self.render_insert_conflict(conflict)?;
        }

        if !insert.returning.is_empty() && !is_mssql_output {
            self.sql.push_str(" RETURNING ");
            self.render_select_items(&insert.returning)?;
        }
        Ok(())
    }

    fn render_mssql_output_inserted(&mut self, items: &[SelectItem]) -> Result<(), DbError> {
        for (idx, item) in items.iter().enumerate() {
            if idx > 0 {
                self.sql.push_str(", ");
            }
            match item {
                SelectItem::Star => self.sql.push_str("INSERTED.*"),
                SelectItem::Expr {
                    expr: Expr::Column(col_ref),
                    alias,
                } if col_ref.table.is_none() => {
                    self.sql.push_str("INSERTED.");
                    self.write_ident(&col_ref.column)?;
                    if let Some(alias) = alias {
                        self.sql.push_str(" AS ");
                        self.write_ident(alias)?;
                    }
                }
                SelectItem::Invalid(err) => return Err(*err),
                _ => return Err(DbError::new(ErrorKind::Unsupported)),
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    fn render_mssql_merge(
        &mut self,
        insert: &Insert,
        conflict: &OnConflict,
    ) -> Result<(), DbError> {
        if conflict.mysql_untargeted
            || conflict.target.is_empty()
            || insert.rows.len() != 1
            || insert.table.alias.is_some()
            || insert.rows[0]
                .iter()
                .any(|expr| !matches!(expr, Expr::Param(_) | Expr::Null))
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if insert.columns.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let mut columns = HashMap::with_capacity(insert.columns.len());
        for (index, column) in insert.columns.iter().enumerate() {
            if columns.insert(column.clone(), index).is_some() {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
        let mut targets = HashSet::with_capacity(conflict.target.len());
        for column in &conflict.target {
            let Some(&position) = columns.get(column) else {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            };
            if !targets.insert(column)
                || matches!(
                    insert.rows[0][position],
                    Expr::Null | Expr::Param(Value::Null(_))
                )
            {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
        }
        if insert.rows[0]
            .iter()
            .any(|expr| !matches!(expr, Expr::Param(_)))
        {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if let ConflictAction::DoUpdate {
            assignments,
            predicate,
        } = &conflict.action
        {
            if assignments.is_empty() {
                return Err(DbError::new(ErrorKind::InvalidArgument));
            }
            let mut assigned = HashSet::with_capacity(assignments.len());
            for (column, expr) in assignments {
                if !assigned.insert(column) {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                validate_merge_expression(expr, false)?;
            }
            if let Some(predicate) = predicate {
                validate_merge_expression(predicate, true)?;
            }
        }
        self.sql.push_str("MERGE INTO ");
        self.write_table_target(&insert.table)?;
        self.sql.push_str(" WITH (HOLDLOCK) AS [t] USING (VALUES (");
        for (index, expr) in insert.rows[0].iter().enumerate() {
            if index > 0 {
                self.sql.push_str(", ");
            }
            self.render_expr(expr)?;
        }
        self.sql.push_str(")) AS [s] (");
        self.render_ident_list(&insert.columns)?;
        self.sql.push_str(") ON ");
        for (index, column) in conflict.target.iter().enumerate() {
            if index > 0 {
                self.sql.push_str(" AND ");
            }
            self.sql.push_str("[t].");
            self.write_ident(column)?;
            self.sql.push_str(" = [s].");
            self.write_ident(column)?;
        }
        self.merge_table = Some((insert.table.clone(), columns));
        if let ConflictAction::DoUpdate {
            assignments,
            predicate,
        } = &conflict.action
        {
            self.sql.push_str(" WHEN MATCHED");
            if let Some(predicate) = predicate {
                self.sql.push_str(" AND ");
                self.render_expr(predicate)?;
            }
            self.sql.push_str(" THEN UPDATE SET ");
            self.render_assignments(assignments)?;
        }
        self.merge_table = None;
        self.sql
            .push_str(" WHEN NOT MATCHED BY TARGET THEN INSERT (");
        self.render_ident_list(&insert.columns)?;
        self.sql.push_str(") VALUES (");
        for (index, column) in insert.columns.iter().enumerate() {
            if index > 0 {
                self.sql.push_str(", ");
            }
            self.sql.push_str("[s].");
            self.write_ident(column)?;
        }
        self.sql.push(')');
        if !insert.returning.is_empty() {
            self.sql.push_str(" OUTPUT ");
            self.render_mssql_output_inserted(&insert.returning)?;
        }
        self.sql.push(';');
        Ok(())
    }

    fn render_ident_list(&mut self, columns: &[Ident]) -> Result<(), DbError> {
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                self.sql.push_str(", ");
            }
            self.write_ident(column)?;
        }
        Ok(())
    }

    fn render_insert_conflict(&mut self, conflict: &OnConflict) -> Result<(), DbError> {
        if conflict.mysql_untargeted {
            match &conflict.action {
                ConflictAction::DoNothing => Ok(()),
                ConflictAction::DoUpdate {
                    assignments,
                    predicate,
                } => {
                    if predicate.is_some() {
                        return Err(DbError::new(ErrorKind::Unsupported));
                    }
                    if assignments.is_empty() {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    self.sql.push_str(" ON DUPLICATE KEY UPDATE ");
                    self.render_assignments(assignments)
                }
            }
        } else {
            self.sql.push_str(" ON CONFLICT");
            if !conflict.target.is_empty() {
                self.sql.push_str(" (");
                for (idx, col) in conflict.target.iter().enumerate() {
                    if idx > 0 {
                        self.sql.push_str(", ");
                    }
                    self.write_ident(col)?;
                }
                self.sql.push(')');
            }
            match &conflict.action {
                ConflictAction::DoNothing => {
                    self.sql.push_str(" DO NOTHING");
                    Ok(())
                }
                ConflictAction::DoUpdate {
                    assignments,
                    predicate,
                } => {
                    if conflict.target.is_empty() || assignments.is_empty() {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    self.sql.push_str(" DO UPDATE SET ");
                    self.render_assignments(assignments)?;
                    if let Some(predicate) = predicate {
                        self.sql.push_str(" WHERE ");
                        self.render_expr(predicate)?;
                    }
                    Ok(())
                }
            }
        }
    }

    fn render_update(&mut self, update: &Update) -> Result<(), DbError> {
        if let Some(err) = update.error {
            return Err(err);
        }
        if let Some(err) = update.table.error {
            return Err(err);
        }
        if !self.dialect.supports_update_delete() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if update.table.alias.is_some() && !self.dialect.supports_update_delete_alias() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if update.assignments.is_empty() {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let missing_or_tautology = update
            .where_expr
            .as_ref()
            .is_none_or(is_trivially_true_where);
        if missing_or_tautology && !update.allow_unfiltered {
            return Err(DbError::invalid(InvalidArgumentReason::MissingWhereClause));
        }
        if !update.returning.is_empty() && !self.dialect.supports_update_returning() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }

        self.sql.push_str("UPDATE ");
        self.write_table_ref(&update.table)?;
        self.sql.push_str(" SET ");
        self.render_assignments(&update.assignments)?;
        let mssql_output = !update.returning.is_empty() && self.dialect.dialect() == Dialect::Mssql;
        if mssql_output {
            self.sql.push_str(" OUTPUT ");
            self.render_mssql_output_inserted(&update.returning)?;
        }
        if let Some(where_expr) = &update.where_expr {
            self.sql.push_str(" WHERE ");
            self.render_expr(where_expr)?;
        }
        if !update.returning.is_empty() && !mssql_output {
            self.sql.push_str(" RETURNING ");
            self.render_select_items(&update.returning)?;
        }
        Ok(())
    }

    fn render_delete(&mut self, delete: &Delete) -> Result<(), DbError> {
        if let Some(err) = delete.error {
            return Err(err);
        }
        if let Some(err) = delete.table.error {
            return Err(err);
        }
        if !self.dialect.supports_update_delete() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if delete.table.alias.is_some() && !self.dialect.supports_update_delete_alias() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let missing_or_tautology = delete
            .where_expr
            .as_ref()
            .is_none_or(is_trivially_true_where);
        if missing_or_tautology && !delete.allow_unfiltered {
            return Err(DbError::invalid(InvalidArgumentReason::MissingWhereClause));
        }
        if !delete.returning.is_empty() && !self.dialect.supports_returning() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }

        self.sql.push_str("DELETE FROM ");
        self.write_table_ref(&delete.table)?;
        if let Some(where_expr) = &delete.where_expr {
            self.sql.push_str(" WHERE ");
            self.render_expr(where_expr)?;
        }
        if !delete.returning.is_empty() {
            self.sql.push_str(" RETURNING ");
            self.render_select_items(&delete.returning)?;
        }
        Ok(())
    }

    fn render_assignments(&mut self, assignments: &[(Ident, Expr)]) -> Result<(), DbError> {
        for (idx, (col, expr)) in assignments.iter().enumerate() {
            if idx > 0 {
                self.sql.push_str(", ");
            }
            self.write_ident(col)?;
            self.sql.push_str(" = ");
            self.render_expr(expr)?;
        }
        Ok(())
    }

    fn render_expr(&mut self, expr: &Expr) -> Result<(), DbError> {
        self.enter_depth()?;
        let result = self.render_expr_inner(expr);
        self.exit_depth();
        result
    }

    #[allow(clippy::too_many_lines)]
    fn render_expr_inner(&mut self, expr: &Expr) -> Result<(), DbError> {
        match expr {
            Expr::Cast { expr, ty } => {
                let name = match (self.dialect.dialect(), ty) {
                    (Dialect::ClickHouse, _) => return Err(DbError::new(ErrorKind::Unsupported)),
                    (Dialect::Mssql, CastType::Text) => "NVARCHAR(MAX)",
                    (Dialect::MySql | Dialect::MariaDb, CastType::Text) => "CHAR",
                    (Dialect::MySql | Dialect::MariaDb, CastType::BigInt) => "SIGNED",
                    (Dialect::Sqlite | Dialect::LibSql | Dialect::D1, CastType::BigInt) => {
                        "INTEGER"
                    }
                    (_, CastType::Text) => "TEXT",
                    (_, CastType::BigInt) => "BIGINT",
                };
                self.sql.push_str("CAST(");
                self.render_expr(expr)?;
                self.sql.push_str(" AS ");
                self.sql.push_str(name);
                self.sql.push(')');
                Ok(())
            }
            Expr::Invalid(err) => Err(*err),
            Expr::Column(col_ref) => {
                if let Some((table, _)) = &self.merge_table {
                    if col_ref
                        .table
                        .as_ref()
                        .is_some_and(|qualifier| qualifier != &table.table)
                    {
                        return Err(DbError::new(ErrorKind::Unsupported));
                    }
                    self.sql.push_str("[t].");
                    return self.write_ident(&col_ref.column);
                }
                if let Some(tbl) = &col_ref.table {
                    self.write_ident(tbl)?;
                    self.sql.push('.');
                }
                self.write_ident(&col_ref.column)
            }
            Expr::Param(value) => {
                if self.literal_mode {
                    write_sql_literal(&mut self.sql, self.dialect.dialect(), value)
                } else {
                    self.push_param(value)
                }
            }
            Expr::Null => {
                self.sql.push_str("NULL");
                Ok(())
            }
            Expr::Wildcard => {
                self.sql.push('*');
                Ok(())
            }
            Expr::Excluded(col) => {
                if let Some((_, columns)) = &self.merge_table {
                    if !columns.contains_key(col) {
                        return Err(DbError::new(ErrorKind::InvalidArgument));
                    }
                    self.sql.push_str("[s].");
                    return self.write_ident(col);
                }
                if self.literal_mode {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                if !Ident::is_valid_name(col.as_str()) {
                    return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
                }
                self.dialect
                    .write_excluded_column(&mut self.sql, col.as_str())
            }
            Expr::Binary {
                left,
                op: op @ (BinOp::IsNotDistinctFrom | BinOp::IsDistinctFrom),
                right,
            } => {
                if self.dialect.dialect() == Dialect::ClickHouse {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let mysql = matches!(self.dialect.dialect(), Dialect::MySql | Dialect::MariaDb);
                let negated = mysql && *op == BinOp::IsDistinctFrom;
                self.sql.push_str(if negated { "(NOT (" } else { "(" });
                self.render_expr(left)?;
                self.sql.push_str(if mysql {
                    " <=> "
                } else if *op == BinOp::IsDistinctFrom {
                    " IS DISTINCT FROM "
                } else {
                    " IS NOT DISTINCT FROM "
                });
                self.render_expr(right)?;
                self.sql.push_str(if negated { "))" } else { ")" });
                Ok(())
            }
            Expr::Binary {
                left,
                op: BinOp::ILike,
                right,
            } => {
                if self.dialect.supports_ilike() {
                    self.sql.push('(');
                    self.render_expr(left)?;
                    self.sql.push_str(" ILIKE ");
                    self.render_expr(right)?;
                    self.sql.push(')');
                } else {
                    self.sql.push_str("(LOWER(");
                    self.render_expr(left)?;
                    self.sql.push_str(") LIKE LOWER(");
                    self.render_expr(right)?;
                    self.sql.push_str("))");
                }
                Ok(())
            }
            Expr::Binary {
                left,
                op: op @ (BinOp::BitAnd | BinOp::BitOr | BinOp::BitXor | BinOp::Shl | BinOp::Shr),
                right,
            } => {
                if let Some(func) = self.dialect.bitwise_style(*op)? {
                    self.sql.push_str(func);
                    self.sql.push('(');
                    self.render_expr(left)?;
                    self.sql.push_str(", ");
                    self.render_expr(right)?;
                    self.sql.push(')');
                } else {
                    let op_str = match op {
                        BinOp::BitAnd => " & ",
                        BinOp::BitOr => " | ",
                        BinOp::BitXor => " ^ ",
                        BinOp::Shl => " << ",
                        BinOp::Shr => " >> ",
                        _ => unreachable!(),
                    };
                    self.sql.push('(');
                    self.render_expr(left)?;
                    self.sql.push_str(op_str);
                    self.render_expr(right)?;
                    self.sql.push(')');
                }
                Ok(())
            }
            Expr::Binary { left, op, right } => {
                let op_str = match op {
                    BinOp::Eq => " = ",
                    BinOp::Ne => " <> ",
                    BinOp::Lt => " < ",
                    BinOp::Le => " <= ",
                    BinOp::Gt => " > ",
                    BinOp::Ge => " >= ",
                    BinOp::And => " AND ",
                    BinOp::Or => " OR ",
                    BinOp::Like => " LIKE ",
                    BinOp::Add => " + ",
                    BinOp::Sub => " - ",
                    BinOp::Mul => " * ",
                    BinOp::Div => " / ",
                    BinOp::ILike
                    | BinOp::IsDistinctFrom
                    | BinOp::IsNotDistinctFrom
                    | BinOp::BitAnd
                    | BinOp::BitOr
                    | BinOp::BitXor
                    | BinOp::Shl
                    | BinOp::Shr => unreachable!(),
                };
                self.sql.push('(');
                self.render_expr(left)?;
                self.sql.push_str(op_str);
                self.render_expr(right)?;
                self.sql.push(')');
                Ok(())
            }
            Expr::And(items) => self.render_nary(items, " AND ", "(1 = 1)"),
            Expr::Or(items) => self.render_nary(items, " OR ", "(1 = 0)"),
            Expr::Unary { op, expr } => match op {
                UnaryOp::Not => {
                    self.sql.push_str("(NOT ");
                    self.render_expr(expr)?;
                    self.sql.push(')');
                    Ok(())
                }
                UnaryOp::Neg => {
                    self.sql.push_str("(-");
                    self.render_expr(expr)?;
                    self.sql.push(')');
                    Ok(())
                }
                UnaryOp::IsNull => {
                    self.sql.push('(');
                    self.render_expr(expr)?;
                    self.sql.push_str(" IS NULL)");
                    Ok(())
                }
                UnaryOp::IsNotNull => {
                    self.sql.push('(');
                    self.render_expr(expr)?;
                    self.sql.push_str(" IS NOT NULL)");
                    Ok(())
                }
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                if list.is_empty() {
                    let mut probe = RenderCtx::new(self.dialect);
                    probe.depth = self.depth;
                    probe.render_expr(expr)?;
                    self.sql
                        .push_str(if *negated { "(1 = 1)" } else { "(1 = 0)" });
                    return Ok(());
                }
                self.sql.push('(');
                self.render_expr(expr)?;
                self.sql
                    .push_str(if *negated { " NOT IN (" } else { " IN (" });
                for (idx, item) in list.iter().enumerate() {
                    if idx > 0 {
                        self.sql.push_str(", ");
                    }
                    self.render_expr(item)?;
                }
                self.sql.push_str("))");
                Ok(())
            }
            Expr::InSubquery {
                expr,
                select,
                negated,
            } => {
                if self.literal_mode && !self.allow_subquery {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql.push('(');
                self.render_expr(expr)?;
                self.sql
                    .push_str(if *negated { " NOT IN (" } else { " IN (" });
                self.render_select(select, true)?;
                self.sql.push_str("))");
                Ok(())
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                self.sql.push('(');
                self.render_expr(expr)?;
                self.sql.push_str(if *negated {
                    " NOT BETWEEN "
                } else {
                    " BETWEEN "
                });
                self.render_expr(low)?;
                self.sql.push_str(" AND ");
                self.render_expr(high)?;
                self.sql.push(')');
                Ok(())
            }
            Expr::Func {
                name,
                args,
                distinct,
            } => {
                if !FunctionName::is_valid_name(name.as_str()) || (*distinct && args.is_empty()) {
                    return Err(DbError::invalid(InvalidArgumentReason::InvalidFunctionName));
                }
                self.sql.push_str(name.as_str());
                self.sql.push('(');
                if *distinct {
                    self.sql.push_str("DISTINCT ");
                }
                for (idx, arg) in args.iter().enumerate() {
                    if idx > 0 {
                        self.sql.push_str(", ");
                    }
                    self.render_expr(arg)?;
                }
                self.sql.push(')');
                Ok(())
            }
            Expr::Case {
                when_then,
                else_expr,
            } => {
                if when_then.is_empty() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                self.sql.push_str("(CASE");
                for (cond, val) in when_then {
                    self.sql.push_str(" WHEN ");
                    self.render_expr(cond)?;
                    self.sql.push_str(" THEN ");
                    self.render_expr(val)?;
                }
                if let Some(else_expr) = else_expr {
                    self.sql.push_str(" ELSE ");
                    self.render_expr(else_expr)?;
                }
                self.sql.push_str(" END)");
                Ok(())
            }
            Expr::Subquery(select) => {
                if self.literal_mode && !self.allow_subquery {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql.push('(');
                self.render_select(select, true)?;
                self.sql.push(')');
                Ok(())
            }
            Expr::Exists(select) => {
                if self.literal_mode && !self.allow_subquery {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                self.sql.push_str("EXISTS (");
                self.render_select(select, true)?;
                self.sql.push(')');
                Ok(())
            }
            Expr::Raw { sql, params } => {
                if self.literal_mode {
                    if !params.is_empty() {
                        return Err(DbError::new(ErrorKind::Unsupported));
                    }
                    let (validated, _) =
                        crate::bind::compile_raw_fragment(sql, &[], self.dialect.dialect(), 1)?;
                    self.sql.push('(');
                    self.sql.push_str(&validated);
                    self.sql.push(')');
                    return Ok(());
                }
                let (compiled_sql, compiled_params) = crate::bind::compile_raw_fragment(
                    sql,
                    params,
                    self.dialect.dialect(),
                    self.params.len(),
                )?;
                if let Some(max) = self.dialect.dialect().max_parameters()
                    && self.params.len().saturating_add(compiled_params.len())
                        > usize::try_from(max).unwrap_or(usize::MAX)
                {
                    return Err(DbError::invalid(InvalidArgumentReason::TooManyParameters));
                }
                self.sql.push('(');
                self.sql.push_str(&compiled_sql);
                self.sql.push(')');
                self.params.extend(compiled_params);
                Ok(())
            }
            Expr::ByDialect { default, overrides } => {
                let target = self.dialect.dialect();
                if let Some((_, chosen)) = overrides.iter().find(|(d, _)| *d == target) {
                    self.render_expr(chosen)
                } else if let Some(default_expr) = default {
                    self.render_expr(default_expr)
                } else {
                    Err(DbError::new(ErrorKind::Unsupported))
                }
            }
        }
    }

    fn render_nary(
        &mut self,
        items: &[Expr],
        op: &str,
        empty_literal: &str,
    ) -> Result<(), DbError> {
        match items {
            [] => {
                self.sql.push_str(empty_literal);
                Ok(())
            }
            [single] => self.render_expr(single),
            [first, rest @ ..] => {
                self.sql.push('(');
                self.render_expr(first)?;
                for item in rest {
                    self.sql.push_str(op);
                    self.render_expr(item)?;
                }
                self.sql.push(')');
                Ok(())
            }
        }
    }
}

fn is_trivially_true_where(expr: &Expr) -> bool {
    match expr {
        Expr::Param(value) => matches!(value, Value::Bool(true)),
        Expr::And(items) => items.is_empty() || items.iter().all(is_trivially_true_where),
        Expr::Or(items) => items.iter().any(is_trivially_true_where),
        Expr::Binary {
            left,
            op: BinOp::Eq | BinOp::Ge | BinOp::Le,
            right,
        } => matches!(
            (left.as_ref(), right.as_ref()),
            (Expr::Param(a), Expr::Param(b)) if !matches!(a, Value::Null(_)) && a == b
        ),
        Expr::Raw { sql, params } if params.is_empty() => {
            let trimmed = sql.trim();
            let compact: String = trimmed
                .chars()
                .filter(|ch| !ch.is_ascii_whitespace() && *ch != '(' && *ch != ')')
                .map(|ch| ch.to_ascii_lowercase())
                .collect();
            matches!(compact.as_str(), "true" | "1=1" | "1")
        }
        _ => false,
    }
}
