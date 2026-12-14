//! Runtime `SQLite` (`Sqlite` / `LibSql` / `D1`) schema alterations requiring table inspection or rebuilds.

use crate::query::TableRef;
use crate::{DbError, Dialect, ErrorKind, QueryOptions, RowLimit, Transaction, Value};

#[derive(Clone, Debug)]
pub(crate) enum SqliteTask {
    Rebuild(Rebuild),
    RenameIndex {
        table: TableRef,
        from: String,
        to: String,
    },
    DropColumns {
        table: TableRef,
        columns: Vec<String>,
        if_exists: bool,
    },
    TruncateSequence(TableRef),
}

#[derive(Clone, Debug)]
pub(crate) struct Rebuild {
    pub(crate) table: TableRef,
    pub(crate) added: Vec<String>,
    pub(crate) changed: Vec<(String, String)>,
    pub(crate) generated: Vec<String>,
    pub(crate) constraints: Vec<String>,
    pub(crate) dropped: Vec<(String, ConstraintKind)>,
    pub(crate) drop_primary: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ConstraintKind {
    Check,
    Foreign,
    Primary,
}

/// Catalog trigger bodies cannot be replayed through ordinary single-statement execution.
pub(super) fn validate_dependents(dependents: &[String]) -> Result<(), DbError> {
    for sql in dependents {
        // Ordinary indexes have no separators either. Fail closed for catalog programs.
        crate::bind::compile_raw_fragment(sql.trim_end_matches(';'), &[], Dialect::Sqlite, 0)
            .map_err(|_| DbError::new(ErrorKind::Unsupported))?;
    }
    Ok(())
}

impl Rebuild {
    pub(crate) const fn new(table: TableRef) -> Self {
        Self {
            table,
            added: Vec::new(),
            changed: Vec::new(),
            generated: Vec::new(),
            constraints: Vec::new(),
            dropped: Vec::new(),
            drop_primary: false,
        }
    }
}

pub(crate) async fn run_task<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    task: &SqliteTask,
) -> Result<(), DbError> {
    match task {
        SqliteTask::Rebuild(rebuild) => run_rebuild(runner, rebuild).await,
        SqliteTask::RenameIndex { table, from, to } => rename_index(runner, table, from, to).await,
        SqliteTask::DropColumns {
            table,
            columns,
            if_exists,
        } => drop_columns(runner, table, columns, *if_exists).await,
        SqliteTask::TruncateSequence(table) => truncate_sequence(runner, table).await,
    }
}

async fn truncate_sequence<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    table_ref: &TableRef,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let master = sqlite_qualified(schema, "sqlite_master");
    let has_seq = query_scalar_opt_i64(
        runner,
        &format!("select count(*) from {master} where type = 'table' and name = 'sqlite_sequence'"),
        QueryOptions::new(),
    )
    .await?;
    if has_seq.unwrap_or(0) > 0 {
        let sequences = sqlite_qualified(schema, "sqlite_sequence");
        let del = format!(
            "delete from {sequences} where name = {} collate nocase",
            quote_sqlite_text(table_ref.table.as_str())
        );
        runner.execute_async(&del, QueryOptions::new()).await?;
    }
    Ok(())
}

pub(crate) fn quote_sqlite_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

pub(super) fn sqlite_schema_name(table: &TableRef) -> &str {
    table
        .schema
        .as_ref()
        .map_or("main", crate::query::Ident::as_str)
}

pub(super) fn sqlite_qualified(schema: &str, name: &str) -> String {
    format!(
        "{}.{}",
        quote_sqlite_ident(schema),
        quote_sqlite_ident(name)
    )
}

pub(super) fn quote_sqlite_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

pub(super) fn decode_opt_text_row(row: Option<crate::Row>) -> Result<Option<String>, DbError> {
    let Some(row) = row else {
        return Ok(None);
    };
    let val = row.value_at(0)?;
    match val {
        Value::Null(_) => Ok(None),
        Value::Text(s) => Ok(Some(s)),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

pub(super) fn decode_opt_i64_row(row: Option<crate::Row>) -> Result<Option<i64>, DbError> {
    let Some(row) = row else {
        return Ok(None);
    };
    let val = row.value_at(0)?;
    match val {
        Value::Null(_) => Ok(None),
        Value::I64(n) => Ok(Some(n)),
        Value::Bool(b) => Ok(Some(i64::from(b))),
        _ => Err(DbError::new(ErrorKind::WrongType)),
    }
}

pub(super) fn collect_copied_columns(
    info_rows: Vec<crate::Row>,
    generated: &[String],
) -> Result<Vec<String>, DbError> {
    let mut copied = Vec::new();
    for row in info_rows {
        let name: String = row.get("name")?;
        let hidden: i64 = row.get("hidden")?;
        if hidden == 0
            && !generated
                .iter()
                .any(|gen_col| gen_col.eq_ignore_ascii_case(&name))
        {
            copied.push(quote_sqlite_ident(&name));
        }
    }
    Ok(copied)
}

pub(super) fn filter_drop_targets(
    existing_rows: Vec<crate::Row>,
    columns: &[String],
    if_exists: bool,
) -> Result<Vec<String>, DbError> {
    let mut existing_cols = Vec::with_capacity(existing_rows.len());
    for row in existing_rows {
        existing_cols.push(row.get::<String>("name")?);
    }
    Ok(columns
        .iter()
        .filter(|target| {
            !if_exists
                || existing_cols
                    .iter()
                    .any(|existing| existing.eq_ignore_ascii_case(target))
        })
        .cloned()
        .collect())
}

pub(super) fn collect_covering_indexes(
    index_rows: Vec<crate::Row>,
    targets: &[String],
) -> Result<Vec<String>, DbError> {
    let mut covering = Vec::new();
    for row in index_rows {
        let index_name: String = row.get("index_name")?;
        let col_name = match row.value_at(1)? {
            Value::Text(s) => s,
            Value::Null(_) => continue,
            _ => return Err(DbError::new(ErrorKind::WrongType)),
        };
        if targets.iter().any(|t| t.eq_ignore_ascii_case(&col_name))
            && !covering
                .iter()
                .any(|seen: &String| seen.eq_ignore_ascii_case(&index_name))
        {
            covering.push(index_name);
        }
    }
    Ok(covering)
}

pub(super) fn has_autoincrement_keyword(create_sql: &str, rebuilt_create: &str) -> bool {
    [create_sql, rebuilt_create]
        .iter()
        .all(|sql_def| words(sql_def).any(|word| word.eq_ignore_ascii_case("autoincrement")))
}

async fn query_scalar_opt_text<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    sql: &str,
    options: QueryOptions,
) -> Result<Option<String>, DbError> {
    let row = runner
        .fetch_first_async(sql, options.limit(RowLimit::DEFAULT))
        .await?;
    decode_opt_text_row(row)
}

async fn query_scalar_opt_i64<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    sql: &str,
    options: QueryOptions,
) -> Result<Option<i64>, DbError> {
    let row = runner
        .fetch_first_async(sql, options.limit(RowLimit::DEFAULT))
        .await?;
    decode_opt_i64_row(row)
}

async fn load_rebuild_metadata<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    rebuild: &Rebuild,
    master: &str,
    schema: &str,
    table: &str,
) -> Result<(String, Vec<String>, Vec<String>), DbError> {
    let master_sql =
        format!("select sql from {master} where type = 'table' and name = ? collate nocase");
    let Some(create_sql) = query_scalar_opt_text(
        runner,
        &master_sql,
        QueryOptions::new().bind_text(table.to_owned()),
    )
    .await?
    else {
        return Err(DbError::new(ErrorKind::Server));
    };

    let dep_sql = format!(
        "select sql from {master} where type in ('index', 'trigger') and tbl_name = ? collate nocase \
         and sql is not null order by type, name"
    );
    let dep_rows = runner
        .fetch_all_async(
            &dep_sql,
            QueryOptions::new()
                .bind_text(table.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    let mut dependents = Vec::with_capacity(dep_rows.len());
    for row in dep_rows {
        dependents.push(row.get::<String>("sql")?);
    }

    let info_rows = runner
        .fetch_all_async(
            "select name, hidden from pragma_table_xinfo(?, ?)",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;

    let copied = collect_copied_columns(info_rows, &rebuild.generated)?;

    refuse_active_cascades(runner, master, schema, table).await?;
    Ok((create_sql, dependents, copied))
}

async fn copy_table_rows<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    temp_qualified: &str,
    table_qualified: &str,
    copied: &[String],
) -> Result<(), DbError> {
    if !copied.is_empty() {
        let col_list = copied.join(", ");
        let copy_sql = format!(
            "insert into {temp_qualified} ({col_list}) select {col_list} from {table_qualified}"
        );
        runner.execute_async(&copy_sql, QueryOptions::new()).await?;
    }
    Ok(())
}

async fn copy_autoincrement_sequence<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    master: &str,
    schema: &str,
    table: &str,
    temporary: &str,
) -> Result<(), DbError> {
    let sequences = sqlite_qualified(schema, "sqlite_sequence");
    let seq_exists = query_scalar_opt_i64(
        runner,
        &format!("select count(*) from {master} where type = 'table' and name = 'sqlite_sequence'"),
        QueryOptions::new(),
    )
    .await?;
    if seq_exists.unwrap_or(0) > 0 {
        let del_seq = format!(
            "delete from {sequences} where name = {}",
            quote_sqlite_text(temporary)
        );
        runner.execute_async(&del_seq, QueryOptions::new()).await?;
        let ins_seq = format!(
            "insert into {sequences} (name, seq) select {}, seq from {sequences} where name = {} collate nocase",
            quote_sqlite_text(temporary),
            quote_sqlite_text(table)
        );
        runner.execute_async(&ins_seq, QueryOptions::new()).await?;
    }
    Ok(())
}

async fn run_rebuild<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    rebuild: &Rebuild,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(&rebuild.table);
    let table = rebuild.table.table.as_str();
    let master = sqlite_qualified(schema, "sqlite_master");

    let (create_sql, dependents, copied) =
        load_rebuild_metadata(runner, rebuild, &master, schema, table).await?;
    validate_dependents(&dependents)?;

    let definition =
        Definition::parse(&create_sql).ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    let temporary = format!("__temp__{table}");
    let temp_qualified = sqlite_qualified(schema, &temporary);
    let table_qualified = sqlite_qualified(schema, table);

    let rebuilt_create = definition.rebuilt(rebuild, &temp_qualified)?;
    let autoincrement = has_autoincrement_keyword(&create_sql, &rebuilt_create);

    runner
        .execute_async(&rebuilt_create, QueryOptions::new())
        .await?;

    copy_table_rows(runner, &temp_qualified, &table_qualified, &copied).await?;
    if autoincrement {
        copy_autoincrement_sequence(runner, &master, schema, table, &temporary).await?;
    }

    let drop_old = format!("drop table {table_qualified}");
    runner.execute_async(&drop_old, QueryOptions::new()).await?;

    rename_unchecked(runner, &temp_qualified, table).await?;

    for dep in dependents {
        runner.execute_async(&dep, QueryOptions::new()).await?;
    }

    Ok(())
}

async fn rename_unchecked<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    from_qualified: &str,
    to_unquoted: &str,
) -> Result<(), DbError> {
    // libsql's client parser rejects `PRAGMA legacy_alter_table = ...` as unsupported,
    // so only toggle legacy_alter_table on SQLite/D1 where dependents exist cleanly.
    let toggle_legacy = runner.dialect() != Some(Dialect::LibSql);
    let legacy = if toggle_legacy {
        query_scalar_opt_i64(runner, "pragma legacy_alter_table", QueryOptions::new()).await?
    } else {
        Some(1)
    };
    if toggle_legacy && legacy != Some(1) {
        runner
            .execute_async("pragma legacy_alter_table = on", QueryOptions::new())
            .await?;
    }
    let rename_sql = format!(
        "alter table {from_qualified} rename to {}",
        quote_sqlite_ident(to_unquoted)
    );
    let renamed = runner.execute_async(&rename_sql, QueryOptions::new()).await;
    if toggle_legacy && legacy != Some(1) {
        let _ = runner
            .execute_async("pragma legacy_alter_table = off", QueryOptions::new())
            .await;
    }
    renamed?;
    Ok(())
}

async fn refuse_active_cascades<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    master: &str,
    schema: &str,
    table: &str,
) -> Result<(), DbError> {
    let enforced = query_scalar_opt_i64(runner, "pragma foreign_keys", QueryOptions::new()).await?;
    if enforced != Some(1) {
        return Ok(());
    }
    let ref_sql = format!(
        "select distinct m.name from {master} m, pragma_foreign_key_list(m.name, ?) f \
         where m.type = 'table' and m.name <> ? collate nocase and f.\"table\" = ? collate nocase \
         order by m.name"
    );
    let rows = runner
        .fetch_all_async(
            &ref_sql,
            QueryOptions::new()
                .bind_text(schema.to_owned())
                .bind_text(table.to_owned())
                .bind_text(table.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    for row in rows {
        let other: String = row.get("name")?;
        let exists_sql = format!(
            "select exists (select 1 from {})",
            sqlite_qualified(schema, &other)
        );
        if query_scalar_opt_i64(runner, &exists_sql, QueryOptions::new()).await? == Some(1) {
            return Err(DbError::new(ErrorKind::Constraint));
        }
    }
    Ok(())
}

async fn drop_columns<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    table_ref: &TableRef,
    columns: &[String],
    if_exists: bool,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let table = table_ref.table.as_str();

    let existing_rows = runner
        .fetch_all_async(
            "select name from pragma_table_xinfo(?, ?)",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;
    let targets = filter_drop_targets(existing_rows, columns, if_exists)?;
    if targets.is_empty() {
        return Ok(());
    }

    let index_rows = runner
        .fetch_all_async(
            "select l.name as index_name, i.name as column_name \
             from pragma_index_list(?, ?) l, pragma_index_info(l.name, ?) i \
             where l.origin = 'c'",
            QueryOptions::new()
                .bind_text(table.to_owned())
                .bind_text(schema.to_owned())
                .bind_text(schema.to_owned())
                .limit(RowLimit::DEFAULT),
        )
        .await?;

    let covering = collect_covering_indexes(index_rows, &targets)?;

    for index in covering {
        let drop_idx = format!("drop index {}", sqlite_qualified(schema, &index));
        runner.execute_async(&drop_idx, QueryOptions::new()).await?;
    }

    let table_qual = sqlite_qualified(schema, table);
    for col in targets {
        let drop_col = format!(
            "alter table {table_qual} drop column {}",
            quote_sqlite_ident(&col)
        );
        runner.execute_async(&drop_col, QueryOptions::new()).await?;
    }

    Ok(())
}

async fn rename_index<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
    table_ref: &TableRef,
    from: &str,
    to: &str,
) -> Result<(), DbError> {
    let schema = sqlite_schema_name(table_ref);
    let master = sqlite_qualified(schema, "sqlite_master");
    let query_sql =
        format!("select sql from {master} where type = 'index' and name = ? collate nocase");
    let Some(create_sql) = query_scalar_opt_text(
        runner,
        &query_sql,
        QueryOptions::new().bind_text(from.to_owned()),
    )
    .await?
    else {
        return Err(DbError::new(ErrorKind::Server));
    };

    let renamed_sql = rewrite_create_index_name(&create_sql, to)
        .ok_or_else(|| DbError::new(ErrorKind::Server))?;
    let drop_sql = format!("drop index {}", sqlite_qualified(schema, from));
    runner.execute_async(&drop_sql, QueryOptions::new()).await?;
    runner
        .execute_async(&renamed_sql, QueryOptions::new())
        .await?;
    Ok(())
}

/// Checks foreign key integrity after disabling enforcement during a schema operation.
pub(crate) async fn check_foreign_keys<'s>(
    runner: &mut (dyn Transaction<'s> + 's),
) -> Result<(), DbError> {
    let violations = runner
        .fetch_all_async(
            "pragma foreign_key_check",
            QueryOptions::new().limit(RowLimit::ONE),
        )
        .await?;
    if !violations.is_empty() {
        return Err(DbError::new(ErrorKind::Constraint));
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct Definition<'s> {
    columns: Vec<&'s str>,
    constraints: Vec<&'s str>,
    options: &'s str,
}

impl<'s> Definition<'s> {
    pub(super) fn parse(sql: &'s str) -> Option<Self> {
        let mut depth = 0usize;
        let mut span: Option<(usize, usize)> = None;
        let mut items = Vec::new();
        let mut pos = 0usize;

        while let Some((tok_start, tok_end)) = next_token(sql, pos) {
            pos = tok_end;
            match &sql[tok_start..tok_end] {
                "(" if depth == 0 => {
                    depth = 1;
                    continue;
                }
                ")" if depth == 1 => {
                    let (start, end) = span?;
                    items.push(&sql[start..end]);
                    let (columns, constraints) =
                        items.into_iter().partition(|item| !is_constraint(item));
                    return Some(Self {
                        columns,
                        constraints,
                        options: sql[tok_end..].trim(),
                    });
                }
                "," if depth == 1 => {
                    let (start, end) = span.take()?;
                    items.push(&sql[start..end]);
                    continue;
                }
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            if depth > 0 {
                let start = span.map_or(tok_start, |(s, _)| s);
                span = Some((start, tok_end));
            }
        }
        None
    }

    pub(super) fn rebuilt(
        &self,
        rebuild: &Rebuild,
        qualified_temp_table: &str,
    ) -> Result<String, DbError> {
        let mut columns: Vec<String> = self.columns.iter().map(|s| (*s).to_owned()).collect();
        let mut inline_pk_dropped = false;
        let mut kept_pk = None;

        for (name, new_def) in &rebuild.changed {
            let Some(col) = columns
                .iter_mut()
                .find(|col| leading_name(col).eq_ignore_ascii_case(name))
            else {
                return Err(DbError::new(ErrorKind::Server));
            };
            if has_primary_key(col) && !has_primary_key(new_def) {
                if rebuild.drop_primary {
                    inline_pk_dropped = true;
                } else if !rebuild.constraints.iter().any(|c| is_primary_key(c)) {
                    kept_pk = Some(format!("primary key ({})", quote_sqlite_ident(name)));
                }
            }
            col.clone_from(new_def);
        }
        columns.extend(rebuild.added.iter().cloned());

        let mut constraints: Vec<&str> = self.constraints.clone();
        if let Some(pk) = &kept_pk {
            constraints.push(pk);
        }
        if rebuild.drop_primary && !inline_pk_dropped {
            let prev = constraints.len();
            constraints.retain(|c| !is_primary_key(c));
            if constraints.len() == prev {
                return Err(DbError::new(ErrorKind::Server));
            }
        }
        for (name, kind) in &rebuild.dropped {
            let expected = match kind {
                ConstraintKind::Check => "check",
                ConstraintKind::Foreign => "foreign",
                ConstraintKind::Primary => "primary",
            };
            // Inline constraints are deliberately outside the rebuild target grammar.
            if self.columns.iter().any(|column| {
                let tokens = words(column).collect::<Vec<_>>();
                tokens.windows(3).enumerate().any(|(i, w)| {
                    w[0].eq_ignore_ascii_case("constraint")
                        && w[1].eq_ignore_ascii_case(name)
                        && w[2].eq_ignore_ascii_case(expected)
                        && (!matches!(kind, ConstraintKind::Primary)
                            || tokens
                                .get(i + 3)
                                .is_some_and(|s| s.eq_ignore_ascii_case("key")))
                })
            }) {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let matching = constraints
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    let mut tokens = words(c);
                    let named = tokens
                        .next()
                        .is_some_and(|s| s.eq_ignore_ascii_case("constraint"))
                        && tokens.next().is_some_and(|s| s.eq_ignore_ascii_case(name));
                    named
                        && tokens
                            .next()
                            .is_some_and(|s| s.eq_ignore_ascii_case(expected))
                        && (!matches!(kind, ConstraintKind::Primary)
                            || tokens.next().is_some_and(|s| s.eq_ignore_ascii_case("key")))
                })
                .map(|(i, _)| i)
                .collect::<Vec<_>>();
            if matching.len() != 1 {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            constraints.remove(matching[0]);
        }

        let all_defs: Vec<&str> = columns
            .iter()
            .map(String::as_str)
            .chain(constraints)
            .chain(rebuild.constraints.iter().map(String::as_str))
            .collect();
        let mut out = format!(
            "create table {qualified_temp_table} ({})",
            all_defs.join(", ")
        );
        if !self.options.is_empty() {
            out.push(' ');
            out.push_str(self.options);
        }
        Ok(out)
    }
}

fn is_constraint(def: &str) -> bool {
    let Some((start, end)) = next_token(def, 0) else {
        return false;
    };
    ["constraint", "primary", "unique", "check", "foreign"]
        .iter()
        .any(|kw| def[start..end].eq_ignore_ascii_case(kw))
}

fn has_primary_key(def: &str) -> bool {
    let mut pos = 0;
    let mut prev_primary = false;
    while let Some((start, end)) = next_token(def, pos) {
        pos = end;
        let word = &def[start..end];
        if prev_primary && word.eq_ignore_ascii_case("key") {
            return true;
        }
        prev_primary = word.eq_ignore_ascii_case("primary");
    }
    false
}

fn is_primary_key(constraint: &str) -> bool {
    let mut w = words(constraint);
    let mut first = w.next();
    if first
        .as_deref()
        .is_some_and(|word| word.eq_ignore_ascii_case("constraint"))
    {
        w.next();
        first = w.next();
    }
    first.is_some_and(|word| word.eq_ignore_ascii_case("primary"))
}

fn leading_name(def: &str) -> String {
    words(def).next().unwrap_or_default()
}

fn words(sql: &str) -> impl Iterator<Item = String> {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let (start, end) = next_token(sql, pos)?;
        pos = end;
        Some(unquote_token(&sql[start..end]))
    })
}

pub(super) fn rewrite_create_index_name(sql: &str, to: &str) -> Option<String> {
    let mut pos = 0;
    let mut name = None;
    while let Some((start, end)) = next_token(sql, pos) {
        pos = end;
        let word = &sql[start..end];
        if ["create", "unique", "index", "if", "not", "exists"]
            .iter()
            .any(|kw| word.eq_ignore_ascii_case(kw))
        {
            continue;
        }
        if word == "." {
            name = None;
            continue;
        }
        if word.eq_ignore_ascii_case("on") {
            break;
        }
        name = Some((start, end));
    }
    let (start, end) = name?;
    Some(format!(
        "{}{}{}",
        &sql[..start],
        quote_sqlite_ident(to),
        &sql[end..]
    ))
}

fn next_token(sql: &str, from: usize) -> Option<(usize, usize)> {
    let start = skip_ws_and_comments(sql, from);
    let mut chars = sql[start..].char_indices();
    let (_, first) = chars.next()?;
    let close = match first {
        '"' | '\'' | '`' => Some(first),
        '[' => Some(']'),
        _ => None,
    };
    if let Some(close) = close {
        let mut prev_closed = false;
        for (offset, ch) in chars {
            if prev_closed {
                if ch == close && first != '[' {
                    prev_closed = false;
                    continue;
                }
                return Some((start, start + offset));
            }
            if ch == close {
                prev_closed = true;
            }
        }
        return Some((start, sql.len()));
    }
    if first.is_alphanumeric() || first == '_' {
        let end = sql[start..]
            .char_indices()
            .find(|(_, ch)| !(ch.is_alphanumeric() || *ch == '_' || *ch == '$'))
            .map_or(sql.len(), |(offset, _)| start + offset);
        return Some((start, end));
    }
    Some((start, start + first.len_utf8()))
}

fn skip_ws_and_comments(sql: &str, mut from: usize) -> usize {
    loop {
        let rest =
            sql[from..].trim_start_matches(|ch: char| ch.is_whitespace() || ch == '\u{FEFF}');
        from = sql.len() - rest.len();
        if let Some(rest_after_dash) = rest.strip_prefix("--") {
            from += 2 + rest_after_dash
                .find('\n')
                .map_or(rest_after_dash.len(), |i| i + 1);
        } else if let Some(rest_after_slash) = rest.strip_prefix("/*") {
            from += 2 + rest_after_slash
                .find("*/")
                .map_or(rest_after_slash.len(), |i| i + 2);
        } else {
            return from;
        }
    }
}

fn unquote_token(token: &str) -> String {
    let Some(first) = token.chars().next() else {
        return String::new();
    };
    match first {
        '"' | '\'' | '`' if token.len() >= 2 => {
            let q = first.to_string();
            token[1..token.len() - 1].replace(&q.repeat(2), &q)
        }
        '[' if token.len() >= 2 => token[1..token.len() - 1].to_owned(),
        _ => token.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::skip_ws_and_comments;

    // Private lexical helper: BOM trivia can alternate with whitespace and comments.
    #[test]
    fn skip_ws_and_comments_with_leading_bom() {
        for trivia in [
            "\u{FEFF}",
            "\u{FEFF} \t/* comment */\u{FEFF}-- comment\n \u{FEFF}",
        ] {
            let sql = format!("{trivia}SELECT");
            assert_eq!(&sql[skip_ws_and_comments(&sql, 0)..], "SELECT");
            assert_eq!(skip_ws_and_comments(trivia, 0), trivia.len());
        }
    }
}
