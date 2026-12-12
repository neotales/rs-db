//! Dialect-specific SQL rendering rules and capability gates.

use std::fmt::Write as _;

use crate::{DbError, Dialect, ErrorKind, InvalidArgumentReason, Value, bind};

use super::ast::{BinOp, Ident, LockMode};

/// Strategy trait controlling dialect-specific SQL syntax and fail-closed feature checks.
pub trait SqlDialect: Send + Sync {
    /// Returns the [`Dialect`] enum tag for this renderer.
    fn dialect(&self) -> Dialect;

    /// Quotes a single SQL identifier according to this dialect's delimiter rules.
    fn quote_ident(&self, ident: &str) -> String;

    /// Appends a quoted identifier directly into `out`.
    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        out.push_str(&self.quote_ident(ident));
    }

    /// Formats the parameter placeholder at 1-based position `index` for `value`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if the dialect requires an explicit type (e.g.
    /// `ClickHouse` with `DbType::Untyped`, `Bool` null, or `F64` null).
    fn placeholder(&self, index: usize, value: &Value) -> Result<String, DbError>;

    /// Appends the formatted parameter placeholder directly into `out`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if the dialect rejects the parameter type.
    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        value: &Value,
    ) -> Result<(), DbError> {
        out.push_str(&self.placeholder(index, value)?);
        Ok(())
    }

    /// Whether `ILIKE` is natively supported (`LOWER(lhs) LIKE LOWER(rhs)` otherwise).
    fn supports_ilike(&self) -> bool {
        false
    }

    /// Whether `RETURNING ...` is supported on `INSERT`/`DELETE`.
    fn supports_returning(&self) -> bool {
        false
    }

    /// Whether `RETURNING ...` is supported specifically on `UPDATE`.
    fn supports_update_returning(&self) -> bool {
        self.supports_returning()
    }

    /// Whether `ORDER BY ... NULLS FIRST | LAST` is natively supported.
    fn supports_nulls_order(&self) -> bool {
        false
    }

    /// Whether PostgreSQL/SQLite-style `ON CONFLICT (...)` clauses are supported.
    fn supports_on_conflict(&self) -> bool {
        false
    }

    /// Whether MySQL/MariaDB-style untargeted `INSERT IGNORE` / `ON DUPLICATE KEY UPDATE` is supported.
    fn supports_mysql_upsert(&self) -> bool {
        false
    }

    /// Appends a reference to the rejected/incoming row column for upsert updates.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if upsert column references are not supported.
    fn write_excluded_column(&self, out: &mut String, col: &str) -> Result<(), DbError> {
        if self.supports_on_conflict() {
            self.write_quoted_ident(out, "excluded");
            out.push('.');
            self.write_quoted_ident(out, col);
            Ok(())
        } else if self.supports_mysql_upsert() {
            out.push_str("VALUES(");
            self.write_quoted_ident(out, col);
            out.push(')');
            Ok(())
        } else {
            Err(DbError::new(ErrorKind::Unsupported))
        }
    }

    /// Whether `SELECT` row locking (`FOR UPDATE`, `FOR SHARE`, etc.) is supported.
    fn supports_lock(&self, _mode: LockMode) -> bool {
        false
    }

    /// Whether standard `UPDATE` and `DELETE` DML statements are supported.
    fn supports_update_delete(&self) -> bool {
        true
    }

    /// Whether `UPDATE` / `DELETE` accept `table AS alias` target syntax directly.
    fn supports_update_delete_alias(&self) -> bool {
        true
    }

    /// Whether `WITH RECURSIVE` syntax is supported.
    fn supports_with_recursive(&self) -> bool {
        true
    }

    /// Whether compound `SELECT` set-operation branches should be parenthesized `(SELECT ...) UNION (...)`.
    fn supports_compound_parens(&self) -> bool {
        true
    }

    /// Whether `FULL OUTER JOIN` is supported.
    fn supports_full_join(&self) -> bool {
        true
    }

    /// Whether `TOP (n)` should be placed right after `SELECT [DISTINCT]` when `offset` is `None`.
    fn uses_select_top(&self) -> bool {
        false
    }

    /// Formats a bitwise binary operator (`BitAnd`, `BitOr`, `BitXor`, `Shl`, `Shr`).
    ///
    /// Returns `Some(func_name)` when rendered as a two-argument SQL function (e.g. `ClickHouse`),
    /// or `None` when rendered with standard infix operator tokens (`&`, `|`, `^`, `<<`, `>>`).
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if the bitwise operation is unsupported in this dialect.
    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        let _ = op;
        Ok(None)
    }

    /// Appends the dialect-specific `LIMIT`/`OFFSET` (or `OFFSET ... FETCH NEXT ...`) clause.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if the dialect cannot represent the requested clause
    /// (for example MSSQL `OFFSET` without `ORDER BY`, or MySQL `OFFSET` without `LIMIT`).
    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        has_order_by: bool,
    ) -> Result<(), DbError> {
        let _ = has_order_by;
        if let Some(limit) = limit {
            let _ = write!(out, " LIMIT {limit}");
        }
        if let Some(offset) = offset {
            let _ = write!(out, " OFFSET {offset}");
        }
        Ok(())
    }

    /// Renders a [`LockMode`] suffix if supported.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Unsupported`] if locking is unsupported in this dialect.
    fn write_lock(&self, out: &mut String, mode: LockMode) -> Result<(), DbError> {
        if !self.supports_lock(mode) {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let clause = match mode {
            LockMode::ForUpdate => " FOR UPDATE",
            LockMode::ForShare => " FOR SHARE",
            LockMode::ForUpdateSkipLocked => " FOR UPDATE SKIP LOCKED",
            LockMode::ForUpdateNoWait => " FOR UPDATE NOWAIT",
        };
        out.push_str(clause);
        Ok(())
    }
}

/// Returns the built-in [`SqlDialect`] renderer for `dialect`.
#[must_use]
pub const fn dialect_for(dialect: Dialect) -> &'static dyn SqlDialect {
    match dialect {
        Dialect::Sqlite => &SqliteDialect,
        Dialect::Postgres => &PostgresDialect,
        Dialect::MySql => &MySqlDialect,
        Dialect::MariaDb => &MariaDbDialect,
        Dialect::Mssql => &MssqlDialect,
        Dialect::ClickHouse => &ClickHouseDialect,
        Dialect::LibSql => &LibSqlDialect,
        Dialect::D1 => &D1Dialect,
    }
}

fn push_quoted_with(out: &mut String, ident: &str, quote: char) {
    out.push(quote);
    for ch in ident.chars() {
        if ch == quote {
            out.push(quote);
        }
        out.push(ch);
    }
    out.push(quote);
}

fn quote_with(ident: &str, quote: char) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    push_quoted_with(&mut out, ident, quote);
    out
}

fn push_quoted_brackets(out: &mut String, ident: &str) {
    out.push('[');
    for ch in ident.chars() {
        if ch == ']' {
            out.push(']');
        }
        out.push(ch);
    }
    out.push(']');
}

fn quote_brackets(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    push_quoted_brackets(&mut out, ident);
    out
}

fn push_quoted_clickhouse(out: &mut String, ident: &str) {
    out.push('`');
    for ch in ident.chars() {
        if ch == '\\' {
            out.push_str("\\\\");
        } else if ch == '`' {
            out.push_str("\\`");
        } else {
            out.push(ch);
        }
    }
    out.push('`');
}

/// SQLite SQL dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct SqliteDialect;

impl SqlDialect for SqliteDialect {
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }

    fn quote_ident(&self, ident: &str) -> String {
        quote_with(ident, '"')
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_with(out, ident, '"');
    }

    fn placeholder(&self, _index: usize, _value: &Value) -> Result<String, DbError> {
        Ok("?".to_owned())
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        _index: usize,
        _value: &Value,
    ) -> Result<(), DbError> {
        out.push('?');
        Ok(())
    }

    fn supports_returning(&self) -> bool {
        true
    }

    fn supports_nulls_order(&self) -> bool {
        true
    }

    fn supports_on_conflict(&self) -> bool {
        true
    }

    fn supports_compound_parens(&self) -> bool {
        false
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        match op {
            BinOp::BitXor => Err(DbError::new(ErrorKind::Unsupported)),
            _ => Ok(None),
        }
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        _has_order_by: bool,
    ) -> Result<(), DbError> {
        match (limit, offset) {
            (Some(l), Some(o)) => {
                let _ = write!(out, " LIMIT {l} OFFSET {o}");
            }
            (Some(l), None) => {
                let _ = write!(out, " LIMIT {l}");
            }
            (None, Some(o)) => {
                let _ = write!(out, " LIMIT -1 OFFSET {o}");
            }
            (None, None) => {}
        }
        Ok(())
    }
}

/// PostgreSQL SQL dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct PostgresDialect;

impl SqlDialect for PostgresDialect {
    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    fn quote_ident(&self, ident: &str) -> String {
        quote_with(ident, '"')
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_with(out, ident, '"');
    }

    fn placeholder(&self, index: usize, _value: &Value) -> Result<String, DbError> {
        Ok(format!("${index}"))
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        _value: &Value,
    ) -> Result<(), DbError> {
        let _ = write!(out, "${index}");
        Ok(())
    }

    fn supports_ilike(&self) -> bool {
        true
    }

    fn supports_returning(&self) -> bool {
        true
    }

    fn supports_nulls_order(&self) -> bool {
        true
    }

    fn supports_on_conflict(&self) -> bool {
        true
    }

    fn supports_lock(&self, _mode: LockMode) -> bool {
        true
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        // PostgreSQL uses `#` for bitwise XOR rather than `^` (which is exponentiation).
        match op {
            BinOp::BitXor => Err(DbError::new(ErrorKind::Unsupported)),
            _ => Ok(None),
        }
    }
}

/// `MySQL` SQL dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct MySqlDialect;

impl SqlDialect for MySqlDialect {
    fn dialect(&self) -> Dialect {
        Dialect::MySql
    }

    fn quote_ident(&self, ident: &str) -> String {
        quote_with(ident, '`')
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_with(out, ident, '`');
    }

    fn placeholder(&self, _index: usize, _value: &Value) -> Result<String, DbError> {
        Ok("?".to_owned())
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        _index: usize,
        _value: &Value,
    ) -> Result<(), DbError> {
        out.push('?');
        Ok(())
    }

    fn supports_mysql_upsert(&self) -> bool {
        true
    }

    fn supports_lock(&self, _mode: LockMode) -> bool {
        true
    }

    fn supports_full_join(&self) -> bool {
        false
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        _has_order_by: bool,
    ) -> Result<(), DbError> {
        match (limit, offset) {
            (Some(l), Some(o)) => {
                let _ = write!(out, " LIMIT {l} OFFSET {o}");
                Ok(())
            }
            (Some(l), None) => {
                let _ = write!(out, " LIMIT {l}");
                Ok(())
            }
            (None, Some(_)) => Err(DbError::new(ErrorKind::Unsupported)),
            (None, None) => Ok(()),
        }
    }
}

/// `MariaDB` SQL dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct MariaDbDialect;

impl SqlDialect for MariaDbDialect {
    fn dialect(&self) -> Dialect {
        Dialect::MariaDb
    }

    fn quote_ident(&self, ident: &str) -> String {
        quote_with(ident, '`')
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_with(out, ident, '`');
    }

    fn placeholder(&self, _index: usize, _value: &Value) -> Result<String, DbError> {
        Ok("?".to_owned())
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        _index: usize,
        _value: &Value,
    ) -> Result<(), DbError> {
        out.push('?');
        Ok(())
    }

    fn supports_returning(&self) -> bool {
        true
    }

    fn supports_update_returning(&self) -> bool {
        false
    }

    fn supports_mysql_upsert(&self) -> bool {
        true
    }

    fn supports_lock(&self, _mode: LockMode) -> bool {
        true
    }

    fn supports_full_join(&self) -> bool {
        false
    }

    fn write_lock(&self, out: &mut String, mode: LockMode) -> Result<(), DbError> {
        let clause = match mode {
            LockMode::ForUpdate => " FOR UPDATE",
            LockMode::ForShare => " LOCK IN SHARE MODE",
            LockMode::ForUpdateSkipLocked => " FOR UPDATE SKIP LOCKED",
            LockMode::ForUpdateNoWait => " FOR UPDATE NOWAIT",
        };
        out.push_str(clause);
        Ok(())
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        has_order_by: bool,
    ) -> Result<(), DbError> {
        MySqlDialect.write_limit_offset(out, limit, offset, has_order_by)
    }
}

/// Microsoft SQL Server (T-SQL) dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct MssqlDialect;

impl SqlDialect for MssqlDialect {
    fn supports_update_returning(&self) -> bool {
        true
    }

    fn dialect(&self) -> Dialect {
        Dialect::Mssql
    }

    fn quote_ident(&self, ident: &str) -> String {
        quote_brackets(ident)
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_brackets(out, ident);
    }

    fn placeholder(&self, index: usize, _value: &Value) -> Result<String, DbError> {
        Ok(format!("@P{index}"))
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        _value: &Value,
    ) -> Result<(), DbError> {
        let _ = write!(out, "@P{index}");
        Ok(())
    }

    fn uses_select_top(&self) -> bool {
        true
    }

    fn supports_with_recursive(&self) -> bool {
        false
    }

    fn supports_update_delete_alias(&self) -> bool {
        false
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        match op {
            BinOp::Shl | BinOp::Shr => Err(DbError::new(ErrorKind::Unsupported)),
            _ => Ok(None),
        }
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        has_order_by: bool,
    ) -> Result<(), DbError> {
        match (limit, offset) {
            (_, Some(off)) => {
                if !has_order_by {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                let _ = write!(out, " OFFSET {off} ROWS");
                if let Some(lim) = limit {
                    let _ = write!(out, " FETCH NEXT {lim} ROWS ONLY");
                }
                Ok(())
            }
            (Some(_) | None, None) => Ok(()),
        }
    }
}

/// `ClickHouse` SQL dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct ClickHouseDialect;

impl SqlDialect for ClickHouseDialect {
    fn dialect(&self) -> Dialect {
        Dialect::ClickHouse
    }

    fn quote_ident(&self, ident: &str) -> String {
        let mut out = String::with_capacity(ident.len() + 2);
        push_quoted_clickhouse(&mut out, ident);
        out
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        push_quoted_clickhouse(out, ident);
    }

    fn placeholder(&self, index: usize, value: &Value) -> Result<String, DbError> {
        let mut out = String::with_capacity(24);
        self.write_placeholder(&mut out, index, value)?;
        Ok(out)
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        value: &Value,
    ) -> Result<(), DbError> {
        let ch_type = bind::clickhouse_value_type(value)?;
        let _ = write!(out, "{{p{index}:{ch_type}}}");
        Ok(())
    }

    fn supports_ilike(&self) -> bool {
        true
    }

    fn supports_nulls_order(&self) -> bool {
        true
    }

    fn supports_update_delete(&self) -> bool {
        false
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        let name = match op {
            BinOp::BitAnd => "bitAnd",
            BinOp::BitOr => "bitOr",
            BinOp::BitXor => "bitXor",
            BinOp::Shl => "bitShiftLeft",
            BinOp::Shr => "bitShiftRight",
            _ => return Ok(None),
        };
        Ok(Some(name))
    }
}

/// libSQL / Turso dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct LibSqlDialect;

impl SqlDialect for LibSqlDialect {
    fn dialect(&self) -> Dialect {
        Dialect::LibSql
    }

    fn quote_ident(&self, ident: &str) -> String {
        SqliteDialect.quote_ident(ident)
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        SqliteDialect.write_quoted_ident(out, ident);
    }

    fn placeholder(&self, index: usize, value: &Value) -> Result<String, DbError> {
        SqliteDialect.placeholder(index, value)
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        value: &Value,
    ) -> Result<(), DbError> {
        SqliteDialect.write_placeholder(out, index, value)
    }

    fn supports_returning(&self) -> bool {
        SqliteDialect.supports_returning()
    }

    fn supports_nulls_order(&self) -> bool {
        SqliteDialect.supports_nulls_order()
    }

    fn supports_on_conflict(&self) -> bool {
        SqliteDialect.supports_on_conflict()
    }

    fn supports_compound_parens(&self) -> bool {
        SqliteDialect.supports_compound_parens()
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        SqliteDialect.bitwise_style(op)
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        has_order_by: bool,
    ) -> Result<(), DbError> {
        SqliteDialect.write_limit_offset(out, limit, offset, has_order_by)
    }
}

/// Cloudflare D1 dialect renderer.
#[derive(Clone, Copy, Debug, Default)]
pub struct D1Dialect;

impl SqlDialect for D1Dialect {
    fn dialect(&self) -> Dialect {
        Dialect::D1
    }

    fn quote_ident(&self, ident: &str) -> String {
        SqliteDialect.quote_ident(ident)
    }

    fn write_quoted_ident(&self, out: &mut String, ident: &str) {
        SqliteDialect.write_quoted_ident(out, ident);
    }

    fn placeholder(&self, index: usize, value: &Value) -> Result<String, DbError> {
        SqliteDialect.placeholder(index, value)
    }

    fn write_placeholder(
        &self,
        out: &mut String,
        index: usize,
        value: &Value,
    ) -> Result<(), DbError> {
        SqliteDialect.write_placeholder(out, index, value)
    }

    fn supports_returning(&self) -> bool {
        SqliteDialect.supports_returning()
    }

    fn supports_nulls_order(&self) -> bool {
        SqliteDialect.supports_nulls_order()
    }

    fn supports_on_conflict(&self) -> bool {
        SqliteDialect.supports_on_conflict()
    }

    fn supports_compound_parens(&self) -> bool {
        SqliteDialect.supports_compound_parens()
    }

    fn bitwise_style(&self, op: BinOp) -> Result<Option<&'static str>, DbError> {
        SqliteDialect.bitwise_style(op)
    }

    fn write_limit_offset(
        &self,
        out: &mut String,
        limit: Option<u64>,
        offset: Option<u64>,
        has_order_by: bool,
    ) -> Result<(), DbError> {
        SqliteDialect.write_limit_offset(out, limit, offset, has_order_by)
    }
}

/// Builds `(savepoint_sql, release_sql, rollback_to_sql)` for a validated savepoint identifier.
///
/// # Errors
/// Returns [`ErrorKind::Unsupported`] when `dialect` does not support SQL savepoints, or
/// [`ErrorKind::InvalidArgument`] if `name` fails identifier validation.
pub fn savepoint_statements(
    dialect: Dialect,
    name: &Ident,
) -> Result<(String, Option<String>, String), DbError> {
    if !dialect.supports_savepoints() {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let max_len = match dialect {
        Dialect::Postgres => 63,
        Dialect::MySql | Dialect::MariaDb => 64,
        Dialect::Mssql => 32,
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 | Dialect::ClickHouse => 128,
    };
    if !Ident::is_valid_name(name.as_str()) || name.as_str().len() > max_len {
        return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
    }
    let quoted = dialect_for(dialect).quote_ident(name.as_str());
    match dialect {
        Dialect::Mssql => Ok((
            format!("SAVE TRANSACTION {quoted}"),
            None,
            format!("ROLLBACK TRANSACTION {quoted}"),
        )),
        _ => Ok((
            format!("SAVEPOINT {quoted}"),
            Some(format!("RELEASE SAVEPOINT {quoted}")),
            format!("ROLLBACK TO SAVEPOINT {quoted}"),
        )),
    }
}
