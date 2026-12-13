//! Portable CHECK expressions. Helpers do not imply column nullability.

use std::fmt::Write as _;

use crate::query::dialect::dialect_for;
use crate::query::render::write_ddl_string_literal;
use crate::query::{Expr, IntoIdent};
use crate::{DbError, Dialect, ErrorKind};

/// Storage interpretation for length checks.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Storage {
    /// Binary byte count.
    Binary,
    /// Text byte count, except MSSQL NVARCHAR uses UTF-16 code units.
    Text,
}

/// Inclusive length constraint.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Length {
    /// Exactly this length.
    Exact(u32),
    /// At most this length.
    AtMost(u32),
    /// Inclusive bounds; reversed bounds are invalid.
    Between {
        /// Lower bound.
        min: u32,
        /// Upper bound.
        max: u32,
    },
}

const DIALECTS: [Dialect; 7] = [
    Dialect::Sqlite,
    Dialect::LibSql,
    Dialect::D1,
    Dialect::Postgres,
    Dialect::MySql,
    Dialect::MariaDb,
    Dialect::Mssql,
];

/// Checks a binary/text length. `ClickHouse` is unsupported; invalid bounds fail at render.
#[must_use]
pub fn byte_len(column: impl IntoIdent, storage: Storage, length: Length) -> Expr {
    let column = match column.into_ident() {
        Ok(column) => column,
        Err(error) => return Expr::Invalid(error),
    };
    if matches!(length, Length::Between { min, max } if min > max) {
        return Expr::Invalid(DbError::new(ErrorKind::InvalidArgument));
    }
    Expr::by_dialect(
        None,
        DIALECTS
            .into_iter()
            .map(|dialect| {
                let column = dialect_for(dialect).quote_ident(column.as_str());
                let sql = match dialect {
                    Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => match storage {
                        Storage::Binary => format!("length({column})"),
                        Storage::Text => format!("length(CAST({column} AS BLOB))"),
                    },
                    Dialect::Mssql => match storage {
                        Storage::Binary => format!("DATALENGTH({column})"),
                        Storage::Text => format!("(DATALENGTH({column}) / 2)"),
                    },
                    _ => format!("octet_length({column})"),
                };
                let subject = Expr::raw(sql, vec![]);
                let test = match length {
                    Length::Exact(count) => subject.eq(i64::from(count)),
                    Length::AtMost(count) => subject.le(i64::from(count)),
                    Length::Between { min, max } => subject.between(i64::from(min), i64::from(max)),
                };
                (dialect, test)
            })
            .collect(),
    )
}

/// Allows NULL or the specified length. Use NOT NULL separately when required.
#[must_use]
pub fn nullable_byte_len(column: impl IntoIdent, storage: Storage, length: Length) -> Expr {
    match column.into_ident() {
        Ok(column) => crate::query::prelude::col(&column)
            .is_null()
            .or(byte_len(column, storage, length)),
        Err(error) => Expr::Invalid(error),
    }
}

/// Encodes 1..=65,535 bytes as dialect-specific binary SQL, without changing value literals.
#[must_use]
pub fn hex(bytes: &[u8]) -> Expr {
    if bytes.is_empty() || bytes.len() > 65_535 {
        return Expr::Invalid(DbError::new(ErrorKind::InvalidArgument));
    }
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(encoded, "{byte:02x}");
    }
    Expr::by_dialect(
        None,
        DIALECTS
            .into_iter()
            .map(|dialect| {
                let sql = match dialect {
                    Dialect::Postgres => format!("decode('{encoded}','hex')"),
                    Dialect::Mssql => format!("0x{encoded}"),
                    _ => format!("X'{encoded}'"),
                };
                (dialect, Expr::raw(sql, vec![]))
            })
            .collect(),
    )
}

/// Encodes 1..=65,535 zero bytes; validates the count before allocation.
#[must_use]
pub fn zero_bytes(count: u32) -> Expr {
    if !(1..=65_535).contains(&count) {
        return Expr::Invalid(DbError::new(ErrorKind::InvalidArgument));
    }
    hex(&vec![0; count as usize])
}

/// Builds a SQLite GLOB or PostgreSQL regex without translation.
///
/// Returns `None` for MySQL/MariaDB/MSSQL so callers can explicitly omit or replace the check.
///
/// # Errors
/// Rejects invalid identifiers and NUL patterns; `ClickHouse` is unsupported.
pub fn pattern(
    dialect: Dialect,
    column: impl IntoIdent,
    sqlite_glob: &str,
    postgres_regex: &str,
) -> Result<Option<Expr>, DbError> {
    let column = column.into_ident()?;
    if sqlite_glob.contains('\0') || postgres_regex.contains('\0') {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let (operator, pattern) = match dialect {
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => ("GLOB", sqlite_glob),
        Dialect::Postgres => ("~", postgres_regex),
        Dialect::MySql | Dialect::MariaDb | Dialect::Mssql => return Ok(None),
        Dialect::ClickHouse => return Err(DbError::new(ErrorKind::Unsupported)),
    };
    let mut literal = String::new();
    write_ddl_string_literal(&mut literal, dialect, pattern)?;
    let expression = Expr::raw(
        format!(
            "{} {operator} {literal}",
            dialect_for(dialect).quote_ident(column.as_str())
        ),
        vec![],
    );
    Ok(Some(Expr::by_dialect(None, vec![(dialect, expression)])))
}
