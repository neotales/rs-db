//! Sanitized translation of rusqlite and SQLite failures into [`DbError`] categories.
//!
//! Driver messages, SQL text, bound values, paths, and VFS names are never retained. Each arm
//! returns a stable category only.

use neotales_dbapi::{ConstraintKind, DbError, ErrorKind};
use rusqlite::{Error as SqliteError, ffi::ErrorCode};

fn sqlite_error(kind: ErrorKind) -> DbError {
    DbError::new(kind).with_driver("sqlite")
}

/// Maps a rusqlite error without retaining any driver text.
pub(crate) fn map_sqlite_error(error: &SqliteError) -> DbError {
    if let Some(sqlite) = error.sqlite_error() {
        #[allow(clippy::useless_conversion)] // rusqlite <0.44 uses i32, >=0.44 uses NonZero<i32>
        return map_sqlite_code(sqlite.code, i32::from(sqlite.extended_code));
    }
    match error {
        SqliteError::FromSqlConversionFailure(..)
        | SqliteError::IntegralValueOutOfRange(..)
        | SqliteError::Utf8Error(..)
        | SqliteError::InvalidColumnIndex(_)
        | SqliteError::InvalidColumnName(_)
        | SqliteError::InvalidColumnType(..)
        | SqliteError::StatementChangedRows(_) => sqlite_error(ErrorKind::Decode),
        SqliteError::InvalidParameterName(_)
        | SqliteError::InvalidParameterCount(..)
        | SqliteError::ExecuteReturnedResults
        | SqliteError::NulError(_)
        | SqliteError::InvalidPath(_)
        | SqliteError::ToSqlConversionFailure(_)
        | SqliteError::InvalidQuery
        | SqliteError::MultipleStatement
        | SqliteError::SqliteSingleThreadedMode => sqlite_error(ErrorKind::InvalidArgument),
        SqliteError::QueryReturnedNoRows => sqlite_error(ErrorKind::NoRows),
        SqliteError::QueryReturnedMoreThanOneRow => sqlite_error(ErrorKind::TooManyRows),
        _ => sqlite_error(ErrorKind::Connection),
    }
}

fn map_sqlite_code(code: ErrorCode, extended_code: i32) -> DbError {
    // Every constraint failure has primary result code 19, including the extended subcodes.
    let base = if extended_code & 0xff == 19 {
        match extended_code {
            2067 | 1555 | 2579 => DbError::constraint(ConstraintKind::Unique),
            787 => DbError::constraint(ConstraintKind::ForeignKey),
            1299 => DbError::constraint(ConstraintKind::NotNull),
            275 => DbError::constraint(ConstraintKind::Check),
            _ => DbError::new(ErrorKind::Constraint),
        }
    } else {
        let kind = match code {
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => ErrorKind::Busy,
            ErrorCode::OperationInterrupted => ErrorKind::Cancelled,
            ErrorCode::ConstraintViolation => ErrorKind::Constraint,
            ErrorCode::TooBig => ErrorKind::Overflow,
            ErrorCode::TypeMismatch => ErrorKind::Decode,
            ErrorCode::ApiMisuse | ErrorCode::ParameterOutOfRange => ErrorKind::InvalidArgument,
            ErrorCode::Unknown if extended_code & 0xff == 1 => ErrorKind::InvalidArgument,
            ErrorCode::AuthorizationForStatementDenied | ErrorCode::NoLargeFileSupport => {
                ErrorKind::Unsupported
            }
            _ => ErrorKind::Connection,
        };
        DbError::new(kind)
    };
    base.with_driver("sqlite")
        .with_numeric_code(i64::from(extended_code))
}

/// Maps a dispatched statement failure conservatively for a possible write.
///
/// A result the provider cannot establish must not become a retryable transport error. Busy and
/// constraint failures are known non-applications and keep their category; interrupted, connection,
/// timeout, and decode failures become [`ErrorKind::WriteOutcomeUnknown`].
pub(crate) fn map_write_error(error: &SqliteError) -> DbError {
    let mapped = map_sqlite_error(error);
    // `execute` on a statement with a result set (for example `INSERT ... RETURNING`) steps the
    // statement before reporting `ExecuteReturnedResults`, so the write may already have applied.
    if matches!(error, SqliteError::ExecuteReturnedResults)
        || matches!(
            mapped.kind(),
            ErrorKind::Connection | ErrorKind::Timeout | ErrorKind::Cancelled | ErrorKind::Decode
        )
    {
        mapped.with_kind(ErrorKind::WriteOutcomeUnknown)
    } else {
        mapped
    }
}

#[cfg(test)]
mod tests {
    use super::map_sqlite_code;
    use neotales_dbapi::{ConstraintKind, ErrorKind};
    use rusqlite::ffi::ErrorCode;

    #[test]
    fn sqlite_codes_preserve_driver_and_extended_code() {
        let busy = map_sqlite_code(ErrorCode::DatabaseBusy, 261);
        assert_eq!(busy.kind(), ErrorKind::Busy);
        assert_eq!(busy.driver(), Some("sqlite"));
        assert_eq!(busy.numeric_code(), Some(261));

        let unique = map_sqlite_code(ErrorCode::ConstraintViolation, 2067);
        assert_eq!(unique.kind(), ErrorKind::Constraint);
        assert_eq!(unique.constraint_kind(), Some(ConstraintKind::Unique));
        assert_eq!(unique.driver(), Some("sqlite"));
        assert_eq!(unique.numeric_code(), Some(2067));
    }
}
