//! Conservative lexical validation for explicitly trusted native scripts.
use crate::{DbError, Dialect, ErrorKind};

/// Validates native SQLite-family or PostgreSQL scripts without splitting routine bodies.
///
/// This is a fail-closed lexical gate, not semantic SQL validation. Transaction management,
/// session directives and indirect execution are forbidden. Providers must still enforce their
/// connection and transaction policy at dispatch.
///
/// # Errors
/// Returns `InvalidArgument` for empty, malformed, or forbidden native SQL.
pub fn preflight(sql: &str, dialect: Dialect) -> Result<(), DbError> {
    tokens(sql, dialect)
}

/// Checks lexical completeness and returns a safe composable native unit.
pub(crate) fn terminate(sql: &str, dialect: Dialect) -> Result<String, DbError> {
    tokens(sql, dialect)?;
    // A newline ends trailing -- comments before adding the native terminator.
    Ok(format!("{sql}\n;"))
}

// Keep lexical state transitions together so quote/comment handling remains auditable.
#[allow(clippy::too_many_lines)]
fn tokens(sql: &str, dialect: Dialect) -> Result<(), DbError> {
    let invalid = || DbError::new(ErrorKind::InvalidArgument);
    if sql.trim().is_empty() || sql.contains('\0') {
        return Err(invalid());
    }
    let b = sql.as_bytes();
    let mut i = 0;
    let mut words = [""; 4];
    let mut word_count = 0usize;
    let mut module = false;
    let mut body_depth = 0usize;
    let mut code = false;
    while i < b.len() {
        match b[i] {
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-')
                && (!matches!(dialect, Dialect::MySql | Dialect::MariaDb)
                    || b.get(i + 2)
                        .is_some_and(|c| c.is_ascii_whitespace() || c.is_ascii_control())) =>
            {
                i += 2;
                while i < b.len()
                    && b[i] != b'\n'
                    && !(b[i] == b'\r' && matches!(dialect, Dialect::Postgres | Dialect::Mssql))
                {
                    i += 1;
                }
            }
            b'#' if matches!(dialect, Dialect::MySql | Dialect::MariaDb) => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'/') && dialect == Dialect::ClickHouse => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                if matches!(dialect, Dialect::MySql | Dialect::MariaDb)
                    && (b.get(i + 2) == Some(&b'!')
                        || (matches!(b.get(i + 2), Some(b'M' | b'm'))
                            && b.get(i + 3) == Some(&b'!')))
                {
                    return Err(invalid());
                }
                i += 2;
                let mut depth = 1;
                while i < b.len() && depth > 0 {
                    if b.get(i..i + 2) == Some(b"/*")
                        && matches!(dialect, Dialect::Postgres | Dialect::Mssql)
                    {
                        depth += 1;
                        i += 2;
                    } else if b.get(i..i + 2) == Some(b"*/") {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth != 0 {
                    return Err(invalid());
                }
            }
            quote @ (b'\'' | b'"' | b'`' | b'[')
                if quote == b'\''
                    || quote == b'"'
                    || (quote == b'`'
                        && matches!(
                            dialect,
                            Dialect::Sqlite
                                | Dialect::LibSql
                                | Dialect::D1
                                | Dialect::MySql
                                | Dialect::MariaDb
                                | Dialect::ClickHouse
                        ))
                    || (quote == b'['
                        && matches!(
                            dialect,
                            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 | Dialect::Mssql
                        )) =>
            {
                code = true;
                let close = if quote == b'[' { b']' } else { quote };
                let scan = |escape: bool| -> Option<usize> {
                    let mut pos = i + 1;
                    while pos < b.len() {
                        if escape && b[pos] == b'\\' {
                            pos = pos.checked_add(2)?;
                        } else if b[pos] == close {
                            pos += 1;
                            if b.get(pos) == Some(&close)
                                && (close != b']' || dialect == Dialect::Mssql)
                            {
                                pos += 1;
                            } else {
                                return Some(pos);
                            }
                        } else {
                            pos += 1;
                        }
                    }
                    None
                };
                // PostgreSQL E strings always use backslash escapes; an E embedded in
                // an identifier is not a prefix (including non-ASCII identifiers).
                let pg_escape = dialect == Dialect::Postgres
                    && quote == b'\''
                    && matches!(i.checked_sub(1).and_then(|n| b.get(n)), Some(b'E' | b'e'))
                    && i.checked_sub(2).and_then(|n| b.get(n)).is_none_or(|byte| {
                        !byte.is_ascii_alphanumeric()
                            && *byte != b'_'
                            && *byte != b'$'
                            && *byte < 0x80
                    });
                let dependent = (matches!(dialect, Dialect::MySql | Dialect::MariaDb)
                    && matches!(quote, b'\'' | b'"'))
                    || (dialect == Dialect::Postgres && quote == b'\'' && !pg_escape);
                i = if dependent {
                    match (scan(false), scan(true)) {
                        (Some(a), Some(b)) if a == b => a,
                        _ => return Err(invalid()),
                    }
                } else {
                    scan(
                        pg_escape
                            || (dialect == Dialect::ClickHouse
                                && matches!(quote, b'\'' | b'"' | b'`')),
                    )
                    .ok_or_else(invalid)?
                };
            }
            b'$' if dialect == Dialect::Postgres => {
                let start = i;
                i += 1;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                if b.get(i) != Some(&b'$') {
                    return Err(invalid());
                }
                i += 1;
                let delimiter = &sql[start..i];
                let end = sql[i..].find(delimiter).ok_or_else(invalid)?;
                i += end + delimiter.len();
                code = true;
            }
            b';' => {
                if !module || body_depth == 0 {
                    word_count = 0;
                    module = false;
                }
                i += 1;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                i += 1;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                let is = |candidate: &str| word.eq_ignore_ascii_case(candidate);
                code = true;
                if word_count == 0
                    && [
                        "BEGIN",
                        "END",
                        "COMMIT",
                        "ROLLBACK",
                        "SAVEPOINT",
                        "RELEASE",
                        "START",
                        "SET",
                        "RESET",
                        "DISCARD",
                        "ATTACH",
                        "DETACH",
                        "VACUUM",
                        "EXEC",
                        "EXECUTE",
                        "CALL",
                        "DO",
                        "COPY",
                        "DELIMITER",
                        "LOCK",
                        "UNLOCK",
                        "PREPARE",
                        "DEALLOCATE",
                    ]
                    .iter()
                    .any(|w| is(w))
                {
                    return Err(invalid());
                }
                if [
                    "COMMIT",
                    "ROLLBACK",
                    "ABORT",
                    "SAVEPOINT",
                    "LOAD_EXTENSION",
                    "DELIMITER",
                    "SET_CONFIG",
                    "CONCURRENTLY",
                ]
                .iter()
                .any(|w| is(w))
                {
                    return Err(invalid());
                }
                if word
                    .get(..12)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("PG_ADVISORY_"))
                {
                    return Err(invalid());
                }
                if is("PRAGMA") {
                    return Err(invalid());
                }
                let prefix = &words[..word_count.min(words.len())];
                let matches_prefix = |expected: &[&str]| {
                    prefix.len() == expected.len()
                        && prefix
                            .iter()
                            .zip(expected)
                            .all(|(a, b)| a.eq_ignore_ascii_case(b))
                };
                if (matches_prefix(&["CREATE"])
                    || matches_prefix(&["CREATE", "OR", "REPLACE"])
                    || matches_prefix(&["CREATE", "OR", "ALTER"])
                    || matches_prefix(&["CREATE", "TEMP"])
                    || matches_prefix(&["CREATE", "TEMPORARY"]))
                    && ["TRIGGER", "FUNCTION", "PROCEDURE", "PROC"]
                        .iter()
                        .any(|w| is(w))
                {
                    module = true;
                }
                if module {
                    if is("BEGIN") || is("CASE") {
                        body_depth += 1;
                    }
                    if is("END") {
                        body_depth = body_depth.saturating_sub(1);
                    }
                }
                if word_count < words.len() {
                    words[word_count] = word;
                }
                word_count = word_count.saturating_add(1);
            }
            _ => {
                code = true;
                i += 1;
            }
        }
    }
    if !code || body_depth != 0 {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_security_regressions() {
        for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
            assert!(preflight("PRAGMA foreign_keys=OFF", dialect).is_err());
            assert!(preflight("SELECT 1; -- '\r\nCOMMIT", dialect).is_err());
        }
        for sql in [
            "ABORT",
            "SELECT 1; ABORT WORK",
            "PREPARE p AS SELECT 1",
            "DEALLOCATE p",
        ] {
            assert!(preflight(sql, Dialect::Postgres).is_err(), "{sql}");
        }
        for dialect in [Dialect::MySql, Dialect::MariaDb] {
            for sql in [
                "SELECT 1 /*! COMMIT */",
                "SELECT 1 /*M! COMMIT */",
                "SELECT 1--1; COMMIT",
            ] {
                assert!(preflight(sql, dialect).is_err(), "{sql}");
            }
        }
    }

    #[test]
    fn dialect_comment_and_quote_boundaries() {
        for dialect in [
            Dialect::Sqlite,
            Dialect::LibSql,
            Dialect::D1,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::ClickHouse,
        ] {
            assert!(preflight("SELECT 1 -- '\r\n; COMMIT", dialect).is_err());
            assert!(preflight("SELECT 1 -- '\rignored\n; SELECT 2", dialect).is_ok());
        }
        for dialect in [Dialect::Postgres, Dialect::Mssql] {
            assert!(preflight("SELECT 1 -- comment\r; COMMIT", dialect).is_err());
        }
        for dialect in [Dialect::MySql, Dialect::MariaDb] {
            assert!(preflight("SELECT 1 # '\n; COMMIT", dialect).is_err());
            assert!(preflight("SELECT 1 -- comment\n; SELECT 2", dialect).is_ok());
            assert!(preflight("SELECT 'a\\'b'; COMMIT", dialect).is_err());
            assert!(preflight("SELECT 1 /*m! COMMIT */", dialect).is_err());
        }
        assert!(preflight("SELECT 1 // '\n; COMMIT", Dialect::ClickHouse).is_err());
        for dialect in [
            Dialect::Postgres,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::ClickHouse,
        ] {
            assert!(preflight("SELECT [1; COMMIT", dialect).is_err());
        }
        assert!(preflight("SELECT [COMMIT]", Dialect::Sqlite).is_ok());
        assert!(preflight("SELECT 'safe'; SELECT 2", Dialect::Postgres).is_ok());
        assert!(
            preflight(
                "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; END;",
                Dialect::Sqlite
            )
            .is_ok()
        );
    }

    #[test]
    fn escaped_delimiters_follow_dialect_rules() {
        assert!(preflight(r"SELECT E'a\'b'", Dialect::Postgres).is_ok());
        assert!(preflight(r"SELECT e'a\'b'; COMMIT", Dialect::Postgres).is_err());
        assert!(preflight(r"SELECT E'a\'", Dialect::Postgres).is_err());
        for sql in [r"SELECT 'a\'b'", r"SELECT nameE'a\'b'", r"SELECT éE'a\'b'"] {
            assert!(preflight(sql, Dialect::Postgres).is_err(), "{sql}");
        }
        assert!(preflight(r"SELECT `a\`b`", Dialect::ClickHouse).is_ok());
        assert!(preflight(r"SELECT `a\`b`; COMMIT", Dialect::ClickHouse).is_err());
        assert!(preflight(r"SELECT `a\`", Dialect::ClickHouse).is_err());
    }
}
