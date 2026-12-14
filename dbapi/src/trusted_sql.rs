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

/// Rejects SQLite connection directives and extension-loading calls in executable SQL tokens.
///
/// Directives are recognized at statement boundaries, including after `EXPLAIN` prefixes.
/// Parenthesized names are treated as calls
/// except for recognized `CREATE TABLE` and `INSERT`/`REPLACE INTO` targets. Other non-call
/// contexts may be conservatively rejected. This is not SQL semantic analysis.
///
/// # Errors
/// Returns `InvalidArgument` if a forbidden directive token or extension-loading call is present.
#[doc(hidden)]
pub fn reject_sqlite_directives(sql: &str) -> Result<(), DbError> {
    sqlite_directives(sql, true)
}

#[derive(Clone, Copy)]
enum SqlitePrefix {
    Start,
    AfterExplain,
    AfterExplainQuery,
    AfterExplainQueryPlan,
    Body,
}

#[allow(clippy::too_many_lines)]
fn sqlite_directives(sql: &str, quoted_calls: bool) -> Result<(), DbError> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut prefix = SqlitePrefix::Start;
    let mut create = false;
    let mut insert = false;
    let mut table_target = false;
    while i < bytes.len() {
        match bytes[i] {
            0xEF if is_sqlite_bom(bytes, i) => i += 3,
            quote @ (b'\'' | b'"' | b'`' | b'[') => {
                let close = if bytes[i] == b'[' { b']' } else { bytes[i] };
                let start = i + 1;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == close {
                        if bytes.get(i + 1) == Some(&close) && close != b']' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                // SQLite accepts quoted identifiers as function names. A quoted
                // load_extension call is executable, unlike its appearance in text.
                let mut next = i;
                skip_sqlite_trivia(bytes, &mut next);
                if quoted_calls
                    && !table_target
                    && quote != b'\''
                    && bytes
                        .get(start..i.saturating_sub(1))
                        .is_some_and(|name| name.eq_ignore_ascii_case(b"load_extension"))
                    && bytes.get(next) == Some(&b'(')
                {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                if table_target && bytes.get(next) != Some(&b'.') {
                    table_target = false;
                }
                prefix = SqlitePrefix::Body;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && bytes.get(i..i + 2) != Some(b"*/") {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' || !byte.is_ascii() => {
                let start = i;
                i += 1;
                while bytes.get(i).is_some_and(|b| {
                    b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$' || !b.is_ascii()
                }) {
                    i += 1;
                }
                let word = &bytes[start..i];
                let command_start = matches!(
                    prefix,
                    SqlitePrefix::Start
                        | SqlitePrefix::AfterExplain
                        | SqlitePrefix::AfterExplainQueryPlan
                );
                if command_start
                    && [b"pragma".as_slice(), b"attach", b"detach"]
                        .iter()
                        .any(|directive| word.eq_ignore_ascii_case(directive))
                {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                let mut next = i;
                skip_sqlite_trivia(bytes, &mut next);
                if !table_target
                    && word.eq_ignore_ascii_case(b"load_extension")
                    && bytes.get(next) == Some(&b'(')
                {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                if table_target {
                    if ![b"if".as_slice(), b"not", b"exists"]
                        .iter()
                        .any(|modifier| word.eq_ignore_ascii_case(modifier))
                        && bytes.get(next) != Some(&b'.')
                    {
                        table_target = false;
                    }
                } else if (create && word.eq_ignore_ascii_case(b"table"))
                    || (insert && word.eq_ignore_ascii_case(b"into"))
                {
                    table_target = true;
                    create = false;
                    insert = false;
                } else if command_start {
                    create = word.eq_ignore_ascii_case(b"create");
                    insert = word.eq_ignore_ascii_case(b"insert")
                        || word.eq_ignore_ascii_case(b"replace");
                } else if word.eq_ignore_ascii_case(b"select") {
                    create = false;
                    insert = false;
                }
                prefix = match prefix {
                    SqlitePrefix::Start if word.eq_ignore_ascii_case(b"explain") => {
                        SqlitePrefix::AfterExplain
                    }
                    SqlitePrefix::AfterExplain if word.eq_ignore_ascii_case(b"query") => {
                        SqlitePrefix::AfterExplainQuery
                    }
                    SqlitePrefix::AfterExplainQuery if word.eq_ignore_ascii_case(b"plan") => {
                        SqlitePrefix::AfterExplainQueryPlan
                    }
                    _ => SqlitePrefix::Body,
                };
            }
            b';' => {
                prefix = SqlitePrefix::Start;
                create = false;
                insert = false;
                table_target = false;
                i += 1;
            }
            byte if byte.is_ascii_whitespace() || (byte == b'.' && table_target) => i += 1,
            _ => {
                prefix = SqlitePrefix::Body;
                table_target = false;
                i += 1;
            }
        }
    }
    Ok(())
}

fn skip_sqlite_trivia(bytes: &[u8], index: &mut usize) {
    loop {
        while bytes.get(*index).is_some_and(u8::is_ascii_whitespace) || is_sqlite_bom(bytes, *index)
        {
            *index += if is_sqlite_bom(bytes, *index) { 3 } else { 1 };
        }
        if bytes.get(*index..*index + 2) == Some(b"--") {
            *index += 2;
            while bytes.get(*index).is_some_and(|b| *b != b'\n') {
                *index += 1;
            }
        } else if bytes.get(*index..*index + 2) == Some(b"/*") {
            *index += 2;
            while *index + 1 < bytes.len() && bytes.get(*index..*index + 2) != Some(b"*/") {
                *index += 1;
            }
            *index = (*index + 2).min(bytes.len());
        } else {
            break;
        }
    }
}

// SQLite's CC_BOM is TK_SPACE only at token starts; IdChar consumes internal BOMs.
fn is_sqlite_bom(bytes: &[u8], index: usize) -> bool {
    bytes.get(index..index + 3) == Some(b"\xEF\xBB\xBF")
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
    if is_sqlite_family(dialect) {
        sqlite_directives(sql, true)?;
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
            0xEF if is_sqlite_family(dialect) && is_sqlite_bom(b, i) => i += 3,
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
                        && matches!(
                            dialect,
                            Dialect::Postgres | Dialect::Mssql | Dialect::ClickHouse
                        )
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
                if b.get(i) != Some(&b'$') {
                    if !b.get(i).is_some_and(|&byte| is_pg_ident_start(byte)) {
                        return Err(invalid());
                    }
                    while i < b.len()
                        && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] >= 0x80)
                    {
                        i += 1;
                    }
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
            c if c.is_ascii_alphabetic()
                || c == b'_'
                || (is_sqlite_family(dialect) && !c.is_ascii())
                || (dialect == Dialect::Postgres && is_pg_ident_start(c)) =>
            {
                let start = i;
                i += 1;
                while i < b.len()
                    && (b[i].is_ascii_alphanumeric()
                        || b[i] == b'_'
                        || (is_sqlite_family(dialect) && (b[i] == b'$' || !b[i].is_ascii()))
                        || (dialect == Dialect::Postgres && (b[i] == b'$' || b[i] >= 0x80)))
                {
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
                    "SAVEPOINT",
                    "DELIMITER",
                    "SET_CONFIG",
                    "CONCURRENTLY",
                ]
                .iter()
                .any(|w| is(w))
                {
                    return Err(invalid());
                }
                // `ABORT` is PostgreSQL transaction control, whereas SQLite-family dialects only
                // use it in `RAISE(ABORT, ...)` triggers and `ON CONFLICT ABORT` DDL clauses.
                if !is_sqlite_family(dialect) && is("ABORT") {
                    return Err(invalid());
                }
                if !is_sqlite_family(dialect) && is("LOAD_EXTENSION") {
                    let mut next = i;
                    skip_sqlite_trivia(b, &mut next);
                    if b.get(next) == Some(&b'(') {
                        return Err(invalid());
                    }
                }
                if word
                    .get(..12)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("PG_ADVISORY_"))
                {
                    return Err(invalid());
                }
                if !is_sqlite_family(dialect) && is("PRAGMA") {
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

const fn is_sqlite_family(dialect: Dialect) -> bool {
    matches!(dialect, Dialect::Sqlite | Dialect::LibSql | Dialect::D1)
}

const fn is_pg_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_' || byte >= 0x80
}

#[cfg(test)]
mod tests {
    use super::*;

    // Critical lexical policy: SQLite's BOM is trivia only at token starts.
    #[test]
    fn sqlite_bom_trivia() {
        for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
            for sql in [
                "\u{FEFF}PRAGMA foreign_keys = OFF",
                "SELECT 1; \u{FEFF}PRAGMA synchronous = OFF",
                "EXPLAIN \u{FEFF}PRAGMA foreign_keys = OFF",
                "EXPLAIN \u{FEFF}QUERY \u{FEFF}PLAN \u{FEFF}PRAGMA writable_schema = ON",
                "\u{FEFF}COMMIT",
                "\u{FEFF}ATTACH 'x' AS y",
                "\u{FEFF}DETACH y",
                "\u{FEFF}load_extension('x')",
                "SELECT \"load_extension\"\u{FEFF}('x')",
                "SELECT `load_extension`\u{FEFF}/*c*/('x')",
                "SELECT [load_extension]/*c*/\u{FEFF}('x')",
                "SELECT 1;\u{FEFF}\u{FEFF}COMMIT",
            ] {
                assert_eq!(
                    preflight(sql, dialect).unwrap_err().kind(),
                    ErrorKind::InvalidArgument,
                    "{dialect:?}: {sql}"
                );
                if !sql.contains("COMMIT") {
                    assert!(reject_sqlite_directives(sql).is_err(), "{sql}");
                }
            }
            for sql in [
                "SELECT 1 AS commit\u{FEFF}suffix",
                "SELECT 1 AS pragma\u{FEFF}col",
                "SELECT 1 AS attach\u{FEFF}id",
                "SELECT load_extension\u{FEFF}('x')",
                "SELECT '\u{FEFF}PRAGMA' AS ok",
                "SELECT 1 AS ok -- \u{FEFF}PRAGMA",
                "SELECT 1 /* \u{FEFF}PRAGMA */",
                "SELECT 1 AS \"\u{FEFF}PRAGMA\"",
                "SELECT 1 AS [\u{FEFF}PRAGMA]",
                "SELECT 1 AS `\u{FEFF}PRAGMA`",
                "SELECT \"load_extension\u{FEFF}\"('x')",
                "SELECT \u{FEFF}1",
            ] {
                assert!(preflight(sql, dialect).is_ok(), "{dialect:?}: {sql}");
                assert!(reject_sqlite_directives(sql).is_ok(), "{sql}");
            }
            assert!(preflight("\u{FEFF}", dialect).is_err());
        }
    }

    // Critical lexical policy: identifiers must not be confused with executable directives.
    #[test]
    fn sqlite_directives_and_identifier_context() {
        for sql in [
            "SELECT 1 AS pragma",
            "EXPLAIN SELECT 1 AS pragma",
            "EXPLAIN QUERY PLAN SELECT 1 AS attach",
            "EXPLAIN /*c*/ QUERY --c\n PLAN SELECT 1 AS detach",
            "SELECT \"load_extension\" FROM t",
            "CREATE TABLE \"load_extension\" (id INTEGER)",
            "INSERT INTO main.\"load_extension\" (id) VALUES (1)",
            "EXPLAIN CREATE TABLE \"load_extension\" (id INTEGER)",
            "EXPLAIN QUERY PLAN INSERT INTO main.\"load_extension\" (id) VALUES (1)",
            "CREATE TABLE \"load_extension\"(id)",
            "CREATE TABLE load_extension(id)",
            "INSERT INTO \"load_extension\"(id) VALUES (1)",
            "INSERT INTO main./*x*/load_extension(id) VALUES (1)",
            "CREATE TABLE main.\"load_extension\"(id)",
            "INSERT INTO main.\"load_extension\"(id) VALUES (1)",
            "CREATE TABLE IF NOT EXISTS main.\"load_extension\"(id)",
            "CREATE TABLE IF /*x*/ NOT EXISTS main.load_extension(id)",
            "CREATE TABLE IF NOT EXISTS main.[load_extension](id)",
        ] {
            for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
                assert!(preflight(sql, dialect).is_ok(), "{dialect:?}: {sql}");
            }
            assert!(reject_sqlite_directives(sql).is_ok(), "{sql}");
        }
        for sql in [
            "/*x*/ PRAGMA foreign_keys=OFF",
            "EXPLAIN PRAGMA foreign_keys = OFF",
            "EXPLAIN /*c*/ QUERY PLAN PRAGMA writable_schema = ON",
            "SELECT 1; EXPLAIN PRAGMA synchronous = OFF",
            "EXPLAIN ATTACH 'x' AS y",
            "EXPLAIN QUERY PLAN DETACH y",
            "explain --c\n query /*c*/ plan --c\n pragma foreign_keys = OFF",
            "SELECT 1; /*x*/ ATTACH DATABASE 'x' AS x",
            "DETACH DATABASE x",
            "SELECT load_extension /*x*/ ('x')",
            "SELECT \"load_extension\"/*x*/('unused')",
            "SELECT \"load_extension\"('x')",
            "SELECT [load_extension]('x')",
            "SELECT `load_extension`('x')",
            "CREATE TABLE t AS SELECT load_extension('x')",
            "CREATE TABLE t (id DEFAULT (load_extension('x')))",
            "INSERT INTO t(id) VALUES (load_extension('x'))",
            "INSERT INTO main.\"load_extension\"(id) VALUES (\"load_extension\"('x'))",
            "SELECT 1 WHERE load_extension('x')",
            "SELECT * FROM load_extension('x')",
            "SELECT * FROM \"load_extension\"('x')",
        ] {
            assert_eq!(
                reject_sqlite_directives(sql).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
            for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
                assert_eq!(
                    preflight(sql, dialect).unwrap_err().kind(),
                    ErrorKind::InvalidArgument,
                    "{dialect:?}: {sql}"
                );
            }
        }
        assert_eq!(
            preflight("SELECT \"load_extension\"('unused')", Dialect::LibSql)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }

    // Critical lexical boundaries: PostgreSQL identifiers and ClickHouse nesting.
    #[test]
    fn identifier_dollar_quotes_and_nested_comments() {
        for sql in [
            "SELECT 1 AS a$$; COMMIT; -- $$",
            "SELECT 1 AS café$$; COMMIT; -- $$",
            "SELECT 1 AS a$tag$; ABORT; -- $tag$",
            "SELECT $1",
            "SELECT $123$; COMMIT; -- $123$",
        ] {
            assert_eq!(
                preflight(sql, Dialect::Postgres).unwrap_err().kind(),
                ErrorKind::InvalidArgument,
                "{sql}"
            );
        }
        assert!(preflight("SELECT 1 AS a$tag$", Dialect::Postgres).is_ok());
        assert!(preflight("SELECT $fn$ COMMIT; $fn$", Dialect::Postgres).is_ok());
        assert!(
            preflight(
                "SELECT 1; /* /* */ ' */ ; COMMIT; -- '",
                Dialect::ClickHouse
            )
            .is_err()
        );
        assert!(preflight("SELECT 1 /* /* nested */ outer */", Dialect::ClickHouse).is_ok());
    }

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

    #[test]
    fn sqlite_family_abort_clauses_pass_while_tx_control_remains_blocked() {
        for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::D1] {
            for sql in [
                "CREATE TRIGGER auth_audit_no_update BEFORE UPDATE ON auth_audit BEGIN SELECT RAISE(ABORT,'append-only'); END;",
                "CREATE TABLE t (id INTEGER PRIMARY KEY ON CONFLICT ABORT);",
            ] {
                assert!(preflight(sql, dialect).is_ok(), "{dialect:?}: {sql}");
            }
            for sql in [
                "COMMIT",
                "ROLLBACK",
                "SAVEPOINT",
                "SELECT 1; COMMIT",
                "SELECT 1; ROLLBACK",
                "SELECT 1; SAVEPOINT sp",
            ] {
                assert_eq!(
                    preflight(sql, dialect).unwrap_err().kind(),
                    ErrorKind::InvalidArgument,
                    "{dialect:?}: {sql}"
                );
            }
        }
        for dialect in [
            Dialect::Postgres,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::Mssql,
            Dialect::ClickHouse,
        ] {
            for sql in ["ABORT", "SELECT 1; ABORT WORK", "ABORT TRANSACTION"] {
                assert_eq!(
                    preflight(sql, dialect).unwrap_err().kind(),
                    ErrorKind::InvalidArgument,
                    "{dialect:?}: {sql}"
                );
            }
        }
    }
}
