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
    let mut words: Vec<String> = Vec::new();
    let mut module = false;
    let mut body_depth = 0usize;
    let mut code = false;
    while i < b.len() {
        match b[i] {
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < b.len() && !matches!(b[i], b'\r' | b'\n') {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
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
            quote @ (b'\'' | b'"' | b'`' | b'[') => {
                code = true;
                let close = if quote == b'[' { b']' } else { quote };
                i += 1;
                loop {
                    if i == b.len() {
                        return Err(invalid());
                    }
                    if b[i] == close {
                        i += 1;
                        if b.get(i) == Some(&close) && (close != b']' || dialect == Dialect::Mssql)
                        {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        // PostgreSQL E-string escapes are conservatively rejected.
                        if b[i] == b'\\' && dialect == Dialect::Postgres {
                            return Err(invalid());
                        }
                        i += 1;
                    }
                }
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
                    words.clear();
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
                let word = sql[start..i].to_ascii_uppercase();
                code = true;
                if words.is_empty()
                    && matches!(
                        word.as_str(),
                        "BEGIN"
                            | "END"
                            | "COMMIT"
                            | "ROLLBACK"
                            | "SAVEPOINT"
                            | "RELEASE"
                            | "START"
                            | "SET"
                            | "RESET"
                            | "DISCARD"
                            | "ATTACH"
                            | "DETACH"
                            | "VACUUM"
                            | "EXEC"
                            | "EXECUTE"
                            | "CALL"
                            | "DO"
                            | "COPY"
                            | "DELIMITER"
                            | "LOCK"
                            | "UNLOCK"
                    )
                {
                    return Err(invalid());
                }
                if matches!(
                    word.as_str(),
                    "COMMIT"
                        | "ROLLBACK"
                        | "SAVEPOINT"
                        | "LOAD_EXTENSION"
                        | "DELIMITER"
                        | "SET_CONFIG"
                        | "CONCURRENTLY"
                ) {
                    return Err(invalid());
                }
                if word.starts_with("PG_ADVISORY_") {
                    return Err(invalid());
                }
                if word == "PRAGMA" && dialect == Dialect::Postgres {
                    return Err(invalid());
                }
                if (words.as_slice() == ["CREATE"]
                    || words.as_slice() == ["CREATE", "OR", "REPLACE"]
                    || words.as_slice() == ["CREATE", "OR", "ALTER"]
                    || words.as_slice() == ["CREATE", "TEMP"]
                    || words.as_slice() == ["CREATE", "TEMPORARY"])
                    && matches!(word.as_str(), "TRIGGER" | "FUNCTION" | "PROCEDURE" | "PROC")
                {
                    module = true;
                }
                if module {
                    if word == "BEGIN" || word == "CASE" {
                        body_depth += 1;
                    }
                    if word == "END" {
                        body_depth = body_depth.saturating_sub(1);
                    }
                }
                words.push(word);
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
