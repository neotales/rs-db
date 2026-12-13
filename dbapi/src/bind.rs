//! Portable parameter binding across SQL dialects.
//!
//! Callers write portable anonymous `?` placeholders, 1-based indexed
//! placeholders (`$1`, `?1`, `@1`, `@p1`, `@P1`), or named `@name`
//! placeholders. [`compile`] scans SQL with a lexical scanner, replaces
//! placeholders with the target dialect's native placeholder syntax, and
//! produces the ordered [`Parameter`] slice. Values are always bound as
//! parameters and never interpolated into SQL.
//!
//! The scanner handles single-quoted strings, double-quoted identifiers,
//! backtick and bracket identifiers, line and block comments, PostgreSQL dollar
//! quoting and `E'...'` strings, `ClickHouse` `//` comments and backslash-escaped
//! delimiters, and SQL operators containing `@` or `?`. Anything ambiguous is
//! rejected with [`ErrorKind::InvalidArgument`].

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::query::typed::SqlSegment;
use crate::{DbError, DbType, Dialect, ErrorKind, InvalidArgumentReason, Parameter, Value};

/// Caller-supplied parameters for portable SQL compilation.
///
/// This is a deliberately closed grammar: use the provided variants rather than relying on
/// downstream-defined parameter modes.
#[derive(Clone, Copy)]
pub enum Params<'a> {
    /// Parameters bound to bare `?` placeholders in source order.
    Positional(&'a [Parameter]),
    /// Parameters bound to 1-based indexed placeholders (`$1`, `?1`, `@1`, `@p1`, `@P1`).
    Indexed(&'a [Parameter]),
    /// Parameters bound to `@name` or `:name` placeholders by exact case-sensitive name.
    Named(&'a BTreeMap<String, Parameter>),
}

impl fmt::Debug for Params<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Positional(items) => formatter
                .debug_tuple("Params::Positional")
                .field(&items.len())
                .finish(),
            Self::Indexed(items) => formatter
                .debug_tuple("Params::Indexed")
                .field(&items.len())
                .finish(),
            Self::Named(map) => formatter
                .debug_tuple("Params::Named")
                .field(&map.len())
                .finish(),
        }
    }
}

/// SQL compiled for one [`Dialect`] with its ordered wire [`Parameter`] list.
#[derive(Clone)]
pub struct CompiledSql {
    sql: String,
    parameters: Vec<Parameter>,
}

impl CompiledSql {
    /// Returns the compiled SQL with native placeholders.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Returns the parameters in the order the generated placeholders expect.
    #[must_use]
    pub fn parameters(&self) -> &[Parameter] {
        &self.parameters
    }

    /// Consumes this value and returns the compiled SQL and ordered parameters.
    #[must_use]
    pub fn into_parts(self) -> (String, Vec<Parameter>) {
        (self.sql, self.parameters)
    }
}

impl fmt::Debug for CompiledSql {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompiledSql")
            .field("sql_len", &self.sql.len())
            .field("parameter_count", &self.parameters.len())
            .finish_non_exhaustive()
    }
}

/// Compiles portable placeholders into `dialect`'s native placeholder form.
///
/// # Errors
/// Returns [`ErrorKind::InvalidArgument`] for malformed/ambiguous SQL,
/// multi-statement input, missing/unused/out-of-range parameters, or
/// dialect-unsupported placeholder/type combinations.
pub fn compile(sql: &str, params: &Params<'_>, dialect: Dialect) -> Result<CompiledSql, DbError> {
    let count = match params {
        Params::Positional(values) | Params::Indexed(values) => values.len(),
        Params::Named(values) => values.len(),
    };
    check_slots(dialect, 0, count)?;
    if sql.as_bytes().contains(&0) {
        return Err(invalid());
    }
    let mut compiler = Compiler {
        sql,
        bytes: sql.as_bytes(),
        dialect,
        params: *params,
        raw_values: None,
        out: String::with_capacity(sql.len()),
        parameters: Vec::new(),
        named_indices: BTreeMap::new(),
        used_indices: BTreeSet::new(),
        next_positional: 0,
        has_code: false,
        mode: CompileMode::Statement,
        paren_depth: None,
        start_index: 0,
    };
    compiler.run()?;
    compiler.finish()?;
    Ok(CompiledSql {
        sql: compiler.out,
        parameters: compiler.parameters,
    })
}

pub(crate) fn compile_raw_fragment(
    sql: &str,
    values: &[Value],
    dialect: Dialect,
    start_index: usize,
) -> Result<(String, Vec<Parameter>), DbError> {
    compile_fragment(sql, values, dialect, start_index, CompileMode::RawFragment)
}

/// Validates a parameter-free view body with the same target-dialect lexer as queries.
pub(crate) fn compile_view_fragment(sql: &str, dialect: Dialect) -> Result<String, DbError> {
    if dialect == Dialect::Mssql {
        let batches = crate::sql_server_batches::split_batches(sql).map_err(|_| invalid())?;
        if batches.len() != 1 || batches[0] != sql {
            return Err(invalid());
        }
    }
    compile_fragment(sql, &[], dialect, 0, CompileMode::ViewFragment).map(|(sql, _)| sql)
}

fn compile_fragment(
    sql: &str,
    values: &[Value],
    dialect: Dialect,
    start_index: usize,
    mode: CompileMode,
) -> Result<(String, Vec<Parameter>), DbError> {
    check_slots(dialect, start_index, values.len())?;
    if sql.is_empty() || sql.as_bytes().contains(&0) {
        return Err(invalid());
    }
    let mut compiler = Compiler {
        sql,
        bytes: sql.as_bytes(),
        dialect,
        params: Params::Positional(&[]),
        raw_values: Some(values),
        out: String::with_capacity(sql.len() + 4),
        parameters: Vec::with_capacity(values.len()),
        named_indices: BTreeMap::new(),
        used_indices: BTreeSet::new(),
        next_positional: 0,
        has_code: false,
        mode,
        paren_depth: Some(0),
        start_index,
    };
    if mode == CompileMode::ViewFragment {
        compiler.validate_view_prefix()?;
    }
    compiler.run()?;
    compiler.finish()?;
    Ok((compiler.out, compiler.parameters))
}

pub(crate) fn compile_sql_segments(
    segments: &[SqlSegment],
    dialect: Dialect,
) -> Result<(String, Vec<Parameter>), DbError> {
    let mut compiler = Compiler {
        sql: "",
        bytes: &[],
        dialect,
        params: Params::Positional(&[]),
        raw_values: None,
        out: String::new(),
        parameters: Vec::new(),
        named_indices: BTreeMap::new(),
        used_indices: BTreeSet::new(),
        next_positional: 0,
        has_code: false,
        mode: CompileMode::SqlSegments,
        paren_depth: Some(0),
        start_index: 0,
    };
    for segment in segments {
        match segment {
            SqlSegment::Text(text) => {
                if text.as_bytes().contains(&0) {
                    return Err(invalid());
                }
                if !text.is_empty() {
                    compiler.sql = text;
                    compiler.bytes = text.as_bytes();
                    compiler.run()?;
                }
            }
            SqlSegment::Param(param) => {
                compiler.emit_positional_placeholder(param)?;
            }
            SqlSegment::List(list) => {
                if list.is_empty() {
                    return Err(DbError::invalid(InvalidArgumentReason::EmptyListParameter));
                }
                for (idx, param) in list.iter().enumerate() {
                    if idx > 0 {
                        compiler.out.push_str(", ");
                    }
                    compiler.emit_positional_placeholder(param)?;
                }
            }
            SqlSegment::Error(err) => return Err(*err),
        }
    }
    compiler.finish()?;
    Ok((compiler.out, compiler.parameters))
}

const fn invalid() -> DbError {
    DbError::new(ErrorKind::InvalidArgument)
}

fn check_slots(dialect: Dialect, start: usize, count: usize) -> Result<(), DbError> {
    let total = start
        .checked_add(count)
        .ok_or_else(|| DbError::invalid(InvalidArgumentReason::TooManyParameters))?;
    if dialect
        .max_parameters()
        .is_some_and(|max| total > max as usize)
    {
        return Err(DbError::invalid(InvalidArgumentReason::TooManyParameters));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum StringEscape {
    Literal,
    Escape,
    ServerDependent,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum CompileMode {
    Statement,
    RawFragment,
    ViewFragment,
    SqlSegments,
}

struct Compiler<'a> {
    sql: &'a str,
    bytes: &'a [u8],
    dialect: Dialect,
    params: Params<'a>,
    raw_values: Option<&'a [Value]>,
    out: String,
    parameters: Vec<Parameter>,
    named_indices: BTreeMap<&'a str, usize>,
    used_indices: BTreeSet<usize>,
    next_positional: usize,
    has_code: bool,
    mode: CompileMode,
    paren_depth: Option<usize>,
    start_index: usize,
}

impl Compiler<'_> {
    const fn is_sqlite_family(&self) -> bool {
        matches!(
            self.dialect,
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1
        )
    }

    const fn is_mysql_family(&self) -> bool {
        matches!(self.dialect, Dialect::MySql | Dialect::MariaDb)
    }

    #[allow(clippy::too_many_lines)]
    fn run(&mut self) -> Result<(), DbError> {
        let mut index = 0;
        while index < self.bytes.len() {
            let byte = self.bytes[index];
            match byte {
                b'\'' => {
                    let escape = self.string_escape(index, b'\'');
                    index = self.copy_string(index, b'\'', escape)?;
                }
                b'"' => {
                    if self.dialect == Dialect::Postgres && self.unicode_escape_prefix(index) {
                        return Err(invalid());
                    }
                    let escape = self.string_escape(index, b'"');
                    index = self.copy_string(index, b'"', escape)?;
                }
                b'`' => {
                    if self.is_sqlite_family()
                        || self.is_mysql_family()
                        || self.dialect == Dialect::ClickHouse
                    {
                        let escape = if self.dialect == Dialect::ClickHouse {
                            StringEscape::Escape
                        } else {
                            StringEscape::Literal
                        };
                        index = self.copy_string(index, b'`', escape)?;
                    } else {
                        return Err(invalid());
                    }
                }
                b'[' => {
                    if self.is_sqlite_family() || self.dialect == Dialect::Mssql {
                        index = self.copy_bracket(index)?;
                    } else {
                        self.out.push('[');
                        self.has_code = true;
                        index += 1;
                    }
                }
                b'-' if self.bytes.get(index + 1) == Some(&b'-')
                    && self.mysql_dash_starts_comment(index) =>
                {
                    index = self.copy_line_comment(index);
                }
                b'/' if self.bytes.get(index + 1) == Some(&b'*') => {
                    index = self.copy_block_comment(index)?;
                }
                b'/' if self.dialect == Dialect::ClickHouse
                    && self.bytes.get(index + 1) == Some(&b'/') =>
                {
                    index = self.copy_line_comment(index);
                }
                b'#' if self.is_mysql_family() => {
                    index = self.copy_line_comment(index);
                }
                b'#' | b'{' if self.dialect == Dialect::ClickHouse => {
                    return Err(invalid());
                }
                b'$' => index = self.handle_dollar(index)?,
                b'<' if self.dialect != Dialect::Mssql
                    && self.bytes.get(index + 1) == Some(&b'@') =>
                {
                    self.out.push_str("<@");
                    self.has_code = true;
                    index += 2;
                }
                b':' => {
                    if self.bytes.get(index + 1) == Some(&b':') {
                        self.out.push_str("::");
                        self.has_code = true;
                        index += 2;
                    } else if matches!(self.params, Params::Named(_))
                        && self
                            .bytes
                            .get(index + 1)
                            .is_some_and(|byte| is_ident_start(*byte))
                    {
                        // Named mode accepts :name with the same token rules as @name.
                        index = self.handle_at(index)?;
                    } else {
                        return Err(invalid());
                    }
                }
                b'@' => index = self.handle_at(index)?,
                b'?' => index = self.handle_question(index)?,
                b'(' => {
                    if let Some(depth) = self.paren_depth.as_mut() {
                        *depth = depth.checked_add(1).ok_or_else(invalid)?;
                    }
                    self.out.push('(');
                    self.has_code = true;
                    index += 1;
                }
                b')' => {
                    if let Some(depth) = self.paren_depth.as_mut() {
                        *depth = depth.checked_sub(1).ok_or_else(invalid)?;
                    }
                    self.out.push(')');
                    self.has_code = true;
                    index += 1;
                }
                b';' => {
                    if self.mode == CompileMode::Statement && self.rest_is_terminator(index + 1)? {
                        self.out.push_str(&self.sql[index..]);
                        return Ok(());
                    }
                    return Err(invalid());
                }
                byte if self.dialect == Dialect::ClickHouse && byte >= 0x80 => {
                    return Err(invalid());
                }
                byte if self.dialect == Dialect::Postgres && is_pg_ident_start(byte) => {
                    let start = index;
                    index += 1;
                    while index < self.bytes.len() && is_pg_ident_cont(self.bytes[index]) {
                        index += 1;
                    }
                    self.push_code(&self.sql[start..index]);
                }
                _ => {
                    let start = index;
                    while index < self.bytes.len() && self.is_plain_code_byte(self.bytes[index]) {
                        index += 1;
                    }
                    if index == start {
                        index += 1;
                    }
                    self.push_code(&self.sql[start..index]);
                }
            }
        }
        Ok(())
    }

    const fn is_plain_code_byte(&self, byte: u8) -> bool {
        if is_special(byte) {
            return false;
        }
        if matches!(self.dialect, Dialect::ClickHouse) && byte >= 0x80 {
            return false;
        }
        if matches!(self.dialect, Dialect::Postgres) && is_pg_ident_start(byte) {
            return false;
        }
        true
    }

    fn finish(&mut self) -> Result<(), DbError> {
        if !self.has_code || self.paren_depth.is_some_and(|depth| depth != 0) {
            return Err(invalid());
        }
        if self
            .raw_values
            .is_some_and(|values| self.next_positional != values.len())
        {
            return Err(DbError::invalid(
                InvalidArgumentReason::RawPlaceholderMismatch,
            ));
        }
        match self.params {
            Params::Positional(values) if self.next_positional < values.len() => {
                return Err(DbError::invalid(
                    InvalidArgumentReason::RawPlaceholderMismatch,
                ));
            }
            Params::Indexed(values) => {
                if self.used_indices.len() != values.len() {
                    return Err(invalid());
                }
                if self.dialect.supports_param_reuse() {
                    self.parameters = values.to_vec();
                }
            }
            Params::Named(values) if values.len() != self.named_indices.len() => {
                return Err(invalid());
            }
            Params::Positional(_) | Params::Named(_) => {}
        }
        if let Some(max) = self.dialect.max_parameters()
            && self
                .start_index
                .checked_add(self.parameters.len())
                .is_none_or(|total| total > usize::try_from(max).unwrap_or(usize::MAX))
        {
            return Err(DbError::invalid(InvalidArgumentReason::TooManyParameters));
        }
        Ok(())
    }

    fn push_code(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        if text.chars().any(|character| !character.is_whitespace()) {
            self.has_code = true;
        }
        self.out.push_str(text);
    }

    fn string_escape(&self, index: usize, delimiter: u8) -> StringEscape {
        match (self.dialect, delimiter) {
            (Dialect::Postgres, b'\'') if self.e_string_prefix(index) => StringEscape::Escape,
            (Dialect::MySql | Dialect::MariaDb, b'\'' | b'"') | (Dialect::Postgres, b'\'') => {
                StringEscape::ServerDependent
            }
            (Dialect::ClickHouse, b'\'' | b'"') => StringEscape::Escape,
            _ => StringEscape::Literal,
        }
    }

    fn e_string_prefix(&self, index: usize) -> bool {
        if self.dialect != Dialect::Postgres {
            return false;
        }
        let previous = index.checked_sub(1).and_then(|value| self.bytes.get(value));
        let before_previous = index.checked_sub(2).and_then(|value| self.bytes.get(value));
        matches!(previous, Some(b'E' | b'e'))
            && before_previous.is_none_or(|byte| !is_pg_ident_cont(*byte))
    }

    fn unicode_escape_prefix(&self, index: usize) -> bool {
        if self.dialect != Dialect::Postgres {
            return false;
        }
        let previous = index.checked_sub(1).and_then(|value| self.bytes.get(value));
        let before_previous = index.checked_sub(2).and_then(|value| self.bytes.get(value));
        matches!(previous, Some(b'&'))
            && matches!(before_previous, Some(b'U' | b'u'))
            && index
                .checked_sub(3)
                .and_then(|value| self.bytes.get(value))
                .is_none_or(|byte| !is_pg_ident_cont(*byte))
    }

    fn copy_string(
        &mut self,
        start: usize,
        delimiter: u8,
        escape: StringEscape,
    ) -> Result<usize, DbError> {
        let end = match escape {
            StringEscape::Literal => self.scan_string(start, delimiter, false)?,
            StringEscape::Escape => self.scan_string(start, delimiter, true)?,
            StringEscape::ServerDependent => {
                let literal = self.scan_string(start, delimiter, false);
                let escaped = self.scan_string(start, delimiter, true);
                match (literal, escaped) {
                    (Ok(literal), Ok(escaped)) if literal == escaped => literal,
                    _ => return Err(invalid()),
                }
            }
        };
        self.out.push_str(&self.sql[start..end]);
        self.has_code = true;
        Ok(end)
    }

    fn scan_string(
        &self,
        start: usize,
        delimiter: u8,
        backslash_escape: bool,
    ) -> Result<usize, DbError> {
        let mut index = start + 1;
        while index < self.bytes.len() {
            let byte = self.bytes[index];
            if backslash_escape && byte == b'\\' {
                index += 2;
                if index > self.bytes.len() {
                    return Err(invalid());
                }
            } else if byte == delimiter {
                if self.bytes.get(index + 1) == Some(&delimiter) {
                    index += 2;
                } else {
                    return Ok(index + 1);
                }
            } else {
                index += 1;
            }
        }
        Err(invalid())
    }

    fn copy_bracket(&mut self, start: usize) -> Result<usize, DbError> {
        let mut index = start + 1;
        while index < self.bytes.len() {
            if self.bytes[index] == b']' {
                if self.dialect == Dialect::Mssql && self.bytes.get(index + 1) == Some(&b']') {
                    index += 2;
                } else {
                    let end = index + 1;
                    self.out.push_str(&self.sql[start..end]);
                    self.has_code = true;
                    return Ok(end);
                }
            } else {
                index += 1;
            }
        }
        Err(invalid())
    }

    fn find_line_comment_end(&self, start: usize) -> usize {
        self.bytes[start..]
            .iter()
            .position(|byte| {
                *byte == b'\n'
                    || (matches!(self.dialect, Dialect::Postgres | Dialect::Mssql)
                        && *byte == b'\r')
            })
            .map_or(self.bytes.len(), |offset| start + offset)
    }

    fn copy_line_comment(&mut self, start: usize) -> usize {
        let end = self.find_line_comment_end(start);
        self.out.push_str(&self.sql[start..end]);
        // Ensure a trailing `--` comment inside an embedded fragment cannot comment out the
        // enclosing `)` or subsequent clauses.
        if self.mode != CompileMode::Statement && end == self.bytes.len() {
            self.out.push('\n');
        }
        end
    }

    fn scan_block_comment_end(&self, start: usize) -> Result<usize, DbError> {
        if self.executable_comment(start) {
            return Err(invalid());
        }
        let nested_comments = matches!(
            self.dialect,
            Dialect::Postgres | Dialect::Mssql | Dialect::ClickHouse
        );
        let mut depth = 1usize;
        let mut index = start + 2;
        while index < self.bytes.len() {
            if self.bytes[index] == b'*' && self.bytes.get(index + 1) == Some(&b'/') {
                depth -= 1;
                index += 2;
                if depth == 0 {
                    return Ok(index);
                }
            } else if nested_comments
                && self.bytes[index] == b'/'
                && self.bytes.get(index + 1) == Some(&b'*')
            {
                depth += 1;
                index += 2;
            } else {
                index += 1;
            }
        }
        Err(invalid())
    }

    fn copy_block_comment(&mut self, start: usize) -> Result<usize, DbError> {
        let end = self.scan_block_comment_end(start)?;
        self.out.push_str(&self.sql[start..end]);
        Ok(end)
    }

    fn handle_dollar(&mut self, start: usize) -> Result<usize, DbError> {
        // In Indexed mode, `$N` (1-based) is an indexed parameter on every dialect when not
        // attached to a preceding identifier character.
        if matches!(self.params, Params::Indexed(_))
            && self.bytes.get(start + 1).is_some_and(u8::is_ascii_digit)
            && start
                .checked_sub(1)
                .is_none_or(|prev| !is_ident_byte(self.bytes[prev]))
        {
            return self.consume_indexed_digits(start + 1);
        }
        if self.dialect != Dialect::Postgres {
            return Err(invalid());
        }
        let mut index = start + 1;
        let tag = if self.bytes.get(index) == Some(&b'$') {
            index += 1;
            "$$"
        } else {
            let Some(first) = self.bytes.get(index).copied() else {
                return Err(invalid());
            };
            if !is_ident_start(first) {
                return Err(invalid());
            }
            while index < self.bytes.len() && is_ident_byte(self.bytes[index]) {
                index += 1;
            }
            if self.bytes.get(index) != Some(&b'$') {
                return Err(invalid());
            }
            index += 1;
            &self.sql[start..index]
        };
        match self.sql[index..].find(tag) {
            Some(offset) => {
                let end = index + offset + tag.len();
                self.out.push_str(&self.sql[start..end]);
                self.has_code = true;
                Ok(end)
            }
            None => Err(invalid()),
        }
    }

    fn handle_at(&mut self, index: usize) -> Result<usize, DbError> {
        match self.bytes.get(index + 1).copied() {
            Some(b'>' | b'@' | b'?') => {
                self.out.push_str(&self.sql[index..index + 2]);
                self.has_code = true;
                Ok(index + 2)
            }
            Some(b'-') if self.bytes.get(index + 2) == Some(&b'@') => {
                self.out.push_str(&self.sql[index..index + 3]);
                self.has_code = true;
                Ok(index + 3)
            }
            _ if index.checked_sub(1).is_some_and(|prev| {
                if self.dialect == Dialect::Postgres {
                    is_pg_ident_cont(self.bytes[prev])
                } else {
                    is_ident_byte(self.bytes[prev])
                }
            }) =>
            {
                Err(invalid())
            }
            Some(byte) if matches!(self.params, Params::Indexed(_)) && byte.is_ascii_digit() => {
                self.consume_indexed_digits(index + 1)
            }
            Some(b'p' | b'P')
                if matches!(self.params, Params::Indexed(_))
                    && self.bytes.get(index + 2).is_some_and(u8::is_ascii_digit) =>
            {
                self.consume_indexed_digits(index + 2)
            }
            Some(byte) if is_ident_start(byte) => {
                if self.mode == CompileMode::ViewFragment {
                    return Err(invalid());
                }
                let name_start = index + 1;
                let mut name_end = name_start;
                while name_end < self.bytes.len() && is_ident_byte(self.bytes[name_end]) {
                    name_end += 1;
                }
                if let Some(character) = self.sql[name_end..].chars().next()
                    && (character.is_alphanumeric() || character == '_' || character == '$')
                {
                    return Err(invalid());
                }
                if self.dialect == Dialect::Mssql && !matches!(self.params, Params::Named(_)) {
                    // Local variables/procedure argument labels are SQL, not portable binds.
                    // Keep the complete token intact, but never reinterpret native bind spellings.
                    let name = &self.sql[name_start..name_end];
                    if (name.starts_with('p') || name.starts_with('P'))
                        && name.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
                    {
                        return Err(invalid());
                    }
                    self.out.push_str(&self.sql[index..name_end]);
                    self.has_code = true;
                } else {
                    self.bind_named(&self.sql[name_start..name_end])?;
                }
                Ok(name_end)
            }
            Some(_) | None => Err(invalid()),
        }
    }

    fn handle_question(&mut self, index: usize) -> Result<usize, DbError> {
        match self.bytes.get(index + 1).copied() {
            Some(b'|' | b'&') if self.dialect == Dialect::Postgres => {
                self.out.push_str(&self.sql[index..index + 2]);
                self.has_code = true;
                Ok(index + 2)
            }
            Some(b'?' | b'|' | b'&') => Err(invalid()),
            Some(byte) if byte.is_ascii_digit() => {
                if matches!(self.params, Params::Indexed(_)) {
                    self.consume_indexed_digits(index + 1)
                } else {
                    Err(invalid())
                }
            }
            _ => {
                // PostgreSQL has a bare `?` jsonb operator, so a bare `?` cannot be unambiguously
                // read as a portable positional placeholder in full-statement SQL. Inside raw
                // builder fragments, `?` is explicitly the fragment parameter marker (while `?|`
                // and `?&` remain preserved above).
                if self.dialect == Dialect::Postgres && self.mode != CompileMode::RawFragment {
                    return Err(invalid());
                }
                self.bind_positional()?;
                Ok(index + 1)
            }
        }
    }

    fn consume_indexed_digits(&mut self, start: usize) -> Result<usize, DbError> {
        let mut end = start;
        while end < self.bytes.len() && self.bytes[end].is_ascii_digit() {
            end += 1;
        }
        if let Some(character) = self.sql[end..].chars().next()
            && (character.is_alphanumeric() || character == '_' || character == '$')
        {
            return Err(invalid());
        }
        let one_based = self.sql[start..end]
            .parse::<usize>()
            .map_err(|_| invalid())?;
        if one_based == 0 {
            return Err(invalid());
        }
        self.bind_indexed(one_based)?;
        Ok(end)
    }

    fn bind_indexed(&mut self, one_based: usize) -> Result<(), DbError> {
        let Params::Indexed(values) = self.params else {
            return Err(invalid());
        };
        let parameter = values.get(one_based - 1).ok_or_else(invalid)?;
        self.has_code = true;
        self.used_indices.insert(one_based);
        if self.dialect.supports_param_reuse() {
            check_slots(self.dialect, self.start_index, self.used_indices.len())?;
            push_indexed_placeholder(&mut self.out, self.dialect, one_based, parameter)?;
        } else {
            check_slots(self.dialect, self.start_index, self.parameters.len() + 1)?;
            self.out.push('?');
            self.parameters.push(parameter.clone());
        }
        Ok(())
    }

    fn bind_named(&mut self, name: &str) -> Result<(), DbError> {
        let Params::Named(values) = self.params else {
            return Err(invalid());
        };
        let (canonical, parameter) = values.get_key_value(name).ok_or_else(invalid)?;
        self.has_code = true;
        let next_index = self.named_indices.len() + 1;
        let existing = self.named_indices.get(name).copied();
        let index = existing.unwrap_or(next_index);
        if self.dialect.supports_param_reuse() {
            if existing.is_none() {
                check_slots(self.dialect, self.start_index, next_index)?;
            }
            push_indexed_placeholder(&mut self.out, self.dialect, index, parameter)?;
            if existing.is_none() {
                self.parameters.push(parameter.clone());
            }
        } else {
            check_slots(self.dialect, self.start_index, self.parameters.len() + 1)?;
            self.out.push('?');
            self.parameters.push(parameter.clone());
        }
        self.named_indices
            .entry(canonical.as_str())
            .or_insert(index);
        Ok(())
    }

    fn bind_positional(&mut self) -> Result<(), DbError> {
        if let Some(values) = self.raw_values {
            check_slots(self.dialect, self.start_index, self.parameters.len() + 1)?;
            let value = values
                .get(self.next_positional)
                .ok_or_else(|| DbError::invalid(InvalidArgumentReason::RawPlaceholderMismatch))?;
            let parameter = match value {
                Value::Null(DbType::Untyped) => Parameter::null_untyped(),
                other => Parameter::new(other.db_type(), other.clone())?,
            };
            self.next_positional += 1;
            return self.emit_owned_positional_placeholder(parameter);
        }
        let Params::Positional(values) = self.params else {
            return Err(invalid());
        };
        let parameter = values
            .get(self.next_positional)
            .ok_or_else(|| DbError::invalid(InvalidArgumentReason::RawPlaceholderMismatch))?;
        self.next_positional += 1;
        self.emit_positional_placeholder(parameter)
    }

    fn emit_positional_placeholder(&mut self, parameter: &Parameter) -> Result<(), DbError> {
        check_slots(self.dialect, self.start_index, self.parameters.len() + 1)?;
        self.emit_owned_positional_placeholder(parameter.clone())
    }

    fn emit_owned_positional_placeholder(&mut self, parameter: Parameter) -> Result<(), DbError> {
        self.has_code = true;
        let one_based = self
            .start_index
            .checked_add(self.parameters.len())
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| DbError::invalid(InvalidArgumentReason::TooManyParameters))?;
        match self.dialect {
            Dialect::Sqlite | Dialect::LibSql | Dialect::D1 | Dialect::MySql | Dialect::MariaDb => {
                self.out.push('?');
            }
            Dialect::Postgres | Dialect::Mssql | Dialect::ClickHouse => {
                push_indexed_placeholder(&mut self.out, self.dialect, one_based, &parameter)?;
            }
        }
        self.parameters.push(parameter);
        Ok(())
    }

    fn rest_is_terminator(&self, start: usize) -> Result<bool, DbError> {
        let mut index = start;
        while index < self.bytes.len() {
            match self.bytes[index] {
                b';' => index += 1,
                byte if byte.is_ascii_whitespace() => index += 1,
                b'-' if self.bytes.get(index + 1) == Some(&b'-')
                    && self.mysql_dash_starts_comment(index) =>
                {
                    index = self.find_line_comment_end(index);
                }
                b'/' if self.dialect == Dialect::ClickHouse
                    && self.bytes.get(index + 1) == Some(&b'/') =>
                {
                    index = self.find_line_comment_end(index);
                }
                b'/' if self.bytes.get(index + 1) == Some(&b'*') => {
                    index = self.scan_block_comment_end(index)?;
                }
                b'#' if self.is_mysql_family() => {
                    index = self.find_line_comment_end(index);
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    fn validate_view_prefix(&self) -> Result<(), DbError> {
        let mut index = 0;
        while index < self.bytes.len() {
            match self.bytes[index] {
                byte if byte.is_ascii_whitespace() => index += 1,
                b'-' if self.bytes.get(index + 1) == Some(&b'-')
                    && self.mysql_dash_starts_comment(index) =>
                {
                    index = self.find_line_comment_end(index);
                }
                b'/' if self.bytes.get(index + 1) == Some(&b'*') => {
                    index = self.scan_block_comment_end(index)?;
                }
                b'/' if self.dialect == Dialect::ClickHouse
                    && self.bytes.get(index + 1) == Some(&b'/') =>
                {
                    index = self.find_line_comment_end(index);
                }
                b'#' if self.is_mysql_family() => index = self.find_line_comment_end(index),
                _ => {
                    let end = self.bytes[index..]
                        .iter()
                        .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
                        .map_or(self.bytes.len(), |n| index + n);
                    let word = &self.sql[index..end];
                    return if word.eq_ignore_ascii_case("select")
                        || word.eq_ignore_ascii_case("with")
                    {
                        Ok(())
                    } else {
                        Err(invalid())
                    };
                }
            }
        }
        Err(invalid())
    }

    fn executable_comment(&self, index: usize) -> bool {
        if !self.is_mysql_family() {
            return false;
        }
        self.bytes.get(index + 2) == Some(&b'!')
            || (matches!(self.bytes.get(index + 2), Some(b'M' | b'm'))
                && self.bytes.get(index + 3) == Some(&b'!'))
    }

    fn mysql_dash_starts_comment(&self, index: usize) -> bool {
        if !self.is_mysql_family() {
            return true;
        }
        matches!(
            self.bytes.get(index + 2),
            Some(byte) if byte.is_ascii_whitespace() || *byte < 0x20 || *byte == 0x7f
        )
    }
}

pub(crate) fn push_indexed_placeholder(
    out: &mut String,
    dialect: Dialect,
    index: usize,
    parameter: &Parameter,
) -> Result<(), DbError> {
    use std::fmt::Write as _;
    match dialect {
        Dialect::Sqlite | Dialect::LibSql | Dialect::D1 => {
            let _ = write!(out, "?{index}");
        }
        Dialect::Postgres => {
            let _ = write!(out, "${index}");
        }
        Dialect::Mssql => {
            let _ = write!(out, "@P{index}");
        }
        Dialect::ClickHouse => {
            let ch_type = clickhouse_type(parameter)?;
            let _ = write!(out, "{{p{index}:{ch_type}}}");
        }
        Dialect::MySql | Dialect::MariaDb => {
            out.push('?');
        }
    }
    Ok(())
}

pub(crate) fn clickhouse_value_type(value: &Value) -> Result<&'static str, DbError> {
    match value {
        Value::Bool(_) => Ok("Bool"),
        Value::I64(_) => Ok("Int64"),
        Value::F64(_) => Ok("Float64"),
        Value::Text(_) | Value::Bytes(_) | Value::Decimal(_) | Value::Json(_) => Ok("String"),
        Value::Uuid(_) => Ok("UUID"),
        Value::Date(_) => Ok("Date32"),
        Value::Timestamp(_) | Value::TimestampTz(_) => Ok("DateTime64(6, 'UTC')"),
        Value::Null(DbType::I64) => Ok("Nullable(Int64)"),
        Value::Null(DbType::Text | DbType::Bytes | DbType::Decimal | DbType::Json) => {
            Ok("Nullable(String)")
        }
        Value::Null(DbType::Uuid) => Ok("Nullable(UUID)"),
        Value::Null(DbType::Date) => Ok("Nullable(Date32)"),
        Value::Null(DbType::Timestamp | DbType::TimestampTz) => {
            Ok("Nullable(DateTime64(6, 'UTC'))")
        }
        Value::Null(DbType::Bool | DbType::F64 | DbType::Untyped) => Err(invalid()),
    }
}

fn clickhouse_type(parameter: &Parameter) -> Result<&'static str, DbError> {
    clickhouse_value_type(parameter.value())
}

const fn is_special(byte: u8) -> bool {
    matches!(
        byte,
        b'\''
            | b'"'
            | b'`'
            | b'['
            | b'('
            | b')'
            | b'<'
            | b'-'
            | b'/'
            | b'#'
            | b'$'
            | b':'
            | b'@'
            | b'?'
            | b';'
            | b'{'
    )
}

const fn is_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

const fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

const fn is_pg_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_' || byte >= 0x80
}

const fn is_pg_ident_cont(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$' || byte >= 0x80
}

#[cfg(test)]
mod tests {
    use super::*;

    // Critical lexical boundary: SQL Server treats bare CR as a line ending.
    #[test]
    fn mssql_bare_cr_ends_line_comments() {
        for tail in ["?", "; DELETE FROM t", "'", "(", "@P1"] {
            let sql = format!("1 -- comment\r{tail}");
            assert!(
                compile_raw_fragment(&sql, &[], Dialect::Mssql, 1).is_err(),
                "{tail}"
            );
        }
        let params = [Parameter::new(DbType::I64, Value::I64(7)).unwrap()];
        let result = compile(
            "SELECT 1 -- comment\r, ?",
            &Params::Positional(&params),
            Dialect::Mssql,
        )
        .unwrap();
        assert!(result.sql().contains("\r, @P1"));
    }

    fn p_i64(value: i64) -> Parameter {
        Parameter::new(DbType::I64, Value::I64(value)).unwrap()
    }

    fn p_text(value: &str) -> Parameter {
        Parameter::new(DbType::Text, Value::Text(value.to_owned())).unwrap()
    }

    #[test]
    fn view_prefix_and_named_slot_regressions() {
        for dialect in [Dialect::Postgres, Dialect::MySql, Dialect::ClickHouse] {
            assert!(compile_view_fragment(" /* comment */ SELECT 'x;?' ", dialect).is_ok());
            for sql in [
                "",
                " /* comment */ ",
                "selective 1",
                "; SELECT 1",
                "SELECT ?",
            ] {
                assert!(compile_view_fragment(sql, dialect).is_err(), "{sql}");
            }
        }
        assert!(
            compile_view_fragment(
                "# note\nWITH x AS (SELECT 1) SELECT * FROM x",
                Dialect::MySql
            )
            .is_ok()
        );
        assert!(compile_view_fragment("/*! SELECT */ SELECT 1", Dialect::MySql).is_err());
        assert!(compile_view_fragment("// note\nSELECT 1", Dialect::ClickHouse).is_ok());
        let map = BTreeMap::from([("a".to_owned(), p_i64(1)), ("B".to_owned(), p_i64(2))]);
        for dialect in [Dialect::Postgres, Dialect::MySql] {
            let compiled = compile("SELECT @B, @a, @B", &Params::Named(&map), dialect).unwrap();
            assert_eq!(
                compiled.parameters().len(),
                if dialect == Dialect::MySql { 3 } else { 2 }
            );
            assert!(compile("SELECT @a", &Params::Named(&map), dialect).is_err());
            assert!(compile("SELECT @a, @b", &Params::Named(&map), dialect).is_err());
        }
    }

    #[test]
    fn named_bind_requires_leading_identifier_boundary() {
        let map = BTreeMap::from([("bar".to_owned(), p_i64(7))]);
        for dialect in [Dialect::Postgres, Dialect::Mssql, Dialect::Sqlite] {
            for sql in ["SELECT foo:bar", "SELECT foo@bar"] {
                assert!(compile(sql, &Params::Named(&map), dialect).is_err());
            }
            assert!(compile("SELECT :bar", &Params::Named(&map), dialect).is_ok());
            assert!(compile("SELECT @bar", &Params::Named(&map), dialect).is_ok());
        }
        for sql in ["SELECT café@bar", "SELECT foo$@bar"] {
            assert!(compile(sql, &Params::Named(&map), Dialect::Postgres).is_err());
        }
        for sql in [
            "SELECT payload@>'{}'",
            "SELECT payload@@'x'",
            "SELECT café@>'{}'",
            "SELECT foo$@@'x'",
            "SELECT '{}' <@ payload",
            "SELECT payload@?'x'",
            "SELECT payload@-@'x'",
        ] {
            assert!(compile(sql, &Params::Indexed(&[]), Dialect::Postgres).is_ok());
        }
    }

    #[test]
    fn named_parameters_compile_for_all_eight_dialects() {
        let mut map = BTreeMap::new();
        map.insert("id".to_owned(), p_i64(7));
        map.insert("name".to_owned(), p_text("Ada"));
        let sql = "SELECT * FROM users WHERE id = @id AND (name = @name OR @name = 'x')";

        for (dialect, expected_sql, expected_len) in [
            (
                Dialect::Sqlite,
                "SELECT * FROM users WHERE id = ?1 AND (name = ?2 OR ?2 = 'x')",
                2,
            ),
            (
                Dialect::LibSql,
                "SELECT * FROM users WHERE id = ?1 AND (name = ?2 OR ?2 = 'x')",
                2,
            ),
            (
                Dialect::D1,
                "SELECT * FROM users WHERE id = ?1 AND (name = ?2 OR ?2 = 'x')",
                2,
            ),
            (
                Dialect::Postgres,
                "SELECT * FROM users WHERE id = $1 AND (name = $2 OR $2 = 'x')",
                2,
            ),
            (
                Dialect::MySql,
                "SELECT * FROM users WHERE id = ? AND (name = ? OR ? = 'x')",
                3,
            ),
            (
                Dialect::MariaDb,
                "SELECT * FROM users WHERE id = ? AND (name = ? OR ? = 'x')",
                3,
            ),
            (
                Dialect::Mssql,
                "SELECT * FROM users WHERE id = @P1 AND (name = @P2 OR @P2 = 'x')",
                2,
            ),
            (
                Dialect::ClickHouse,
                "SELECT * FROM users WHERE id = {p1:Int64} AND (name = {p2:String} OR {p2:String} = 'x')",
                2,
            ),
        ] {
            let compiled = compile(sql, &Params::Named(&map), dialect).unwrap();
            assert_eq!(compiled.sql(), expected_sql, "dialect {dialect}");
            assert_eq!(
                compiled.parameters().len(),
                expected_len,
                "dialect {dialect}"
            );
        }
    }

    #[test]
    fn indexed_parameters_work_across_all_dialects_and_reorderings() {
        let params = [p_i64(10), p_text("bob")];
        for (input, dialect, expected_sql, expected_first_val) in [
            (
                "SELECT $2, $1",
                Dialect::Postgres,
                "SELECT $2, $1",
                Value::I64(10),
            ),
            (
                "SELECT ?2, ?1",
                Dialect::Sqlite,
                "SELECT ?2, ?1",
                Value::I64(10),
            ),
            (
                "SELECT @p2, @1",
                Dialect::Mssql,
                "SELECT @P2, @P1",
                Value::I64(10),
            ),
            (
                "SELECT $2, $1",
                Dialect::MySql,
                "SELECT ?, ?",
                Value::Text("bob".to_owned()),
            ),
            (
                "SELECT @P2, @p1",
                Dialect::ClickHouse,
                "SELECT {p2:String}, {p1:Int64}",
                Value::I64(10),
            ),
        ] {
            let compiled = compile(input, &Params::Indexed(&params), dialect).unwrap();
            assert_eq!(compiled.sql(), expected_sql);
            assert_eq!(compiled.parameters().len(), 2);
            assert_eq!(compiled.parameters()[0].value(), &expected_first_val);
        }

        // Unused, zero, and out-of-range indexed parameters fail closed.
        assert!(compile("SELECT $1", &Params::Indexed(&params), Dialect::Postgres).is_err());
        assert!(
            compile(
                "SELECT $0, $1",
                &Params::Indexed(&params),
                Dialect::Postgres
            )
            .is_err()
        );
        assert!(compile("SELECT $3", &Params::Indexed(&params), Dialect::Postgres).is_err());
        assert!(compile("SELECT ?", &Params::Indexed(&params), Dialect::Sqlite).is_err());
    }

    #[test]
    fn postgres_rejects_bare_question_and_preserves_jsonb_operators() {
        let params = [p_i64(1)];
        assert!(compile("SELECT ?", &Params::Positional(&params), Dialect::Postgres).is_err());
        let mut map = BTreeMap::new();
        map.insert("id".to_owned(), p_i64(1));
        let compiled = compile(
            "SELECT data ?| array['a'], data ?& array['b'], data @> @id::jsonb FROM t WHERE @id <@ data",
            &Params::Named(&map),
            Dialect::Postgres,
        )
        .unwrap();
        assert!(compiled.sql().contains("?|") && compiled.sql().contains("$1::jsonb"));
    }

    #[test]
    fn server_dependent_escape_and_multistatement_rejected() {
        let params = [p_i64(1)];
        assert!(
            compile(
                "SELECT 'it\\'s ?' FROM t",
                &Params::Positional(&params),
                Dialect::MySql
            )
            .is_err()
        );
        assert!(
            compile(
                "SELECT 1; DROP TABLE t",
                &Params::Positional(&[]),
                Dialect::Sqlite
            )
            .is_err()
        );
        assert!(
            compile(
                "SELECT 1; -- ok\n",
                &Params::Positional(&[]),
                Dialect::Sqlite
            )
            .is_ok()
        );
        assert!(
            compile(
                "SELECT /*M!10000 1 */ 1",
                &Params::Positional(&[]),
                Dialect::MariaDb
            )
            .is_err()
        );
    }

    #[test]
    fn deterministic_fuzz_smoke_never_panics_or_leaks_values() {
        const SENTINEL: &str = "__SECRET_PARAM_VAL_918273__";
        const SEEDS: &[&str] = &[
            "SELECT * FROM users WHERE id = @id AND name = @name",
            "SELECT ? FROM t WHERE x = ?",
            "SELECT $1, $2 FROM t",
            "SELECT 'quoted @id', \"ident ?\", `bt @id`, [br @id] -- comment @id\nFROM t",
            "SELECT $$dollar @id$$, E'esc\\'s @id' FROM t WHERE j ?| array['k']",
            "SELECT 1 /* nested /* @id */ outer */ ; -- trailing",
        ];
        const TOKENS: &[&str] = &[
            "@id", "@name", "?", "$1", "$2", "?1", "@P1", "'", "\"", "`", "[", "]", "--", "/*",
            "*/", "$$", "$tag$", ";", "\\", "\0", "\r", "\n", "::", "@>", "<@", "?|", "/*!",
        ];

        let mut state: u64 = 0x5351_4c5f_4442_3037;
        let mut next_u64 = || {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };

        let pos = [p_text(SENTINEL), p_i64(42)];
        let mut named = BTreeMap::new();
        named.insert("id".to_owned(), p_i64(42));
        named.insert("name".to_owned(), p_text(SENTINEL));

        let dialects = [
            Dialect::Sqlite,
            Dialect::Postgres,
            Dialect::MySql,
            Dialect::MariaDb,
            Dialect::Mssql,
            Dialect::ClickHouse,
            Dialect::LibSql,
            Dialect::D1,
        ];

        for _ in 0..2_500 {
            let mut buf =
                SEEDS[usize::try_from(next_u64() % (SEEDS.len() as u64)).unwrap()].to_owned();
            let edits = (next_u64() % 4) + 1;
            for _ in 0..edits {
                let tok = TOKENS[usize::try_from(next_u64() % (TOKENS.len() as u64)).unwrap()];
                if buf.len() < 1024 {
                    let pos_idx = usize::try_from(next_u64() % ((buf.len() + 1) as u64)).unwrap();
                    if buf.is_char_boundary(pos_idx) {
                        buf.insert_str(pos_idx, tok);
                    }
                }
            }
            for &dialect in &dialects {
                for params in [
                    Params::Positional(&pos),
                    Params::Indexed(&pos),
                    Params::Named(&named),
                ] {
                    if let Ok(compiled) = compile(&buf, &params, dialect) {
                        assert!(!compiled.sql().contains(SENTINEL));
                        assert!(!compiled.sql().as_bytes().contains(&0));
                    }
                }
            }
        }
    }
}
