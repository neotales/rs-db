//! Typed SQL AST types, compile-time checked literal helpers, and fluent builder conversions.

use std::{
    borrow::Cow,
    fmt,
    ops::{Add, BitAnd, BitOr, Div, Mul, Neg, Not, Sub},
    sync::Arc,
};

use crate::{DbError, DbType, Dialect, ErrorKind, InvalidArgumentReason, StaticDbType, Value};

use super::render::BuiltQuery;

const MAX_IDENT_BYTES: usize = 128;

pub(crate) const fn is_valid_ident_bytes(bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > MAX_IDENT_BYTES {
        return false;
    }
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == 0 || b < 0x20 || b == 0x7F {
            return false;
        }
        i += 1;
    }
    true
}

const fn is_valid_func_bytes(bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > MAX_IDENT_BYTES {
        return false;
    }
    let mut segment_start = true;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if segment_start {
            if !(b.is_ascii_alphabetic() || b == b'_') {
                return false;
            }
            segment_start = false;
        } else if b == b'.' {
            segment_start = true;
        } else if !(b.is_ascii_alphanumeric() || b == b'_') {
            return false;
        }
        i += 1;
    }
    !segment_start
}

/// A validated SQL identifier (table, schema, column, or alias name).
///
/// Identifiers are always quoted with the dialect's escaping rules during rendering and are never
/// emitted as unquoted SQL keywords. Use [`Ident::new`] for dynamic strings or [`Ident::from_static`]
/// / the `ident!` macro for compile-time validated string literals.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Ident(Cow<'static, str>);

impl Ident {
    /// Validates and wraps a SQL identifier.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] ([`InvalidArgumentReason::InvalidIdentifier`]) if
    /// empty, longer than 128 bytes, or containing NUL or ASCII control characters.
    pub fn new(name: impl Into<String>) -> Result<Self, DbError> {
        let s = name.into();
        if !is_valid_ident_bytes(s.as_bytes()) {
            return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
        }
        Ok(Self(Cow::Owned(s)))
    }

    /// Compile-time validated identifier constructor for `'static` literals.
    ///
    /// # Panics
    /// Panics at compile time (when evaluated in `const`) or runtime if `name` is empty, exceeds
    /// 128 bytes, or contains NUL / ASCII control bytes.
    #[must_use]
    pub const fn from_static(name: &'static str) -> Self {
        assert!(
            is_valid_ident_bytes(name.as_bytes()),
            "invalid static SQL identifier"
        );
        Self(Cow::Borrowed(name))
    }

    /// Returns the raw unquoted identifier name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn is_valid_name(name: &str) -> bool {
        is_valid_ident_bytes(name.as_bytes())
    }
}

impl AsRef<str> for Ident {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Ident {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl TryFrom<&str> for Ident {
    type Error = DbError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl TryFrom<String> for Ident {
    type Error = DbError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Conversion into a validated [`Ident`], used in name/column/table builder positions.
pub trait IntoIdent {
    /// Converts `self` into a validated [`Ident`].
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if the identifier is invalid.
    fn into_ident(self) -> Result<Ident, DbError>;
}

impl IntoIdent for Ident {
    fn into_ident(self) -> Result<Ident, DbError> {
        Ok(self)
    }
}

impl IntoIdent for &Ident {
    fn into_ident(self) -> Result<Ident, DbError> {
        Ok(self.clone())
    }
}

impl IntoIdent for &str {
    fn into_ident(self) -> Result<Ident, DbError> {
        Ident::new(self)
    }
}

impl IntoIdent for String {
    fn into_ident(self) -> Result<Ident, DbError> {
        Ident::new(self)
    }
}

impl IntoIdent for &String {
    fn into_ident(self) -> Result<Ident, DbError> {
        Ident::new(self.as_str())
    }
}

impl IntoIdent for Cow<'static, str> {
    fn into_ident(self) -> Result<Ident, DbError> {
        match self {
            Cow::Borrowed(s) => {
                if !is_valid_ident_bytes(s.as_bytes()) {
                    return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
                }
                Ok(Ident(Cow::Borrowed(s)))
            }
            Cow::Owned(s) => Ident::new(s),
        }
    }
}

/// Validated ASCII SQL function name (for example `COUNT`, `COALESCE`, or `pg_catalog.lower`).
///
/// The inner string is private so unsafe characters cannot bypass validation even through
/// enum construction.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct FunctionName(Cow<'static, str>);

impl FunctionName {
    /// Validates and wraps a SQL function name.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] ([`InvalidArgumentReason::InvalidFunctionName`])
    /// if empty, longer than 128 bytes, or containing invalid characters/segments.
    pub fn new(name: impl Into<String>) -> Result<Self, DbError> {
        let s = name.into();
        if !is_valid_func_bytes(s.as_bytes()) {
            return Err(DbError::invalid(InvalidArgumentReason::InvalidFunctionName));
        }
        Ok(Self(Cow::Owned(s)))
    }

    /// Compile-time validated constructor for `'static` SQL function names.
    ///
    /// # Panics
    /// Panics if `name` is not a valid ASCII/dot-separated SQL function identifier.
    #[must_use]
    pub const fn from_static(name: &'static str) -> Self {
        assert!(
            is_valid_func_bytes(name.as_bytes()),
            "invalid static SQL function name"
        );
        Self(Cow::Borrowed(name))
    }

    /// Returns the function name string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn is_valid_name(name: &str) -> bool {
        is_valid_func_bytes(name.as_bytes())
    }
}

impl AsRef<str> for FunctionName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FunctionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl TryFrom<&str> for FunctionName {
    type Error = DbError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl TryFrom<String> for FunctionName {
    type Error = DbError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Conversion into a validated [`FunctionName`].
pub trait IntoFunctionName {
    /// Converts `self` into a validated [`FunctionName`].
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if the function name is invalid.
    fn into_function_name(self) -> Result<FunctionName, DbError>;
}

impl IntoFunctionName for FunctionName {
    fn into_function_name(self) -> Result<FunctionName, DbError> {
        Ok(self)
    }
}

impl IntoFunctionName for &FunctionName {
    fn into_function_name(self) -> Result<FunctionName, DbError> {
        Ok(self.clone())
    }
}

impl IntoFunctionName for &str {
    fn into_function_name(self) -> Result<FunctionName, DbError> {
        FunctionName::new(self)
    }
}

impl IntoFunctionName for String {
    fn into_function_name(self) -> Result<FunctionName, DbError> {
        FunctionName::new(self)
    }
}

/// A referenced database table with optional schema and optional table alias.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableRef {
    /// Optional schema or database qualifier.
    pub schema: Option<Ident>,
    /// Table name.
    pub table: Ident,
    /// Optional correlation alias (`AS alias`).
    pub alias: Option<Ident>,
    pub(crate) indexed_by: Option<Ident>,
    // Hints are unsupported by default, including schema consumers of TableRef.
    // Only SELECT paths opt into a valid hint via select_error; malformed identifiers
    // always replace that contextual rejection and remain sticky.
    pub(crate) error: Option<DbError>,
}

impl TableRef {
    /// Creates an unqualified table reference eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `table` is not a valid [`Ident`].
    pub fn new(table: impl Into<String>) -> Result<Self, DbError> {
        Ok(Self {
            schema: None,
            table: Ident::new(table)?,
            alias: None,
            indexed_by: None,
            error: None,
        })
    }

    /// Creates a schema-qualified table reference eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `schema` or `table` is invalid.
    pub fn with_schema(
        schema: impl Into<String>,
        table: impl Into<String>,
    ) -> Result<Self, DbError> {
        Ok(Self {
            schema: Some(Ident::new(schema)?),
            table: Ident::new(table)?,
            alias: None,
            indexed_by: None,
            error: None,
        })
    }

    /// Creates a table reference from a pre-validated [`Ident`].
    #[must_use]
    pub const fn from_ident(table: Ident) -> Self {
        Self {
            schema: None,
            table,
            alias: None,
            indexed_by: None,
            error: None,
        }
    }

    /// Creates a schema-qualified table reference from pre-validated [`Ident`] values.
    #[must_use]
    pub const fn with_schema_ident(schema: Ident, table: Ident) -> Self {
        Self {
            schema: Some(schema),
            table,
            alias: None,
            indexed_by: None,
            error: None,
        }
    }

    pub(crate) const fn invalid(error: DbError) -> Self {
        Self {
            schema: None,
            table: Ident::from_static("_invalid"),
            alias: None,
            indexed_by: None,
            error: Some(error),
        }
    }

    /// Attaches an alias (`AS alias`), returning `Result` immediately.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `alias` is not a valid [`Ident`].
    pub fn alias(mut self, alias: impl Into<String>) -> Result<Self, DbError> {
        if let Some(err) = self.select_error() {
            return Err(err);
        }
        self.alias = Some(Ident::new(alias)?);
        Ok(self)
    }

    /// Attaches an alias (`AS alias`) in a fluent chain (recording any invalid identifier on `self`).
    #[must_use]
    pub fn as_(mut self, alias: impl IntoIdent) -> Self {
        if self.select_error().is_none() {
            match alias.into_ident() {
                Ok(id) => self.alias = Some(id),
                Err(err) => self.error = Some(err),
            }
        }
        self
    }

    /// Requires an index on SQLite-family SELECT FROM/JOIN references only.
    /// Invalid identifiers remain sticky; other dialects and write targets reject hints.
    #[must_use]
    pub fn indexed_by(mut self, index: impl IntoIdent) -> Self {
        if self.select_error().is_none() {
            match index.into_ident() {
                Ok(index) => {
                    self.indexed_by = Some(index);
                    self.error = Some(DbError::new(ErrorKind::Unsupported));
                }
                Err(error) => self.error = Some(error),
            }
        }
        self
    }

    /// Qualifies `column` with this table's alias (if set) or its table name.
    #[must_use]
    pub fn col(&self, column: impl IntoIdent) -> Expr {
        if let Some(err) = self.select_error() {
            return Expr::Invalid(err);
        }
        let qualifier = self.alias.as_ref().unwrap_or(&self.table).clone();
        match column.into_ident() {
            Ok(col_id) => Expr::Column(ColumnRef {
                table: Some(qualifier),
                column: col_id,
            }),
            Err(err) => Expr::Invalid(err),
        }
    }

    pub(crate) fn select_error(&self) -> Option<DbError> {
        match self.error {
            Some(error) if self.indexed_by.is_some() && error.kind() == ErrorKind::Unsupported => {
                None
            }
            error => error,
        }
    }
}

/// Conversion into a [`TableRef`] (recording invalid identifiers lazily when constructed fluently).
pub trait IntoTableRef {
    /// Converts `self` into a [`TableRef`].
    fn into_table_ref(self) -> TableRef;
}

impl IntoTableRef for TableRef {
    fn into_table_ref(self) -> TableRef {
        self
    }
}

impl IntoTableRef for &TableRef {
    fn into_table_ref(self) -> TableRef {
        self.clone()
    }
}

impl<I: IntoIdent> IntoTableRef for I {
    fn into_table_ref(self) -> TableRef {
        match self.into_ident() {
            Ok(id) => TableRef::from_ident(id),
            Err(err) => TableRef::invalid(err),
        }
    }
}

/// A column reference, optionally qualified with a table or alias name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColumnRef {
    /// Optional table or alias qualifier.
    pub table: Option<Ident>,
    /// Column name.
    pub column: Ident,
}

impl ColumnRef {
    /// Creates an unqualified column reference.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `column` is not a valid [`Ident`].
    pub fn new(column: impl Into<String>) -> Result<Self, DbError> {
        Ok(Self {
            table: None,
            column: Ident::new(column)?,
        })
    }

    /// Creates a table-qualified column reference (`table.column`).
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `table` or `column` is invalid.
    pub fn qualified(table: impl Into<String>, column: impl Into<String>) -> Result<Self, DbError> {
        Ok(Self {
            table: Some(Ident::new(table)?),
            column: Ident::new(column)?,
        })
    }

    /// Creates a column reference from a validated [`Ident`].
    #[must_use]
    pub const fn from_ident(column: Ident) -> Self {
        Self {
            table: None,
            column,
        }
    }
}

/// Sort direction for `ORDER BY`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderDir {
    /// Ascending (`ASC`).
    Asc,
    /// Descending (`DESC`).
    Desc,
}

/// `NULL` ordering for `ORDER BY`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NullsOrder {
    /// `NULLS FIRST`.
    First,
    /// `NULLS LAST`.
    Last,
}

/// One `ORDER BY` item.
///
/// Construct with [`OrderBy::asc`] or [`OrderBy::desc`].
///
/// ```compile_fail
/// use neotales_dbapi::query::{col, OrderBy, OrderDir};
/// let _ = OrderBy { expr: col("id"), dir: OrderDir::Asc, nulls: None };
/// ```
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OrderBy {
    /// Expression to order by.
    pub expr: Expr,
    /// Sort direction.
    pub dir: OrderDir,
    /// Optional `NULLS FIRST` / `NULLS LAST`.
    pub nulls: Option<NullsOrder>,
}

impl OrderBy {
    /// Ascending ordering.
    #[must_use]
    pub fn asc(expr: impl IntoExpr) -> Self {
        Self {
            expr: expr.into_expr(),
            dir: OrderDir::Asc,
            nulls: None,
        }
    }

    /// Descending ordering.
    #[must_use]
    pub fn desc(expr: impl IntoExpr) -> Self {
        Self {
            expr: expr.into_expr(),
            dir: OrderDir::Desc,
            nulls: None,
        }
    }

    /// Requests `NULLS FIRST`.
    #[must_use]
    pub const fn nulls_first(mut self) -> Self {
        self.nulls = Some(NullsOrder::First);
        self
    }

    /// Requests `NULLS LAST`.
    #[must_use]
    pub const fn nulls_last(mut self) -> Self {
        self.nulls = Some(NullsOrder::Last);
        self
    }
}

/// Conversion into an [`OrderBy`] clause (expressions default to ascending).
pub trait IntoOrderBy {
    /// Converts `self` into an [`OrderBy`] item.
    fn into_order_by(self) -> OrderBy;
}

impl IntoOrderBy for OrderBy {
    fn into_order_by(self) -> OrderBy {
        self
    }
}

impl IntoOrderBy for Expr {
    fn into_order_by(self) -> OrderBy {
        OrderBy::asc(self)
    }
}

/// Join type in a `SELECT` query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum JoinKind {
    /// `INNER JOIN`.
    Inner,
    /// `LEFT JOIN`.
    Left,
    /// `RIGHT JOIN`.
    Right,
    /// `FULL OUTER JOIN`.
    Full,
    /// `CROSS JOIN`.
    Cross,
}

/// One join clause attached to a [`Select`].
///
/// Use [`JoinClause::new`] and the fluent setters to construct a clause.
///
/// ```compile_fail
/// use neotales_dbapi::query::{JoinClause, JoinKind, TableRef};
/// let _ = JoinClause { kind: JoinKind::Inner, table: TableRef::new("items").unwrap(), on: None };
/// ```
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct JoinClause {
    /// Join kind.
    pub kind: JoinKind,
    /// Joined table.
    pub table: TableRef,
    /// Optional `ON` predicate (must be `None` for `CROSS JOIN`).
    pub on: Option<Expr>,
}

impl JoinClause {
    /// Creates a join clause without an `ON` predicate.
    #[must_use]
    pub fn new(kind: JoinKind, table: impl Into<TableRef>) -> Self {
        Self {
            kind,
            table: table.into(),
            on: None,
        }
    }

    /// Sets the join predicate.
    #[must_use]
    pub fn with_on(mut self, on: impl IntoExpr) -> Self {
        self.on = Some(on.into_expr());
        self
    }
}

/// Common Table Expression (`WITH ...`).
///
/// Use [`Cte::new`] and its setters instead of a struct literal.
///
/// ```compile_fail
/// use neotales_dbapi::query::{Cte, Ident, Select};
/// let _ = Cte { name: Ident::new("items").unwrap(), recursive: false, query: Box::new(Select::new()) };
/// ```
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Cte {
    /// CTE name.
    pub name: Ident,
    /// Whether `WITH RECURSIVE` is required.
    pub recursive: bool,
    /// Inner query defining the CTE.
    pub query: Box<Select>,
}

impl Cte {
    /// Creates a CTE from a name and its defining query.
    #[must_use]
    pub fn new(name: impl Into<Ident>, query: Select) -> Self {
        Self {
            name: name.into(),
            recursive: false,
            query: Box::new(query),
        }
    }

    /// Marks this CTE as recursive.
    #[must_use]
    pub const fn recursive(mut self, recursive: bool) -> Self {
        self.recursive = recursive;
        self
    }
}

/// Row locking clause for `SELECT`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LockMode {
    /// `FOR UPDATE`.
    ForUpdate,
    /// `FOR SHARE` (`LOCK IN SHARE MODE` on `MariaDB`).
    ForShare,
    /// `FOR UPDATE SKIP LOCKED`.
    ForUpdateSkipLocked,
    /// `FOR UPDATE NOWAIT`.
    ForUpdateNoWait,
}

/// Set operation combining two `SELECT` statements.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SetOp {
    /// `UNION`.
    Union,
    /// `UNION ALL`.
    UnionAll,
    /// `INTERSECT`.
    Intersect,
    /// `EXCEPT`.
    Except,
}

/// Upsert action on conflict.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum ConflictAction {
    /// Ignore conflicting rows.
    DoNothing,
    /// Update specified columns on conflict.
    DoUpdate {
        /// Columns and replacement expressions.
        assignments: Vec<(Ident, Expr)>,
        /// Guard on the update action, not the conflict target.
        predicate: Option<Expr>,
    },
}

/// Conflict handling configuration for [`Insert`].
#[derive(Clone, Debug, PartialEq)]
pub struct OnConflict {
    /// Conflict target column names (`ON CONFLICT (cols)`).
    pub target: Vec<Ident>,
    /// Whether MySQL/MariaDB-specific untargeted semantics were explicitly opted into.
    pub(crate) mysql_untargeted: bool,
    /// Action taken on conflict.
    pub action: ConflictAction,
}

/// Binary SQL operators.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum BinOp {
    /// Null-safe equality.
    IsNotDistinctFrom,
    /// Null-safe inequality.
    IsDistinctFrom,
    /// `=`.
    Eq,
    /// `<>`.
    Ne,
    /// `<`.
    Lt,
    /// `<=`.
    Le,
    /// `>`.
    Gt,
    /// `>=`.
    Ge,
    /// `AND`.
    And,
    /// `OR`.
    Or,
    /// `LIKE`.
    Like,
    /// Case-insensitive `LIKE` (`ILIKE` or `LOWER(lhs) LIKE LOWER(rhs)`).
    ILike,
    /// `+`.
    Add,
    /// `-`.
    Sub,
    /// `*`.
    Mul,
    /// `/`.
    Div,
    /// Bitwise AND (`&`, or `bitAnd` on `ClickHouse`).
    BitAnd,
    /// Bitwise OR (`|`, or `bitOr` on `ClickHouse`).
    BitOr,
    /// Bitwise XOR (`^`, or `bitXor` on `ClickHouse`).
    BitXor,
    /// Bitwise left shift (`<<`, or `bitShiftLeft` on `ClickHouse`).
    Shl,
    /// Bitwise right shift (`>>`, or `bitShiftRight` on `ClickHouse`).
    Shr,
}

/// Unary SQL operators.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum UnaryOp {
    /// `NOT`.
    Not,
    /// Unary `-`.
    Neg,
    /// `IS NULL`.
    IsNull,
    /// `IS NOT NULL`.
    IsNotNull,
}

/// One projected item in a `SELECT` or `RETURNING` clause.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum SelectItem {
    /// Expression with an optional `AS alias`.
    Expr {
        /// Projected expression.
        expr: Expr,
        /// Optional output alias.
        alias: Option<Ident>,
    },
    /// `*`.
    Star,
    /// `table.*`.
    TableStar(Ident),
    /// Sticky validation error produced during fluent projection assembly.
    Invalid(DbError),
}

/// Conversion trait for turning Rust values into bound [`Value`] query parameters.
pub trait IntoQueryValue {
    /// Converts `self` into a detached [`Value`].
    fn into_query_value(self) -> Value;
}

impl IntoQueryValue for Value {
    fn into_query_value(self) -> Value {
        self
    }
}
impl IntoQueryValue for bool {
    fn into_query_value(self) -> Value {
        Value::Bool(self)
    }
}
impl IntoQueryValue for i8 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for i16 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for i32 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for i64 {
    fn into_query_value(self) -> Value {
        Value::I64(self)
    }
}
impl IntoQueryValue for u8 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for u16 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for u32 {
    fn into_query_value(self) -> Value {
        Value::I64(i64::from(self))
    }
}
impl IntoQueryValue for f32 {
    fn into_query_value(self) -> Value {
        Value::F64(f64::from(self))
    }
}
impl IntoQueryValue for f64 {
    fn into_query_value(self) -> Value {
        Value::F64(self)
    }
}
impl IntoQueryValue for String {
    fn into_query_value(self) -> Value {
        Value::Text(self)
    }
}
impl IntoQueryValue for &String {
    fn into_query_value(self) -> Value {
        Value::Text(self.clone())
    }
}
impl IntoQueryValue for &str {
    fn into_query_value(self) -> Value {
        Value::Text(self.to_owned())
    }
}
impl IntoQueryValue for Cow<'_, str> {
    fn into_query_value(self) -> Value {
        Value::Text(self.into_owned())
    }
}
impl IntoQueryValue for Arc<str> {
    fn into_query_value(self) -> Value {
        Value::Text((*self).to_owned())
    }
}
impl IntoQueryValue for Vec<u8> {
    fn into_query_value(self) -> Value {
        Value::Bytes(self)
    }
}
impl IntoQueryValue for &[u8] {
    fn into_query_value(self) -> Value {
        Value::Bytes(self.to_vec())
    }
}
impl<T: IntoQueryValue + StaticDbType> IntoQueryValue for Option<T> {
    fn into_query_value(self) -> Value {
        match self {
            Some(inner) => inner.into_query_value(),
            None => Value::Null(T::DB_TYPE),
        }
    }
}

/// Conversion into a typed AST expression [`Expr`].
///
/// Crucially, Rust string/scalar primitives convert exclusively into **bound parameter values**
/// (`Expr::Param`), never column identifiers or raw SQL fragments.
pub trait IntoExpr {
    /// Converts `self` into an [`Expr`].
    fn into_expr(self) -> Expr;
}

impl IntoExpr for Expr {
    fn into_expr(self) -> Expr {
        self
    }
}

impl IntoExpr for ColumnRef {
    fn into_expr(self) -> Expr {
        Expr::Column(self)
    }
}

impl<T: IntoQueryValue> IntoExpr for T {
    fn into_expr(self) -> Expr {
        Expr::Param(self.into_query_value())
    }
}

/// Conversion into a [`SelectItem`] (`&str` names a column, not a SQL literal).
pub trait IntoSelectItem {
    /// Converts `self` into a [`SelectItem`].
    fn into_select_item(self) -> SelectItem;
}

impl IntoSelectItem for SelectItem {
    fn into_select_item(self) -> SelectItem {
        self
    }
}

impl IntoSelectItem for Expr {
    fn into_select_item(self) -> SelectItem {
        SelectItem::Expr {
            expr: self,
            alias: None,
        }
    }
}

impl IntoSelectItem for ColumnRef {
    fn into_select_item(self) -> SelectItem {
        SelectItem::Expr {
            expr: Expr::Column(self),
            alias: None,
        }
    }
}

impl IntoSelectItem for Ident {
    fn into_select_item(self) -> SelectItem {
        SelectItem::Expr {
            expr: Expr::Column(ColumnRef::from_ident(self)),
            alias: None,
        }
    }
}

impl IntoSelectItem for &str {
    fn into_select_item(self) -> SelectItem {
        match Ident::new(self) {
            Ok(id) => SelectItem::Expr {
                expr: Expr::Column(ColumnRef::from_ident(id)),
                alias: None,
            },
            Err(err) => SelectItem::Invalid(err),
        }
    }
}

impl From<Expr> for SelectItem {
    fn from(expr: Expr) -> Self {
        Self::Expr { expr, alias: None }
    }
}

/// Conversion into a list of [`SelectItem`] projections (single item, array, `Vec`, or tuple).
pub trait IntoSelectList {
    /// Converts `self` into a `Vec<SelectItem>`.
    fn into_select_list(self) -> Vec<SelectItem>;
}

impl<T: IntoSelectItem> IntoSelectList for T {
    fn into_select_list(self) -> Vec<SelectItem> {
        vec![self.into_select_item()]
    }
}

impl<T: IntoSelectItem, const N: usize> IntoSelectList for [T; N] {
    fn into_select_list(self) -> Vec<SelectItem> {
        self.into_iter()
            .map(IntoSelectItem::into_select_item)
            .collect()
    }
}

impl<T: IntoSelectItem> IntoSelectList for Vec<T> {
    fn into_select_list(self) -> Vec<SelectItem> {
        self.into_iter()
            .map(IntoSelectItem::into_select_item)
            .collect()
    }
}

macro_rules! impl_into_select_list_tuple {
    ($($name:ident : $idx:tt),+ $(,)?) => {
        impl<$($name: IntoSelectItem),+> IntoSelectList for ($($name,)+) {
            fn into_select_list(self) -> Vec<SelectItem> {
                vec![$(self.$idx.into_select_item()),+]
            }
        }
    };
}

impl_into_select_list_tuple!(T0: 0, T1: 1);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6);
impl_into_select_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7);

/// Conversion into an `INSERT VALUES` row of [`Expr`] nodes (arrays, `Vec`, or heterogeneous tuples).
pub trait IntoRow {
    /// Converts `self` into a row vector.
    fn into_row(self) -> Vec<Expr>;
}

impl<E: IntoExpr, const N: usize> IntoRow for [E; N] {
    fn into_row(self) -> Vec<Expr> {
        self.into_iter().map(IntoExpr::into_expr).collect()
    }
}

impl<E: IntoExpr> IntoRow for Vec<E> {
    fn into_row(self) -> Vec<Expr> {
        self.into_iter().map(IntoExpr::into_expr).collect()
    }
}

macro_rules! impl_into_row_tuple {
    ($($name:ident : $idx:tt),+ $(,)?) => {
        impl<$($name: IntoExpr),+> IntoRow for ($($name,)+) {
            fn into_row(self) -> Vec<Expr> {
                vec![$(self.$idx.into_expr()),+]
            }
        }
    };
}

impl_into_row_tuple!(T0: 0);
impl_into_row_tuple!(T0: 0, T1: 1);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2, T3: 3);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6);
impl_into_row_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7);

/// Conversion into a sequence of [`Expr`] arguments (expressions, tuples, arrays, or `Vec`).
pub trait IntoExprList {
    /// Converts `self` into a `Vec<Expr>`.
    fn into_expr_list(self) -> Vec<Expr>;
}

impl<E: IntoExpr, const N: usize> IntoExprList for [E; N] {
    fn into_expr_list(self) -> Vec<Expr> {
        self.into_iter().map(IntoExpr::into_expr).collect()
    }
}

impl<E: IntoExpr> IntoExprList for Vec<E> {
    fn into_expr_list(self) -> Vec<Expr> {
        self.into_iter().map(IntoExpr::into_expr).collect()
    }
}

impl<E: Clone + IntoExpr> IntoExprList for &[E] {
    fn into_expr_list(self) -> Vec<Expr> {
        self.iter().cloned().map(IntoExpr::into_expr).collect()
    }
}

/// Conversion into a column-oriented [`Expr`] where strings denote column names rather than
/// bound parameter values.
///
/// Used by ergonomic predicate and ordering shortcuts (such as `where_eq`, `where_in`, and
/// `order_desc`) so both `"active"` and qualified expressions like `u.col("active")` or
/// `qcol!("u", "active")` work seamlessly without risking implicit string splitting.
pub trait IntoColumnExpr {
    /// Converts `self` into a column or general [`Expr`].
    fn into_column_expr(self) -> Expr;
}

impl IntoColumnExpr for Expr {
    fn into_column_expr(self) -> Expr {
        self
    }
}

impl IntoColumnExpr for ColumnRef {
    fn into_column_expr(self) -> Expr {
        Expr::Column(self)
    }
}

impl IntoColumnExpr for Ident {
    fn into_column_expr(self) -> Expr {
        Expr::Column(ColumnRef::from_ident(self))
    }
}

impl IntoColumnExpr for &Ident {
    fn into_column_expr(self) -> Expr {
        Expr::Column(ColumnRef::from_ident(self.clone()))
    }
}

impl IntoColumnExpr for &str {
    fn into_column_expr(self) -> Expr {
        match Ident::new(self) {
            Ok(id) => Expr::Column(ColumnRef::from_ident(id)),
            Err(err) => Expr::Invalid(err),
        }
    }
}

impl IntoColumnExpr for String {
    fn into_column_expr(self) -> Expr {
        match Ident::new(self) {
            Ok(id) => Expr::Column(ColumnRef::from_ident(id)),
            Err(err) => Expr::Invalid(err),
        }
    }
}

impl IntoColumnExpr for &String {
    fn into_column_expr(self) -> Expr {
        match Ident::new(self.as_str()) {
            Ok(id) => Expr::Column(ColumnRef::from_ident(id)),
            Err(err) => Expr::Invalid(err),
        }
    }
}

/// A named-column row for [`Insert::row`] and [`Insert::rows`] (typically built with
/// [`crate::row!`]).
///
/// Each entry pairs a validated SQL column name with an [`Expr`], so callers never depend on
/// table schema column order and can omit columns with database defaults (such as auto-generated
/// primary keys).
#[derive(Clone, Default, PartialEq)]
pub struct NamedRow {
    pub(crate) entries: Vec<(Ident, Expr)>,
    pub(crate) error: Option<DbError>,
}

impl fmt::Debug for NamedRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NamedRow")
            .field("column_count", &self.entries.len())
            .field("has_error", &self.error.is_some())
            .finish_non_exhaustive()
    }
}

impl NamedRow {
    /// Creates an empty named row.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty named row pre-sized for `capacity` columns.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
            error: None,
        }
    }

    fn record_error(&mut self, err: DbError) {
        if self.error.is_none() {
            self.error = Some(err);
        }
    }

    /// Adds a `(column, value)` pair to this row.
    ///
    /// Duplicate column names within the same row record a validation error surfaced on render.
    #[must_use]
    pub fn set(mut self, column: impl IntoIdent, expr: impl IntoExpr) -> Self {
        match column.into_ident() {
            Ok(id) => {
                if self.entries.iter().any(|(existing, _)| existing == &id) {
                    self.record_error(DbError::new(ErrorKind::InvalidArgument));
                } else {
                    self.entries.push((id, expr.into_expr()));
                }
            }
            Err(err) => self.record_error(err),
        }
        self
    }

    /// Conditionally adds `(column, value)` when `Some(value)`; omits the column when `None`.
    #[must_use]
    pub fn set_opt<V: IntoExpr>(self, column: impl IntoIdent, value: Option<V>) -> Self {
        match value {
            Some(v) => self.set(column, v),
            None => self,
        }
    }

    /// Sets `column` to literal SQL `NULL`.
    #[must_use]
    pub fn set_null(self, column: impl IntoIdent) -> Self {
        self.set(column, Expr::Null)
    }

    /// Sets `column` to a typed bound `NULL` parameter (`Value::Null(db_type)`).
    #[must_use]
    pub fn set_typed_null(self, column: impl IntoIdent, db_type: DbType) -> Self {
        self.set(column, Expr::typed_null(db_type))
    }

    /// Returns the number of columns set on this row.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether this row has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Converts a struct or row payload into a [`NamedRow`] for column-named inserts and upserts.
///
/// Derive automatically via `#[derive(neotales_dbapi::ToRow)]`.
pub trait ToRow {
    /// Builds a [`NamedRow`] preserving column names and omitting any skipped fields.
    fn to_named_row(&self) -> NamedRow;
}

impl ToRow for NamedRow {
    fn to_named_row(&self) -> NamedRow {
        self.clone()
    }
}

impl<T: ToRow + ?Sized> ToRow for &T {
    fn to_named_row(&self) -> NamedRow {
        (*self).to_named_row()
    }
}

macro_rules! impl_into_expr_list_tuple {
    ($($name:ident : $idx:tt),+ $(,)?) => {
        impl<$($name: IntoExpr),+> IntoExprList for ($($name,)+) {
            fn into_expr_list(self) -> Vec<Expr> {
                vec![$(self.$idx.into_expr()),+]
            }
        }
    };
}

impl_into_expr_list_tuple!(T0: 0);
impl_into_expr_list_tuple!(T0: 0, T1: 1);
impl_into_expr_list_tuple!(T0: 0, T1: 1, T2: 2);
impl_into_expr_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3);
impl_into_expr_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4);
impl_into_expr_list_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5);

/// Portable, closed set of cast destinations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CastType {
    /// Text representation.
    Text,
    /// Signed 64-bit integer.
    BigInt,
}

/// Typed SQL expression node.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub enum Expr {
    /// Cast to a portable destination type.
    Cast {
        /// Operand.
        expr: Box<Self>,
        /// Destination type.
        ty: CastType,
    },
    /// Column reference.
    Column(ColumnRef),
    /// Bound parameter value (rendered as dialect placeholder, never concatenated into SQL).
    Param(Value),
    /// Literal SQL `NULL`.
    Null,
    /// Upsert rejected/incoming row column (`"excluded"."col"` / ``VALUES(`col`)``).
    Excluded(Ident),
    /// Binary operation.
    Binary {
        /// Left operand.
        left: Box<Self>,
        /// Operator.
        op: BinOp,
        /// Right operand.
        right: Box<Self>,
    },
    /// Flat n-ary `AND` conjunction (avoids stack overflow on long filter chains).
    And(Vec<Self>),
    /// Flat n-ary `OR` disjunction.
    Or(Vec<Self>),
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<Self>,
    },
    /// `IN (...)` or `NOT IN (...)`.
    InList {
        /// Left-hand expression.
        expr: Box<Self>,
        /// List expressions.
        list: Vec<Self>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// `BETWEEN low AND high` or `NOT BETWEEN`.
    Between {
        /// Subject expression.
        expr: Box<Self>,
        /// Lower bound.
        low: Box<Self>,
        /// Upper bound.
        high: Box<Self>,
        /// True for `NOT BETWEEN`.
        negated: bool,
    },
    /// SQL function call (`name(args...)`).
    Func {
        /// Validated ASCII function name.
        name: FunctionName,
        /// Arguments.
        args: Vec<Self>,
        /// Optional `DISTINCT` modifier (e.g. `COUNT(DISTINCT col)`).
        distinct: bool,
    },
    /// Wildcard `*` argument (for `COUNT(*)`).
    Wildcard,
    /// `CASE WHEN ... THEN ... ELSE ... END`.
    Case {
        /// `WHEN cond THEN result` branches.
        when_then: Vec<(Self, Self)>,
        /// Optional `ELSE` expression.
        else_expr: Option<Box<Self>>,
    },
    /// Scalar subquery `(SELECT ...)`.
    Subquery(Box<Select>),
    /// `EXISTS (SELECT ...)`.
    Exists(Box<Select>),
    /// Scalar membership `(expr [NOT] IN (SELECT ...))`.
    InSubquery {
        /// Left-hand expression.
        expr: Box<Self>,
        /// Subquery returning one column.
        select: Box<Select>,
        /// True for `NOT IN`.
        negated: bool,
    },
    /// Raw SQL fragment whose unquoted `?` placeholders are bound to `params`.
    Raw {
        /// SQL fragment using `?` placeholders.
        sql: String,
        /// Positional values corresponding to `?` in `sql`.
        params: Vec<Value>,
    },
    /// Per-dialect expression override with optional fallback default.
    ByDialect {
        /// Default expression when no dialect override matches.
        default: Option<Box<Self>>,
        /// Explicit dialect-specific expressions.
        overrides: Vec<(Dialect, Self)>,
    },
    /// Sticky validation error captured during fluent builder construction.
    Invalid(DbError),
}

impl fmt::Debug for Expr {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cast { ty, .. } => formatter
                .debug_struct("Expr::Cast")
                .field("ty", ty)
                .finish_non_exhaustive(),
            Self::Column(col) => formatter.debug_tuple("Expr::Column").field(col).finish(),
            Self::Param(v) => formatter
                .debug_tuple("Expr::Param")
                .field(&v.db_type())
                .finish(),
            Self::Null => formatter.write_str("Expr::Null"),
            Self::Excluded(col) => formatter.debug_tuple("Expr::Excluded").field(col).finish(),
            Self::Binary { op, .. } => formatter
                .debug_struct("Expr::Binary")
                .field("op", op)
                .finish_non_exhaustive(),
            Self::And(items) => formatter
                .debug_struct("Expr::And")
                .field("len", &items.len())
                .finish_non_exhaustive(),
            Self::Or(items) => formatter
                .debug_struct("Expr::Or")
                .field("len", &items.len())
                .finish_non_exhaustive(),
            Self::Unary { op, .. } => formatter
                .debug_struct("Expr::Unary")
                .field("op", op)
                .finish_non_exhaustive(),
            Self::InList { list, negated, .. } => formatter
                .debug_struct("Expr::InList")
                .field("len", &list.len())
                .field("negated", negated)
                .finish_non_exhaustive(),
            Self::Between { negated, .. } => formatter
                .debug_struct("Expr::Between")
                .field("negated", negated)
                .finish_non_exhaustive(),
            Self::Func {
                name,
                args,
                distinct,
            } => formatter
                .debug_struct("Expr::Func")
                .field("name", name)
                .field("arg_count", &args.len())
                .field("distinct", distinct)
                .finish_non_exhaustive(),
            Self::Wildcard => formatter.write_str("Expr::Wildcard"),
            Self::Case {
                when_then,
                else_expr,
            } => formatter
                .debug_struct("Expr::Case")
                .field("arms", &when_then.len())
                .field("has_else", &else_expr.is_some())
                .finish_non_exhaustive(),
            Self::Subquery(_) => formatter.write_str("Expr::Subquery(..)"),
            Self::Exists(_) => formatter.write_str("Expr::Exists(..)"),
            Self::InSubquery { negated, .. } => formatter
                .debug_struct("Expr::InSubquery")
                .field("negated", negated)
                .finish_non_exhaustive(),
            Self::Raw { sql, params } => formatter
                .debug_struct("Expr::Raw")
                .field("sql_len", &sql.len())
                .field("param_count", &params.len())
                .finish_non_exhaustive(),
            Self::ByDialect { default, overrides } => formatter
                .debug_struct("Expr::ByDialect")
                .field("has_default", &default.is_some())
                .field("override_count", &overrides.len())
                .finish_non_exhaustive(),
            Self::Invalid(err) => formatter.debug_tuple("Expr::Invalid").field(err).finish(),
        }
    }
}

fn drain_ast(mut exprs: Vec<Expr>, mut selects: Vec<Select>) {
    while !exprs.is_empty() || !selects.is_empty() {
        while let Some(mut node) = exprs.pop() {
            node.drain_children(&mut exprs, &mut selects);
        }
        while let Some(mut select) = selects.pop() {
            select.drain_children(&mut exprs, &mut selects);
        }
    }
}

impl Drop for Expr {
    fn drop(&mut self) {
        if matches!(
            self,
            Self::Column(_)
                | Self::Param(_)
                | Self::Null
                | Self::Excluded(_)
                | Self::Wildcard
                | Self::Raw { .. }
                | Self::Invalid(_)
        ) {
            return;
        }
        let mut exprs = Vec::new();
        let mut selects = Vec::new();
        self.drain_children(&mut exprs, &mut selects);
        drain_ast(exprs, selects);
    }
}

impl Expr {
    /// Null-safe equality (SQLite 3.39+ and SQL Server 2022).
    #[must_use]
    pub fn is_not_distinct_from(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::IsNotDistinctFrom, rhs.into_expr())
    }

    /// Null-safe inequality (SQLite 3.39+ and SQL Server 2022).
    #[must_use]
    pub fn is_distinct_from(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::IsDistinctFrom, rhs.into_expr())
    }

    /// Casts to a portable destination. `ClickHouse` rejects portable casts.
    #[must_use]
    pub fn cast(self, ty: CastType) -> Self {
        Self::Cast {
            expr: Box::new(self),
            ty,
        }
    }

    fn drain_children(&mut self, exprs: &mut Vec<Self>, selects: &mut Vec<Select>) {
        match self {
            Self::Column(_)
            | Self::Param(_)
            | Self::Null
            | Self::Excluded(_)
            | Self::Wildcard
            | Self::Raw { .. }
            | Self::Invalid(_) => {}
            Self::Binary { left, right, .. } => {
                exprs.push(std::mem::replace(left.as_mut(), Self::Null));
                exprs.push(std::mem::replace(right.as_mut(), Self::Null));
            }
            Self::And(items) | Self::Or(items) => exprs.append(items),
            Self::Unary { expr, .. } | Self::Cast { expr, .. } => {
                exprs.push(std::mem::replace(expr.as_mut(), Self::Null));
            }
            Self::InList { expr, list, .. } => {
                exprs.push(std::mem::replace(expr.as_mut(), Self::Null));
                exprs.append(list);
            }
            Self::Between {
                expr, low, high, ..
            } => {
                exprs.push(std::mem::replace(expr.as_mut(), Self::Null));
                exprs.push(std::mem::replace(low.as_mut(), Self::Null));
                exprs.push(std::mem::replace(high.as_mut(), Self::Null));
            }
            Self::Func { args, .. } => exprs.append(args),
            Self::Case {
                when_then,
                else_expr,
            } => {
                for (cond, then) in std::mem::take(when_then) {
                    exprs.push(cond);
                    exprs.push(then);
                }
                if let Some(mut el) = else_expr.take() {
                    exprs.push(std::mem::replace(el.as_mut(), Self::Null));
                }
            }
            Self::Subquery(select) | Self::Exists(select) => {
                selects.push(std::mem::take(select.as_mut()));
            }
            Self::InSubquery { expr, select, .. } => {
                exprs.push(std::mem::replace(expr.as_mut(), Self::Null));
                selects.push(std::mem::take(select.as_mut()));
            }
            Self::ByDialect { default, overrides } => {
                if let Some(mut d) = default.take() {
                    exprs.push(std::mem::replace(d.as_mut(), Self::Null));
                }
                for (_, expr) in std::mem::take(overrides) {
                    exprs.push(expr);
                }
            }
        }
    }

    /// Column expression from a validated [`ColumnRef`].
    #[must_use]
    pub const fn col(column: ColumnRef) -> Self {
        Self::Column(column)
    }

    /// Shorthand validated column expression (`Result` for eager validation).
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `name` is invalid.
    pub fn column(name: impl Into<String>) -> Result<Self, DbError> {
        Ok(Self::Column(ColumnRef::new(name)?))
    }

    /// Shorthand validated table-qualified column expression.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if either identifier is invalid.
    pub fn qualified_column(
        table: impl Into<String>,
        column: impl Into<String>,
    ) -> Result<Self, DbError> {
        Ok(Self::Column(ColumnRef::qualified(table, column)?))
    }

    /// Bound parameter value.
    #[must_use]
    pub fn val(value: impl IntoQueryValue) -> Self {
        Self::Param(value.into_query_value())
    }

    /// Typed SQL NULL parameter (`Value::Null(db_type)`).
    #[must_use]
    pub const fn typed_null(db_type: DbType) -> Self {
        Self::Param(Value::Null(db_type))
    }

    /// Untyped SQL NULL parameter (`Value::Null(DbType::Untyped)`).
    #[must_use]
    pub const fn untyped_null() -> Self {
        Self::Param(Value::Null(DbType::Untyped))
    }

    /// Literal SQL `NULL`.
    #[must_use]
    pub const fn null() -> Self {
        Self::Null
    }

    /// `COUNT(*)` aggregate expression.
    #[must_use]
    pub fn count_all() -> Self {
        Self::Func {
            name: FunctionName::from_static("COUNT"),
            args: vec![Self::Wildcard],
            distinct: false,
        }
    }

    /// SQL function call (`name(args...)`).
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `name` contains characters outside ASCII
    /// alphanumeric, `_`, or `.`.
    pub fn func(name: impl Into<String>, args: Vec<Self>) -> Result<Self, DbError> {
        Ok(Self::Func {
            name: FunctionName::new(name)?,
            args,
            distinct: false,
        })
    }

    /// `DISTINCT` SQL function call (`name(DISTINCT args...)`).
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `name` is invalid or `args` is empty.
    pub fn func_distinct(name: impl Into<String>, args: Vec<Self>) -> Result<Self, DbError> {
        let name = FunctionName::new(name)?;
        if args.is_empty() {
            return Err(DbError::invalid(InvalidArgumentReason::InvalidFunctionName));
        }
        Ok(Self::Func {
            name,
            args,
            distinct: true,
        })
    }

    /// `CASE WHEN ... THEN ... ELSE ... END` expression.
    #[must_use]
    pub fn case(when_then: Vec<(Self, Self)>, else_expr: Option<Self>) -> Self {
        Self::Case {
            when_then,
            else_expr: else_expr.map(Box::new),
        }
    }

    /// Scalar subquery expression `(SELECT ...)`.
    #[must_use]
    pub fn subquery(select: Select) -> Self {
        Self::Subquery(Box::new(select))
    }

    /// `EXISTS (SELECT ...)` predicate.
    #[must_use]
    pub fn exists(select: Select) -> Self {
        Self::Exists(Box::new(select))
    }

    /// Escape-hatch raw SQL fragment using `?` placeholders bound to `params`.
    #[must_use]
    pub fn raw(sql: impl Into<String>, params: Vec<Value>) -> Self {
        Self::Raw {
            sql: sql.into(),
            params,
        }
    }

    /// Expression that selects a dialect-specific override when rendering.
    #[must_use]
    pub fn by_dialect(default: Option<Self>, overrides: Vec<(Dialect, Self)>) -> Self {
        Self::ByDialect {
            default: default.map(Box::new),
            overrides,
        }
    }

    /// Attaches a dialect-specific alternative to this expression (using `self` as default).
    #[must_use]
    pub fn for_dialect(mut self, dialect: Dialect, replacement: impl IntoExpr) -> Self {
        let rep = replacement.into_expr();
        if let Self::ByDialect { overrides, .. } = &mut self {
            if let Some((_, slot)) = overrides.iter_mut().find(|(d, _)| *d == dialect) {
                *slot = rep;
            } else {
                overrides.push((dialect, rep));
            }
            return self;
        }
        Self::ByDialect {
            default: Some(Box::new(self)),
            overrides: vec![(dialect, rep)],
        }
    }

    /// Logical negation `NOT (self)`.
    #[must_use]
    pub fn negate(self) -> Self {
        Self::Unary {
            op: UnaryOp::Not,
            expr: Box::new(self),
        }
    }

    /// Numeric negation `-(self)`.
    #[must_use]
    pub fn arith_neg(self) -> Self {
        Self::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(self),
        }
    }

    /// `=` comparison.
    #[must_use]
    pub fn eq(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Eq, rhs.into_expr())
    }

    /// `<>` comparison.
    #[must_use]
    pub fn ne(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Ne, rhs.into_expr())
    }

    /// `<` comparison.
    #[must_use]
    pub fn lt(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Lt, rhs.into_expr())
    }

    /// `<=` comparison.
    #[must_use]
    pub fn le(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Le, rhs.into_expr())
    }

    /// `>` comparison.
    #[must_use]
    pub fn gt(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Gt, rhs.into_expr())
    }

    /// `>=` comparison.
    #[must_use]
    pub fn ge(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Ge, rhs.into_expr())
    }

    /// Logical `AND` (flattens into an n-ary conjunction).
    #[must_use]
    pub fn and(mut self, rhs: impl IntoExpr) -> Self {
        let mut rhs = rhs.into_expr();
        match (&mut self, &mut rhs) {
            (Self::And(lhs), Self::And(r)) => {
                lhs.append(r);
                self
            }
            (Self::And(lhs), _) => {
                lhs.push(rhs);
                self
            }
            (_, Self::And(r)) => {
                let rest = std::mem::take(r);
                let mut items = Vec::with_capacity(rest.len() + 1);
                items.push(self);
                items.extend(rest);
                Self::And(items)
            }
            _ => Self::And(vec![self, rhs]),
        }
    }

    /// Logical `OR` (flattens into an n-ary disjunction).
    #[must_use]
    pub fn or(mut self, rhs: impl IntoExpr) -> Self {
        let mut rhs = rhs.into_expr();
        match (&mut self, &mut rhs) {
            (Self::Or(lhs), Self::Or(r)) => {
                lhs.append(r);
                self
            }
            (Self::Or(lhs), _) => {
                lhs.push(rhs);
                self
            }
            (_, Self::Or(r)) => {
                let rest = std::mem::take(r);
                let mut items = Vec::with_capacity(rest.len() + 1);
                items.push(self);
                items.extend(rest);
                Self::Or(items)
            }
            _ => Self::Or(vec![self, rhs]),
        }
    }

    /// `LIKE` comparison.
    #[must_use]
    pub fn like(self, pattern: impl IntoExpr) -> Self {
        self.binary(BinOp::Like, pattern.into_expr())
    }

    /// `NOT LIKE` comparison (`NOT (self LIKE pattern)`).
    #[must_use]
    pub fn not_like(self, pattern: impl IntoExpr) -> Self {
        self.like(pattern).negate()
    }

    /// Case-insensitive `LIKE` (`ILIKE` on PG/`ClickHouse`, `LOWER(...) LIKE LOWER(...)` elsewhere).
    #[must_use]
    pub fn ilike(self, pattern: impl IntoExpr) -> Self {
        self.binary(BinOp::ILike, pattern.into_expr())
    }

    /// Arithmetic `+`.
    #[must_use]
    pub fn plus(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Add, rhs.into_expr())
    }

    /// Arithmetic `-`.
    #[must_use]
    pub fn minus(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Sub, rhs.into_expr())
    }

    /// Arithmetic `*`.
    #[must_use]
    pub fn times(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Mul, rhs.into_expr())
    }

    /// Arithmetic `/`.
    #[must_use]
    pub fn divided_by(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Div, rhs.into_expr())
    }

    /// Bitwise AND (`&` / `bitAnd`).
    #[must_use]
    pub fn bit_and(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::BitAnd, rhs.into_expr())
    }

    /// Bitwise OR (`|` / `bitOr`).
    #[must_use]
    pub fn bit_or(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::BitOr, rhs.into_expr())
    }

    /// Bitwise XOR (`^` / `bitXor`).
    #[must_use]
    pub fn bit_xor(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::BitXor, rhs.into_expr())
    }

    /// Bitwise left shift (`<<` / `bitShiftLeft`).
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn shl(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Shl, rhs.into_expr())
    }

    /// Bitwise right shift (`>>` / `bitShiftRight`).
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn shr(self, rhs: impl IntoExpr) -> Self {
        self.binary(BinOp::Shr, rhs.into_expr())
    }

    fn binary(self, op: BinOp, rhs: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op,
            right: Box::new(rhs),
        }
    }

    /// `IS NULL` predicate.
    #[must_use]
    pub fn is_null(self) -> Self {
        Self::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(self),
        }
    }

    /// `IS NOT NULL` predicate.
    #[must_use]
    pub fn is_not_null(self) -> Self {
        Self::Unary {
            op: UnaryOp::IsNotNull,
            expr: Box::new(self),
        }
    }

    /// `IN (...)` predicate (an empty list renders `1 = 0`).
    #[must_use]
    pub fn in_list<I, E>(self, list: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        Self::InList {
            expr: Box::new(self),
            list: list.into_iter().map(IntoExpr::into_expr).collect(),
            negated: false,
        }
    }

    /// `NOT IN (...)` predicate (an empty list renders `1 = 1`).
    #[must_use]
    pub fn not_in_list<I, E>(self, list: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        Self::InList {
            expr: Box::new(self),
            list: list.into_iter().map(IntoExpr::into_expr).collect(),
            negated: true,
        }
    }

    /// Builds `IN` while retaining at most `limit` items. Consumes at most `limit + 1`.
    ///
    /// # Errors
    /// Returns `InvalidArgument` at the first excess item; the iterator need not be finite.
    pub fn try_in_list_bounded<I, E>(self, list: I, limit: usize) -> Result<Self, DbError>
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        self.try_list_bounded(list, limit, false)
    }

    /// Builds `NOT IN` with the same retention and consumption bounds as `try_in_list_bounded`.
    ///
    /// # Errors
    /// Returns `InvalidArgument` at the first excess item.
    pub fn try_not_in_list_bounded<I, E>(self, list: I, limit: usize) -> Result<Self, DbError>
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        self.try_list_bounded(list, limit, true)
    }

    fn try_list_bounded<I, E>(self, list: I, limit: usize, negated: bool) -> Result<Self, DbError>
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        let mut items = Vec::new();
        for item in list {
            if items.len() == limit {
                return Err(DbError::invalid(InvalidArgumentReason::TooManyParameters));
            }
            items.push(item.into_expr());
        }
        Ok(Self::InList {
            expr: Box::new(self),
            list: items,
            negated,
        })
    }

    /// `self IN (SELECT ...)` predicate.
    #[must_use]
    pub fn in_subquery(self, select: Select) -> Self {
        Self::InSubquery {
            expr: Box::new(self),
            select: Box::new(select),
            negated: false,
        }
    }

    /// `self NOT IN (SELECT ...)` predicate.
    #[must_use]
    pub fn not_in_subquery(self, select: Select) -> Self {
        Self::InSubquery {
            expr: Box::new(self),
            select: Box::new(select),
            negated: true,
        }
    }

    /// `BETWEEN low AND high` predicate.
    #[must_use]
    pub fn between(self, low: impl IntoExpr, high: impl IntoExpr) -> Self {
        Self::Between {
            expr: Box::new(self),
            low: Box::new(low.into_expr()),
            high: Box::new(high.into_expr()),
            negated: false,
        }
    }

    /// `NOT BETWEEN low AND high` predicate.
    #[must_use]
    pub fn not_between(self, low: impl IntoExpr, high: impl IntoExpr) -> Self {
        Self::Between {
            expr: Box::new(self),
            low: Box::new(low.into_expr()),
            high: Box::new(high.into_expr()),
            negated: true,
        }
    }

    /// Ascending [`OrderBy`] item for this expression.
    #[must_use]
    pub fn asc(self) -> OrderBy {
        OrderBy::asc(self)
    }

    /// Descending [`OrderBy`] item for this expression.
    #[must_use]
    pub fn desc(self) -> OrderBy {
        OrderBy::desc(self)
    }

    /// Wraps this expression as a [`SelectItem`] with an alias (`AS alias`), checking eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `alias` is not a valid [`Ident`].
    pub fn alias(self, alias: impl Into<String>) -> Result<SelectItem, DbError> {
        Ok(SelectItem::Expr {
            expr: self,
            alias: Some(Ident::new(alias)?),
        })
    }

    /// Fluent alias constructor recording any invalid identifier inside [`SelectItem::Invalid`].
    #[must_use]
    pub fn as_(self, alias: impl IntoIdent) -> SelectItem {
        match alias.into_ident() {
            Ok(id) => SelectItem::Expr {
                expr: self,
                alias: Some(id),
            },
            Err(err) => SelectItem::Invalid(err),
        }
    }
}

impl<R: IntoExpr> Add<R> for Expr {
    type Output = Self;
    fn add(self, rhs: R) -> Self::Output {
        self.plus(rhs)
    }
}
impl<R: IntoExpr> Sub<R> for Expr {
    type Output = Self;
    fn sub(self, rhs: R) -> Self::Output {
        self.minus(rhs)
    }
}
impl<R: IntoExpr> Mul<R> for Expr {
    type Output = Self;
    fn mul(self, rhs: R) -> Self::Output {
        self.times(rhs)
    }
}
impl<R: IntoExpr> Div<R> for Expr {
    type Output = Self;
    fn div(self, rhs: R) -> Self::Output {
        self.divided_by(rhs)
    }
}
impl Neg for Expr {
    type Output = Self;
    fn neg(self) -> Self::Output {
        self.arith_neg()
    }
}
impl Not for Expr {
    type Output = Self;
    fn not(self) -> Self::Output {
        self.negate()
    }
}
impl<R: IntoExpr> BitAnd<R> for Expr {
    type Output = Self;
    fn bitand(self, rhs: R) -> Self::Output {
        self.and(rhs)
    }
}
impl<R: IntoExpr> BitOr<R> for Expr {
    type Output = Self;
    fn bitor(self, rhs: R) -> Self::Output {
        self.or(rhs)
    }
}

/// Abstract `SELECT` statement builder.
#[derive(Clone, Default, PartialEq)]
pub struct Select {
    pub(crate) ctes: Vec<Cte>,
    pub(crate) distinct: bool,
    pub(crate) items: Vec<SelectItem>,
    pub(crate) from: Option<TableRef>,
    pub(crate) joins: Vec<JoinClause>,
    pub(crate) where_expr: Option<Expr>,
    pub(crate) group_by: Vec<Expr>,
    pub(crate) having: Option<Expr>,
    pub(crate) order_by: Vec<OrderBy>,
    pub(crate) limit: Option<u64>,
    pub(crate) offset: Option<u64>,
    pub(crate) lock: Option<LockMode>,
    pub(crate) set_ops: Vec<(SetOp, Self)>,
    pub(crate) overrides: Vec<(Dialect, BuiltQuery)>,
    pub(crate) error: Option<DbError>,
}

impl fmt::Debug for Select {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Select")
            .field("item_count", &self.items.len())
            .field("has_from", &self.from.is_some())
            .field("join_count", &self.joins.len())
            .field("has_where", &self.where_expr.is_some())
            .field("limit", &self.limit)
            .field("offset", &self.offset)
            .field("override_count", &self.overrides.len())
            .finish_non_exhaustive()
    }
}

macro_rules! impl_where_shortcuts {
    () => {
        /// Conjoins a nonempty OR group with existing constraints.
        #[must_use]
        pub fn where_any(mut self, predicates: impl IntoExprList) -> Self {
            let predicates = predicates.into_expr_list();
            if predicates.is_empty() {
                self.error
                    .get_or_insert(DbError::new(crate::ErrorKind::InvalidArgument));
                return self;
            }
            self.where_expr(Expr::Or(predicates))
        }

        /// Conjoins an inclusive range with existing constraints.
        #[must_use]
        pub fn where_between(
            self,
            column: impl IntoColumnExpr,
            low: impl IntoExpr,
            high: impl IntoExpr,
        ) -> Self {
            self.where_expr(column.into_column_expr().between(low, high))
        }

        /// Conjoins an excluded inclusive range with existing constraints.
        #[must_use]
        pub fn where_not_between(
            self,
            column: impl IntoColumnExpr,
            low: impl IntoExpr,
            high: impl IntoExpr,
        ) -> Self {
            self.where_expr(column.into_column_expr().not_between(low, high))
        }

        /// Adds `column = value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_eq(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().eq(value))
        }

        /// Adds `column <> value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_ne(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().ne(value))
        }

        /// Adds `column < value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_lt(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().lt(value))
        }

        /// Adds `column <= value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_le(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().le(value))
        }

        /// Adds `column > value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_gt(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().gt(value))
        }

        /// Adds `column >= value` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_ge(self, column: impl IntoColumnExpr, value: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().ge(value))
        }

        /// Adds `column IN (values...)` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_in(self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
            self.where_expr(column.into_column_expr().in_list(values.into_expr_list()))
        }

        /// Adds `column NOT IN (values...)` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_not_in(self, column: impl IntoColumnExpr, values: impl IntoExprList) -> Self {
            self.where_expr(
                column
                    .into_column_expr()
                    .not_in_list(values.into_expr_list()),
            )
        }

        /// Adds `column LIKE pattern` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_like(self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().like(pattern))
        }

        /// Adds a case-insensitive `LIKE` predicate (`ILIKE` on `PostgreSQL`/`ClickHouse`,
        /// `LOWER(column) LIKE LOWER(pattern)` elsewhere) to the `WHERE` clause.
        #[must_use]
        pub fn where_ilike(self, column: impl IntoColumnExpr, pattern: impl IntoExpr) -> Self {
            self.where_expr(column.into_column_expr().ilike(pattern))
        }

        /// Adds `column IS NULL` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_null(self, column: impl IntoColumnExpr) -> Self {
            self.where_expr(column.into_column_expr().is_null())
        }

        /// Adds `column IS NOT NULL` to the `WHERE` clause (conjoined with `AND`).
        #[must_use]
        pub fn where_not_null(self, column: impl IntoColumnExpr) -> Self {
            self.where_expr(column.into_column_expr().is_not_null())
        }

        /// Conditionally adds `column = value` when `Some(value)`; leaves the query unchanged
        /// when `None`.
        #[must_use]
        pub fn where_eq_opt<V: IntoExpr>(
            self,
            column: impl IntoColumnExpr,
            value: Option<V>,
        ) -> Self {
            match value {
                Some(v) => self.where_eq(column, v),
                None => self,
            }
        }
    };
}

impl Drop for Select {
    fn drop(&mut self) {
        if self.ctes.is_empty()
            && self.items.is_empty()
            && self.joins.is_empty()
            && self.where_expr.is_none()
            && self.group_by.is_empty()
            && self.having.is_none()
            && self.order_by.is_empty()
            && self.set_ops.is_empty()
        {
            return;
        }
        let mut exprs = Vec::new();
        let mut selects = Vec::new();
        self.drain_children(&mut exprs, &mut selects);
        drain_ast(exprs, selects);
    }
}

impl Select {
    fn drain_children(&mut self, exprs: &mut Vec<Expr>, selects: &mut Vec<Self>) {
        for cte in std::mem::take(&mut self.ctes) {
            selects.push(*cte.query);
        }
        for item in std::mem::take(&mut self.items) {
            if let SelectItem::Expr { expr, .. } = item {
                exprs.push(expr);
            }
        }
        for join in std::mem::take(&mut self.joins) {
            if let Some(on) = join.on {
                exprs.push(on);
            }
        }
        if let Some(w) = self.where_expr.take() {
            exprs.push(w);
        }
        exprs.append(&mut self.group_by);
        if let Some(h) = self.having.take() {
            exprs.push(h);
        }
        for ord in std::mem::take(&mut self.order_by) {
            exprs.push(ord.expr);
        }
        for (_, sub) in std::mem::take(&mut self.set_ops) {
            selects.push(sub);
        }
    }

    /// Creates an empty `SELECT` builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `SELECT` builder targeting `table` (shorthand for `Select::new().from(table)`).
    #[must_use]
    pub fn from_table(table: impl IntoTableRef) -> Self {
        Self::new().from(table)
    }

    fn record_error(&mut self, err: DbError) {
        if self.error.is_none() {
            self.error = Some(err);
        }
    }

    /// Prepends a `WITH` Common Table Expression.
    #[must_use]
    pub fn with_cte(mut self, name: impl IntoIdent, query: Self) -> Self {
        match name.into_ident() {
            Ok(name) => self.ctes.push(Cte {
                name,
                recursive: false,
                query: Box::new(query),
            }),
            Err(err) => self.record_error(err),
        }
        self
    }

    /// Prepends a `WITH RECURSIVE` Common Table Expression.
    #[must_use]
    pub fn with_recursive_cte(mut self, name: impl IntoIdent, query: Self) -> Self {
        match name.into_ident() {
            Ok(name) => self.ctes.push(Cte {
                name,
                recursive: true,
                query: Box::new(query),
            }),
            Err(err) => self.record_error(err),
        }
        self
    }

    /// Enables `SELECT DISTINCT`.
    #[must_use]
    pub const fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Appends one or more projections (`col`, tuples `(a, b)`, arrays, or `SelectItem`).
    #[must_use]
    pub fn select(mut self, items: impl IntoSelectList) -> Self {
        for item in items.into_select_list() {
            if let SelectItem::Invalid(err) = item {
                self.record_error(err);
            } else {
                self.items.push(item);
            }
        }
        self
    }

    /// Appends a [`SelectItem`].
    #[must_use]
    pub fn select_item(mut self, item: SelectItem) -> Self {
        if let SelectItem::Invalid(err) = item {
            self.record_error(err);
        } else {
            self.items.push(item);
        }
        self
    }

    /// Appends an unaliased expression to the projection list.
    #[must_use]
    pub fn select_expr(self, expr: impl IntoExpr) -> Self {
        self.select_item(SelectItem::Expr {
            expr: expr.into_expr(),
            alias: None,
        })
    }

    /// Appends a validated column to the projection list eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if `name` is invalid.
    pub fn select_col(self, name: impl Into<String>) -> Result<Self, DbError> {
        Ok(self.select_expr(Expr::column(name)?))
    }

    /// Appends multiple validated columns to the projection list eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if any name is invalid.
    pub fn columns<I, S>(mut self, cols: I) -> Result<Self, DbError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for col in cols {
            self = self.select_col(col)?;
        }
        Ok(self)
    }

    /// Appends `*` to the projection list.
    #[must_use]
    pub fn select_all(self) -> Self {
        self.select_item(SelectItem::Star)
    }

    /// Appends `table.*` to the projection list.
    #[must_use]
    pub fn select_table_all(mut self, table: impl IntoIdent) -> Self {
        match table.into_ident() {
            Ok(id) => self.select_item(SelectItem::TableStar(id)),
            Err(err) => {
                self.record_error(err);
                self
            }
        }
    }

    /// Sets the `FROM` table (accepts [`TableRef`], `&TableRef`, `&str`, or [`Ident`]).
    #[must_use]
    pub fn from(mut self, table: impl IntoTableRef) -> Self {
        let t = table.into_table_ref();
        if let Some(err) = t.select_error() {
            self.record_error(err);
        }
        self.from = Some(t);
        self
    }

    /// Appends a `JOIN` clause.
    #[must_use]
    pub fn join(mut self, kind: JoinKind, table: impl IntoTableRef, on: Option<Expr>) -> Self {
        let t = table.into_table_ref();
        if let Some(err) = t.select_error() {
            self.record_error(err);
        }
        self.joins.push(JoinClause { kind, table: t, on });
        self
    }

    /// Appends an `INNER JOIN`.
    #[must_use]
    pub fn inner_join(self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.join(JoinKind::Inner, table, Some(on.into_expr()))
    }

    /// Appends a `LEFT JOIN`.
    #[must_use]
    pub fn left_join(self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.join(JoinKind::Left, table, Some(on.into_expr()))
    }

    /// Appends a `RIGHT JOIN`.
    #[must_use]
    pub fn right_join(self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.join(JoinKind::Right, table, Some(on.into_expr()))
    }

    /// Appends a `FULL OUTER JOIN`.
    #[must_use]
    pub fn full_join(self, table: impl IntoTableRef, on: impl IntoExpr) -> Self {
        self.join(JoinKind::Full, table, Some(on.into_expr()))
    }

    /// Appends a `CROSS JOIN`.
    #[must_use]
    pub fn cross_join(self, table: impl IntoTableRef) -> Self {
        self.join(JoinKind::Cross, table, None)
    }

    /// Adds a `WHERE` predicate (conjoining multiple calls with flat `AND`).
    #[must_use]
    pub fn where_expr(mut self, predicate: impl IntoExpr) -> Self {
        if !self.overrides.is_empty() {
            self.record_error(DbError::new(ErrorKind::InvalidArgument));
            return self;
        }
        let predicate = predicate.into_expr();
        self.where_expr = Some(match self.where_expr.take() {
            Some(existing) => existing.and(predicate),
            None => predicate,
        });
        self
    }

    /// Alias for [`Self::where_expr`].
    #[must_use]
    pub fn filter(self, predicate: impl IntoExpr) -> Self {
        self.where_expr(predicate)
    }

    /// Conditionally adds a `WHERE` predicate when `Some(...)`.
    #[must_use]
    pub fn filter_opt(self, predicate: Option<Expr>) -> Self {
        match predicate {
            Some(p) => self.where_expr(p),
            None => self,
        }
    }

    impl_where_shortcuts!();

    /// Appends a `GROUP BY` expression.
    #[must_use]
    pub fn group_by(mut self, expr: impl IntoExpr) -> Self {
        self.group_by.push(expr.into_expr());
        self
    }

    /// Appends multiple `GROUP BY` expressions.
    #[must_use]
    pub fn group_by_all<I, E>(mut self, exprs: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: IntoExpr,
    {
        self.group_by
            .extend(exprs.into_iter().map(IntoExpr::into_expr));
        self
    }

    /// Adds a `HAVING` predicate (conjoining multiple calls with flat `AND`).
    #[must_use]
    pub fn having(mut self, predicate: impl IntoExpr) -> Self {
        let predicate = predicate.into_expr();
        self.having = Some(match self.having.take() {
            Some(existing) => existing.and(predicate),
            None => predicate,
        });
        self
    }

    /// Appends an `ORDER BY` item (expressions default to `ASC`).
    #[must_use]
    pub fn order_by(mut self, order: impl IntoOrderBy) -> Self {
        self.order_by.push(order.into_order_by());
        self
    }

    /// Appends multiple `ORDER BY` items.
    #[must_use]
    pub fn order_by_all<I, O>(mut self, orders: I) -> Self
    where
        I: IntoIterator<Item = O>,
        O: IntoOrderBy,
    {
        self.order_by
            .extend(orders.into_iter().map(IntoOrderBy::into_order_by));
        self
    }

    /// Appends `ORDER BY column ASC` (accepts column name `&str`, [`Ident`], [`ColumnRef`], or [`Expr`]).
    #[must_use]
    pub fn order_asc(self, column: impl IntoColumnExpr) -> Self {
        self.order_by(OrderBy::asc(column.into_column_expr()))
    }

    /// Appends `ORDER BY column DESC` (accepts column name `&str`, [`Ident`], [`ColumnRef`], or [`Expr`]).
    #[must_use]
    pub fn order_desc(self, column: impl IntoColumnExpr) -> Self {
        self.order_by(OrderBy::desc(column.into_column_expr()))
    }

    /// Sets `LIMIT`.
    #[must_use]
    pub const fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Sets `OFFSET`.
    #[must_use]
    pub const fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Sets both `LIMIT` and `OFFSET` in one call.
    #[must_use]
    pub const fn page(mut self, limit: u64, offset: u64) -> Self {
        self.limit = Some(limit);
        self.offset = Some(offset);
        self
    }

    /// Sets row locking mode (`FOR UPDATE`, etc.).
    #[must_use]
    pub const fn lock(mut self, lock: LockMode) -> Self {
        self.lock = Some(lock);
        self
    }

    /// Combines with another `SELECT` via `UNION`.
    #[must_use]
    pub fn union(mut self, other: Self) -> Self {
        self.set_ops.push((SetOp::Union, other));
        self
    }

    /// Combines with another `SELECT` via `UNION ALL`.
    #[must_use]
    pub fn union_all(mut self, other: Self) -> Self {
        self.set_ops.push((SetOp::UnionAll, other));
        self
    }

    /// Combines with another `SELECT` via `INTERSECT`.
    #[must_use]
    pub fn intersect(mut self, other: Self) -> Self {
        self.set_ops.push((SetOp::Intersect, other));
        self
    }

    /// Combines with another `SELECT` via `EXCEPT`.
    #[must_use]
    pub fn except(mut self, other: Self) -> Self {
        self.set_ops.push((SetOp::Except, other));
        self
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    #[must_use]
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        let dialect = built.dialect();
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a full statement override for a specific dialect.
    #[must_use]
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    #[must_use]
    pub fn override_raw(
        self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<crate::Parameter>,
    ) -> Self {
        self.override_dialect(dialect, BuiltQuery::new(dialect, sql.into(), parameters))
    }
}

/// Abstract `INSERT` statement builder.
#[derive(Clone, PartialEq)]
pub struct Insert {
    pub(crate) table: TableRef,
    pub(crate) columns: Vec<Ident>,
    pub(crate) rows: Vec<Vec<Expr>>,
    pub(crate) on_conflict: Option<OnConflict>,
    pub(crate) returning: Vec<SelectItem>,
    pub(crate) overrides: Vec<(Dialect, BuiltQuery)>,
    pub(crate) error: Option<DbError>,
    values_mode: InsertValuesMode,
}

#[derive(Clone, Copy, PartialEq)]
enum InsertValuesMode {
    Unset,
    Defaults,
    Explicit,
}

impl fmt::Debug for Insert {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Insert")
            .field("column_count", &self.columns.len())
            .field("row_count", &self.rows.len())
            .field("has_on_conflict", &self.on_conflict.is_some())
            .field("returning_count", &self.returning.len())
            .finish_non_exhaustive()
    }
}

/// Fluent builder returned by [`Insert::on_conflict`] for specifying conflict resolution.
#[derive(Clone, Debug)]
pub struct ConflictBuilder {
    insert: Insert,
    target: Vec<Ident>,
    error: Option<DbError>,
}

impl ConflictBuilder {
    /// Updates conflicting rows only when `predicate` is true.
    #[must_use]
    pub fn do_update_where<K: IntoIdent, V: IntoExpr>(
        self,
        assignments: impl IntoIterator<Item = (K, V)>,
        predicate: Expr,
    ) -> Insert {
        let mut insert = self.do_update(assignments);
        if let Some(OnConflict {
            action: ConflictAction::DoUpdate {
                predicate: guard, ..
            },
            ..
        }) = &mut insert.on_conflict
        {
            *guard = Some(predicate);
        }
        insert
    }

    /// Copies incoming columns only when `predicate` is true.
    #[must_use]
    pub fn do_update_excluded_where<C: IntoIdent>(
        self,
        columns: impl IntoIterator<Item = C>,
        predicate: Expr,
    ) -> Insert {
        let mut insert = self.do_update_excluded(columns);
        if let Some(OnConflict {
            action: ConflictAction::DoUpdate {
                predicate: guard, ..
            },
            ..
        }) = &mut insert.on_conflict
        {
            *guard = Some(predicate);
        }
        insert
    }

    /// Emits `ON CONFLICT (target) DO NOTHING` (fails closed on `MySQL`/`MariaDB` when a target
    /// is specified; use [`Insert::insert_ignore`] for explicit untargeted ignore semantics).
    #[must_use]
    pub fn do_nothing(mut self) -> Insert {
        if let Some(err) = self.error {
            self.insert.record_error(err);
        }
        self.insert.on_conflict = Some(OnConflict {
            target: self.target,
            mysql_untargeted: false,
            action: ConflictAction::DoNothing,
        });
        self.insert
    }

    /// Emits `ON CONFLICT (target) DO UPDATE SET ...`.
    ///
    /// On SQL Server this becomes a single-row `MERGE WITH (HOLDLOCK)`. The caller
    /// must supply a real non-null unique key; no catalog inference or other-key
    /// fallback occurs. Other unique-key conflicts propagate. `HOLDLOCK` increases contention.
    #[must_use]
    pub fn do_update<I, K, V>(mut self, assignments: I) -> Insert
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        if let Some(err) = self.error {
            self.insert.record_error(err);
        }
        let mut parsed = Vec::new();
        for (col, val) in assignments {
            match col.into_ident() {
                Ok(id) => parsed.push((id, val.into_expr())),
                Err(err) => self.insert.record_error(err),
            }
        }
        self.insert.on_conflict = Some(OnConflict {
            target: self.target,
            mysql_untargeted: false,
            action: ConflictAction::DoUpdate {
                assignments: parsed,
                predicate: None,
            },
        });
        self.insert
    }

    /// Shorthand for `col = excluded.col` across all `columns`.
    #[must_use]
    pub fn do_update_excluded<I, C>(mut self, columns: I) -> Insert
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        if let Some(err) = self.error {
            self.insert.record_error(err);
        }
        let mut parsed = Vec::new();
        for col in columns {
            match col.into_ident() {
                Ok(id) => {
                    let rhs = Expr::Excluded(id.clone());
                    parsed.push((id, rhs));
                }
                Err(err) => self.insert.record_error(err),
            }
        }
        self.insert.on_conflict = Some(OnConflict {
            target: self.target,
            mysql_untargeted: false,
            action: ConflictAction::DoUpdate {
                assignments: parsed,
                predicate: None,
            },
        });
        self.insert
    }
}

impl Insert {
    /// Inserts one row using only database defaults.
    ///
    /// Repeated calls are idempotent. Combining this with explicit columns, `.set()`, `.row()`,
    /// `.rows()` or `.values()` (including their batch variants) in either order records
    /// [`InvalidArgumentReason::InsertArityMismatch`], surfaced on validation/render.
    /// `ClickHouse` and conflict clauses on default-only inserts are unsupported.
    /// Returning follows the dialect's normal rules.
    #[must_use]
    pub fn default_values(mut self) -> Self {
        match self.values_mode {
            InsertValuesMode::Explicit => {
                self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
            }
            InsertValuesMode::Defaults => {}
            InsertValuesMode::Unset => {
                self.values_mode = InsertValuesMode::Defaults;
                self.rows.push(Vec::new());
            }
        }
        self
    }

    /// Creates an `INSERT INTO table` builder.
    #[must_use]
    pub fn into(table: impl IntoTableRef) -> Self {
        let table = table.into_table_ref();
        let error = table.error;
        Self {
            table,
            columns: Vec::new(),
            rows: Vec::new(),
            on_conflict: None,
            returning: Vec::new(),
            overrides: Vec::new(),
            error,
            values_mode: InsertValuesMode::Unset,
        }
    }

    fn explicit_values(&mut self) -> Result<(), DbError> {
        if self.values_mode == InsertValuesMode::Defaults {
            return Err(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
        }
        self.values_mode = InsertValuesMode::Explicit;
        Ok(())
    }

    fn record_error(&mut self, err: DbError) {
        if self.error.is_none() {
            self.error = Some(err);
        }
    }

    /// Sets one `(column, value)` pair on a single-row `INSERT`, mirroring [`Update::set`].
    ///
    /// Omit columns with database defaults (such as auto-increment `id`) so the database fills
    /// them automatically. Use [`Self::row`] / [`Self::rows`] with [`crate::row!`] for multi-row
    /// named inserts. Mixing `.set(...)` with multi-row `.values(...)` or duplicate column names
    /// records a validation error surfaced on render.
    #[must_use]
    pub fn set(mut self, column: impl IntoIdent, expr: impl IntoExpr) -> Self {
        if let Err(err) = self.explicit_values() {
            self.record_error(err);
            return self;
        }
        let id = match column.into_ident() {
            Ok(id) => id,
            Err(err) => {
                self.record_error(err);
                return self;
            }
        };
        if self.rows.len() > 1
            || (self.rows.is_empty() && !self.columns.is_empty())
            || (self.rows.len() == 1 && self.columns.len() != self.rows[0].len())
        {
            self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
            return self;
        }
        if self.columns.contains(&id) {
            self.record_error(DbError::new(ErrorKind::InvalidArgument));
            return self;
        }
        self.columns.push(id);
        let value = expr.into_expr();
        if let Some(first) = self.rows.first_mut() {
            first.push(value);
        } else {
            self.rows.push(vec![value]);
        }
        self
    }

    /// Conditionally sets `(column, value)` on a single-row `INSERT` when `Some(value)`, omitting
    /// the column completely when `None` so database defaults apply.
    ///
    /// To always include the column and bind SQL `NULL` when `None`, pass the `Option<T>` directly
    /// to [`Self::set`] instead.
    #[must_use]
    pub fn set_opt<V: IntoExpr>(self, column: impl IntoIdent, value: Option<V>) -> Self {
        match value {
            Some(v) => self.set(column, v),
            None => self,
        }
    }

    /// Sets `column` to literal SQL `NULL` on a single-row `INSERT`.
    #[must_use]
    pub fn set_null(self, column: impl IntoIdent) -> Self {
        self.set(column, Expr::Null)
    }

    /// Sets `column` to a typed bound `NULL` parameter on a single-row `INSERT`.
    #[must_use]
    pub fn set_typed_null(self, column: impl IntoIdent, db_type: DbType) -> Self {
        self.set(column, Expr::typed_null(db_type))
    }

    /// Appends one named-column row (typically built with [`crate::row!`]).
    ///
    /// The first row establishes the SQL column list if [`Self::columns`] was not called; later
    /// rows are aligned by column name regardless of field order. Missing, extra, or duplicate
    /// columns record [`InvalidArgumentReason::InsertArityMismatch`].
    #[must_use]
    pub fn row(mut self, row: NamedRow) -> Self {
        if let Err(err) = self.explicit_values() {
            self.record_error(err);
            return self;
        }
        if let Some(err) = row.error {
            self.record_error(err);
            return self;
        }
        if row.entries.is_empty() {
            self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
            return self;
        }
        if self.columns.is_empty() {
            if !self.rows.is_empty() {
                self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
                return self;
            }
            let mut cols = Vec::with_capacity(row.entries.len());
            let mut vals = Vec::with_capacity(row.entries.len());
            for (col, val) in row.entries {
                cols.push(col);
                vals.push(val);
            }
            self.columns = cols;
            self.rows.push(vals);
            return self;
        }

        if row.entries.len() != self.columns.len() {
            self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
            return self;
        }
        let mut aligned = Vec::with_capacity(self.columns.len());
        if self.columns.len() > 8 {
            let mut map: std::collections::HashMap<Ident, Expr> = row.entries.into_iter().collect();
            if map.len() != self.columns.len() {
                self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
                return self;
            }
            for col in &self.columns {
                if let Some(val) = map.remove(col) {
                    aligned.push(val);
                } else {
                    self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
                    return self;
                }
            }
        } else {
            let mut entries = row.entries;
            for col in &self.columns {
                if let Some(pos) = entries.iter().position(|(name, _)| name == col) {
                    aligned.push(entries.swap_remove(pos).1);
                } else {
                    self.record_error(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
                    return self;
                }
            }
        }
        self.rows.push(aligned);
        self
    }

    /// Appends multiple named-column rows (typically built with [`crate::row!`]).
    #[must_use]
    pub fn rows<I>(mut self, rows: I) -> Self
    where
        I: IntoIterator<Item = NamedRow>,
    {
        if let Err(err) = self.explicit_values() {
            self.record_error(err);
            return self;
        }
        for row in rows {
            self = self.row(row);
        }
        self
    }

    /// Sets the target column list (accepts `Vec<Ident>`, `["a", "b"]`, etc.).
    #[must_use]
    pub fn columns<I, C>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        if let Err(err) = self.explicit_values() {
            self.record_error(err);
            return self;
        }
        if !self.columns.is_empty() || !self.rows.is_empty() {
            self.record_error(DbError::new(ErrorKind::InvalidArgument));
            return self;
        }
        let mut parsed = Vec::new();
        for c in columns {
            match c.into_ident() {
                Ok(id) => {
                    if parsed.contains(&id) {
                        self.record_error(DbError::new(ErrorKind::InvalidArgument));
                        return self;
                    }
                    parsed.push(id);
                }
                Err(err) => self.record_error(err),
            }
        }
        self.columns = parsed;
        self
    }

    /// Appends one row fluently (accepts arrays, `Vec`, or tuples up to 8 columns).
    #[must_use]
    pub fn values(mut self, row: impl IntoRow) -> Self {
        let row = row.into_row();
        if let Err(err) = self.push_checked_row(row) {
            self.record_error(err);
        }
        self
    }

    /// Appends multiple rows fluently.
    #[must_use]
    pub fn values_many<I, R>(mut self, rows: I) -> Self
    where
        I: IntoIterator<Item = R>,
        R: IntoRow,
    {
        if let Err(err) = self.explicit_values() {
            self.record_error(err);
            return self;
        }
        for row in rows {
            self = self.values(row);
        }
        self
    }

    /// Appends one row of expressions to `VALUES`, checking non-emptiness and arity eagerly.
    ///
    /// # Errors
    /// Returns [`crate::ErrorKind::InvalidArgument`] if the row is empty or its arity disagrees with
    /// [`Self::columns`] or earlier rows.
    pub fn values_row(mut self, row: Vec<Expr>) -> Result<Self, DbError> {
        self.push_checked_row(row)?;
        Ok(self)
    }

    fn push_checked_row(&mut self, row: Vec<Expr>) -> Result<(), DbError> {
        self.explicit_values()?;
        if row.is_empty()
            || (!self.columns.is_empty() && row.len() != self.columns.len())
            || self
                .rows
                .first()
                .is_some_and(|first| row.len() != first.len())
        {
            return Err(DbError::invalid(InvalidArgumentReason::InsertArityMismatch));
        }
        self.rows.push(row);
        Ok(())
    }

    /// Shorthand for `.on_conflict(conflict_target).do_update_excluded(update_columns)`.
    ///
    /// Emits `ON CONFLICT (conflict_target) DO UPDATE SET col = excluded.col, ...` on
    /// `PostgreSQL`, `SQLite`, `LibSQL`, and `D1`, and fails closed with
    /// [`ErrorKind::Unsupported`] on dialects without targeted `ON CONFLICT` (such as `MySQL`).
    #[must_use]
    pub fn upsert<TI, TC, UI, UC>(self, conflict_target: TI, update_columns: UI) -> Self
    where
        TI: IntoIterator<Item = TC>,
        TC: IntoIdent,
        UI: IntoIterator<Item = UC>,
        UC: IntoIdent,
    {
        self.on_conflict(conflict_target)
            .do_update_excluded(update_columns)
    }

    /// Begins an `ON CONFLICT (target)` conflict-resolution clause.
    #[must_use]
    pub fn on_conflict<I, C>(self, target: I) -> ConflictBuilder
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        let mut parsed = Vec::new();
        let mut error = None;
        for c in target {
            match c.into_ident() {
                Ok(id) => parsed.push(id),
                Err(err) if error.is_none() => error = Some(err),
                Err(_) => {}
            }
        }
        ConflictBuilder {
            insert: self,
            target: parsed,
            error,
        }
    }

    /// Configures conflict ignore (`ON CONFLICT (...) DO NOTHING`). Fails closed on `MySQL`/`MariaDB`
    /// when targets are non-empty; use [`Self::insert_ignore`] for explicit untargeted `INSERT IGNORE`.
    #[must_use]
    pub fn on_conflict_do_nothing<I, C>(mut self, target: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        let mut parsed = Vec::new();
        for c in target {
            match c.into_ident() {
                Ok(id) => parsed.push(id),
                Err(err) => self.record_error(err),
            }
        }
        self.on_conflict = Some(OnConflict {
            target: parsed,
            mysql_untargeted: false,
            action: ConflictAction::DoNothing,
        });
        self
    }

    /// Configures targeted conflict update (`ON CONFLICT (...) DO UPDATE SET ...`). Fails closed
    /// on `MySQL`/`MariaDB`; use [`Self::on_duplicate_key_update`] for untargeted `MySQL` upserts.
    #[must_use]
    pub fn on_conflict_do_update<TI, TC, AI, AK, AV>(self, target: TI, assignments: AI) -> Self
    where
        TI: IntoIterator<Item = TC>,
        TC: IntoIdent,
        AI: IntoIterator<Item = (AK, AV)>,
        AK: IntoIdent,
        AV: IntoExpr,
    {
        self.on_conflict(target).do_update(assignments)
    }

    /// Explicitly configures `INSERT IGNORE` (`MySQL`/`MariaDB` only; fails closed elsewhere).
    #[must_use]
    pub fn insert_ignore(mut self) -> Self {
        self.on_conflict = Some(OnConflict {
            target: Vec::new(),
            mysql_untargeted: true,
            action: ConflictAction::DoNothing,
        });
        self
    }

    /// Explicitly configures untargeted `ON DUPLICATE KEY UPDATE ...` (`MySQL`/`MariaDB` only).
    #[must_use]
    pub fn on_duplicate_key_update<I, K, V>(mut self, assignments: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        let mut parsed = Vec::new();
        for (col, val) in assignments {
            match col.into_ident() {
                Ok(id) => parsed.push((id, val.into_expr())),
                Err(err) => self.record_error(err),
            }
        }
        self.on_conflict = Some(OnConflict {
            target: Vec::new(),
            mysql_untargeted: true,
            action: ConflictAction::DoUpdate {
                assignments: parsed,
                predicate: None,
            },
        });
        self
    }

    /// Shorthand for `ON DUPLICATE KEY UPDATE col = VALUES(col)` across `columns` (`MySQL`/`MariaDB` only).
    #[must_use]
    pub fn on_duplicate_key_update_excluded<I, C>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = C>,
        C: IntoIdent,
    {
        let mut parsed = Vec::new();
        for col in columns {
            match col.into_ident() {
                Ok(id) => {
                    let rhs = Expr::Excluded(id.clone());
                    parsed.push((id, rhs));
                }
                Err(err) => self.record_error(err),
            }
        }
        self.on_conflict = Some(OnConflict {
            target: Vec::new(),
            mysql_untargeted: true,
            action: ConflictAction::DoUpdate {
                assignments: parsed,
                predicate: None,
            },
        });
        self
    }

    /// Adds a `RETURNING` projection list (`"id"`, `("id", "nick")`, `vec![SelectItem::Star]`, etc.).
    #[must_use]
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        let mut resolved = Vec::new();
        for item in items.into_select_list() {
            if let SelectItem::Invalid(err) = item {
                self.record_error(err);
            } else {
                resolved.push(item);
            }
        }
        self.returning = resolved;
        self
    }

    /// Adds `RETURNING *`.
    #[must_use]
    pub fn returning_all(self) -> Self {
        self.returning(SelectItem::Star)
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    #[must_use]
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        let dialect = built.dialect();
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a full statement override for a specific dialect.
    #[must_use]
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    #[must_use]
    pub fn override_raw(
        self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<crate::Parameter>,
    ) -> Self {
        self.override_dialect(dialect, BuiltQuery::new(dialect, sql.into(), parameters))
    }
}

/// Abstract `UPDATE` statement builder with an explicit [`Self::unfiltered`] safety guard.
#[derive(Clone, PartialEq)]
pub struct Update {
    pub(crate) table: TableRef,
    pub(crate) assignments: Vec<(Ident, Expr)>,
    pub(crate) where_expr: Option<Expr>,
    pub(crate) allow_unfiltered: bool,
    pub(crate) returning: Vec<SelectItem>,
    pub(crate) overrides: Vec<(Dialect, BuiltQuery)>,
    pub(crate) error: Option<DbError>,
}

impl fmt::Debug for Update {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Update")
            .field("assignment_count", &self.assignments.len())
            .field("has_where", &self.where_expr.is_some())
            .field("allow_unfiltered", &self.allow_unfiltered)
            .field("returning_count", &self.returning.len())
            .finish_non_exhaustive()
    }
}

impl Update {
    /// Creates an `UPDATE table` builder.
    #[must_use]
    pub fn table(table: impl IntoTableRef) -> Self {
        let table = table.into_table_ref();
        let error = table.error;
        Self {
            table,
            assignments: Vec::new(),
            where_expr: None,
            allow_unfiltered: false,
            returning: Vec::new(),
            overrides: Vec::new(),
            error,
        }
    }

    fn record_error(&mut self, err: DbError) {
        if self.error.is_none() {
            self.error = Some(err);
        }
    }

    /// Adds a `SET column = expr` assignment.
    #[must_use]
    pub fn set(mut self, column: impl IntoIdent, expr: impl IntoExpr) -> Self {
        match column.into_ident() {
            Ok(id) => {
                if self.assignments.iter().any(|(existing, _)| existing == &id) {
                    self.record_error(DbError::new(ErrorKind::InvalidArgument));
                } else {
                    self.assignments.push((id, expr.into_expr()));
                }
            }
            Err(err) => self.record_error(err),
        }
        self
    }

    /// Conditionally adds `SET column = value` when `Some(value)`; leaves the column untouched
    /// when `None` (ideal for partial `PATCH` updates).
    ///
    /// To clear a nullable column to SQL `NULL`, pass an `Option<T>` to [`Self::set`] or call
    /// [`Self::set_null`].
    #[must_use]
    pub fn set_opt<V: IntoExpr>(self, column: impl IntoIdent, value: Option<V>) -> Self {
        match value {
            Some(v) => self.set(column, v),
            None => self,
        }
    }

    /// Sets `column = NULL` (literal SQL `NULL`).
    #[must_use]
    pub fn set_null(self, column: impl IntoIdent) -> Self {
        self.set(column, Expr::Null)
    }

    /// Sets `column` to a typed bound `NULL` parameter (`Value::Null(db_type)`).
    #[must_use]
    pub fn set_typed_null(self, column: impl IntoIdent, db_type: DbType) -> Self {
        self.set(column, Expr::typed_null(db_type))
    }

    /// Adds multiple `SET` assignments.
    #[must_use]
    pub fn set_all<I, K, V>(mut self, assignments: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: IntoIdent,
        V: IntoExpr,
    {
        for (col, val) in assignments {
            self = self.set(col, val);
        }
        self
    }

    /// Adds a `WHERE` predicate (conjoined with flat `AND`).
    #[must_use]
    pub fn where_expr(mut self, predicate: impl IntoExpr) -> Self {
        if !self.overrides.is_empty() {
            self.record_error(DbError::new(ErrorKind::InvalidArgument));
            return self;
        }
        let predicate = predicate.into_expr();
        self.where_expr = Some(match self.where_expr.take() {
            Some(existing) => existing.and(predicate),
            None => predicate,
        });
        self
    }

    /// Alias for [`Self::where_expr`].
    #[must_use]
    pub fn filter(self, predicate: impl IntoExpr) -> Self {
        self.where_expr(predicate)
    }

    /// Conditionally adds a `WHERE` predicate when `Some(...)`.
    #[must_use]
    pub fn filter_opt(self, predicate: Option<Expr>) -> Self {
        match predicate {
            Some(p) => self.where_expr(p),
            None => self,
        }
    }

    impl_where_shortcuts!();

    /// Explicitly permits rendering an `UPDATE` without a `WHERE` clause.
    #[must_use]
    pub const fn unfiltered(mut self) -> Self {
        self.allow_unfiltered = true;
        self
    }

    /// Adds a `RETURNING` projection list.
    #[must_use]
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        let mut resolved = Vec::new();
        for item in items.into_select_list() {
            if let SelectItem::Invalid(err) = item {
                self.record_error(err);
            } else {
                resolved.push(item);
            }
        }
        self.returning = resolved;
        self
    }

    /// Adds `RETURNING *`.
    #[must_use]
    pub fn returning_all(self) -> Self {
        self.returning(SelectItem::Star)
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    #[must_use]
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        let dialect = built.dialect();
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a full statement override for a specific dialect.
    #[must_use]
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    #[must_use]
    pub fn override_raw(
        self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<crate::Parameter>,
    ) -> Self {
        self.override_dialect(dialect, BuiltQuery::new(dialect, sql.into(), parameters))
    }
}

/// Abstract `DELETE` statement builder with an explicit [`Self::unfiltered`] safety guard.
#[derive(Clone, PartialEq)]
pub struct Delete {
    pub(crate) table: TableRef,
    pub(crate) where_expr: Option<Expr>,
    pub(crate) allow_unfiltered: bool,
    pub(crate) returning: Vec<SelectItem>,
    pub(crate) overrides: Vec<(Dialect, BuiltQuery)>,
    pub(crate) error: Option<DbError>,
}

impl fmt::Debug for Delete {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Delete")
            .field("has_where", &self.where_expr.is_some())
            .field("allow_unfiltered", &self.allow_unfiltered)
            .field("returning_count", &self.returning.len())
            .finish_non_exhaustive()
    }
}

impl Delete {
    /// Creates a `DELETE FROM table` builder.
    #[must_use]
    pub fn from(table: impl IntoTableRef) -> Self {
        let table = table.into_table_ref();
        let error = table.error;
        Self {
            table,
            where_expr: None,
            allow_unfiltered: false,
            returning: Vec::new(),
            overrides: Vec::new(),
            error,
        }
    }

    fn record_error(&mut self, err: DbError) {
        if self.error.is_none() {
            self.error = Some(err);
        }
    }

    /// Adds a `WHERE` predicate (conjoined with flat `AND`).
    #[must_use]
    pub fn where_expr(mut self, predicate: impl IntoExpr) -> Self {
        if !self.overrides.is_empty() {
            self.record_error(DbError::new(ErrorKind::InvalidArgument));
            return self;
        }
        let predicate = predicate.into_expr();
        self.where_expr = Some(match self.where_expr.take() {
            Some(existing) => existing.and(predicate),
            None => predicate,
        });
        self
    }

    /// Alias for [`Self::where_expr`].
    #[must_use]
    pub fn filter(self, predicate: impl IntoExpr) -> Self {
        self.where_expr(predicate)
    }

    /// Conditionally adds a `WHERE` predicate when `Some(...)`.
    #[must_use]
    pub fn filter_opt(self, predicate: Option<Expr>) -> Self {
        match predicate {
            Some(p) => self.where_expr(p),
            None => self,
        }
    }

    impl_where_shortcuts!();

    /// Explicitly permits rendering a `DELETE` without a `WHERE` clause.
    #[must_use]
    pub const fn unfiltered(mut self) -> Self {
        self.allow_unfiltered = true;
        self
    }

    /// Adds a `RETURNING` projection list.
    #[must_use]
    pub fn returning(mut self, items: impl IntoSelectList) -> Self {
        let mut resolved = Vec::new();
        for item in items.into_select_list() {
            if let SelectItem::Invalid(err) = item {
                self.record_error(err);
            } else {
                resolved.push(item);
            }
        }
        self.returning = resolved;
        self
    }

    /// Adds `RETURNING *`.
    #[must_use]
    pub fn returning_all(self) -> Self {
        self.returning(SelectItem::Star)
    }

    /// Registers a full statement override keyed by `built.dialect()`.
    #[must_use]
    pub fn override_with(mut self, built: BuiltQuery) -> Self {
        let dialect = built.dialect();
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a full statement override for a specific dialect.
    #[must_use]
    pub fn override_dialect(mut self, dialect: Dialect, built: BuiltQuery) -> Self {
        set_override(&mut self.overrides, dialect, built, &mut self.error);
        self
    }

    /// Registers a raw pre-built SQL + parameter override for a specific dialect.
    #[must_use]
    pub fn override_raw(
        self,
        dialect: Dialect,
        sql: impl Into<String>,
        parameters: Vec<crate::Parameter>,
    ) -> Self {
        self.override_dialect(dialect, BuiltQuery::new(dialect, sql.into(), parameters))
    }
}

fn set_override(
    overrides: &mut Vec<(Dialect, BuiltQuery)>,
    dialect: Dialect,
    built: BuiltQuery,
    error: &mut Option<DbError>,
) {
    if built.dialect() != dialect {
        if error.is_none() {
            *error = Some(DbError::new(ErrorKind::InvalidArgument));
        }
        return;
    }
    if let Some((_, existing)) = overrides.iter_mut().find(|(d, _)| *d == dialect) {
        *existing = built;
    } else {
        overrides.push((dialect, built));
    }
}
