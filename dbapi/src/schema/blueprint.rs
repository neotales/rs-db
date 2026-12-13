//! Table blueprints, column definitions, index/foreign-key definitions, and standalone DDL AST types.

use crate::query::{Expr, Ident, IntoExpr, Select, TableRef};
use crate::{DbError, Dialect, ErrorKind, InvalidArgumentReason};

/// Conversion into a validated [`TableRef`] supporting `"table"` and `"schema.table"` syntax.
pub trait IntoSchemaTable {
    /// Converts `self` into a [`TableRef`].
    fn into_schema_table(self) -> TableRef;
}

impl IntoSchemaTable for TableRef {
    fn into_schema_table(self) -> TableRef {
        self
    }
}

impl IntoSchemaTable for &TableRef {
    fn into_schema_table(self) -> TableRef {
        self.clone()
    }
}

impl IntoSchemaTable for &str {
    fn into_schema_table(self) -> TableRef {
        parse_schema_table(self)
    }
}

impl IntoSchemaTable for String {
    fn into_schema_table(self) -> TableRef {
        parse_schema_table(&self)
    }
}

impl IntoSchemaTable for &String {
    fn into_schema_table(self) -> TableRef {
        parse_schema_table(self)
    }
}

pub(crate) fn parse_schema_table(input: &str) -> TableRef {
    if let Some((schema, table)) = input.split_once('.') {
        if table.contains('.') {
            return TableRef::invalid(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
        }
        return match TableRef::with_schema(schema, table) {
            Ok(table_ref) => table_ref,
            Err(err) => TableRef::invalid(err),
        };
    }
    match TableRef::new(input) {
        Ok(table_ref) => table_ref,
        Err(err) => TableRef::invalid(err),
    }
}

/// Validates and parses an unqualified or qualified table reference into normalized `(schema, name)`.
pub(crate) fn validate_table_ref(table: &TableRef) -> Result<(), DbError> {
    if let Some(err) = table.error {
        return Err(err);
    }
    if let Some(schema) = &table.schema
        && !Ident::is_valid_name(schema.as_str())
    {
        return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
    }
    if !Ident::is_valid_name(table.table.as_str()) {
        return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
    }
    Ok(())
}

/// One column name or several column names, as a string, array, slice, or `Vec`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't name columns",
    label = "expected a column name or a list of them",
    note = "pass a name such as `\"email\"`, or a list such as `[\"user_id\", \"created_at\"]`"
)]
pub trait IntoColumns {
    /// Converts `self` into an ordered list of column names.
    fn into_columns(self) -> Vec<String>;
}

impl IntoColumns for &str {
    fn into_columns(self) -> Vec<String> {
        vec![self.to_owned()]
    }
}

impl IntoColumns for String {
    fn into_columns(self) -> Vec<String> {
        vec![self]
    }
}

impl IntoColumns for &String {
    fn into_columns(self) -> Vec<String> {
        vec![self.clone()]
    }
}

impl<T: Into<String>, const N: usize> IntoColumns for [T; N] {
    fn into_columns(self) -> Vec<String> {
        self.into_iter().map(Into::into).collect()
    }
}

impl<T: Into<String>> IntoColumns for Vec<T> {
    fn into_columns(self) -> Vec<String> {
        self.into_iter().map(Into::into).collect()
    }
}

impl<T: AsRef<str>> IntoColumns for &[T] {
    fn into_columns(self) -> Vec<String> {
        self.iter().map(|name| name.as_ref().to_owned()).collect()
    }
}

/// Identifies an index or constraint by name or by its columns.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IndexRef {
    /// Explicit constraint or index name.
    Name(String),
    /// Conventional name derived from table, ordered column list, and index kind suffix.
    Columns(Vec<String>),
}

impl IndexRef {
    /// Resolves this reference to the index/constraint name for `table` and `suffix`.
    #[must_use]
    pub fn resolve_name(&self, table: &TableRef, suffix: &str) -> String {
        match self {
            Self::Name(name) => name.clone(),
            Self::Columns(columns) => conventional_index_name(table, columns, suffix),
        }
    }
}

/// Conversion into an [`IndexRef`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't name an index",
    label = "expected an index name such as `\"users_email_unique\"` or column list `[\"email\"]`"
)]
pub trait IntoIndexName {
    /// Converts `self` into an [`IndexRef`].
    fn into_index_name(self) -> IndexRef;
}

impl IntoIndexName for IndexRef {
    fn into_index_name(self) -> IndexRef {
        self
    }
}

impl IntoIndexName for &str {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Name(self.to_owned())
    }
}

impl IntoIndexName for String {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Name(self)
    }
}

impl IntoIndexName for &String {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Name(self.clone())
    }
}

impl<T: Into<String>, const N: usize> IntoIndexName for [T; N] {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Columns(self.into_iter().map(Into::into).collect())
    }
}

impl<T: Into<String>> IntoIndexName for Vec<T> {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Columns(self.into_iter().map(Into::into).collect())
    }
}

impl<T: AsRef<str>> IntoIndexName for &[T] {
    fn into_index_name(self) -> IndexRef {
        IndexRef::Columns(self.iter().map(|name| name.as_ref().to_owned()).collect())
    }
}

/// Sort direction for an indexed column.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexDirection {
    /// Ascending key order (`ASC`).
    Asc,
    /// Descending key order (`DESC`).
    Desc,
}

/// Single column entry inside an [`IndexDefinition`].
///
/// External struct literals are intentionally closed; use [`IndexColumn::new`].
///
/// ```compile_fail
/// use neotales_dbapi::schema::IndexColumn;
/// let _ = IndexColumn { name: "id".into(), direction: None, prefix_len: None };
/// ```
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct IndexColumn {
    /// Column name.
    pub name: String,
    /// Optional explicit sort order (`ASC` or `DESC`).
    pub direction: Option<IndexDirection>,
    /// MySQL/MariaDB secondary-index prefix in characters for text or bytes for binary.
    /// Zero is invalid; all other dialects and primary keys reject prefixes.
    pub prefix_len: Option<u32>,
}

impl IndexColumn {
    /// Creates an index column with default sort direction.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            direction: None,
            prefix_len: None,
        }
    }

    /// Creates an index column sorted in `direction`.
    #[must_use]
    pub fn with_direction(name: impl Into<String>, direction: IndexDirection) -> Self {
        Self {
            name: name.into(),
            direction: Some(direction),
            prefix_len: None,
        }
    }

    /// Sets the explicit sort direction.
    #[must_use]
    pub const fn direction(mut self, direction: IndexDirection) -> Self {
        self.direction = Some(direction);
        self
    }

    /// Index only the first `length` characters or bytes (MySQL/MariaDB).
    #[must_use]
    pub const fn prefix(mut self, length: u32) -> Self {
        self.prefix_len = Some(length);
        self
    }
}

/// Policy for partial indexes on engines without predicate support.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum PartialIndexFallback {
    /// Reject the index.
    #[default]
    Error,
    /// On MySQL/MariaDB ordinary or unique secondary indexes, emit a full non-unique
    /// lookup index, retaining its original name, order and prefixes.
    /// Callers must enforce live-row uniqueness in their write transaction.
    /// Without a predicate, or on engines supporting partial indexes, nothing changes.
    DropPredicateNonUnique,
}

/// Conventional index/constraint name: `{table}_{columns}_{suffix}`, lowercase, `-` and `.` mapped to `_`.
pub(crate) fn conventional_index_name(
    table: &TableRef,
    columns: &[String],
    suffix: &str,
) -> String {
    let raw = match &table.schema {
        Some(schema) => format!("{schema}_{}", table.table),
        None => table.table.to_string(),
    };
    format!("{raw}_{}_{suffix}", columns.join("_"))
        .to_lowercase()
        .replace(['-', '.'], "_")
}

/// Kind of table index or key constraint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum IndexKind {
    /// Primary key constraint.
    Primary,
    /// Unique index / unique constraint.
    Unique,
    /// Standard secondary index.
    Index,
    /// Full-text search index.
    FullText,
    /// Spatial/GIS index.
    Spatial,
    /// Embedding cosine-distance vector index.
    Vector,
}

impl IndexKind {
    pub(crate) const fn suffix(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Unique => "unique",
            Self::Index => "index",
            Self::FullText => "fulltext",
            Self::Spatial => "spatialindex",
            Self::Vector => "vectorindex",
        }
    }
}

/// How much table locking a MySQL or MariaDB schema change may acquire.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lock {
    /// Concurrent reads and writes allowed (`LOCK=NONE`).
    None,
    /// Concurrent reads allowed (`LOCK=SHARED`).
    Shared,
    /// Exclusive table lock (`LOCK=EXCLUSIVE`).
    Exclusive,
}

impl Lock {
    pub(crate) const fn sql(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Shared => "shared",
            Self::Exclusive => "exclusive",
        }
    }
}

/// Referential enforcement timing for foreign keys (PostgreSQL / SQLite).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Deferral {
    /// Checked per statement unless deferred (`DEFERRABLE`).
    Deferrable,
    /// Checked at transaction commit (`DEFERRABLE INITIALLY DEFERRED`).
    InitiallyDeferred,
}

/// Foreign key `ON DELETE` / `ON UPDATE` referential action.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReferentialAction {
    /// Propagate delete/update (`CASCADE`).
    Cascade,
    /// Reject delete/update immediately (`RESTRICT`).
    Restrict,
    /// Set referencing column(s) to `NULL` (`SET NULL`).
    SetNull,
    /// Set referencing column(s) to default value (`SET DEFAULT`).
    SetDefault,
    /// Reject at check time (`NO ACTION`).
    NoAction,
}

impl ReferentialAction {
    pub(crate) const fn sql(self) -> &'static str {
        match self {
            Self::Cascade => "cascade",
            Self::Restrict => "restrict",
            Self::SetNull => "set null",
            Self::SetDefault => "set default",
            Self::NoAction => "no action",
        }
    }

    pub(crate) fn parse(action: &str) -> Option<Self> {
        Some(match action.to_ascii_lowercase().as_str() {
            "cascade" | "c" => Self::Cascade,
            "restrict" | "r" => Self::Restrict,
            "set null" | "n" => Self::SetNull,
            "set default" | "d" => Self::SetDefault,
            "no action" | "a" => Self::NoAction,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IntegerSize {
    Tiny,
    Small,
    Medium,
    Integer,
    Big,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TextSize {
    Tiny,
    Text,
    Medium,
    Long,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ColumnType {
    Char(u32),
    String(u32),
    Text(TextSize),
    Integer {
        size: IntegerSize,
        unsigned: bool,
        auto_increment: bool,
        identity: bool,
    },
    Float(u8),
    Double,
    Decimal {
        total: u8,
        places: u8,
    },
    Boolean,
    Enum(Vec<String>),
    Set(Vec<String>),
    Json,
    Jsonb,
    Date,
    DateTime {
        precision: u8,
        time_zone: bool,
    },
    Time {
        precision: u8,
        time_zone: bool,
    },
    Timestamp {
        precision: u8,
        time_zone: bool,
    },
    Year,
    Binary {
        length: Option<u32>,
        fixed: bool,
    },
    Uuid,
    Ulid,
    IpAddress,
    MacAddress,
    Geometry,
    Geography,
    Vector(u32),
    Custom {
        default: Option<String>,
        overrides: Vec<(Dialect, String)>,
    },
}

impl ColumnType {
    const fn integer(size: IntegerSize) -> Self {
        Self::Integer {
            size,
            unsigned: false,
            auto_increment: false,
            identity: false,
        }
    }

    const fn is_temporal(&self) -> bool {
        matches!(
            self,
            Self::DateTime { .. } | Self::Timestamp { .. } | Self::Time { .. } | Self::Date
        )
    }

    pub(crate) const fn name(&self) -> &'static str {
        match self {
            Self::Char(_) => "char",
            Self::String(_) => "string",
            Self::Text(_) => "text",
            Self::Integer { .. } => "integer",
            Self::Float(_) => "float",
            Self::Double => "double",
            Self::Decimal { .. } => "decimal",
            Self::Boolean => "boolean",
            Self::Enum(_) => "enumeration",
            Self::Set(_) => "set",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
            Self::Date => "date",
            Self::DateTime { .. } => "date_time",
            Self::Time { .. } => "time",
            Self::Timestamp { .. } => "timestamp",
            Self::Year => "year",
            Self::Binary { .. } => "binary",
            Self::Uuid => "uuid",
            Self::Ulid => "ulid",
            Self::IpAddress => "ip_address",
            Self::MacAddress => "mac_address",
            Self::Geometry => "geometry",
            Self::Geography => "geography",
            Self::Vector(_) => "vector",
            Self::Custom { .. } => "custom",
        }
    }
}

#[derive(Clone)]
pub(crate) enum ColumnValue {
    Default(Expr),
    CurrentTimestamp,
    CurrentUuid,
    Stored(Expr),
    Virtual(Expr),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ColumnPosition {
    First,
    After(String),
}

/// Column definition inside a [`Blueprint`].
#[derive(Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct ColumnDefinition {
    pub(crate) indexed_string: bool,
    pub(crate) name: String,
    pub(crate) kind: ColumnType,
    pub(crate) nullable: bool,
    pub(crate) value: Option<ColumnValue>,
    pub(crate) on_update_current: bool,
    pub(crate) comment: Option<String>,
    pub(crate) charset: Option<String>,
    pub(crate) collation: Option<String>,
    pub(crate) position: Option<ColumnPosition>,
    pub(crate) invisible: bool,
    pub(crate) starting_value: Option<u64>,
    pub(crate) change: bool,
    pub(crate) using: Option<Expr>,
    pub(crate) instant: bool,
    pub(crate) lock: Option<Lock>,
    pub(crate) indexes: Vec<IndexKind>,
    pub(crate) foreign: Option<ForeignKeyDefinition>,
    pub(crate) checks: Vec<(String, Expr)>,
    pub(crate) misuse: Option<String>,
}

impl ColumnDefinition {
    const fn new(name: String, kind: ColumnType) -> Self {
        Self {
            indexed_string: false,
            name,
            kind,
            nullable: false,
            value: None,
            on_update_current: false,
            comment: None,
            charset: None,
            collation: None,
            position: None,
            invisible: false,
            starting_value: None,
            change: false,
            using: None,
            instant: false,
            lock: None,
            indexes: Vec::new(),
            foreign: None,
            checks: Vec::new(),
            misuse: None,
        }
    }

    fn misused(&mut self, modifier: &str) -> &mut Self {
        if self.misuse.is_none() {
            self.misuse = Some(format!(
                "`{modifier}` does not apply to `{}` column `{}`",
                self.kind.name(),
                self.name
            ));
        }
        self
    }

    /// Allows `NULL` in this column.
    pub const fn nullable(&mut self) -> &mut Self {
        self.nullable = true;
        self
    }

    /// Disallows `NULL` in this column (default).
    pub const fn not_null(&mut self) -> &mut Self {
        self.nullable = false;
        self
    }

    /// Sets the column default from a value or SQL expression (`Expr::raw(...)`).
    pub fn default(&mut self, value: impl IntoExpr) -> &mut Self {
        self.value = Some(ColumnValue::Default(value.into_expr()));
        self
    }

    /// Sets the column default to a database-generated UUID where supported (PostgreSQL, MariaDB).
    pub fn default_uuid(&mut self) -> &mut Self {
        if !matches!(self.kind, ColumnType::Uuid) {
            return self.misused("default_uuid");
        }
        self.value = Some(ColumnValue::CurrentUuid);
        self
    }

    /// Defaults a temporal column to `CURRENT_TIMESTAMP` (or `CURRENT_DATE`/`CURRENT_TIME`).
    pub fn use_current(&mut self) -> &mut Self {
        if !self.kind.is_temporal() {
            return self.misused("use_current");
        }
        self.value = Some(ColumnValue::CurrentTimestamp);
        self
    }

    /// On MySQL/MariaDB, updates a temporal column to the current timestamp on `UPDATE`.
    pub fn use_current_on_update(&mut self) -> &mut Self {
        if !self.kind.is_temporal() {
            return self.misused("use_current_on_update");
        }
        self.on_update_current = true;
        self
    }

    /// Makes this column a persisted generated column (`GENERATED ALWAYS AS (expr) STORED`).
    pub fn stored_as(&mut self, expr: impl IntoExpr) -> &mut Self {
        self.value = Some(ColumnValue::Stored(expr.into_expr()));
        self
    }

    /// Makes this column a virtual generated column (`GENERATED ALWAYS AS (expr) VIRTUAL`).
    pub fn virtual_as(&mut self, expr: impl IntoExpr) -> &mut Self {
        self.value = Some(ColumnValue::Virtual(expr.into_expr()));
        self
    }

    /// Marks an integer column as unsigned (MySQL/MariaDB/ClickHouse).
    pub fn unsigned(&mut self) -> &mut Self {
        match &mut self.kind {
            ColumnType::Integer { unsigned, .. } => *unsigned = true,
            _ => return self.misused("unsigned"),
        }
        self
    }

    /// Marks an integer column as auto-incrementing primary key.
    pub fn auto_increment(&mut self) -> &mut Self {
        match &mut self.kind {
            ColumnType::Integer { auto_increment, .. } => *auto_increment = true,
            _ => return self.misused("auto_increment"),
        }
        self
    }

    /// Marks an integer column as SQL-standard `GENERATED BY DEFAULT AS IDENTITY` where supported.
    pub fn identity(&mut self) -> &mut Self {
        match &mut self.kind {
            ColumnType::Integer {
                auto_increment,
                identity,
                ..
            } => {
                *auto_increment = true;
                *identity = true;
            }
            _ => return self.misused("identity"),
        }
        self
    }

    /// Sets the starting sequence value for an auto-incrementing/identity column.
    pub const fn starting_value(&mut self, value: u64) -> &mut Self {
        self.starting_value = Some(value);
        self
    }

    /// Sets the length of a `char`, `string`, or `binary` column.
    pub fn length(&mut self, length: u32) -> &mut Self {
        match &mut self.kind {
            ColumnType::Char(current) | ColumnType::String(current) => *current = length,
            ColumnType::Binary {
                length: current, ..
            } => *current = Some(length),
            _ => return self.misused("length"),
        }
        self
    }

    /// Marks a `binary` column as fixed-width (`BINARY(n)` on MySQL/MariaDB/MSSQL, `FixedString(n)` on `ClickHouse`).
    pub fn fixed(&mut self) -> &mut Self {
        match &mut self.kind {
            ColumnType::Binary { fixed, .. } => *fixed = true,
            _ => return self.misused("fixed"),
        }
        self
    }

    /// Sets fractional second precision on temporal columns or mantissa precision on `float` columns.
    pub fn precision(&mut self, digits: u8) -> &mut Self {
        match &mut self.kind {
            ColumnType::DateTime { precision, .. }
            | ColumnType::Time { precision, .. }
            | ColumnType::Timestamp { precision, .. }
            | ColumnType::Float(precision) => *precision = digits,
            _ => return self.misused("precision"),
        }
        self
    }

    /// Attaches a column comment where supported (PostgreSQL, MySQL, MariaDB, `ClickHouse`).
    pub fn comment(&mut self, comment: impl Into<String>) -> &mut Self {
        self.comment = Some(comment.into());
        self
    }

    /// Sets the column character set (MySQL/MariaDB).
    pub fn charset(&mut self, charset: impl Into<String>) -> &mut Self {
        self.charset = Some(charset.into());
        self
    }

    /// Sets the column collation.
    pub fn collation(&mut self, collation: impl Into<String>) -> &mut Self {
        self.collation = Some(collation.into());
        self
    }

    /// Places the added/modified column after `column` (MySQL/MariaDB/ClickHouse).
    pub fn after(&mut self, column: impl Into<String>) -> &mut Self {
        self.position = Some(ColumnPosition::After(column.into()));
        self
    }

    /// Places the added/modified column first in the table (MySQL/MariaDB/ClickHouse).
    pub fn first(&mut self) -> &mut Self {
        self.position = Some(ColumnPosition::First);
        self
    }

    /// Requests `ALGORITHM=INSTANT` on MySQL/MariaDB `ALTER TABLE`.
    pub const fn instant(&mut self) -> &mut Self {
        self.instant = true;
        self
    }

    /// Sets the strongest allowed MySQL/MariaDB table [`Lock`].
    pub const fn lock(&mut self, lock: Lock) -> &mut Self {
        self.lock = Some(lock);
        self
    }

    /// Marks the column `INVISIBLE` (MySQL 8+/MariaDB).
    pub const fn invisible(&mut self) -> &mut Self {
        self.invisible = true;
        self
    }

    /// Makes this column the table's primary key.
    pub fn primary(&mut self) -> &mut Self {
        self.indexes.push(IndexKind::Primary);
        self
    }

    /// Adds a unique index on this column.
    pub fn unique(&mut self) -> &mut Self {
        self.indexes.push(IndexKind::Unique);
        self
    }

    /// Adds an index on this column (automatically uses vector index for [`Blueprint::vector`]).
    pub fn index(&mut self) -> &mut Self {
        let kind = match self.kind {
            ColumnType::Vector(_) => IndexKind::Vector,
            _ => IndexKind::Index,
        };
        self.indexes.push(kind);
        self
    }

    /// Adds a full-text index on this column.
    pub fn full_text(&mut self) -> &mut Self {
        self.indexes.push(IndexKind::FullText);
        self
    }

    /// Adds a spatial index on this column.
    pub fn spatial_index(&mut self) -> &mut Self {
        self.indexes.push(IndexKind::Spatial);
        self
    }

    /// Adds a named check constraint scoped to this column.
    pub fn check(&mut self, name: impl Into<String>, condition: impl IntoExpr) -> &mut Self {
        self.checks.push((name.into(), condition.into_expr()));
        self
    }

    /// Marks this column as an in-place modification (`ALTER` mode only).
    pub const fn change(&mut self) -> &mut Self {
        self.change = true;
        self
    }

    /// On PostgreSQL, supplies a `USING` expression when changing a column's type.
    pub fn using(&mut self, expr: impl IntoExpr) -> &mut Self {
        self.using = Some(expr.into_expr());
        self
    }

    /// Adds a foreign key referencing `id` on the pluralized referenced table name (`user_id` -> `users`).
    pub fn constrained(&mut self) -> &mut ForeignKeyDefinition {
        let base = self.name.strip_suffix("_id").unwrap_or(&self.name);
        self.references(pluralize(base))
    }

    /// Adds a foreign key referencing `id` on `table`.
    pub fn constrained_on(&mut self, table: impl IntoSchemaTable) -> &mut ForeignKeyDefinition {
        self.references(table)
    }

    /// Adds a foreign key referencing `id` on `table`.
    pub fn references(&mut self, table: impl IntoSchemaTable) -> &mut ForeignKeyDefinition {
        let foreign = ForeignKeyDefinition::new(
            vec![self.name.clone()],
            table.into_schema_table(),
            vec!["id".into()],
        );
        self.foreign.insert(foreign)
    }

    /// Overrides the raw SQL column type specifically for `dialect`.
    pub fn dialect_type(&mut self, dialect: Dialect, sql_type: impl Into<String>) -> &mut Self {
        let sql_type = sql_type.into();
        match &mut self.kind {
            ColumnType::Custom { overrides, .. } => {
                overrides.retain(|(d, _)| *d != dialect);
                overrides.push((dialect, sql_type));
            }
            _ => {
                self.kind = ColumnType::Custom {
                    default: None,
                    overrides: vec![(dialect, sql_type)],
                };
            }
        }
        self
    }
}

impl std::fmt::Debug for ColumnDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ColumnDefinition([redacted])")
    }
}

/// Pair of `created_at` and `updated_at` column definitions returned by [`Blueprint::timestamps`].
#[derive(Debug)]
pub struct Timestamps<'b> {
    columns: &'b mut [ColumnDefinition],
}

impl Timestamps<'_> {
    /// Sets fractional-second precision on both timestamp columns.
    pub fn precision(&mut self, precision: u8) -> &mut Self {
        for column in &mut *self.columns {
            column.precision(precision);
        }
        self
    }

    /// Marks both timestamp columns `NOT NULL` and defaults them to `CURRENT_TIMESTAMP`.
    pub fn use_current(&mut self) -> &mut Self {
        for column in &mut *self.columns {
            column.not_null().use_current();
        }
        self
    }
}

/// Definition of an index or primary key constraint.
#[derive(Clone)]
pub struct IndexDefinition {
    pub(crate) kind: IndexKind,
    pub(crate) columns: Vec<IndexColumn>,
    pub(crate) name: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) algorithm: Option<String>,
    pub(crate) online: bool,
    pub(crate) if_not_exists: bool,
    pub(crate) where_expr: Option<Expr>,
    pub(crate) partial_fallback: PartialIndexFallback,
    pub(crate) include: Vec<String>,
    pub(crate) lock: Option<Lock>,
}

impl IndexDefinition {
    // PostgreSQL emits these unique definitions as indexes rather than constraints.
    fn drop_kind(&self) -> IndexKind {
        if self.kind == IndexKind::Unique
            && (self.where_expr.is_some() || !self.include.is_empty() || self.if_not_exists)
        {
            IndexKind::Index
        } else {
            self.kind
        }
    }

    pub(crate) fn new(kind: IndexKind, columns: Vec<String>) -> Self {
        Self {
            kind,
            columns: columns.into_iter().map(IndexColumn::new).collect(),
            name: None,
            language: None,
            algorithm: None,
            online: false,
            if_not_exists: false,
            where_expr: None,
            partial_fallback: PartialIndexFallback::Error,
            include: Vec::new(),
            lock: None,
        }
    }

    /// Replaces the ordered index column list, retaining each column's prefix and direction.
    pub fn columns(&mut self, columns: impl IntoIterator<Item = IndexColumn>) -> &mut Self {
        self.columns = columns.into_iter().collect();
        self
    }

    /// Sets the policy for unsupported partial indexes.
    pub const fn partial_index_fallback(&mut self, policy: PartialIndexFallback) -> &mut Self {
        self.partial_fallback = policy;
        self
    }

    /// Sets an explicit name instead of the conventional `{table}_{columns}_{kind}`.
    pub fn name(&mut self, name: impl Into<String>) -> &mut Self {
        self.name = Some(name.into());
        self
    }

    /// Sets the PostgreSQL text search language for a full-text index (default `"english"`).
    pub fn language(&mut self, language: impl Into<String>) -> &mut Self {
        self.language = Some(language.into());
        self
    }

    /// Sets the index method (`gin`, `gist`, `hash`, `btree`, `brin`, etc.).
    pub fn algorithm(&mut self, algorithm: impl Into<String>) -> &mut Self {
        self.algorithm = Some(algorithm.into());
        self
    }

    /// Adds `CONCURRENTLY` on PostgreSQL or non-blocking online index creation where supported.
    pub const fn online(&mut self) -> &mut Self {
        self.online = true;
        self
    }

    /// Adds `IF NOT EXISTS` where supported by the dialect.
    pub const fn if_not_exists(&mut self) -> &mut Self {
        self.if_not_exists = true;
        self
    }

    /// Adds a partial-index `WHERE` predicate (PostgreSQL, SQLite, libSQL, D1, MSSQL).
    pub fn where_expr(&mut self, predicate: impl IntoExpr) -> &mut Self {
        self.where_expr = Some(predicate.into_expr());
        self
    }

    /// Adds non-key covering columns (`INCLUDE (col1, col2)`) on PostgreSQL / MSSQL.
    pub fn include(&mut self, columns: impl IntoColumns) -> &mut Self {
        self.include = columns.into_columns();
        self
    }

    /// Marks the named indexed column as `DESC` (or replaces/sets its direction).
    pub fn column_desc(&mut self, column: impl Into<String>) -> &mut Self {
        let name = column.into();
        if let Some(col) = self.columns.iter_mut().find(|c| c.name == name) {
            col.direction = Some(IndexDirection::Desc);
        } else {
            self.columns
                .push(IndexColumn::with_direction(name, IndexDirection::Desc));
        }
        self
    }

    /// Sets the strongest allowed MySQL/MariaDB table [`Lock`].
    pub const fn lock(&mut self, lock: Lock) -> &mut Self {
        self.lock = Some(lock);
        self
    }
}

impl std::fmt::Debug for IndexDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexDefinition")
            .field("kind", &self.kind)
            .field("columns", &self.columns.len())
            .finish_non_exhaustive()
    }
}

/// Intermediate handle for defining foreign key column targets via [`ForeignColumns::references`].
#[derive(Debug)]
#[must_use = "a foreign key needs `references` to name the target table and columns"]
pub struct ForeignColumns<'b> {
    blueprint: &'b mut Blueprint,
    columns: Vec<String>,
}

impl<'b> ForeignColumns<'b> {
    /// Targets `columns` on `table`.
    pub fn references(
        self,
        table: impl IntoSchemaTable,
        columns: impl IntoColumns,
    ) -> &'b mut ForeignKeyDefinition {
        let foreign = ForeignKeyDefinition::new(
            self.columns,
            table.into_schema_table(),
            columns.into_columns(),
        );
        self.blueprint.commands.push(Command::Foreign(foreign));
        match self.blueprint.commands.last_mut() {
            Some(Command::Foreign(foreign)) => foreign,
            _ => unreachable!("a foreign key was just pushed"),
        }
    }
}

/// Foreign key constraint definition.
#[derive(Clone)]
pub struct ForeignKeyDefinition {
    pub(crate) columns: Vec<String>,
    pub(crate) table: TableRef,
    pub(crate) references: Vec<String>,
    pub(crate) name: Option<String>,
    pub(crate) on_delete: Option<ReferentialAction>,
    pub(crate) on_update: Option<ReferentialAction>,
    pub(crate) deferral: Option<Deferral>,
    pub(crate) lock: Option<Lock>,
}

impl ForeignKeyDefinition {
    const fn new(columns: Vec<String>, table: TableRef, references: Vec<String>) -> Self {
        Self {
            columns,
            table,
            references,
            name: None,
            on_delete: None,
            on_update: None,
            deferral: None,
            lock: None,
        }
    }

    /// Sets an explicit foreign-key constraint name.
    pub fn name(&mut self, name: impl Into<String>) -> &mut Self {
        self.name = Some(name.into());
        self
    }

    /// Overrides the referenced column on the target table (default `"id"`).
    pub fn column(&mut self, column: impl Into<String>) -> &mut Self {
        self.references = vec![column.into()];
        self
    }

    /// Sets the `ON DELETE` referential action.
    pub const fn on_delete(&mut self, action: ReferentialAction) -> &mut Self {
        self.on_delete = Some(action);
        self
    }

    /// Sets the `ON UPDATE` referential action.
    pub const fn on_update(&mut self, action: ReferentialAction) -> &mut Self {
        self.on_update = Some(action);
        self
    }

    /// Sets `ON DELETE CASCADE`.
    pub const fn cascade_on_delete(&mut self) -> &mut Self {
        self.on_delete(ReferentialAction::Cascade)
    }

    /// Sets `ON DELETE RESTRICT`.
    pub const fn restrict_on_delete(&mut self) -> &mut Self {
        self.on_delete(ReferentialAction::Restrict)
    }

    /// Sets `ON DELETE SET NULL`.
    pub const fn null_on_delete(&mut self) -> &mut Self {
        self.on_delete(ReferentialAction::SetNull)
    }

    /// Sets `ON DELETE NO ACTION`.
    pub const fn no_action_on_delete(&mut self) -> &mut Self {
        self.on_delete(ReferentialAction::NoAction)
    }

    /// Sets `ON DELETE SET DEFAULT`.
    pub const fn set_default_on_delete(&mut self) -> &mut Self {
        self.on_delete(ReferentialAction::SetDefault)
    }

    /// Sets `ON UPDATE CASCADE`.
    pub const fn cascade_on_update(&mut self) -> &mut Self {
        self.on_update(ReferentialAction::Cascade)
    }

    /// Sets `ON UPDATE RESTRICT`.
    pub const fn restrict_on_update(&mut self) -> &mut Self {
        self.on_update(ReferentialAction::Restrict)
    }

    /// Sets `ON UPDATE SET NULL`.
    pub const fn null_on_update(&mut self) -> &mut Self {
        self.on_update(ReferentialAction::SetNull)
    }

    /// Sets `ON UPDATE NO ACTION`.
    pub const fn no_action_on_update(&mut self) -> &mut Self {
        self.on_update(ReferentialAction::NoAction)
    }

    /// Sets `ON UPDATE SET DEFAULT`.
    pub const fn set_default_on_update(&mut self) -> &mut Self {
        self.on_update(ReferentialAction::SetDefault)
    }

    /// Marks the foreign key `DEFERRABLE` (PostgreSQL, SQLite).
    pub const fn deferrable(&mut self) -> &mut Self {
        self.deferral = Some(Deferral::Deferrable);
        self
    }

    /// Marks the foreign key `DEFERRABLE INITIALLY DEFERRED` (PostgreSQL, SQLite).
    pub const fn initially_deferred(&mut self) -> &mut Self {
        self.deferral = Some(Deferral::InitiallyDeferred);
        self
    }

    /// Sets the strongest allowed MySQL/MariaDB table [`Lock`].
    pub const fn lock(&mut self, lock: Lock) -> &mut Self {
        self.lock = Some(lock);
        self
    }
}

/// Handle returned by [`Blueprint::drop_column`] for MySQL/MariaDB algorithm/lock options.
#[derive(Clone)]
pub struct DropColumns {
    pub(crate) columns: Vec<String>,
    pub(crate) if_exists: bool,
    pub(crate) instant: bool,
    pub(crate) lock: Option<Lock>,
}

impl DropColumns {
    /// Emits `DROP COLUMN IF EXISTS` where supported.
    pub const fn if_exists(&mut self) -> &mut Self {
        self.if_exists = true;
        self
    }

    /// Requests `ALGORITHM=INSTANT` on MySQL/MariaDB.
    pub const fn instant(&mut self) -> &mut Self {
        self.instant = true;
        self
    }

    /// Sets the strongest allowed MySQL/MariaDB table [`Lock`].
    pub const fn lock(&mut self, lock: Lock) -> &mut Self {
        self.lock = Some(lock);
        self
    }
}

#[derive(Clone, Default)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct TableOptions {
    pub(crate) if_not_exists: bool,
    pub(crate) temporary: bool,
    pub(crate) engine: Option<String>,
    pub(crate) charset: Option<String>,
    pub(crate) collation: Option<String>,
    pub(crate) comment: Option<String>,
    pub(crate) sqlite_strict: bool,
    pub(crate) sqlite_without_rowid: bool,
    pub(crate) clickhouse_engine: Option<String>,
    pub(crate) clickhouse_order_by: Option<Vec<String>>,
    pub(crate) clickhouse_partition_by: Option<String>,
}

#[derive(Clone)]
pub(crate) enum Command {
    Index(IndexDefinition),
    Foreign(ForeignKeyDefinition),
    Check {
        name: String,
        condition: Expr,
    },
    DropColumns(DropColumns),
    RenameColumn {
        from: String,
        to: String,
    },
    DropPrimary,
    DropIndex {
        kind: IndexKind,
        name: String,
    },
    DropForeign(String),
    DropCheck(String),
    /// Replaces one existing named CHECK without inferring its old expression.
    ReplaceCheck {
        name: String,
        condition: Expr,
    },
    RenameIndex {
        from: String,
        to: String,
    },
}

/// Fluent Laravel-style definition of columns, indexes, and constraints for `create` or `alter`.
#[derive(Clone)]
pub struct Blueprint {
    pub(crate) table: TableRef,
    pub(crate) columns: Vec<ColumnDefinition>,
    pub(crate) commands: Vec<Command>,
    pub(crate) options: TableOptions,
    time_precision: u8,
}

impl std::fmt::Debug for Blueprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Blueprint")
            .field("columns", &self.columns.len())
            .field("commands", &self.commands.len())
            .finish_non_exhaustive()
    }
}

impl Blueprint {
    /// Creates a standalone view (not a table command).
    #[must_use]
    pub fn create_view(view: impl IntoSchemaTable, body: impl Into<ViewBody>) -> CreateView {
        create_view(view, body)
    }

    /// Drops a standalone view (not a table command).
    #[must_use]
    pub fn drop_view(view: impl IntoSchemaTable) -> DropView {
        drop_view(view)
    }

    /// Adds a named CHECK, an alias for [`Self::check`].
    pub fn add_check(&mut self, name: impl Into<String>, expr: impl IntoExpr) {
        self.check(name, expr);
    }

    /// Replaces a named CHECK on an existing table.
    pub fn replace_check(&mut self, name: impl Into<String>, expr: impl IntoExpr) {
        self.commands.push(Command::ReplaceCheck {
            name: name.into(),
            condition: expr.into_expr(),
        });
    }
    /// Creates an empty [`Blueprint`] targeting `table` with default microsecond time precision (6).
    #[must_use]
    pub fn for_table(table: impl IntoSchemaTable) -> Self {
        Self::new(table.into_schema_table(), 6)
    }

    pub(crate) const fn new(table: TableRef, time_precision: u8) -> Self {
        Self {
            table,
            columns: Vec::new(),
            commands: Vec::new(),
            options: TableOptions {
                if_not_exists: false,
                temporary: false,
                engine: None,
                charset: None,
                collation: None,
                comment: None,
                sqlite_strict: false,
                sqlite_without_rowid: false,
                clickhouse_engine: None,
                clickhouse_order_by: None,
                clickhouse_partition_by: None,
            },
            time_precision,
        }
    }

    /// Expands inline column constraints/indexes/checks into explicit commands ahead of table commands.
    pub(crate) fn finalize(mut self) -> Self {
        let mut expanded = Vec::new();
        for column in &mut self.columns {
            for kind in std::mem::take(&mut column.indexes) {
                expanded.push(Command::Index(IndexDefinition::new(
                    kind,
                    vec![column.name.clone()],
                )));
            }
            expanded.extend(column.foreign.take().map(Command::Foreign));
            for (name, condition) in std::mem::take(&mut column.checks) {
                expanded.push(Command::Check { name, condition });
            }
        }
        expanded.append(&mut self.commands);
        self.commands = expanded;
        self
    }

    fn push_column(&mut self, name: impl Into<String>, kind: ColumnType) -> &mut ColumnDefinition {
        self.columns.push(ColumnDefinition::new(name.into(), kind));
        self.columns.last_mut().expect("column was just pushed")
    }

    fn integer_column(
        &mut self,
        name: impl Into<String>,
        size: IntegerSize,
    ) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::integer(size))
    }

    fn increments_column(
        &mut self,
        name: impl Into<String>,
        size: IntegerSize,
    ) -> &mut ColumnDefinition {
        let col = self.integer_column(name, size).unsigned();
        col.auto_increment();
        col
    }

    /// Adds an auto-incrementing unsigned 64-bit primary key named `"id"`.
    pub fn id(&mut self) -> &mut ColumnDefinition {
        self.big_increments("id")
    }

    /// Adds a UUID primary key column named `"id"`.
    pub fn id_uuid(&mut self) -> &mut ColumnDefinition {
        let col = self.uuid("id");
        col.primary();
        col
    }

    /// Adds a ULID primary key column named `"id"`.
    pub fn id_ulid(&mut self) -> &mut ColumnDefinition {
        let col = self.ulid("id");
        col.primary();
        col
    }

    /// Adds an auto-incrementing 32-bit integer primary key column.
    pub fn increments(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.increments_column(name, IntegerSize::Integer)
    }

    /// Adds an auto-incrementing 64-bit integer primary key column.
    pub fn big_increments(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.increments_column(name, IntegerSize::Big)
    }

    /// Adds an auto-incrementing medium integer primary key column.
    pub fn medium_increments(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.increments_column(name, IntegerSize::Medium)
    }

    /// Adds an auto-incrementing 16-bit integer primary key column.
    pub fn small_increments(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.increments_column(name, IntegerSize::Small)
    }

    /// Adds an auto-incrementing 8-bit integer primary key column.
    pub fn tiny_increments(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.increments_column(name, IntegerSize::Tiny)
    }

    /// Adds a 32-bit integer column.
    pub fn integer(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.integer_column(name, IntegerSize::Integer)
    }

    /// Adds a 64-bit integer column.
    pub fn big_integer(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.integer_column(name, IntegerSize::Big)
    }

    /// Adds a medium integer column (24-bit on MySQL/MariaDB, 32-bit elsewhere).
    pub fn medium_integer(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.integer_column(name, IntegerSize::Medium)
    }

    /// Adds a 16-bit integer column.
    pub fn small_integer(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.integer_column(name, IntegerSize::Small)
    }

    /// Adds a tiny integer column.
    pub fn tiny_integer(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.integer_column(name, IntegerSize::Tiny)
    }

    /// Adds a floating-point column (defaults to 53-bit double precision unless `.precision(<=24)` is set).
    pub fn float(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Float(53))
    }

    /// Adds a double-precision floating-point column.
    pub fn double(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Double)
    }

    /// Adds an exact fixed-point decimal column (`total` digits, `places` decimal digits).
    pub fn decimal(
        &mut self,
        name: impl Into<String>,
        total: u8,
        places: u8,
    ) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Decimal { total, places })
    }

    /// Adds a boolean column.
    pub fn boolean(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Boolean)
    }

    /// Adds a fixed-width character column (default 255).
    pub fn char(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Char(255))
    }

    /// Adds a variable-length string column (default 255).
    pub fn string(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::String(255))
    }

    /// Defines a string with an MSSQL-only 450 UTF-16-code-unit index-key cap.
    ///
    /// Later `.length()` calls retain the cap. Zero lengths are invalid at compilation.
    /// This does not create an index or guarantee a composite index's size.
    pub fn indexed_string(
        &mut self,
        name: impl Into<String>,
        length: u32,
    ) -> &mut ColumnDefinition {
        let column = self.string(name);
        column.length(length);
        column.indexed_string = true;
        column
    }

    /// Adds a tiny text column.
    pub fn tiny_text(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Text(TextSize::Tiny))
    }

    /// Adds a text column.
    pub fn text(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Text(TextSize::Text))
    }

    /// Adds a medium text column.
    pub fn medium_text(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Text(TextSize::Medium))
    }

    /// Adds a long text column.
    pub fn long_text(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Text(TextSize::Long))
    }

    /// Adds an enum-constrained string column.
    pub fn enumeration(
        &mut self,
        name: impl Into<String>,
        values: impl IntoColumns,
    ) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Enum(values.into_columns()))
    }

    /// Adds a MySQL/MariaDB `SET` column.
    pub fn set(
        &mut self,
        name: impl Into<String>,
        values: impl IntoColumns,
    ) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Set(values.into_columns()))
    }

    /// Adds a JSON column.
    pub fn json(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Json)
    }

    /// Adds a binary JSON (`JSONB` on PostgreSQL) column.
    pub fn jsonb(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Jsonb)
    }

    /// Adds a calendar date column.
    pub fn date(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Date)
    }

    /// Adds a wall-clock date/time column without time zone.
    pub fn date_time(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::DateTime {
                precision: self.time_precision,
                time_zone: false,
            },
        )
    }

    /// Adds a date/time column with time zone where supported (PostgreSQL, MSSQL `datetimeoffset`).
    pub fn date_time_tz(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::DateTime {
                precision: self.time_precision,
                time_zone: true,
            },
        )
    }

    /// Adds a time-of-day column without time zone.
    pub fn time(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Time {
                precision: self.time_precision,
                time_zone: false,
            },
        )
    }

    /// Adds a time-of-day column with time zone on PostgreSQL.
    pub fn time_tz(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Time {
                precision: self.time_precision,
                time_zone: true,
            },
        )
    }

    /// Adds a timestamp column without time zone.
    pub fn timestamp(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Timestamp {
                precision: self.time_precision,
                time_zone: false,
            },
        )
    }

    /// Adds a timestamp column with time zone (`TIMESTAMPTZ` / `DATETIMEOFFSET`).
    pub fn timestamp_tz(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Timestamp {
                precision: self.time_precision,
                time_zone: true,
            },
        )
    }

    /// Adds nullable `created_at` and `updated_at` timestamp columns.
    pub fn timestamps(&mut self) -> Timestamps<'_> {
        self.timestamp("created_at").nullable();
        self.timestamp("updated_at").nullable();
        let start = self.columns.len() - 2;
        Timestamps {
            columns: &mut self.columns[start..],
        }
    }

    /// Adds nullable `created_at` and `updated_at` timezone-aware timestamp columns.
    pub fn timestamps_tz(&mut self) -> Timestamps<'_> {
        self.timestamp_tz("created_at").nullable();
        self.timestamp_tz("updated_at").nullable();
        let start = self.columns.len() - 2;
        Timestamps {
            columns: &mut self.columns[start..],
        }
    }

    /// Adds a nullable `deleted_at` timestamp column for soft deletes.
    pub fn soft_deletes(&mut self) -> &mut ColumnDefinition {
        self.timestamp("deleted_at").nullable()
    }

    /// Adds a nullable `deleted_at` timezone-aware timestamp column for soft deletes.
    pub fn soft_deletes_tz(&mut self) -> &mut ColumnDefinition {
        self.timestamp_tz("deleted_at").nullable()
    }

    /// Adds a year column.
    pub fn year(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Year)
    }

    /// Adds a binary blob/bytea/varbinary column.
    pub fn binary(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Binary {
                length: None,
                fixed: false,
            },
        )
    }

    /// Adds a UUID column.
    pub fn uuid(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Uuid)
    }

    /// Adds a 26-character ULID column.
    pub fn ulid(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Ulid)
    }

    /// Adds an unsigned 64-bit integer column intended for a foreign key.
    pub fn foreign_id(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.big_integer(name).unsigned()
    }

    /// Adds a UUID column intended for a foreign key.
    pub fn foreign_uuid(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.uuid(name)
    }

    /// Adds a ULID column intended for a foreign key.
    pub fn foreign_ulid(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.ulid(name)
    }

    /// Adds a `VARCHAR(45)` column for IPv4 or IPv6 addresses.
    pub fn ip_address(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::IpAddress)
    }

    /// Adds a `VARCHAR(17)` column for MAC addresses.
    pub fn mac_address(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::MacAddress)
    }

    /// Adds a GIS geometry column.
    pub fn geometry(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Geometry)
    }

    /// Adds a WGS 84 geography column.
    pub fn geography(&mut self, name: impl Into<String>) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Geography)
    }

    /// Adds a fixed-dimension floating-point vector column (PostgreSQL pgvector, MariaDB 11.7+).
    pub fn vector(&mut self, name: impl Into<String>, dimensions: u32) -> &mut ColumnDefinition {
        self.push_column(name, ColumnType::Vector(dimensions))
    }

    /// Adds a column with a custom SQL type string.
    pub fn custom_type(
        &mut self,
        name: impl Into<String>,
        sql_type: impl Into<String>,
    ) -> &mut ColumnDefinition {
        self.push_column(
            name,
            ColumnType::Custom {
                default: Some(sql_type.into()),
                overrides: Vec::new(),
            },
        )
    }

    /// Adds `{name}_type` (`string`), `{name}_id` (`foreign_id`), and a composite index.
    pub fn morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::foreign_id, false);
    }

    /// Adds nullable `{name}_type`, `{name}_id`, and a composite index.
    pub fn nullable_morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::foreign_id, true);
    }

    /// Adds `{name}_type`, `{name}_id` (UUID), and a composite index.
    pub fn uuid_morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::uuid, false);
    }

    /// Adds nullable `{name}_type`, `{name}_id` (UUID), and a composite index.
    pub fn nullable_uuid_morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::uuid, true);
    }

    /// Adds `{name}_type`, `{name}_id` (ULID), and a composite index.
    pub fn ulid_morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::ulid, false);
    }

    /// Adds nullable `{name}_type`, `{name}_id` (ULID), and a composite index.
    pub fn nullable_ulid_morphs(&mut self, name: &str) {
        self.morph_columns(name, Self::ulid, true);
    }

    fn morph_columns(
        &mut self,
        name: &str,
        key: fn(&mut Self, String) -> &mut ColumnDefinition,
        nullable: bool,
    ) {
        self.string(format!("{name}_type")).nullable = nullable;
        key(self, format!("{name}_id")).nullable = nullable;
        self.index([format!("{name}_type"), format!("{name}_id")]);
    }

    /// Adds a nullable `remember_token` column (`VARCHAR(100)`).
    pub fn remember_token(&mut self) -> &mut ColumnDefinition {
        self.string("remember_token").length(100).nullable()
    }

    fn push_index(&mut self, kind: IndexKind, columns: Vec<String>) -> &mut IndexDefinition {
        self.commands
            .push(Command::Index(IndexDefinition::new(kind, columns)));
        match self.commands.last_mut() {
            Some(Command::Index(index)) => index,
            _ => unreachable!("an index was just pushed"),
        }
    }

    /// Defines a composite or single-column primary key.
    pub fn primary(&mut self, columns: impl IntoColumns) -> &mut IndexDefinition {
        self.push_index(IndexKind::Primary, columns.into_columns())
    }

    /// Adds a unique index/constraint on `columns`.
    pub fn unique(&mut self, columns: impl IntoColumns) -> &mut IndexDefinition {
        self.push_index(IndexKind::Unique, columns.into_columns())
    }

    /// Adds a secondary index on `columns`.
    pub fn index(&mut self, columns: impl IntoColumns) -> &mut IndexDefinition {
        self.push_index(IndexKind::Index, columns.into_columns())
    }

    /// Adds a full-text index on `columns`.
    pub fn full_text(&mut self, columns: impl IntoColumns) -> &mut IndexDefinition {
        self.push_index(IndexKind::FullText, columns.into_columns())
    }

    /// Adds a spatial index on `columns`.
    pub fn spatial_index(&mut self, columns: impl IntoColumns) -> &mut IndexDefinition {
        self.push_index(IndexKind::Spatial, columns.into_columns())
    }

    /// Adds a cosine-distance vector index on `column`.
    pub fn vector_index(&mut self, column: impl Into<String>) -> &mut IndexDefinition {
        self.push_index(IndexKind::Vector, vec![column.into()])
    }

    /// Starts a composite or explicit foreign key constraint on `columns`.
    pub fn foreign(&mut self, columns: impl IntoColumns) -> ForeignColumns<'_> {
        ForeignColumns {
            blueprint: self,
            columns: columns.into_columns(),
        }
    }

    /// Adds a named table-level `CHECK` constraint (`col("price").ge(0)`).
    pub fn check(&mut self, name: impl Into<String>, condition: impl IntoExpr) {
        self.commands.push(Command::Check {
            name: name.into(),
            condition: condition.into_expr(),
        });
    }

    /// Marks `CREATE TABLE IF NOT EXISTS` (`create` only).
    pub const fn if_not_exists(&mut self) {
        self.options.if_not_exists = true;
    }

    /// Creates a session-scoped temporary table (`create` only).
    pub const fn temporary(&mut self) {
        self.options.temporary = true;
    }

    /// Sets the MySQL/MariaDB storage engine (e.g. `"InnoDB"`).
    pub fn engine(&mut self, engine: impl Into<String>) {
        self.options.engine = Some(engine.into());
    }

    /// Sets the MySQL/MariaDB default character set.
    pub fn charset(&mut self, charset: impl Into<String>) {
        self.options.charset = Some(charset.into());
    }

    /// Sets the MySQL/MariaDB default collation.
    pub fn collation(&mut self, collation: impl Into<String>) {
        self.options.collation = Some(collation.into());
    }

    /// Sets a table comment where supported (PostgreSQL, MySQL, MariaDB, `ClickHouse`).
    pub fn comment(&mut self, comment: impl Into<String>) {
        self.options.comment = Some(comment.into());
    }

    /// Adds SQLite `STRICT` table option (`create` only).
    pub const fn strict(&mut self) {
        self.options.sqlite_strict = true;
    }

    /// Adds SQLite `WITHOUT ROWID` table option (`create` only).
    pub const fn without_rowid(&mut self) {
        self.options.sqlite_without_rowid = true;
    }

    /// Overrides the `ClickHouse` table engine clause (default `"MergeTree()"`).
    pub fn clickhouse_engine(&mut self, engine: impl Into<String>) {
        self.options.clickhouse_engine = Some(engine.into());
    }

    /// Sets the `ClickHouse` `ORDER BY (...)` tuple columns (`create` only).
    pub fn clickhouse_order_by(&mut self, columns: impl IntoColumns) {
        self.options.clickhouse_order_by = Some(columns.into_columns());
    }

    /// Sets the `ClickHouse` `PARTITION BY <expr>` SQL expression (`create` only).
    pub fn clickhouse_partition_by(&mut self, partition_expr: impl Into<String>) {
        self.options.clickhouse_partition_by = Some(partition_expr.into());
    }

    /// Drops one or more columns (`alter` only).
    pub fn drop_column(&mut self, columns: impl IntoColumns) -> &mut DropColumns {
        self.commands.push(Command::DropColumns(DropColumns {
            columns: columns.into_columns(),
            if_exists: false,
            instant: false,
            lock: None,
        }));
        match self.commands.last_mut() {
            Some(Command::DropColumns(drop)) => drop,
            _ => unreachable!("a drop was just pushed"),
        }
    }

    /// Renames a column (`alter` only).
    pub fn rename_column(&mut self, from: impl Into<String>, to: impl Into<String>) {
        self.commands.push(Command::RenameColumn {
            from: from.into(),
            to: to.into(),
        });
    }

    /// Drops `created_at` and `updated_at` (`alter` only).
    pub fn drop_timestamps(&mut self) {
        self.drop_column(["created_at", "updated_at"]);
    }

    /// Drops `deleted_at` (`alter` only).
    pub fn drop_soft_deletes(&mut self) {
        self.drop_column("deleted_at");
    }

    /// Drops `remember_token` (`alter` only).
    pub fn drop_remember_token(&mut self) {
        self.drop_column("remember_token");
    }

    /// Drops `{name}_type`, `{name}_id`, and their index (`alter` only).
    pub fn drop_morphs(&mut self, name: &str) {
        self.drop_index([format!("{name}_type"), format!("{name}_id")]);
        self.drop_column([format!("{name}_type"), format!("{name}_id")]);
    }

    /// Places a batch of added columns sequentially after `column` on MySQL/MariaDB.
    pub fn after(&mut self, column: impl Into<String>, columns: impl FnOnce(&mut Self)) {
        let start = self.columns.len();
        columns(self);
        let mut previous = column.into();
        for column in &mut self.columns[start..] {
            let prev = std::mem::replace(&mut previous, column.name.clone());
            column.position.get_or_insert(ColumnPosition::After(prev));
        }
    }

    /// Drops the table's primary key (`alter` only).
    pub fn drop_primary(&mut self) {
        self.commands.push(Command::DropPrimary);
    }

    fn drop_index_of(&mut self, kind: IndexKind, index: impl IntoIndexName) {
        let name = index
            .into_index_name()
            .resolve_name(&self.table, kind.suffix());
        self.commands.push(Command::DropIndex { kind, name });
    }

    /// Drops a unique index by explicit name or conventional column list (`alter` only).
    pub fn drop_unique(&mut self, index: impl IntoIndexName) {
        self.drop_index_of(IndexKind::Unique, index);
    }

    /// Drops a secondary index by explicit name or conventional column list (`alter` only).
    pub fn drop_index(&mut self, index: impl IntoIndexName) {
        self.drop_index_of(IndexKind::Index, index);
    }

    /// Drops a full-text index by explicit name or conventional column list (`alter` only).
    pub fn drop_full_text(&mut self, index: impl IntoIndexName) {
        self.drop_index_of(IndexKind::FullText, index);
    }

    /// Drops a spatial index by explicit name or conventional column list (`alter` only).
    pub fn drop_spatial_index(&mut self, index: impl IntoIndexName) {
        self.drop_index_of(IndexKind::Spatial, index);
    }

    /// Drops a vector index by explicit name or conventional column list (`alter` only).
    pub fn drop_vector_index(&mut self, index: impl IntoIndexName) {
        self.drop_index_of(IndexKind::Vector, index);
    }

    /// Drops a foreign key by explicit name or conventional column list (`alter` only).
    pub fn drop_foreign(&mut self, index: impl IntoIndexName) {
        let name = index.into_index_name().resolve_name(&self.table, "foreign");
        self.commands.push(Command::DropForeign(name));
    }

    /// Drops the conventional foreign key `{table}_{column}_foreign` and then drops `column` (`alter` only).
    pub fn drop_constrained_foreign_id(&mut self, column: impl Into<String>) -> &mut DropColumns {
        let column = column.into();
        self.drop_foreign([column.as_str()]);
        self.drop_column(column)
    }

    /// Drops a named check constraint (`alter` only).
    pub fn drop_check(&mut self, name: impl Into<String>) {
        self.commands.push(Command::DropCheck(name.into()));
    }

    /// Renames an existing index (`alter` only).
    pub fn rename_index(&mut self, from: impl Into<String>, to: impl Into<String>) {
        self.commands.push(Command::RenameIndex {
            from: from.into(),
            to: to.into(),
        });
    }
}

/// Standalone `CREATE TABLE` DDL statement builder.
#[derive(Clone)]
pub struct CreateTable {
    pub(crate) blueprint: Blueprint,
}

impl CreateTable {
    /// Creates a `CREATE TABLE` statement builder for `table`.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable, define: impl FnOnce(&mut Blueprint)) -> Self {
        let mut blueprint = Blueprint::for_table(table);
        define(&mut blueprint);
        Self {
            blueprint: blueprint.finalize(),
        }
    }

    /// Adds `IF NOT EXISTS` to `CREATE TABLE`.
    #[must_use]
    pub const fn if_not_exists(mut self) -> Self {
        self.blueprint.options.if_not_exists = true;
        self
    }

    /// Creates the table as `TEMPORARY`.
    #[must_use]
    pub const fn temporary(mut self) -> Self {
        self.blueprint.options.temporary = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` on invalid identifiers/modifiers or unsupported dialect features.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `ALTER TABLE` DDL statement builder.
#[derive(Clone)]
pub struct AlterTable {
    pub(crate) blueprint: Blueprint,
}

impl AlterTable {
    /// Adds a named CHECK to an existing table.
    #[must_use]
    pub fn add_check(
        table: impl IntoSchemaTable,
        name: impl Into<String>,
        expr: impl IntoExpr,
    ) -> Self {
        Self::new(table, |b| {
            b.add_check(name, expr);
        })
    }

    /// Drops a named CHECK from an existing table.
    #[must_use]
    pub fn drop_check(table: impl IntoSchemaTable, name: impl Into<String>) -> Self {
        Self::new(table, |b| {
            b.drop_check(name);
        })
    }

    /// Replaces a named CHECK on an existing table.
    #[must_use]
    pub fn replace_check(
        table: impl IntoSchemaTable,
        name: impl Into<String>,
        expr: impl IntoExpr,
    ) -> Self {
        Self::new(table, |b| {
            b.replace_check(name, expr);
        })
    }
    /// Creates an `ALTER TABLE` statement builder for `table`.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable, define: impl FnOnce(&mut Blueprint)) -> Self {
        let mut blueprint = Blueprint::for_table(table);
        define(&mut blueprint);
        Self {
            blueprint: blueprint.finalize(),
        }
    }

    /// Renders SQL statements for `dialect` (rejects SQLite operations that require live introspection).
    ///
    /// # Errors
    /// Returns `DbError` on invalid definitions, unsupported dialect operations, or live-introspection SQLite rebuilds.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `DROP TABLE` DDL statement builder.
#[derive(Clone)]
pub struct DropTable {
    pub(crate) table: TableRef,
    pub(crate) if_exists: bool,
    pub(crate) cascade: bool,
}

impl DropTable {
    /// Creates a `DROP TABLE` builder for `table`.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable) -> Self {
        Self {
            table: table.into_schema_table(),
            if_exists: false,
            cascade: false,
        }
    }

    /// Adds `IF EXISTS`.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }

    /// Adds `CASCADE` where supported (PostgreSQL, `ClickHouse` `SYNC`).
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if `table` is invalid or `cascade` is unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `RENAME TABLE` DDL statement builder.
#[derive(Clone)]
pub struct RenameTable {
    pub(crate) from: TableRef,
    pub(crate) to: TableRef,
    // Automatic inverses of bare-name renames need the original source namespace on
    // dialects whose RENAME TO cannot move a table. Full-destination dialects ignore it.
    pub(crate) source_namespace: Option<Ident>,
}

impl RenameTable {
    /// Creates a table rename builder from `from` to `to`.
    ///
    /// On PostgreSQL, SQLite-family dialects and MSSQL, a bare `to` keeps the source
    /// namespace. An explicitly different destination namespace is unsupported there.
    #[must_use]
    pub fn new(from: impl IntoSchemaTable, to: impl IntoSchemaTable) -> Self {
        Self {
            from: from.into_schema_table(),
            to: to.into_schema_table(),
            source_namespace: None,
        }
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if either table name is invalid or cross-schema rename is unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `TRUNCATE TABLE` (or `DELETE FROM` + sequence reset on SQLite) statement builder.
#[derive(Clone)]
pub struct TruncateTable {
    pub(crate) table: TableRef,
    pub(crate) restart_identity: bool,
    pub(crate) cascade: bool,
}

impl TruncateTable {
    /// Creates a truncate builder for `table`.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable) -> Self {
        Self {
            table: table.into_schema_table(),
            restart_identity: false,
            cascade: false,
        }
    }

    /// Resets auto-increment / identity sequences where supported (PostgreSQL `RESTART IDENTITY`, SQLite `sqlite_sequence` delete).
    #[must_use]
    pub const fn restart_identity(mut self) -> Self {
        self.restart_identity = true;
        self
    }

    /// Adds `CASCADE` on PostgreSQL.
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if `table` is invalid.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `CREATE INDEX` builder.
#[derive(Clone)]
pub struct CreateIndex {
    pub(crate) table: TableRef,
    pub(crate) index: IndexDefinition,
}

impl CreateIndex {
    /// Replaces the ordered index columns.
    #[must_use]
    pub fn columns(mut self, columns: impl IntoIterator<Item = IndexColumn>) -> Self {
        self.index.columns(columns);
        self
    }

    /// Sets the policy for unsupported partial indexes.
    #[must_use]
    pub const fn partial_index_fallback(mut self, policy: PartialIndexFallback) -> Self {
        self.index.partial_index_fallback(policy);
        self
    }
    /// Creates a non-unique index builder on `table(columns)`.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable, columns: impl IntoColumns) -> Self {
        Self {
            table: table.into_schema_table(),
            index: IndexDefinition::new(IndexKind::Index, columns.into_columns()),
        }
    }

    /// Makes the index unique.
    #[must_use]
    pub const fn unique(mut self) -> Self {
        self.index.kind = IndexKind::Unique;
        self
    }

    /// Makes the index a full-text index.
    #[must_use]
    pub const fn full_text(mut self) -> Self {
        self.index.kind = IndexKind::FullText;
        self
    }

    /// Makes the index a spatial index.
    #[must_use]
    pub const fn spatial(mut self) -> Self {
        self.index.kind = IndexKind::Spatial;
        self
    }

    /// Makes the index a vector cosine-distance index.
    #[must_use]
    pub const fn vector(mut self) -> Self {
        self.index.kind = IndexKind::Vector;
        self
    }

    /// Overrides the conventional index name.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.index.name(name);
        self
    }

    /// Adds `IF NOT EXISTS` where supported.
    #[must_use]
    pub const fn if_not_exists(mut self) -> Self {
        self.index.if_not_exists();
        self
    }

    /// Creates the index `CONCURRENTLY` on PostgreSQL.
    #[must_use]
    pub const fn online(mut self) -> Self {
        self.index.online();
        self
    }

    /// Sets the index method (`gin`, `gist`, `hash`, `btree`, etc.).
    #[must_use]
    pub fn algorithm(mut self, algorithm: impl Into<String>) -> Self {
        self.index.algorithm(algorithm);
        self
    }

    /// Sets the text search language for a full-text index.
    #[must_use]
    pub fn language(mut self, language: impl Into<String>) -> Self {
        self.index.language(language);
        self
    }

    /// Adds a partial index predicate (`WHERE ...`).
    #[must_use]
    pub fn where_expr(mut self, predicate: impl IntoExpr) -> Self {
        self.index.where_expr(predicate);
        self
    }

    /// Adds covering `INCLUDE (...)` columns (PostgreSQL, MSSQL).
    #[must_use]
    pub fn include(mut self, columns: impl IntoColumns) -> Self {
        self.index.include(columns);
        self
    }

    /// Marks the given column as `DESC` inside the index.
    #[must_use]
    pub fn column_desc(mut self, column: impl Into<String>) -> Self {
        self.index.column_desc(column);
        self
    }

    /// Sets the strongest allowed MySQL/MariaDB [`Lock`].
    #[must_use]
    pub const fn lock(mut self, lock: Lock) -> Self {
        self.index.lock(lock);
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if the table, columns, or options are invalid or unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `DROP INDEX` builder.
#[derive(Clone)]
#[allow(clippy::struct_excessive_bools)] // Independent SQL modifiers plus inverse provenance.
pub struct DropIndex {
    pub(crate) table: TableRef,
    pub(crate) kind: IndexKind,
    pub(crate) index: IndexRef,
    pub(crate) if_exists: bool,
    pub(crate) concurrently: bool,
    pub(crate) cascade: bool,
    pub(crate) auto_drop: bool,
}

impl DropIndex {
    /// Creates a `DROP INDEX` builder referencing an index by name or columns.
    #[must_use]
    pub fn new(table: impl IntoSchemaTable, index: impl IntoIndexName) -> Self {
        Self {
            table: table.into_schema_table(),
            kind: IndexKind::Index,
            index: index.into_index_name(),
            if_exists: false,
            concurrently: false,
            cascade: false,
            auto_drop: false,
        }
    }

    /// Targets a conventional `{table}_{columns}_unique` index.
    #[must_use]
    pub const fn unique(mut self) -> Self {
        self.kind = IndexKind::Unique;
        self
    }

    /// Adds `IF EXISTS` where supported.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }

    /// Adds `CONCURRENTLY` on PostgreSQL.
    #[must_use]
    pub const fn concurrently(mut self) -> Self {
        self.concurrently = true;
        self
    }

    /// Adds `CASCADE` on PostgreSQL.
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if identifiers or flags are invalid or unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `RENAME INDEX` builder.
#[derive(Clone)]
pub struct RenameIndex {
    pub(crate) table: TableRef,
    pub(crate) from: String,
    pub(crate) to: String,
}

impl RenameIndex {
    /// Creates an index rename builder on `table`.
    #[must_use]
    pub fn new(
        table: impl IntoSchemaTable,
        from: impl Into<String>,
        to: impl Into<String>,
    ) -> Self {
        Self {
            table: table.into_schema_table(),
            from: from.into(),
            to: to.into(),
        }
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if identifiers are invalid or SQLite live-introspection is required.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Opaque view query, either a typed SELECT or explicitly trusted SQL.
#[derive(Clone)]
pub struct ViewBody(pub(crate) ViewQuery);

#[derive(Clone)]
pub(crate) enum ViewQuery {
    Select(Box<Select>),
    Trusted(String),
}

impl std::fmt::Debug for ViewBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ViewBody([redacted sql])")
    }
}

impl ViewBody {
    /// Trusts a query fragment. Dialect lexical validation occurs during compilation.
    pub fn trusted_sql(sql: impl Into<String>) -> Self {
        Self(ViewQuery::Trusted(sql.into()))
    }
}

impl From<Select> for ViewBody {
    fn from(query: Select) -> Self {
        Self(ViewQuery::Select(Box::new(query)))
    }
}

/// Creates an ordinary view.
pub fn create_view(view: impl IntoSchemaTable, body: impl Into<ViewBody>) -> CreateView {
    CreateView::new(view, body)
}

/// Drops an ordinary view.
pub fn drop_view(view: impl IntoSchemaTable) -> DropView {
    DropView::new(view)
}

/// Standalone `CREATE [OR REPLACE] [MATERIALIZED] VIEW` builder.
#[derive(Clone)]
pub struct CreateView {
    pub(crate) view: TableRef,
    pub(crate) query: ViewBody,
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) or_replace: bool,
    pub(crate) if_not_exists: bool,
    pub(crate) materialized: bool,
}

impl CreateView {
    /// Creates a view from a [`Select`] AST or explicitly trusted [`ViewBody`].
    #[must_use]
    pub fn new(view: impl IntoSchemaTable, query: impl Into<ViewBody>) -> Self {
        Self {
            view: view.into_schema_table(),
            query: query.into(),
            columns: None,
            or_replace: false,
            if_not_exists: false,
            materialized: false,
        }
    }

    /// Sets the view's explicit column aliases.
    #[must_use]
    pub fn columns(mut self, columns: impl IntoColumns) -> Self {
        self.columns = Some(columns.into_columns());
        self
    }

    /// Uses `CREATE OR REPLACE VIEW` (or `CREATE OR ALTER VIEW` on MSSQL).
    #[must_use]
    pub const fn or_replace(mut self) -> Self {
        self.or_replace = true;
        self
    }

    /// Adds `IF NOT EXISTS` where supported.
    #[must_use]
    pub const fn if_not_exists(mut self) -> Self {
        self.if_not_exists = true;
        self
    }

    /// Creates a `MATERIALIZED VIEW` on PostgreSQL.
    #[must_use]
    pub const fn materialized(mut self) -> Self {
        self.materialized = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if the view name/query is invalid or options are unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `DROP [MATERIALIZED] VIEW` builder.
#[derive(Clone)]
pub struct DropView {
    pub(crate) view: TableRef,
    pub(crate) if_exists: bool,
    pub(crate) materialized: bool,
    pub(crate) cascade: bool,
}

impl DropView {
    /// Creates a `DROP VIEW` builder for `view`.
    #[must_use]
    pub fn new(view: impl IntoSchemaTable) -> Self {
        Self {
            view: view.into_schema_table(),
            if_exists: false,
            materialized: false,
            cascade: false,
        }
    }

    /// Adds `IF EXISTS`.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }

    /// Drops a materialized view (PostgreSQL).
    #[must_use]
    pub const fn materialized(mut self) -> Self {
        self.materialized = true;
        self
    }

    /// Adds `CASCADE` on PostgreSQL.
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if the view name is invalid or options are unsupported.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `CREATE SCHEMA` / `CREATE DATABASE` builder.
#[derive(Clone)]
pub struct CreateSchema {
    pub(crate) name: Ident,
    pub(crate) if_not_exists: bool,
    pub(crate) error: Option<DbError>,
}

impl CreateSchema {
    /// Creates a schema/namespace creation builder.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        match Ident::new(name) {
            Ok(name) => Self {
                name,
                if_not_exists: false,
                error: None,
            },
            Err(err) => Self {
                name: Ident::from_static("_invalid"),
                if_not_exists: false,
                error: Some(err),
            },
        }
    }

    /// Adds `IF NOT EXISTS`.
    #[must_use]
    pub const fn if_not_exists(mut self) -> Self {
        self.if_not_exists = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if the name is invalid or the dialect does not support schema creation.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `DROP SCHEMA` / `DROP DATABASE` builder.
#[derive(Clone)]
pub struct DropSchema {
    pub(crate) name: Ident,
    pub(crate) if_exists: bool,
    pub(crate) cascade: bool,
    pub(crate) error: Option<DbError>,
}

impl DropSchema {
    /// Creates a schema/namespace drop builder.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        match Ident::new(name) {
            Ok(name) => Self {
                name,
                if_exists: false,
                cascade: false,
                error: None,
            },
            Err(err) => Self {
                name: Ident::from_static("_invalid"),
                if_exists: false,
                cascade: false,
                error: Some(err),
            },
        }
    }

    /// Adds `IF EXISTS`.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }

    /// Adds `CASCADE` on PostgreSQL.
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if the name is invalid or the dialect does not support schema deletion.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Standalone `CREATE EXTENSION IF NOT EXISTS <name>` builder (PostgreSQL).
#[derive(Clone)]
pub struct EnsureExtension {
    pub(crate) name: String,
}

impl EnsureExtension {
    /// Creates a PostgreSQL extension builder for `name`.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// Creates a builder for PostgreSQL `vector` (`pgvector`).
    #[must_use]
    pub fn vector() -> Self {
        Self::new("vector")
    }

    /// Renders SQL statements for `dialect`.
    ///
    /// # Errors
    /// Returns `DbError` if `name` is invalid or `dialect` is not PostgreSQL.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}

/// Unified schema DDL operation AST variant.
#[derive(Clone)]
#[non_exhaustive]
pub enum SchemaOp {
    /// Drops a stored trigger.
    DropTrigger(super::DropTrigger),
    /// Drops a stored function.
    DropFunction(super::DropFunction),
    /// Create a new table.
    CreateTable(Box<CreateTable>),
    /// Alter an existing table.
    AlterTable(Box<AlterTable>),
    /// Drop an existing table.
    DropTable(DropTable),
    /// Rename an existing table.
    RenameTable(RenameTable),
    /// Truncate all rows from a table.
    TruncateTable(TruncateTable),
    /// Create a standalone index.
    CreateIndex(Box<CreateIndex>),
    /// Drop a standalone index.
    DropIndex(DropIndex),
    /// Rename an index.
    RenameIndex(RenameIndex),
    /// Create a view or materialized view.
    CreateView(Box<CreateView>),
    /// Drop a view or materialized view.
    DropView(DropView),
    /// Create a schema/database namespace.
    CreateSchema(CreateSchema),
    /// Drop a schema/database namespace.
    DropSchema(DropSchema),
    /// Ensure a PostgreSQL extension exists.
    EnsureExtension(EnsureExtension),
    /// Raw DDL SQL statement.
    RawSql(String),
    /// Explicit dialect-selected trusted native DDL.
    DialectSql(Box<super::DialectSql>),
}

// Debug output is routinely logged; schema text and values require explicit access.
macro_rules! redacted_schema_debug {
    ($($ty:ty),+ $(,)?) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty)).finish_non_exhaustive()
            }
        }
    )+};
}

redacted_schema_debug!(
    ColumnValue,
    Command,
    TableOptions,
    CreateTable,
    AlterTable,
    CreateIndex,
    CreateView,
    DropView,
    ForeignKeyDefinition,
    DropColumns,
    DropTable,
    RenameTable,
    TruncateTable,
    DropIndex,
    RenameIndex,
    CreateSchema,
    DropSchema,
    EnsureExtension,
);

impl std::fmt::Debug for SchemaOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self {
            Self::DropTrigger(_) => "DropTrigger",
            Self::DropFunction(_) => "DropFunction",
            Self::CreateTable(_) => "CreateTable",
            Self::AlterTable(_) => "AlterTable",
            Self::DropTable(_) => "DropTable",
            Self::RenameTable(_) => "RenameTable",
            Self::TruncateTable(_) => "TruncateTable",
            Self::CreateIndex(_) => "CreateIndex",
            Self::DropIndex(_) => "DropIndex",
            Self::RenameIndex(_) => "RenameIndex",
            Self::CreateView(_) => "CreateView",
            Self::DropView(_) => "DropView",
            Self::CreateSchema(_) => "CreateSchema",
            Self::DropSchema(_) => "DropSchema",
            Self::EnsureExtension(_) => "EnsureExtension",
            Self::RawSql(_) => "RawSql",
            Self::DialectSql(_) => "DialectSql",
        };
        f.debug_tuple(kind).field(&"[redacted]").finish()
    }
}

impl SchemaOp {
    /// Compiles this operation into deterministic DDL SQL strings for `dialect`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] or [`ErrorKind::Unsupported`] when invalid,
    /// unsupported on `dialect`, or requiring live SQLite schema inspection.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_sql_only(dialect, self)
    }

    /// Returns the automatic inverse DDL operation for clean `down` migrations when deterministic.
    ///
    /// Returns `None` for destructive or non-invertible operations (such as `DropTable`, `TruncateTable`,
    /// `DropIndex`, `DropView`, `DropSchema`, temporary creates, `AlterTable` dropping columns,
    /// or `RawSql`). An ordinary drop cannot safely distinguish a temporary table from a
    /// permanent namesake.
    #[must_use]
    pub fn reverse(&self) -> Option<Self> {
        match self {
            // An ordinary DROP can resolve to a permanent namesake, even without a default
            // schema. Temporary objects therefore require an explicit caller-owned teardown.
            Self::CreateTable(create)
                if create.blueprint.options.temporary || create.blueprint.options.if_not_exists =>
            {
                None
            }
            Self::CreateTable(create) => Some(Self::DropTable(
                DropTable::new(&create.blueprint.table).if_exists(),
            )),
            Self::RenameTable(rename) => {
                let mut inverse = RenameTable::new(&rename.to, &rename.from);
                inverse.source_namespace = rename
                    .from
                    .schema
                    .clone()
                    .or_else(|| rename.source_namespace.clone());
                Some(Self::RenameTable(inverse))
            }
            Self::CreateIndex(create) if create.index.if_not_exists => None,
            Self::CreateIndex(create) => {
                let mut drop = if let Some(name) = &create.index.name {
                    DropIndex::new(&create.table, name.as_str())
                } else {
                    let cols: Vec<String> = create
                        .index
                        .columns
                        .iter()
                        .map(|c| c.name.clone())
                        .collect();
                    let name =
                        conventional_index_name(&create.table, &cols, create.index.kind.suffix());
                    DropIndex::new(&create.table, name)
                }
                .if_exists();
                drop.kind = create.index.drop_kind();
                drop.auto_drop = true;
                Some(Self::DropIndex(drop))
            }
            Self::RenameIndex(rename) => Some(Self::RenameIndex(RenameIndex::new(
                &rename.table,
                &rename.to,
                &rename.from,
            ))),
            Self::CreateView(view) if view.or_replace || view.if_not_exists => None,
            Self::CreateView(view) => {
                let mut drop = DropView::new(&view.view).if_exists();
                drop.materialized = view.materialized;
                Some(Self::DropView(drop))
            }
            Self::CreateSchema(schema) if schema.error.is_none() && !schema.if_not_exists => Some(
                Self::DropSchema(DropSchema::new(schema.name.as_str()).if_exists()),
            ),
            Self::AlterTable(alter) => {
                reverse_alter(&alter.blueprint).map(|rev| Self::AlterTable(Box::new(rev)))
            }
            Self::DropTable(_)
            | Self::DropTrigger(_)
            | Self::DropFunction(_)
            | Self::TruncateTable(_)
            | Self::DropIndex(_)
            | Self::DropView(_)
            | Self::DropSchema(_)
            | Self::CreateSchema(_)
            | Self::EnsureExtension(_)
            | Self::RawSql(_)
            | Self::DialectSql(_) => None,
        }
    }
}

impl From<super::DialectSql> for SchemaOp {
    fn from(value: super::DialectSql) -> Self {
        Self::DialectSql(Box::new(value))
    }
}

impl From<CreateTable> for SchemaOp {
    fn from(value: CreateTable) -> Self {
        Self::CreateTable(Box::new(value))
    }
}

impl From<AlterTable> for SchemaOp {
    fn from(value: AlterTable) -> Self {
        Self::AlterTable(Box::new(value))
    }
}

impl From<DropTable> for SchemaOp {
    fn from(value: DropTable) -> Self {
        Self::DropTable(value)
    }
}

impl From<RenameTable> for SchemaOp {
    fn from(value: RenameTable) -> Self {
        Self::RenameTable(value)
    }
}

impl From<TruncateTable> for SchemaOp {
    fn from(value: TruncateTable) -> Self {
        Self::TruncateTable(value)
    }
}

impl From<CreateIndex> for SchemaOp {
    fn from(value: CreateIndex) -> Self {
        Self::CreateIndex(Box::new(value))
    }
}

impl From<DropIndex> for SchemaOp {
    fn from(value: DropIndex) -> Self {
        Self::DropIndex(value)
    }
}

impl From<RenameIndex> for SchemaOp {
    fn from(value: RenameIndex) -> Self {
        Self::RenameIndex(value)
    }
}

impl From<CreateView> for SchemaOp {
    fn from(value: CreateView) -> Self {
        Self::CreateView(Box::new(value))
    }
}

impl From<DropView> for SchemaOp {
    fn from(value: DropView) -> Self {
        Self::DropView(value)
    }
}

impl From<CreateSchema> for SchemaOp {
    fn from(value: CreateSchema) -> Self {
        Self::CreateSchema(value)
    }
}

impl From<DropSchema> for SchemaOp {
    fn from(value: DropSchema) -> Self {
        Self::DropSchema(value)
    }
}

impl From<EnsureExtension> for SchemaOp {
    fn from(value: EnsureExtension) -> Self {
        Self::EnsureExtension(value)
    }
}

fn reverse_alter(blueprint: &Blueprint) -> Option<AlterTable> {
    if blueprint.columns.iter().any(|c| c.change) {
        return None;
    }
    let mut rev = Blueprint::new(blueprint.table.clone(), blueprint.time_precision);

    // Reverse commands in reverse order; fail closed on any destructive command.
    for command in blueprint.commands.iter().rev() {
        match command {
            Command::Index(index) if index.if_not_exists => return None,
            Command::Index(index) => match index.kind {
                IndexKind::Primary => {
                    let name = index.name.clone()?;
                    rev.commands.push(Command::DropIndex {
                        kind: IndexKind::Primary,
                        name,
                    });
                }
                IndexKind::Unique
                | IndexKind::Index
                | IndexKind::FullText
                | IndexKind::Spatial
                | IndexKind::Vector => {
                    let cols: Vec<String> = index.columns.iter().map(|c| c.name.clone()).collect();
                    let name = match &index.name {
                        Some(name) => name.clone(),
                        None => {
                            conventional_index_name(&blueprint.table, &cols, index.kind.suffix())
                        }
                    };
                    rev.commands.push(Command::DropIndex {
                        kind: index.drop_kind(),
                        name,
                    });
                }
            },
            Command::Foreign(foreign) => {
                let name = match &foreign.name {
                    Some(name) => name.clone(),
                    None => conventional_index_name(&blueprint.table, &foreign.columns, "foreign"),
                };
                rev.drop_foreign(name);
            }
            Command::Check { name, .. } => rev.drop_check(name.clone()),
            Command::RenameColumn { from, to } => rev.rename_column(to.clone(), from.clone()),
            Command::RenameIndex { from, to } => rev.rename_index(to.clone(), from.clone()),
            Command::DropColumns(_)
            | Command::DropPrimary
            | Command::DropIndex { .. }
            | Command::DropForeign(_)
            | Command::DropCheck(_)
            | Command::ReplaceCheck { .. } => return None,
        }
    }

    if !blueprint.columns.is_empty() {
        let added_names: Vec<String> = blueprint.columns.iter().map(|c| c.name.clone()).collect();
        rev.drop_column(added_names);
    }

    if rev.commands.is_empty() {
        return None;
    }
    Some(AlterTable { blueprint: rev })
}

/// Validates a non-empty SQL keyword/identifier token (e.g. engine, charset, collation, algorithm, language, extension).
pub(crate) fn validate_sql_token(token: &str) -> Result<&str, DbError> {
    if token.is_empty()
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
    }
    Ok(token)
}

/// Validates that `name` is non-empty and passes [`Ident::is_valid_name`].
pub(crate) fn validate_name(name: &str) -> Result<(), DbError> {
    if !Ident::is_valid_name(name) {
        return Err(DbError::invalid(InvalidArgumentReason::InvalidIdentifier));
    }
    Ok(())
}

/// Converts a singular `snake_case`/`lowercase` identifier into a conventional table plural for [`ColumnDefinition::constrained`].
pub(crate) fn pluralize(singular: &str) -> String {
    if singular.is_empty() {
        return String::new();
    }
    match singular {
        "person" => return "people".to_owned(),
        "child" => return "children".to_owned(),
        "man" => return "men".to_owned(),
        "woman" => return "women".to_owned(),
        "ox" => return "oxen".to_owned(),
        "mouse" => return "mice".to_owned(),
        "goose" => return "geese".to_owned(),
        _ => {}
    }
    let lower = singular.to_ascii_lowercase();
    if lower.ends_with('s')
        || lower.ends_with('x')
        || lower.ends_with('z')
        || lower.ends_with("ch")
        || lower.ends_with("sh")
    {
        return format!("{singular}es");
    }
    if lower.ends_with('y')
        && singular.len() >= 2
        && !matches!(
            singular.as_bytes()[singular.len() - 2].to_ascii_lowercase(),
            b'a' | b'e' | b'i' | b'o' | b'u'
        )
    {
        return format!("{}ies", &singular[..singular.len() - 1]);
    }
    format!("{singular}s")
}

/// Validates a non-empty [`ErrorKind::InvalidArgument`] check on column name lists.
pub(crate) fn ensure_non_empty(columns: &[String]) -> Result<(), DbError> {
    if columns.is_empty() {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    for col in columns {
        validate_name(col)?;
    }
    Ok(())
}
