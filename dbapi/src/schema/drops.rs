//! Typed object drops with explicit PostgreSQL object identity.
use super::{IntoSchemaTable, SchemaOp};
use crate::query::TableRef;
use crate::{DbError, Dialect};

/// A canonical PostgreSQL catalog type name, optionally an array.
#[derive(Clone)]
pub struct PgArgType {
    pub(crate) name: String,
    pub(crate) array: bool,
}
impl PgArgType {
    /// Names a type using one or more identifier components, not SQL type syntax.
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            array: false,
        }
    }
    /// Uses this type's array type.
    #[must_use]
    pub const fn array(mut self) -> Self {
        self.array = true;
        self
    }
}

/// Drops a stored trigger. PostgreSQL requires the owning table.
#[derive(Clone)]
pub struct DropTrigger {
    pub(crate) name: TableRef,
    pub(crate) table: Option<TableRef>,
    pub(crate) if_exists: bool,
    pub(crate) duplicate_target: bool,
}
/// Drops a stored function. PostgreSQL requires an explicit input signature.
#[derive(Clone)]
pub struct DropFunction {
    pub(crate) name: TableRef,
    pub(crate) signature: Option<Vec<PgArgType>>,
    pub(crate) if_exists: bool,
    pub(crate) cascade: bool,
    pub(crate) duplicate_signature: bool,
}

macro_rules! redacted_debug {
    ($($ty:ty),+) => { $(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+ };
}
redacted_debug!(PgArgType, DropTrigger, DropFunction);

/// Drops a trigger.
pub fn drop_trigger(name: impl IntoSchemaTable) -> DropTrigger {
    DropTrigger::new(name)
}
/// Drops a function.
pub fn drop_function(name: impl IntoSchemaTable) -> DropFunction {
    DropFunction::new(name)
}
impl DropTrigger {
    /// Names the trigger to drop.
    pub fn new(name: impl IntoSchemaTable) -> Self {
        Self {
            name: name.into_schema_table(),
            table: None,
            if_exists: false,
            duplicate_target: false,
        }
    }
    /// Names the PostgreSQL trigger's owning table.
    #[must_use]
    pub fn on(mut self, table: impl IntoSchemaTable) -> Self {
        self.duplicate_target |= self.table.is_some();
        self.table = Some(table.into_schema_table());
        self
    }
    /// Guards against a missing trigger.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }
    /// Compiles the drop for the selected provider.
    ///
    /// # Errors
    /// Returns an invalid-argument error for malformed names, or unsupported for unavailable identity/options.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}
impl DropFunction {
    /// Names the function to drop.
    pub fn new(name: impl IntoSchemaTable) -> Self {
        Self {
            name: name.into_schema_table(),
            signature: None,
            if_exists: false,
            cascade: false,
            duplicate_signature: false,
        }
    }
    /// Sets the exact PostgreSQL input identity.
    #[must_use]
    pub fn signature(mut self, args: impl IntoIterator<Item = PgArgType>) -> Self {
        self.duplicate_signature |= self.signature.is_some();
        self.signature = Some(args.into_iter().collect());
        self
    }
    /// Explicitly identifies a zero-argument PostgreSQL function.
    #[must_use]
    pub fn no_args(self) -> Self {
        self.signature([])
    }
    /// Guards against a missing function.
    #[must_use]
    pub const fn if_exists(mut self) -> Self {
        self.if_exists = true;
        self
    }
    /// Explicitly cascades on PostgreSQL.
    #[must_use]
    pub const fn cascade(mut self) -> Self {
        self.cascade = true;
        self
    }
    /// Compiles the drop for the selected provider.
    ///
    /// # Errors
    /// Returns an invalid-argument error for malformed names/types, or unsupported for unavailable identity/options.
    pub fn to_sql(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        super::compile::render_standalone(dialect, self)
    }
}
impl From<DropTrigger> for SchemaOp {
    fn from(value: DropTrigger) -> Self {
        Self::DropTrigger(value)
    }
}
impl From<DropFunction> for SchemaOp {
    fn from(value: DropFunction) -> Self {
        Self::DropFunction(value)
    }
}
