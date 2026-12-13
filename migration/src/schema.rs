//! Integration between [`neotales_dbapi::schema`] builders and [`crate::Migrations`].
//!
//! Write portable Laravel-style Rust migrations using [`SchemaMigration`], [`SchemaMigrations`],
//! or [`Migration::from_schema`], then compile them cleanly into checksum-pinned [`Migration`]
//! definitions for any [`SchemaDialect`].

use neotales_dbapi::{DbError, ErrorKind};

pub use neotales_dbapi::Dialect as SchemaDialect;
pub use neotales_dbapi::schema::prelude::*;

use crate::{Error, Migration, Migrations};

fn map_schema_err(err: &DbError) -> Error {
    match err.kind() {
        ErrorKind::Unsupported => Error::UnsupportedSchema,
        _ => Error::InvalidSchema,
    }
}

impl Migration {
    /// Compiles a driver-free [`SchemaPlan`] into a checksum-pinned [`Migration`], automatically
    /// synthesizing a `down` script when every operation in `plan` is reversible.
    ///
    /// # Errors
    /// Returns [`Error::UnsupportedSchema`] if `plan` uses features unsupported on `dialect` or
    /// requiring live SQLite introspection, [`Error::InvalidSchema`] on invalid DDL definitions, or
    /// [`Error::InvalidDefinition`] when the compiled SQL or name is empty.
    pub fn from_schema_plan(
        version: u64,
        name: impl Into<String>,
        dialect: impl Into<neotales_dbapi::Dialect>,
        plan: &SchemaPlan,
    ) -> Result<Self, Error> {
        let dialect = dialect.into();
        let (up, down) = plan
            .to_migration_scripts(dialect)
            .map_err(|err| map_schema_err(&err))?;
        Self::new(version, name, up, down)
    }

    /// Compiles explicit `up` and optional `down` [`SchemaPlan`]s into a [`Migration`].
    ///
    /// # Errors
    /// Returns schema compilation errors ([`Error::UnsupportedSchema`] / [`Error::InvalidSchema`])
    /// or [`Error::InvalidDefinition`] if any script is empty.
    pub fn from_schema_plan_with_down(
        version: u64,
        name: impl Into<String>,
        dialect: impl Into<neotales_dbapi::Dialect>,
        up: &SchemaPlan,
        down: Option<&SchemaPlan>,
    ) -> Result<Self, Error> {
        let dialect = dialect.into();
        let up_sql = up.to_script(dialect).map_err(|err| map_schema_err(&err))?;
        let down_sql = match down {
            Some(down_plan) => Some(
                down_plan
                    .to_script(dialect)
                    .map_err(|err| map_schema_err(&err))?,
            ),
            None => None,
        };
        Self::new(version, name, up_sql, down_sql)
    }

    /// Builds a [`SchemaPlan`] from a closure and compiles it (with automatic reversible `down`
    /// SQL when possible) into a [`Migration`].
    ///
    /// # Errors
    /// Propagates validation and dialect errors from [`Self::from_schema_plan`].
    pub fn from_schema(
        version: u64,
        name: impl Into<String>,
        dialect: impl Into<neotales_dbapi::Dialect>,
        build: impl FnOnce(SchemaBuilder) -> SchemaBuilder,
    ) -> Result<Self, Error> {
        let plan = build(SchemaBuilder::new()).build();
        Self::from_schema_plan(version, name, dialect, &plan)
    }

    /// Builds an irreversible [`Migration`] (with `down = None`) from a [`SchemaBuilder`] closure.
    ///
    /// # Errors
    /// Propagates schema compilation errors or [`Error::InvalidDefinition`] if `up` is empty.
    pub fn from_schema_irreversible(
        version: u64,
        name: impl Into<String>,
        dialect: impl Into<neotales_dbapi::Dialect>,
        build: impl FnOnce(SchemaBuilder) -> SchemaBuilder,
    ) -> Result<Self, Error> {
        let plan = build(SchemaBuilder::new()).build();
        Self::from_schema_plan_with_down(version, name, dialect, &plan, None)
    }
}

#[derive(Clone)]
enum DownMode {
    Auto,
    Explicit(SchemaPlan),
    ExplicitSql(String),
    Irreversible,
}

/// A dialect-independent Rust schema migration that compiles into a checksum-pinned [`Migration`].
#[derive(Clone)]
pub struct SchemaMigration {
    version: u64,
    name: String,
    up: SchemaPlan,
    down: DownMode,
    baseline: bool,
}
impl std::fmt::Debug for SchemaMigration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaMigration")
            .field("version", &self.version)
            .field("name", &self.name)
            .field("baseline", &self.baseline)
            .field("sql", &"[redacted sql]")
            .finish_non_exhaustive()
    }
}

/// Direction of a failed schema compilation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaDirection {
    Up,
    Down,
}

/// Detailed, redacted compilation failure. Legacy compilation methods retain their error type.
///
/// Construct expandable payloads with [`Self::compile`], and match them using `..`.
///
/// ```compile_fail,E0639
/// use neotales_migration::{SchemaDirection, SchemaMigrationError};
/// use neotales_dbapi::ErrorKind;
/// let _ = SchemaMigrationError::Compile {
///     version: 1, op_index: 0, direction: SchemaDirection::Up, cause: ErrorKind::Unsupported,
/// };
/// ```
///
/// ```compile_fail,E0638
/// use neotales_migration::SchemaMigrationError;
/// fn inspect(error: SchemaMigrationError) {
///     match error {
///         SchemaMigrationError::Compile { version, op_index, direction, cause } => {},
///         _ => {},
///     }
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum SchemaMigrationError {
    #[non_exhaustive]
    Compile {
        version: u64,
        op_index: usize,
        direction: SchemaDirection,
        cause: ErrorKind,
    },
    Definition(Error),
}
impl SchemaMigrationError {
    /// Creates a sanitized compilation failure at an original operation index.
    #[must_use]
    pub const fn compile(
        version: u64,
        op_index: usize,
        direction: SchemaDirection,
        cause: ErrorKind,
    ) -> Self {
        Self::Compile {
            version,
            op_index,
            direction,
            cause,
        }
    }
}
impl std::fmt::Display for SchemaMigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "schema migration error: {self:?}")
    }
}
impl std::error::Error for SchemaMigrationError {}

impl SchemaMigration {
    /// Compiles with version, operation index, direction and safe error kind on failure.
    pub fn compile_detailed(
        &self,
        dialect: impl Into<SchemaDialect>,
        options: &SchemaCompileOptions,
    ) -> Result<Migration, SchemaMigrationError> {
        let dialect = dialect.into();
        let check = |plan: &SchemaPlan, direction| -> Result<(), SchemaMigrationError> {
            let preview =
                plan.preview(dialect, options)
                    .map_err(|err| SchemaMigrationError::Compile {
                        version: self.version,
                        op_index: 0,
                        direction,
                        cause: err.kind(),
                    })?;
            for operation in preview.operations {
                let cause = match operation.outcome {
                    neotales_dbapi::schema::SchemaOpPreview::Static(_) => continue,
                    neotales_dbapi::schema::SchemaOpPreview::Invalid(err) => err.kind(),
                    _ => ErrorKind::Unsupported,
                };
                return Err(SchemaMigrationError::Compile {
                    version: self.version,
                    op_index: operation.op_index,
                    direction,
                    cause,
                });
            }
            Ok(())
        };
        check(&self.up, SchemaDirection::Up)?;
        match &self.down {
            DownMode::Auto => {
                if let Some(plan) = self.up.to_down_plan() {
                    check(&plan, SchemaDirection::Down)?;
                }
            }
            DownMode::Explicit(plan) => check(plan, SchemaDirection::Down)?,
            DownMode::ExplicitSql(_) | DownMode::Irreversible => {}
        }
        self.compile_with_options(dialect, options)
            .map_err(SchemaMigrationError::Definition)
    }
    /// Defines a schema migration using a [`SchemaBuilder`] closure with automatic reversible `down`.
    #[must_use]
    pub fn new(
        version: u64,
        name: impl Into<String>,
        build: impl FnOnce(SchemaBuilder) -> SchemaBuilder,
    ) -> Self {
        Self {
            version,
            name: name.into(),
            up: build(SchemaBuilder::new()).build(),
            down: DownMode::Auto,
            baseline: false,
        }
    }

    /// Wraps an already-constructed [`SchemaPlan`] with automatic reversible `down`.
    #[must_use]
    pub fn from_plan(version: u64, name: impl Into<String>, up: SchemaPlan) -> Self {
        Self {
            version,
            name: name.into(),
            up,
            down: DownMode::Auto,
            baseline: false,
        }
    }

    /// Supplies an explicit [`SchemaBuilder`] closure for rolling back this migration.
    #[must_use]
    pub fn with_down(mut self, build: impl FnOnce(SchemaBuilder) -> SchemaBuilder) -> Self {
        self.down = DownMode::Explicit(build(SchemaBuilder::new()).build());
        self
    }

    /// Supplies an explicit [`SchemaPlan`] for rolling back this migration.
    #[must_use]
    pub fn with_down_plan(mut self, down: SchemaPlan) -> Self {
        self.down = DownMode::Explicit(down);
        self
    }

    /// Supplies an explicit raw SQL rollback script for this migration.
    #[must_use]
    pub fn with_down_sql(mut self, down_sql: impl Into<String>) -> Self {
        self.down = DownMode::ExplicitSql(down_sql.into());
        self
    }

    /// Marks this migration as irreversible (`down = None`).
    #[must_use]
    pub fn irreversible(mut self) -> Self {
        self.down = DownMode::Irreversible;
        self
    }

    /// Marks this migration as an irreversible flatten baseline.
    #[must_use]
    pub fn into_baseline(mut self) -> Self {
        self.baseline = true;
        self.down = DownMode::Irreversible;
        self
    }

    /// Compiles this portable definition into a checksum-pinned [`Migration`] for `dialect`.
    ///
    /// # Errors
    /// Returns [`Error::UnsupportedSchema`], [`Error::InvalidSchema`], or
    /// [`Error::InvalidDefinition`] when compilation or validation fails.
    pub fn compile(&self, dialect: impl Into<neotales_dbapi::Dialect>) -> Result<Migration, Error> {
        self.compile_with_options(dialect, &SchemaCompileOptions::default())
    }

    /// Compiles with opt-in schema rendering defaults in both directions.
    ///
    /// # Errors
    /// Returns schema compilation or migration-definition errors.
    pub fn compile_with_options(
        &self,
        dialect: impl Into<SchemaDialect>,
        options: &SchemaCompileOptions,
    ) -> Result<Migration, Error> {
        let dialect = dialect.into();
        let (up, down) = match &self.down {
            DownMode::Auto => self
                .up
                .to_migration_scripts_with_options(dialect, options)
                .map_err(|err| map_schema_err(&err))?,
            DownMode::Explicit(down_plan) => (
                self.up
                    .to_script_with_options(dialect, options)
                    .map_err(|err| map_schema_err(&err))?,
                Some(
                    down_plan
                        .to_script_with_options(dialect, options)
                        .map_err(|err| map_schema_err(&err))?,
                ),
            ),
            DownMode::ExplicitSql(down_sql) => {
                let up_sql = self
                    .up
                    .to_script_with_options(dialect, options)
                    .map_err(|err| map_schema_err(&err))?;
                (up_sql, Some(down_sql.clone()))
            }
            DownMode::Irreversible => (
                self.up
                    .to_script_with_options(dialect, options)
                    .map_err(|err| map_schema_err(&err))?,
                None,
            ),
        };
        let migration = Migration::new(self.version, &self.name, up, down)?;
        Ok(if self.baseline {
            migration.into_baseline()
        } else {
            migration
        })
    }
}

/// Ordered collection of dialect-independent [`SchemaMigration`] definitions.
#[derive(Clone, Debug, Default)]
pub struct SchemaMigrations {
    items: Vec<SchemaMigration>,
}

impl SchemaMigrations {
    /// Creates an empty [`SchemaMigrations`] builder.
    #[must_use]
    pub const fn new() -> Self {
        Self { items: Vec::new() }
    }

    /// Appends a [`SchemaMigration`] definition.
    #[must_use]
    pub fn push(mut self, migration: SchemaMigration) -> Self {
        self.items.push(migration);
        self
    }

    /// Appends a reversible schema migration built from a [`SchemaBuilder`] closure.
    #[must_use]
    pub fn migration(
        mut self,
        version: u64,
        name: impl Into<String>,
        build: impl FnOnce(SchemaBuilder) -> SchemaBuilder,
    ) -> Self {
        self.items.push(SchemaMigration::new(version, name, build));
        self
    }

    /// Compiles every definition for `dialect` and validates ordering and uniqueness via [`Migrations::new`].
    ///
    /// # Errors
    /// Propagates compilation errors from [`SchemaMigration::compile`] or uniqueness/baseline errors
    /// from [`Migrations::new`].
    pub fn compile(
        &self,
        dialect: impl Into<neotales_dbapi::Dialect>,
    ) -> Result<Migrations, Error> {
        self.compile_with_options(dialect, &SchemaCompileOptions::default())
    }

    /// Compiles all definitions with the same opt-in defaults.
    ///
    /// # Errors
    /// Returns compilation or ordering/uniqueness errors.
    pub fn compile_with_options(
        &self,
        dialect: impl Into<SchemaDialect>,
        options: &SchemaCompileOptions,
    ) -> Result<Migrations, Error> {
        let dialect = dialect.into();
        let compiled = self
            .items
            .iter()
            .map(|item| item.compile_with_options(dialect, options))
            .collect::<Result<Vec<_>, _>>()?;
        Migrations::new(compiled)
    }
}
