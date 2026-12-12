//! Explicit, serial execution of caller-provided seeders.

use neotales_dbapi::{DbError, DbFuture, Executor};

/// Adapts a named `async fn(&mut dyn Executor) -> Result<(), DbError>` into a seeder.
/// The generated implementation requires its future to be `Send`; no transaction is implicit.
#[macro_export]
macro_rules! seeder {
    ($function:path) => {{
        struct FunctionSeeder;
        impl $crate::Seeder for FunctionSeeder {
            fn run<'a>(
                &'a self,
                executor: &'a mut dyn $crate::__seeder_dbapi::Executor,
            ) -> $crate::__seeder_dbapi::DbFuture<'a, ()> {
                ::std::boxed::Box::pin($function(executor))
            }
        }
        FunctionSeeder
    }};
}

/// A repeatable unit of caller-invoked database seeding.
///
/// Implementations are responsible for their own idempotency.
pub trait Seeder: Send + Sync {
    /// Runs against the supplied executor without taking ownership of it.
    fn run<'a>(&'a self, executor: &'a mut dyn Executor) -> DbFuture<'a, ()>;
}

/// An ordered collection of seeders.
///
/// Runs stop at the first error. Repeated runs execute every seeder again;
/// callers must provide a transaction when atomicity is required.
#[derive(Default)]
pub struct Seeders {
    items: Vec<Box<dyn Seeder>>,
}

impl std::fmt::Debug for Seeders {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Seeders")
            .field("count", &self.items.len())
            .finish()
    }
}

impl Seeders {
    /// Creates an empty collection.
    #[must_use]
    pub const fn new() -> Self {
        Self { items: Vec::new() }
    }

    /// Appends a seeder to the execution order.
    #[must_use]
    pub fn push(mut self, seeder: impl Seeder + 'static) -> Self {
        self.items.push(Box::new(seeder));
        self
    }

    /// Runs each seeder in registration order, returning the first error unchanged.
    ///
    /// Previous effects remain unless the caller supplied a transaction and rolls it back.
    pub async fn run(&self, executor: &mut dyn Executor) -> Result<(), DbError> {
        for seeder in &self.items {
            seeder.run(executor).await?;
        }
        Ok(())
    }
}

impl Seeder for Seeders {
    fn run<'a>(&'a self, executor: &'a mut dyn Executor) -> DbFuture<'a, ()> {
        Box::pin(Seeders::run(self, executor))
    }
}
