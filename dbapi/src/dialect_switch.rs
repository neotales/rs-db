//! Payload-independent, fail-closed dialect selection.
use crate::{DbError, Dialect, ErrorKind};

/// Selects one owned value using exact, family, then explicit default precedence.
#[derive(Clone)]
#[must_use]
pub struct DialectSwitch<T> {
    slots: [Option<T>; 11],
    duplicate: bool,
}
impl<T> Default for DialectSwitch<T> {
    fn default() -> Self {
        Self::new()
    }
}
impl<T> std::fmt::Debug for DialectSwitch<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DialectSwitch")
            .field(
                "slots",
                &self.entries().map(|(name, _)| name).collect::<Vec<_>>(),
            )
            .field(
                "configured",
                &self.slots.iter().filter(|s| s.is_some()).count(),
            )
            .field("duplicate", &self.duplicate)
            .finish()
    }
}
macro_rules! setters {
    ($($name:ident = $index:expr),* $(,)?) => {$(
        #[doc = concat!("Configures the `", stringify!($name), "` slot.")]
        pub fn $name(self, value: T) -> Self { self.assign($index, value) }
    )*};
}
impl<T> DialectSwitch<T> {
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&'static str, &T)> {
        const NAMES: [&str; 11] = [
            "sqlite",
            "libsql",
            "d1",
            "postgres",
            "mysql",
            "mariadb",
            "mssql",
            "clickhouse",
            "sqlite_family",
            "mysql_family",
            "default",
        ];
        NAMES
            .into_iter()
            .zip(&self.slots)
            .filter_map(|(name, slot)| slot.as_ref().map(|value| (name, value)))
    }
    /// Creates an unconfigured selector.
    pub fn new() -> Self {
        Self {
            slots: std::array::from_fn(|_| None),
            duplicate: false,
        }
    }
    fn assign(mut self, index: usize, value: T) -> Self {
        if self.slots[index].is_some() {
            self.duplicate = true;
        } else {
            self.slots[index] = Some(value);
        }
        self
    }
    setters!(
        sqlite = 0,
        libsql = 1,
        d1 = 2,
        postgres = 3,
        mysql = 4,
        mariadb = 5,
        mssql = 6,
        clickhouse = 7,
        sqlite_family = 8,
        mysql_family = 9,
        default = 10
    );
    fn index(&self, dialect: Option<Dialect>) -> Result<usize, DbError> {
        let dialect = dialect.ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
        if self.duplicate {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        let (exact, family) = match dialect {
            Dialect::Sqlite => (0, 8),
            Dialect::LibSql => (1, 8),
            Dialect::D1 => (2, 8),
            Dialect::Postgres => (3, 10),
            Dialect::MySql => (4, 9),
            Dialect::MariaDb => (5, 9),
            Dialect::Mssql => (6, 10),
            Dialect::ClickHouse => (7, 10),
        };
        [exact, family, 10]
            .into_iter()
            .find(|&i| self.slots[i].is_some())
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))
    }
    /// Borrows the selected payload; unknown dialects always fail.
    ///
    /// # Errors
    /// Returns `Unsupported` for unknown/unconfigured targets, or `InvalidArgument` for duplicates.
    pub fn resolve(&self, dialect: impl Into<Option<Dialect>>) -> Result<&T, DbError> {
        self.slots[self.index(dialect.into())?]
            .as_ref()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))
    }
    /// Moves the selected payload without imposing payload bounds.
    ///
    /// # Errors
    /// Returns `Unsupported` for unknown/unconfigured targets, or `InvalidArgument` for duplicates.
    pub fn select(mut self, dialect: impl Into<Option<Dialect>>) -> Result<T, DbError> {
        let index = self.index(dialect.into())?;
        self.slots[index]
            .take()
            .ok_or_else(|| DbError::new(ErrorKind::Unsupported))
    }
}
