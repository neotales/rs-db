//! Explicitly trusted, dialect-selected native DDL.
use crate::{DbError, Dialect, DialectSwitch, ErrorKind};

/// An owned native submission, script, or ordered collection.
#[derive(Clone)]
pub struct DialectBranch {
    kind: Kind,
    sql: Vec<String>,
}
#[derive(Clone, Copy, Debug)]
enum Kind {
    Statements,
    Script,
    Batches,
    Skip,
}
impl std::fmt::Debug for DialectBranch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DialectBranch")
            .field("kind", &self.kind)
            .field("submissions", &self.sql.len())
            .finish()
    }
}
impl From<&str> for DialectBranch {
    fn from(sql: &str) -> Self {
        Self::from(sql.to_owned())
    }
}
impl From<String> for DialectBranch {
    fn from(sql: String) -> Self {
        Self::statements([sql])
    }
}
impl DialectBranch {
    /// Ordered complete native submissions, never semicolon-split.
    pub fn statements<I, S>(sql: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            kind: Kind::Statements,
            sql: sql.into_iter().map(Into::into).collect(),
        }
    }
    /// An opaque native script (SQL Server may contain standalone GO).
    pub fn script(sql: impl Into<String>) -> Self {
        Self {
            kind: Kind::Script,
            sql: vec![sql.into()],
        }
    }
    /// Explicit SQL Server batches without client directives.
    pub fn batches<I, S>(sql: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            kind: Kind::Batches,
            sql: sql.into_iter().map(Into::into).collect(),
        }
    }
    pub(super) fn submissions(&self, dialect: Dialect) -> Result<Vec<String>, DbError> {
        if matches!(self.kind, Kind::Skip) {
            return Ok(Vec::new());
        }
        let invalid = || DbError::new(ErrorKind::InvalidArgument);
        if self.sql.is_empty()
            || self
                .sql
                .iter()
                .any(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Err(invalid());
        }
        if matches!(self.kind, Kind::Batches) && dialect != Dialect::Mssql {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        if dialect != Dialect::Mssql {
            if self.sql.len() > 1 {
                for sql in &self.sql {
                    crate::trusted_sql::terminate(sql, dialect)?;
                }
            }
            return Ok(self.sql.clone());
        }
        let mut result = Vec::new();
        for sql in &self.sql {
            let batches = crate::sql_server_batches::split_batches(sql).map_err(|_| invalid())?;
            if batches.is_empty()
                || (!matches!(self.kind, Kind::Script) && (batches.len() != 1 || batches[0] != sql))
            {
                return Err(invalid());
            }
            result.extend(batches.into_iter().map(str::to_owned));
        }
        Ok(result)
    }
}
/// Explicit trusted DDL implementations, failing closed on unconfigured targets.
///
/// Bodies are owned native SQL, not parameterized queries. Compile options qualify generated
/// objects only, never these bytes. Use explicit down definitions for migrations.
///
/// Preflight checks the whole selected sequence before dispatch, but cannot prove server
/// semantics. Direct DDL on nontransactional providers can partially succeed; inspect after
/// failure instead of replaying it. D1 and generic `ClickHouse` execution remain unsupported.
#[derive(Clone)]
#[must_use]
pub struct DialectSql(pub(super) DialectSwitch<DialectBranch>);
impl std::fmt::Debug for DialectSql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DialectSql")
            .field("selector", &self.0)
            .field("branches", &self.0.entries().collect::<Vec<_>>())
            .finish()
    }
}
macro_rules! setters {
    ($($name:ident),* $(,)?) => {$(
        #[doc = concat!("Configures trusted DDL for `", stringify!($name), "`.")]
        pub fn $name(self, sql: impl Into<DialectBranch>) -> Self {
            Self(self.0.$name(sql.into()))
        }
    )*};
}
impl Default for DialectSql {
    fn default() -> Self {
        Self::new()
    }
}
impl DialectSql {
    /// Creates a fail-closed definition.
    pub fn new() -> Self {
        Self(DialectSwitch::new())
    }
    setters!(
        sqlite,
        libsql,
        d1,
        sqlite_family,
        postgres,
        mysql,
        mariadb,
        mysql_family,
        mssql,
        clickhouse,
        default
    );
    /// Configures an exact, observable skip.
    pub fn noop_for(self, dialect: Dialect) -> Self {
        let skip = DialectBranch {
            kind: Kind::Skip,
            sql: Vec::new(),
        };
        Self(match dialect {
            Dialect::Sqlite => self.0.sqlite(skip),
            Dialect::LibSql => self.0.libsql(skip),
            Dialect::D1 => self.0.d1(skip),
            Dialect::Postgres => self.0.postgres(skip),
            Dialect::MySql => self.0.mysql(skip),
            Dialect::MariaDb => self.0.mariadb(skip),
            Dialect::Mssql => self.0.mssql(skip),
            Dialect::ClickHouse => self.0.clickhouse(skip),
        })
    }
}
/// Static trusted submissions; Debug never reveals SQL.
#[derive(Clone)]
pub struct TrustedScriptPreview(pub(super) Vec<String>);
impl TrustedScriptPreview {
    /// Returns the exact provider submissions.
    #[must_use]
    pub fn statements(&self) -> &[String] {
        &self.0
    }
}
impl std::fmt::Debug for TrustedScriptPreview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrustedScriptPreview")
            .field("submissions", &self.0.len())
            .finish()
    }
}
