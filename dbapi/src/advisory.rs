//! Exclusive advisory locks that own acquisition, work and cleanup on one lease.
//!
//! Resource identities must match across deployments. No retries are performed.
//! Callbacks must not acquire, release or otherwise manipulate the managed lock.

// The public contract retains all three independent DbError values without indirection.
#![allow(clippy::result_large_err)]

use std::{fmt, time::Duration};

use crate::{
    DbError, DbFuture, Dialect, DiscardableSession, ErrorKind, Executor, Parameter, Pool,
    QueryOptions, RetrySetting, Session, Transaction, TxOptions, Value,
};

/// A named exclusive advisory lock. Debug never exposes its resource identity.
pub struct AdvisoryLock {
    name: String,
    postgres_key: i64,
    timeout: Duration,
}

impl fmt::Debug for AdvisoryLock {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AdvisoryLock")
            .finish_non_exhaustive()
    }
}

/// Work failure with independent cleanup outcomes, or release failure after success.
#[derive(Debug)]
#[non_exhaustive]
pub enum LockError {
    /// The primary operation failed. Cleanup never replaces that failure.
    Failed {
        /// Acquisition, begin, work or finish failure.
        primary: DbError,
        /// Explicit rollback failure, if attempted.
        rollback: Option<DbError>,
        /// Session lock release failure, if attempted.
        release: Option<DbError>,
    },
    /// Work succeeded but release did not. **Do not replay the work.**
    ReleaseAfterSuccess(DbError),
}

impl fmt::Display for LockError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed { .. } => formatter.write_str("advisory lock operation failed"),
            Self::ReleaseAfterSuccess(_) => {
                formatter.write_str("advisory lock release failed after success; do not replay")
            }
        }
    }
}

impl std::error::Error for LockError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Failed { primary, .. } => primary,
            Self::ReleaseAfterSuccess(error) => error,
        })
    }
}

impl From<DbError> for LockError {
    fn from(primary: DbError) -> Self {
        Self::Failed {
            primary,
            rollback: None,
            release: None,
        }
    }
}

impl AdvisoryLock {
    /// Creates a stable resource identity and wait budget.
    ///
    /// # Errors
    /// Requires 1..=64 UTF-8 bytes without NUL and positive whole seconds fitting
    /// signed 32-bit milliseconds. Timeout bounds lock wait, not work or cleanup.
    pub fn new(
        name: impl Into<String>,
        postgres_key: i64,
        timeout: Duration,
    ) -> Result<Self, DbError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 64
            || name.contains('\0')
            || timeout.is_zero()
            || timeout.subsec_nanos() != 0
            || timeout.as_millis() > i32::MAX as u128
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        Ok(Self {
            name,
            postgres_key,
            timeout,
        })
    }

    /// Runs work exactly once in a lock-owning transaction on one leased session.
    /// PostgreSQL and MSSQL release at transaction end; MySQL-family always awaits release.
    /// Cancellation/panic discards an uncertain MySQL-family lease synchronously.
    ///
    /// # Errors
    /// Reports primary and cleanup failures independently, preserving uncertain commits.
    /// Other dialects return `Unsupported` without dispatching lock SQL.
    pub async fn transaction<T: Send, F>(
        &self,
        pool: &dyn Pool,
        options: TxOptions,
        work: F,
    ) -> Result<T, LockError>
    where
        F: for<'a> FnOnce(&'a mut dyn Executor) -> DbFuture<'a, T> + Send,
    {
        let dialect = pool.dialect().ok_or_else(unsupported)?;
        if !matches!(
            dialect,
            Dialect::Postgres | Dialect::Mssql | Dialect::MySql | Dialect::MariaDb
        ) {
            return Err(unsupported().into());
        }
        let mut session = pool.acquire_async().await?;
        match dialect {
            Dialect::MySql | Dialect::MariaDb => {
                let mut guard = self.acquire_mysql(session.as_mut()).await?;
                let outcome = match guard.session.begin_async(options).await {
                    Ok(transaction) => finish_work(transaction, work).await,
                    Err(error) => Err(error.into()),
                };
                self.release_mysql(&mut guard, outcome).await
            }
            Dialect::Postgres => {
                let mut transaction = session.begin_async(options).await?;
                let acquire = transaction
                    .fetch_one_async(
                        "SELECT 1::bigint FROM (SELECT pg_catalog.pg_advisory_xact_lock(?1)) AS l",
                        QueryOptions::new()
                            .indexed([Parameter::i64(self.postgres_key)])
                            .timeout(self.timeout)
                            .retry(RetrySetting::Off),
                    )
                    .await;
                if let Err(primary) = acquire {
                    let rollback = transaction.rollback_async().await.err();
                    return Err(LockError::Failed {
                        primary,
                        rollback,
                        release: None,
                    });
                }
                finish_work(transaction, work).await
            }
            Dialect::Mssql => {
                let transaction = session
                    .begin_app_locked_async(&self.name, self.timeout, options)
                    .await?;
                finish_work(transaction, work).await
            }
            _ => Err(unsupported().into()),
        }
    }

    /// Runs session work exactly once while owning a MySQL/MariaDB named lock.
    /// The callback must not manipulate the managed lock. Release is always awaited.
    /// Dropping the future or unwinding while armed discards the physical lease.
    ///
    /// # Errors
    /// Other providers (including PostgreSQL/MSSQL) return `Unsupported`.
    /// Release failure after success must not cause replay.
    pub async fn session<T: Send, F>(&self, pool: &dyn Pool, work: F) -> Result<T, LockError>
    where
        F: for<'a> FnOnce(&'a mut dyn Session) -> DbFuture<'a, T> + Send,
    {
        if !matches!(pool.dialect(), Some(Dialect::MySql | Dialect::MariaDb)) {
            return Err(unsupported().into());
        }
        let mut session = pool.acquire_async().await?;
        let mut guard = self.acquire_mysql(session.as_mut()).await?;
        let outcome = work(guard.session).await.map_err(LockError::from);
        self.release_mysql(&mut guard, outcome).await
    }

    async fn acquire_mysql<'a>(
        &self,
        session: &'a mut dyn Session,
    ) -> Result<LeaseGuard<'a>, LockError> {
        let session = session.as_discardable().ok_or_else(unsupported)?;
        // Arm before dispatch: a cancelled acquire might already own the lock.
        let mut guard = LeaseGuard {
            session,
            armed: true,
        };
        let value = lock_scalar(
            guard.session,
            "SELECT GET_LOCK(?, ?)",
            QueryOptions::new()
                .bind_text(self.name.clone())
                .bind_i64(i64::try_from(self.timeout.as_secs()).map_err(|_| unsupported())?)
                .retry(RetrySetting::Off),
        )
        .await?;
        match value {
            Value::I64(1) => Ok(guard),
            Value::I64(0) => {
                guard.armed = false;
                Err(DbError::new(ErrorKind::Timeout).into())
            }
            _ => Err(DbError::new(ErrorKind::Decode).into()),
        }
    }

    async fn release_mysql<T>(
        &self,
        guard: &mut LeaseGuard<'_>,
        outcome: Result<T, LockError>,
    ) -> Result<T, LockError> {
        let release = match lock_scalar(
            guard.session,
            "SELECT RELEASE_LOCK(?)",
            QueryOptions::new()
                .bind_text(self.name.clone())
                .retry(RetrySetting::Off),
        )
        .await
        {
            Ok(Value::I64(1)) => {
                guard.armed = false;
                None
            }
            Ok(_) => Some(DbError::new(ErrorKind::Decode)),
            Err(error) => Some(error),
        };
        match (outcome, release) {
            (Ok(value), None) => Ok(value),
            (Ok(_), Some(error)) => Err(LockError::ReleaseAfterSuccess(error)),
            (
                Err(LockError::Failed {
                    primary, rollback, ..
                }),
                release,
            ) => Err(LockError::Failed {
                primary,
                rollback,
                release,
            }),
            (Err(error), _) => Err(error),
        }
    }
}

fn unsupported() -> DbError {
    DbError::new(ErrorKind::Unsupported)
}

async fn lock_scalar(
    session: &mut dyn Session,
    sql: &str,
    options: QueryOptions,
) -> Result<Value, DbError> {
    let row = session
        .fetch_one_async(sql, options)
        .await
        .map_err(|error| {
            if matches!(
                error.kind(),
                ErrorKind::NoRows | ErrorKind::TooManyRows | ErrorKind::Missing
            ) {
                DbError::new(ErrorKind::Decode)
            } else {
                error
            }
        })?;
    if row.len() != 1 {
        return Err(DbError::new(ErrorKind::Decode));
    }
    row.value_at(0)
}

struct LeaseGuard<'a> {
    session: &'a mut dyn DiscardableSession,
    armed: bool,
}

impl Drop for LeaseGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.session.discard();
        }
    }
}

async fn finish_work<'session, T: Send, F>(
    mut transaction: Box<dyn Transaction<'session> + 'session>,
    work: F,
) -> Result<T, LockError>
where
    F: for<'a> FnOnce(&'a mut dyn Executor) -> DbFuture<'a, T> + Send,
{
    match work(&mut transaction).await {
        Ok(value) => {
            transaction.commit_async().await?;
            Ok(value)
        }
        Err(primary) => {
            let rollback = transaction.rollback_async().await.err();
            Err(LockError::Failed {
                primary,
                rollback,
                release: None,
            })
        }
    }
}
