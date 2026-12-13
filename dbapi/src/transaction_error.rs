//! Detailed transaction lifecycle failures without domain-error conversion.
use crate::{DbError, Session, Transaction, TxOptions};
use std::fmt;

/// A failure at a distinct transaction stage. Work and cleanup causes are retained together.
#[non_exhaustive]
pub enum TransactionError<E> {
    /// Pool acquisition failed.
    Acquire(DbError),
    /// Beginning the transaction failed.
    Begin(DbError),
    /// Callback failed; rollback was attempted exactly once.
    Work {
        /// Original callback error.
        source: E,
        /// Secondary rollback failure, if any.
        rollback: Option<DbError>,
    },
    /// Commit failed. An uncertain outcome must never be retried or rolled back.
    Commit(DbError),
}
impl<E> TransactionError<E> {
    /// Whether any database lifecycle cause reports an uncertain outcome.
    ///
    /// Covers acquisition, begin, commit, and rollback only. This does not inspect
    /// `Work::source`: check it separately when `E` is a `DbError`, wraps a database
    /// failure, or represents effects on another resource.
    ///
    /// ```
    /// use neotales_dbapi::{DbError, ErrorKind, TransactionError};
    /// let failure = TransactionError::Work {
    ///     source: DbError::new(ErrorKind::WriteOutcomeUnknown),
    ///     rollback: Some(DbError::new(ErrorKind::Connection)),
    /// };
    /// assert!(!failure.is_outcome_unknown()); // lifecycle errors only
    /// if let TransactionError::Work { source, rollback } = &failure {
    ///     assert!(source.is_outcome_unknown()); // do not replay the work
    ///     assert_eq!(rollback.as_ref().map(|error| error.kind()), Some(ErrorKind::Connection));
    /// }
    /// ```
    pub fn is_outcome_unknown(&self) -> bool {
        match self {
            Self::Acquire(err) | Self::Begin(err) | Self::Commit(err) => err.is_outcome_unknown(),
            Self::Work { rollback, .. } => rollback
                .as_ref()
                .is_some_and(|err| err.is_outcome_unknown()),
        }
    }
    /// Extracts the domain error, if work ran and failed.
    pub fn into_source(self) -> Option<E> {
        match self {
            Self::Work { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl<E> fmt::Debug for TransactionError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Acquire(err) => f.debug_tuple("Acquire").field(err).finish(),
            Self::Begin(err) => f.debug_tuple("Begin").field(err).finish(),
            Self::Commit(err) => f.debug_tuple("Commit").field(err).finish(),
            Self::Work { rollback, .. } => f
                .debug_struct("Work")
                .field("source", &"[redacted]")
                .field("rollback", rollback)
                .finish(),
        }
    }
}
impl<E> fmt::Display for TransactionError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Acquire(_) => "transaction acquisition failed",
            Self::Begin(_) => "transaction begin failed",
            Self::Work { .. } => "transaction work failed",
            Self::Commit(_) => "transaction commit failed",
        })
    }
}
impl<E: std::error::Error + 'static> std::error::Error for TransactionError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Acquire(err) | Self::Begin(err) | Self::Commit(err) => err,
            Self::Work { source, .. } => source,
        })
    }
}
pub(crate) async fn run<F, T, E>(
    session: &mut dyn Session,
    options: TxOptions,
    work: F,
) -> Result<T, TransactionError<E>>
where
    F: for<'tx, 's> AsyncFnOnce(&'tx mut (dyn Transaction<'s> + 's)) -> Result<T, E>,
{
    let mut tx = session
        .begin_async(options)
        .await
        .map_err(TransactionError::Begin)?;
    match work(&mut *tx).await {
        Ok(value) => {
            tx.commit_async().await.map_err(TransactionError::Commit)?;
            Ok(value)
        }
        Err(source) => {
            let rollback = tx.rollback_async().await.err();
            Err(TransactionError::Work { source, rollback })
        }
    }
}
