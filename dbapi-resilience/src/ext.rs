use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use neotales_dbapi::{DbError, DbFuture, ErrorKind, Pool, Transaction, TxOptions};
use neotales_resilience::{RetryOutcome, execute_idempotent_retry};

use crate::{
    classifier::RetryContext,
    policy::{DbResiliencePolicy, ResilienceEvent},
    pool::{ResilientPool, admit_call},
};

/// Boxed `Send` future returned by closures passed to [`ResilientPoolExt::run_tx_resilient`].
pub type TxFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

/// Extension trait adding ergonomic resilience wrapping and whole-transaction retries to every
/// [`Pool`] implementation (including `Arc<dyn Pool>`).
pub trait ResilientPoolExt: Pool {
    /// Wraps this concrete [`Pool`] into a [`ResilientPool`] using `policy`.
    #[must_use]
    fn with_resilience(self, policy: DbResiliencePolicy) -> ResilientPool
    where
        Self: Sized + 'static,
    {
        ResilientPool::new(self, policy)
    }

    /// Executes a transaction closure with acquire, execution, commit, and rollback-on-failure
    /// replay when `policy`'s classifier marks a [`DbError`] as retryable under
    /// [`RetryContext::Transaction`].
    ///
    /// Never retries [`ErrorKind::WriteOutcomeUnknown`](neotales_dbapi::ErrorKind::WriteOutcomeUnknown)
    /// or [`ErrorKind::CommitOutcomeUnknown`](neotales_dbapi::ErrorKind::CommitOutcomeUnknown)
    /// under the default rule sets.
    fn run_tx_resilient<'a, T, F>(
        &'a self,
        policy: &'a DbResiliencePolicy,
        tx_options: TxOptions,
        op: F,
    ) -> DbFuture<'a, T>
    where
        T: Send + 'a,
        F: for<'s, 'tx> FnMut(&'tx mut (dyn Transaction<'s> + 's)) -> TxFuture<'tx, T, DbError>
            + Send
            + 'a,
    {
        self.run_tx_resilient_with(policy, tx_options, |error| Some(*error), op)
    }

    /// Executes a transaction closure with custom error type `E`, extracting any underlying
    /// [`DbError`] via `extract_db_error` to decide retryability and circuit-breaker impact.
    fn run_tx_resilient_with<'a, T, E, M, F>(
        &'a self,
        policy: &'a DbResiliencePolicy,
        tx_options: TxOptions,
        extract_db_error: M,
        op: F,
    ) -> Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>
    where
        T: Send + 'a,
        E: From<DbError> + Send + 'a,
        M: Fn(&E) -> Option<DbError> + Send + Sync + 'a,
        F: for<'s, 'tx> FnMut(&'tx mut (dyn Transaction<'s> + 's)) -> TxFuture<'tx, T, E>
            + Send
            + 'a;
}

impl<P: Pool + ?Sized> ResilientPoolExt for P {
    fn run_tx_resilient_with<'a, T, E, M, F>(
        &'a self,
        policy: &'a DbResiliencePolicy,
        tx_options: TxOptions,
        extract_db_error: M,
        op: F,
    ) -> Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>
    where
        T: Send + 'a,
        E: From<DbError> + Send + 'a,
        M: Fn(&E) -> Option<DbError> + Send + Sync + 'a,
        F: for<'s, 'tx> FnMut(&'tx mut (dyn Transaction<'s> + 's)) -> TxFuture<'tx, T, E>
            + Send
            + 'a,
    {
        Box::pin(async move {
            let driver = self.driver_name();
            let admission = admit_call(policy, driver).map_err(E::from)?;
            let op_cell = Arc::new(Mutex::new(op));

            let sleep = Arc::clone(&policy.runtime.sleep);
            let random = Arc::clone(&policy.runtime.random);
            let cancellation = &policy.runtime.cancellation;
            let timer = policy.runtime.timer(policy.total_timeout);

            let outcome: RetryOutcome<T, E> = execute_idempotent_retry(
                policy.retry,
                cancellation,
                timer,
                || {
                    let op_cell = Arc::clone(&op_cell);
                    async move {
                        let mut session = self.acquire_async().await.map_err(E::from)?;
                        let mut tx = session.begin_async(tx_options).await.map_err(E::from)?;
                        let fut = {
                            let mut guard = op_cell
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            (guard)(tx.as_mut())
                        };
                        match fut.await {
                            Ok(value) => {
                                tx.commit_async().await.map_err(E::from)?;
                                Ok(value)
                            }
                            Err(err) => {
                                let _ = tx.rollback_async().await;
                                Err(err)
                            }
                        }
                    }
                },
                |error| {
                    let Some(db_err) = extract_db_error(error) else {
                        return false;
                    };
                    let disposition = policy
                        .classifier
                        .classify(db_err, RetryContext::Transaction);
                    let will_retry = disposition.is_retryable();
                    policy.emit(ResilienceEvent::AttemptFailed {
                        context: RetryContext::Transaction,
                        kind: db_err.kind(),
                        driver: db_err.driver().or(driver),
                        code: db_err.driver_code(),
                        will_retry,
                    });
                    will_retry
                },
                || random(),
                |delay| sleep(delay),
            )
            .await;

            match outcome {
                RetryOutcome::Success { value, .. } => {
                    if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard)
                    {
                        policy.emit_breaker_transition(breaker.record_success(guard));
                    }
                    Ok(value)
                }
                RetryOutcome::Failure { error, .. } => {
                    let trips = extract_db_error(&error).is_some_and(|db_err| {
                        policy
                            .classifier
                            .classify(db_err, RetryContext::Transaction)
                            .trips_breaker()
                    });
                    if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard)
                    {
                        policy.emit_breaker_transition(breaker.record_failure(guard, trips));
                    }
                    Err(error)
                }
                RetryOutcome::Cancelled { .. } => {
                    if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard)
                    {
                        breaker.record_cancelled(guard);
                    }
                    Err(E::from(DbError::new(ErrorKind::Cancelled)))
                }
                RetryOutcome::TimedOut { .. } => {
                    if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard)
                    {
                        policy.emit_breaker_transition(breaker.record_failure(guard, true));
                    }
                    Err(E::from(DbError::new(ErrorKind::Timeout)))
                }
                _ => {
                    // Future outcomes cannot establish transaction success or exclude effects.
                    drop(admission);
                    Err(E::from(DbError::new(ErrorKind::WriteOutcomeUnknown)))
                }
            }
        })
    }
}
