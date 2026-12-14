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
    pool::{AttemptState, Phase, ResilientPool, admit_call, known_error, retry_permitted},
};

/// Boxed `Send` future returned by closures passed to [`ResilientPoolExt::run_tx_resilient`].
pub type TxFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

/// Extension trait adding ergonomic resilience wrapping and whole-transaction retries to every
/// [`Pool`] implementation (including `Arc<dyn Pool>`).
pub trait ResilientPoolExt: Pool {
    /// Wraps this concrete [`Pool`] into a [`ResilientPool`] using `policy`.
    ///
    /// Execute and fetch calls acquire a session and dispatch through it, bypassing overrides
    /// of those methods on the wrapped pool. Put custom policy and telemetry at the acquired
    /// session boundary if they must apply to these calls.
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
    /// regardless of classifier.
    ///
    /// The closure must be safe to replay in its entirety, including any non-database side
    /// effects; rolling back the transaction cannot undo those effects. An unsuccessful rollback
    /// leaves the attempt unresolved and is never retried.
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
    /// The closure must be replay-safe, including non-database side effects. Core-recorded
    /// transaction uncertainty fences retries and affects settlement even if the extractor hides it.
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
    // Keep transaction lifecycle and its one admission settlement in the same orchestration.
    #[allow(clippy::too_many_lines)]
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
            let state = Arc::new(Mutex::new(AttemptState::default()));

            let outcome: RetryOutcome<T, E> = execute_idempotent_retry(
                policy.retry,
                cancellation,
                timer,
                || {
                    let op_cell = Arc::clone(&op_cell);
                    let state = Arc::clone(&state);
                    let extract = &extract_db_error;
                    async move {
                        let mut session = self.acquire_async().await.map_err(E::from)?;
                        let mut tx = session.begin_async(tx_options).await.map_err(E::from)?;
                        let fut = {
                            let mut guard = op_cell
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            (guard)(tx.as_mut())
                        };
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .start(Phase::Execute);
                        match fut.await {
                            Ok(value) => {
                                state
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .start(Phase::Commit);
                                let result = tx.commit_async().await;
                                state
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .finish(result.as_ref().err().copied());
                                result.map_err(E::from)?;
                                Ok(value)
                            }
                            Err(err) => {
                                state
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .finish(extract(&err));
                                state
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .start(Phase::Execute);
                                let rollback = tx.rollback_async().await;
                                let mut attempt = state
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                attempt.finish(None);
                                if let Err(rollback_error) = rollback {
                                    // A failed rollback does not confirm that effects were undone.
                                    // Preserve any stronger uncertainty already observed.
                                    let previous = attempt.interrupted(ErrorKind::Cancelled);
                                    let unknown = if previous.is_outcome_unknown() {
                                        previous
                                    } else if rollback_error.is_outcome_unknown() {
                                        rollback_error
                                    } else {
                                        DbError::new(ErrorKind::WriteOutcomeUnknown)
                                    };
                                    attempt.finish(Some(unknown));
                                    return Err(E::from(unknown));
                                }
                                Err(err)
                            }
                        }
                    }
                },
                |error| {
                    let recorded = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .interrupted(ErrorKind::Cancelled);
                    if recorded.is_outcome_unknown() {
                        policy.emit(ResilienceEvent::AttemptFailed {
                            context: RetryContext::Transaction,
                            kind: recorded.kind(),
                            driver: recorded.driver().or(driver),
                            code: recorded.driver_code(),
                            will_retry: false,
                        });
                        return false;
                    }
                    let Some(db_err) = extract_db_error(error) else {
                        return false;
                    };
                    let will_retry = retry_permitted(db_err, RetryContext::Transaction, true)
                        && policy
                            .classifier
                            .classify(db_err, RetryContext::Transaction)
                            .is_retryable();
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
                    let recorded_unknown = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .interrupted(ErrorKind::Cancelled)
                        .is_outcome_unknown();
                    let trips = recorded_unknown
                        || extract_db_error(&error).is_some_and(|db_err| {
                            if db_err.is_outcome_unknown() {
                                true
                            } else if known_error(db_err) {
                                policy
                                    .classifier
                                    .classify(db_err, RetryContext::Transaction)
                                    .trips_breaker()
                            } else {
                                false
                            }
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
                    Err(E::from(
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .interrupted(ErrorKind::Cancelled),
                    ))
                }
                RetryOutcome::TimedOut { .. } => {
                    if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard)
                    {
                        policy.emit_breaker_transition(breaker.record_failure(guard, true));
                    }
                    Err(E::from(
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .interrupted(ErrorKind::Timeout),
                    ))
                }
                _ => {
                    // Future outcomes cannot establish transaction success or exclude effects.
                    drop(admission);
                    Err(E::from(
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .interrupted(ErrorKind::WriteOutcomeUnknown),
                    ))
                }
            }
        })
    }
}
