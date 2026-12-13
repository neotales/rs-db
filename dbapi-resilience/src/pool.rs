use std::{fmt, future::Future, sync::Arc, time::Duration};

use neotales_dbapi::{
    Capabilities, DbError, DbFuture, Dialect, DriverCode, ErrorKind, LimitSetting, Pool,
    PoolDefaults, QueryOptions, Reader, ReplaySafety, RetrySetting, Session,
};
use neotales_resilience::{
    BreakerState, Permit, RetryOutcome, RetryPolicy, execute_idempotent_retry,
};

use crate::{
    breaker::{BreakerGuard, DbCircuitBreaker},
    classifier::RetryContext,
    policy::{DbResiliencePolicy, ResilienceEvent},
};

/// Object-safe [`Pool`] decorator adding driver-aware retries, circuit breaking, bulkheads,
/// rate limiting, and Tokio deadline wiring on top of any `neotales_dbapi::Pool`.
pub struct ResilientPool {
    inner: Arc<dyn Pool>,
    policy: Arc<DbResiliencePolicy>,
}

impl fmt::Debug for ResilientPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientPool")
            .field("driver", &self.driver_name())
            .field("dialect", &self.dialect())
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl ResilientPool {
    /// Wraps a concrete [`Pool`] with `policy`.
    #[must_use]
    pub fn new<P: Pool + 'static>(pool: P, policy: DbResiliencePolicy) -> Self {
        Self::from_shared(Arc::new(pool), policy)
    }

    /// Wraps a shared [`Pool`] trait object with `policy`.
    #[must_use]
    pub fn from_shared(pool: Arc<dyn Pool>, policy: DbResiliencePolicy) -> Self {
        Self {
            inner: pool,
            policy: Arc::new(policy),
        }
    }

    /// Returns the wrapped inner pool.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn Pool> {
        &self.inner
    }

    /// Returns the attached resilience policy.
    #[must_use]
    pub fn policy(&self) -> &DbResiliencePolicy {
        &self.policy
    }

    /// Returns the current circuit breaker state, if a breaker is configured.
    #[must_use]
    pub fn breaker_state(&self) -> Option<BreakerState> {
        self.policy.breaker.as_ref().map(DbCircuitBreaker::state)
    }
}

fn resolve_retry_setting(setting: RetrySetting, default: RetryPolicy) -> Option<RetryPolicy> {
    match setting {
        RetrySetting::Inherit => Some(default),
        RetrySetting::Off | RetrySetting::Use(neotales_dbapi::RetryPolicy::Disabled) => None,
        RetrySetting::Use(neotales_dbapi::RetryPolicy::Enabled { policy, .. }) => Some(policy),
    }
}

impl Pool for ResilientPool {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn dialect(&self) -> Option<Dialect> {
        self.inner.dialect()
    }

    fn driver_name(&self) -> Option<&'static str> {
        self.inner.driver_name()
    }

    fn close(&self) {
        self.inner.close();
    }

    fn wait_for_cleanup_async(&self) -> DbFuture<'_, ()> {
        self.inner.wait_for_cleanup_async()
    }

    fn defaults(&self) -> PoolDefaults {
        self.inner.defaults()
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        let inner = Arc::clone(&self.inner);
        let policy = Arc::clone(&self.policy);
        let driver = self.driver_name();
        Box::pin(async move {
            let retry_policy = policy.acquire_retry.unwrap_or(policy.retry);
            run_with_resilience(
                &policy,
                driver,
                retry_policy,
                RetryContext::Acquire,
                true,
                || {
                    let inner = Arc::clone(&inner);
                    async move { inner.acquire_async().await }
                },
            )
            .await
        })
    }

    fn execute_async<'a>(&'a self, sql: &'a str, mut options: QueryOptions) -> DbFuture<'a, u64> {
        let inner = self.inner.as_ref();
        let policy = &self.policy;
        let driver = self.driver_name();
        Box::pin(async move {
            options.validate_execute()?;
            let effective_retry = resolve_retry_setting(options.retry, policy.retry);
            let is_idempotent = options.replay_safety == ReplaySafety::ExplicitlyReplaySafe;
            let context = if is_idempotent {
                RetryContext::IdempotentWrite
            } else {
                RetryContext::NonIdempotentWrite
            };
            let allow_retries =
                effective_retry.is_some() && (is_idempotent || policy.retry_pre_execution_writes);
            // Strip inner dbapi retry flags so the inner pool runs a single attempt per outer loop iteration.
            options.retry = RetrySetting::Off;
            options.retry_runtime = None;
            let mut options = Some(options);

            run_with_resilience(
                policy,
                driver,
                effective_retry.unwrap_or(policy.retry),
                context,
                allow_retries,
                || {
                    let opts = if allow_retries {
                        options.as_ref().expect("replayable options").clone()
                    } else {
                        options.take().expect("single attempt")
                    };
                    async move { inner.execute_async(sql, opts).await }
                },
            )
            .await
        })
    }

    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        mut options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        let inner = self.inner.as_ref();
        let policy = &self.policy;
        let driver = self.driver_name();
        Box::pin(async move {
            if options.limit == LimitSetting::Inherit {
                options.limit = LimitSetting::Set(inner.defaults().limit);
            }
            let effective_retry = resolve_retry_setting(options.retry, policy.retry);
            let is_replay_safe = options.replay_safety == ReplaySafety::ExplicitlyReplaySafe
                || policy.retry_fetches_by_default;
            let context = if is_replay_safe {
                RetryContext::Read
            } else {
                RetryContext::NonIdempotentWrite
            };
            let allow_retries = effective_retry.is_some() && is_replay_safe;
            options.retry = RetrySetting::Off;
            options.retry_runtime = None;
            let mut options = Some(options);

            run_with_resilience(
                policy,
                driver,
                effective_retry.unwrap_or(policy.retry),
                context,
                allow_retries,
                || {
                    let opts = if allow_retries {
                        options.as_ref().expect("replayable options").clone()
                    } else {
                        options.take().expect("single attempt")
                    };
                    async move { inner.fetch_async(sql, opts).await }
                },
            )
            .await
        })
    }
}

pub(crate) fn rejection_error(
    kind: ErrorKind,
    driver: Option<&'static str>,
    symbolic: &str,
) -> DbError {
    let mut err = DbError::new(kind);
    if let Some(driver) = driver {
        err = err.with_driver(driver);
    }
    if let Some(code) = DriverCode::from_ascii(symbolic) {
        err = err.with_code(code);
    }
    err
}

pub(crate) struct Admission {
    pub(crate) breaker_guard: Option<BreakerGuard>,
    pub(crate) _bulkhead_permit: Option<Permit>,
}

pub(crate) fn admit_call(
    policy: &DbResiliencePolicy,
    driver: Option<&'static str>,
) -> Result<Admission, DbError> {
    let breaker_guard = if let Some(breaker) = &policy.breaker {
        if let Some((guard, transition)) = breaker.admit() {
            policy.emit_breaker_transition(transition);
            Some(guard)
        } else {
            policy.emit(ResilienceEvent::BreakerRejected { driver });
            return Err(rejection_error(
                ErrorKind::Unavailable,
                driver,
                "CIRCUIT_OPEN",
            ));
        }
    } else {
        None
    };

    let bulkhead_permit = if let Some(bulkhead) = &policy.bulkhead {
        if let Some(permit) = bulkhead.try_acquire() {
            Some(permit)
        } else {
            policy.emit(ResilienceEvent::BulkheadRejected { driver });
            return Err(rejection_error(ErrorKind::Busy, driver, "BULKHEAD_FULL"));
        }
    } else {
        None
    };

    if let Some(limiter) = &policy.rate_limiter
        && !limiter.try_acquire()
    {
        policy.emit(ResilienceEvent::RateLimited { driver });
        return Err(rejection_error(ErrorKind::Busy, driver, "RATE_LIMITED"));
    }

    Ok(Admission {
        breaker_guard,
        _bulkhead_permit: bulkhead_permit,
    })
}

pub(crate) async fn run_with_resilience<T, Op, Fut>(
    policy: &DbResiliencePolicy,
    driver: Option<&'static str>,
    retry_policy: RetryPolicy,
    context: RetryContext,
    allow_retries: bool,
    operation: Op,
) -> Result<T, DbError>
where
    Op: FnMut() -> Fut,
    Fut: Future<Output = Result<T, DbError>>,
{
    let admission = admit_call(policy, driver)?;

    let effective_policy = if allow_retries {
        retry_policy
    } else {
        RetryPolicy::new(1, neotales_retry::Delay::fixed(Duration::ZERO)).unwrap_or(retry_policy)
    };

    let sleep = Arc::clone(&policy.runtime.sleep);
    let random = Arc::clone(&policy.runtime.random);
    let cancellation = &policy.runtime.cancellation;
    let timer = policy.runtime.timer(policy.total_timeout);

    let outcome = execute_idempotent_retry(
        effective_policy,
        cancellation,
        timer,
        operation,
        |error| {
            let disposition = policy.classifier.classify(*error, context);
            let will_retry = allow_retries && disposition.is_retryable();
            policy.emit(ResilienceEvent::AttemptFailed {
                context,
                kind: error.kind(),
                driver: error.driver().or(driver),
                code: error.driver_code(),
                will_retry,
            });
            will_retry
        },
        || random(),
        |delay| sleep(delay),
    )
    .await;

    settle_admission(policy, admission, context, outcome)
}

pub(crate) fn settle_admission<T>(
    policy: &DbResiliencePolicy,
    admission: Admission,
    context: RetryContext,
    outcome: RetryOutcome<T, DbError>,
) -> Result<T, DbError> {
    match outcome {
        RetryOutcome::Success { value, .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(breaker.record_success(guard));
            }
            Ok(value)
        }
        RetryOutcome::Failure { error, .. } => {
            let disposition = policy.classifier.classify(error, context);
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(
                    breaker.record_failure(guard, disposition.trips_breaker()),
                );
            }
            Err(error)
        }
        RetryOutcome::Cancelled { .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                breaker.record_cancelled(guard);
            }
            Err(DbError::new(ErrorKind::Cancelled))
        }
        RetryOutcome::TimedOut { .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(breaker.record_failure(guard, true));
            }
            Err(DbError::new(ErrorKind::Timeout))
        }
        _ => {
            // Unknown outcomes cannot establish success or exclude effects (even for fetch).
            // Dropping admission releases both the bulkhead and any probe neutrally.
            drop(admission);
            Err(DbError::new(ErrorKind::WriteOutcomeUnknown))
        }
    }
}
