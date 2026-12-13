use std::{
    fmt,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use neotales_dbapi::{
    BufferedReader, Capabilities, DbError, DbFuture, Dialect, DriverCode, ErrorKind, LimitSetting,
    Pool, PoolDefaults, QueryOptions, Reader, ReplaySafety, RetrySetting, Row, RowLimit, Session,
    TimeoutSetting,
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
///
/// Owns checkout and session dispatch instead of calling wrapped pool statement overrides.
/// Fetches are drained into a bounded detached reader before releasing the session.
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
        RetrySetting::Use(neotales_dbapi::RetryPolicy::Enabled { policy, .. }) => Some(policy),
        _ => None,
    }
}

// Resolve inherited settings without preempting observation handled by the acquired session.
fn prepare_session_options(
    options: &mut QueryOptions,
    defaults: PoolDefaults,
    execute: bool,
) -> Result<RowLimit, DbError> {
    let limit = options.resolved_limit(defaults);
    let saved_limit = options.limit;
    if !execute {
        options.limit = LimitSetting::Inherit;
    }
    let validation = options.validate_execute();
    options.limit = saved_limit;
    validation?;
    let timeout = options.resolved_timeout(defaults);
    if let Some(value) = timeout {
        u64::try_from(
            value
                .as_millis()
                .saturating_add(u128::from(value.subsec_nanos() % 1_000_000 != 0)),
        )
        .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    }
    options.timeout = timeout.map_or(TimeoutSetting::Disabled, TimeoutSetting::Set);
    if !execute {
        options.limit = LimitSetting::Set(limit);
    }
    Ok(limit)
}

async fn collect_sets(reader: &mut dyn Reader, limit: RowLimit) -> Result<Vec<Vec<Row>>, DbError> {
    let mut sets = Vec::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    loop {
        let mut set = Vec::new();
        while let Some(row) = reader.next_row_async().await? {
            if rows == limit.rows() || row.len() > limit.max_columns() {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            bytes = bytes
                .checked_add(row.encoded_bytes()?)
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
            if bytes > limit.bytes() {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            rows = rows
                .checked_add(1)
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
            set.push(row);
        }
        sets.push(set);
        if !reader.has_next_set_async().await? {
            break;
        }
        if sets.len() == limit.max_sets() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
    }
    reader.finish_async().await?;
    Ok(sets)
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
                |_| {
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
            prepare_session_options(&mut options, inner.defaults(), true)?;
            let mut options = Some(options);

            run_with_resilience(
                policy,
                driver,
                effective_retry.unwrap_or(policy.retry),
                context,
                allow_retries,
                |state| {
                    let opts = if allow_retries {
                        options.as_ref().expect("replayable options").clone()
                    } else {
                        options.take().expect("single attempt")
                    };
                    async move {
                        let mut session = inner.acquire_async().await?;
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .start(Phase::Execute);
                        let result = session.execute_async(sql, opts).await;
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .finish(result.as_ref().err().copied());
                        result
                    }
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
            let effective_retry = resolve_retry_setting(options.retry, policy.retry);
            let is_replay_safe = options.replay_safety == ReplaySafety::ExplicitlyReplaySafe
                || policy.retry_fetches_by_default;
            let context = if is_replay_safe {
                RetryContext::Read
            } else {
                RetryContext::NonIdempotentWrite
            };
            let allow_retries =
                effective_retry.is_some() && (is_replay_safe || policy.retry_pre_execution_writes);
            options.retry = RetrySetting::Off;
            options.retry_runtime = None;
            let limit = prepare_session_options(&mut options, inner.defaults(), false)?;
            let mut options = Some(options);

            run_with_resilience(
                policy,
                driver,
                effective_retry.unwrap_or(policy.retry),
                context,
                allow_retries,
                |state| {
                    let opts = if allow_retries {
                        options.as_ref().expect("replayable options").clone()
                    } else {
                        options.take().expect("single attempt")
                    };
                    async move {
                        let mut session = inner.acquire_async().await?;
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .start(Phase::Fetch);
                        let result = async {
                            let mut reader = session.fetch_async(sql, opts).await?;
                            collect_sets(reader.as_mut(), limit).await
                        }
                        .await;
                        state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .finish(result.as_ref().err().copied());
                        result.map(|sets| {
                            Box::new(BufferedReader::from_sets(sets)) as Box<dyn Reader>
                        })
                    }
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

#[derive(Clone, Copy, Default)]
pub(crate) enum Phase {
    #[default]
    PreDispatch,
    Execute,
    Fetch,
    Commit,
}

#[derive(Default)]
pub(crate) struct AttemptState {
    phase: Phase,
    last_unknown: Option<DbError>,
    dispatched: bool,
}

impl AttemptState {
    pub(crate) fn start(&mut self, phase: Phase) {
        self.phase = phase;
        self.dispatched = true;
    }

    pub(crate) fn finish(&mut self, error: Option<DbError>) {
        self.phase = Phase::PreDispatch;
        if let Some(error) = error.filter(|error| error.is_outcome_unknown()) {
            self.last_unknown = Some(error);
        }
    }

    pub(crate) fn interrupted(&self, fallback: ErrorKind) -> DbError {
        if let Some(error) = self.last_unknown {
            return error;
        }
        match self.phase {
            Phase::Execute | Phase::Fetch => DbError::new(ErrorKind::WriteOutcomeUnknown),
            Phase::Commit => DbError::new(ErrorKind::CommitOutcomeUnknown),
            Phase::PreDispatch => DbError::new(fallback),
        }
    }
}

pub(crate) fn retry_permitted(error: DbError, context: RetryContext, dispatched: bool) -> bool {
    known_error(error)
        && !error.is_outcome_unknown()
        && (!matches!(context, RetryContext::NonIdempotentWrite)
            || (!dispatched && matches!(error.kind(), ErrorKind::Busy | ErrorKind::Unavailable)))
}

pub(crate) fn known_error(error: DbError) -> bool {
    matches!(
        error.kind(),
        ErrorKind::InvalidArgument
            | ErrorKind::Constraint
            | ErrorKind::Busy
            | ErrorKind::Unavailable
            | ErrorKind::Connection
            | ErrorKind::Timeout
            | ErrorKind::WriteOutcomeUnknown
            | ErrorKind::CommitOutcomeUnknown
            | ErrorKind::Cancelled
            | ErrorKind::Unsupported
            | ErrorKind::Authentication
            | ErrorKind::Server
            | ErrorKind::Reentrant
            | ErrorKind::Decode
            | ErrorKind::Missing
            | ErrorKind::NoRows
            | ErrorKind::TooManyRows
            | ErrorKind::Ambiguous
            | ErrorKind::Null
            | ErrorKind::Overflow
            | ErrorKind::WrongType
    )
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
    mut operation: Op,
) -> Result<T, DbError>
where
    Op: FnMut(Arc<Mutex<AttemptState>>) -> Fut,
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
    let state = Arc::new(Mutex::new(AttemptState::default()));
    let attempt_state = Arc::clone(&state);

    let outcome = execute_idempotent_retry(
        effective_policy,
        cancellation,
        timer,
        || {
            let state = Arc::clone(&attempt_state);
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .dispatched = false;
            let future = operation(Arc::clone(&state));
            async move {
                let result = future.await;
                state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .finish(result.as_ref().err().copied());
                result
            }
        },
        |error| {
            let dispatched = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .dispatched;
            let classifier_context =
                if matches!(context, RetryContext::NonIdempotentWrite) && !dispatched {
                    RetryContext::Acquire
                } else {
                    context
                };
            let will_retry = allow_retries
                && retry_permitted(*error, context, dispatched)
                && policy
                    .classifier
                    .classify(*error, classifier_context)
                    .is_retryable();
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

    let interrupt = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    settle_admission(policy, admission, context, outcome, &interrupt)
}

pub(crate) fn settle_admission<T>(
    policy: &DbResiliencePolicy,
    admission: Admission,
    context: RetryContext,
    outcome: RetryOutcome<T, DbError>,
    state: &AttemptState,
) -> Result<T, DbError> {
    match outcome {
        RetryOutcome::Success { value, .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(breaker.record_success(guard));
            }
            Ok(value)
        }
        RetryOutcome::Failure { error, .. } => {
            let trips = if error.is_outcome_unknown() {
                true
            } else if known_error(error) {
                policy.classifier.classify(error, context).trips_breaker()
            } else {
                false
            };
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(breaker.record_failure(guard, trips));
            }
            Err(error)
        }
        RetryOutcome::Cancelled { .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                breaker.record_cancelled(guard);
            }
            Err(state.interrupted(ErrorKind::Cancelled))
        }
        RetryOutcome::TimedOut { .. } => {
            if let (Some(breaker), Some(guard)) = (&policy.breaker, admission.breaker_guard) {
                policy.emit_breaker_transition(breaker.record_failure(guard, true));
            }
            Err(state.interrupted(ErrorKind::Timeout))
        }
        _ => {
            // Unknown outcomes cannot establish success or exclude effects (even for fetch).
            // Dropping admission releases both the bulkhead and any probe neutrally.
            drop(admission);
            Err(state.interrupted(ErrorKind::WriteOutcomeUnknown))
        }
    }
}
