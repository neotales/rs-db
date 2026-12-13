use std::{fmt, sync::Arc, time::Duration};

use neotales_dbapi::{DriverCode, ErrorKind};
#[cfg(feature = "tokio")]
use neotales_dbapi::{PoolPolicy, RetryPolicy as DbapiRetryPolicy};
use neotales_resilience::{Bulkhead, Delay, RateLimiter, RetryPolicy};

use crate::{
    breaker::{BreakerTransition, DbCircuitBreaker},
    classifier::{DriverRuleSet, ErrorClassifier, RetryContext},
    runtime::AsyncRuntime,
};

/// Sanitized resilience lifecycle event emitted to optional observers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ResilienceEvent {
    /// One attempt failed; `will_retry` records retry intent, not a scheduled retry.
    #[non_exhaustive]
    AttemptFailed {
        /// Operation stage where the failure occurred.
        context: RetryContext,
        /// Sanitized error category.
        kind: ErrorKind,
        /// Sanitized driver identifier, if reported.
        driver: Option<&'static str>,
        /// Sanitized driver code, if reported.
        code: Option<DriverCode>,
        /// Whether classification and replay safety permit retrying. Cancellation or the
        /// remaining budget can still prevent a sleep or another dispatch.
        will_retry: bool,
    },
    /// The circuit breaker moved into `Open` after consecutive tripping failures.
    BreakerOpened,
    /// The circuit breaker transitioned from `Open` to `HalfOpen` for a probe.
    BreakerHalfOpen,
    /// The circuit breaker closed after a successful half-open probe.
    BreakerClosed,
    /// Call rejected without dispatch because the circuit breaker was open or probing.
    #[non_exhaustive]
    BreakerRejected {
        /// Sanitized driver identifier of the pool, if known.
        driver: Option<&'static str>,
    },
    /// Call rejected without dispatch because the concurrency bulkhead was full.
    #[non_exhaustive]
    BulkheadRejected {
        /// Sanitized driver identifier of the pool, if known.
        driver: Option<&'static str>,
    },
    /// Call rejected without dispatch because the rate limiter had no available tokens.
    #[non_exhaustive]
    RateLimited {
        /// Sanitized driver identifier of the pool, if known.
        driver: Option<&'static str>,
    },
}

impl ResilienceEvent {
    /// Creates a sanitized failed-attempt event without SQL or driver messages.
    #[must_use]
    pub const fn attempt_failed(
        context: RetryContext,
        kind: ErrorKind,
        driver: Option<&'static str>,
        code: Option<DriverCode>,
        will_retry: bool,
    ) -> Self {
        Self::AttemptFailed {
            context,
            kind,
            driver,
            code,
            will_retry,
        }
    }

    /// Creates a circuit-breaker rejection event.
    #[must_use]
    pub const fn breaker_rejected(driver: Option<&'static str>) -> Self {
        Self::BreakerRejected { driver }
    }

    /// Creates a concurrency-limit rejection event.
    #[must_use]
    pub const fn bulkhead_rejected(driver: Option<&'static str>) -> Self {
        Self::BulkheadRejected { driver }
    }

    /// Creates a rate-limit rejection event.
    #[must_use]
    pub const fn rate_limited(driver: Option<&'static str>) -> Self {
        Self::RateLimited { driver }
    }
}

/// Complete resilience configuration for [`crate::ResilientPool`] and [`crate::ResilientPoolExt`].
#[derive(Clone)]
pub struct DbResiliencePolicy {
    pub(crate) retry: RetryPolicy,
    pub(crate) acquire_retry: Option<RetryPolicy>,
    pub(crate) total_timeout: Option<Duration>,
    pub(crate) classifier: Arc<dyn ErrorClassifier>,
    pub(crate) breaker: Option<DbCircuitBreaker>,
    pub(crate) bulkhead: Option<Bulkhead>,
    pub(crate) rate_limiter: Option<RateLimiter>,
    pub(crate) retry_fetches_by_default: bool,
    pub(crate) retry_pre_execution_writes: bool,
    pub(crate) runtime: AsyncRuntime,
    pub(crate) on_event: Option<Arc<dyn Fn(ResilienceEvent) + Send + Sync>>,
}

impl fmt::Debug for DbResiliencePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbResiliencePolicy")
            .field("retry", &self.retry)
            .field("acquire_retry", &self.acquire_retry)
            .field("total_timeout", &self.total_timeout)
            .field("classifier", &self.classifier)
            .field("breaker", &self.breaker)
            .field("bulkhead", &self.bulkhead)
            .field("rate_limiter", &self.rate_limiter)
            .field("retry_fetches_by_default", &self.retry_fetches_by_default)
            .field(
                "retry_pre_execution_writes",
                &self.retry_pre_execution_writes,
            )
            .field("runtime", &self.runtime)
            .field("has_observer", &self.on_event.is_some())
            .finish()
    }
}

fn preset_retry(max_attempts: u32, delay: Delay) -> RetryPolicy {
    RetryPolicy::new(max_attempts, delay)
        .unwrap_or_else(|_| panic!("preset retry policy must have non-zero attempts"))
}

impl DbResiliencePolicy {
    /// Builds a resilience policy with `retry`, default rules across all supported drivers, and no
    /// breaker, bulkhead, or rate limiter attached yet.
    #[must_use]
    pub fn new(retry: RetryPolicy) -> Self {
        Self {
            retry,
            acquire_retry: None,
            total_timeout: None,
            classifier: Arc::new(DriverRuleSet::default_all()),
            breaker: None,
            bulkhead: None,
            rate_limiter: None,
            retry_fetches_by_default: false,
            retry_pre_execution_writes: false,
            runtime: AsyncRuntime::default(),
            on_event: None,
        }
    }

    /// Sensible general-purpose preset across PostgreSQL, MySQL/MariaDB, SQLite, and SQL Server:
    /// 3 jittered attempts (100ms–2s), 15s total budget, and a 5-failure circuit breaker opening for 10s.
    #[must_use]
    pub fn standard() -> Self {
        let retry = preset_retry(
            3,
            Delay::decorrelated_jitter(Duration::from_millis(100), Duration::from_secs(2)),
        );
        let mut policy = Self::new(retry).total_timeout(Duration::from_secs(15));
        if let Ok(breaker) = DbCircuitBreaker::new(5, Duration::from_secs(10)) {
            policy = policy.breaker(breaker);
        }
        policy
    }

    /// Preset tuned for Azure SQL Database provisioned tiers:
    /// Azure SQL rules (`40613`, `40197`, `40501`, `10928`, `1205`, etc.), 4 jittered attempts
    /// (250ms–5s), 30s total budget, and a circuit breaker opening after 6 consecutive outages for 15s.
    #[must_use]
    pub fn azure_sql() -> Self {
        let retry = preset_retry(
            4,
            Delay::decorrelated_jitter(Duration::from_millis(250), Duration::from_secs(5)),
        );
        let mut policy = Self::new(retry)
            .rules(DriverRuleSet::azure_sql())
            .total_timeout(Duration::from_secs(30))
            .retry_pre_execution_writes(true);
        if let Ok(breaker) = DbCircuitBreaker::new(6, Duration::from_secs(15)) {
            policy = policy.breaker(breaker);
        }
        policy
    }

    /// Preset tuned for Azure SQL Serverless auto-pause wakeups:
    /// extended `acquire_async` retry schedule (6 attempts, 1s–10s backoff, 60s total budget) so
    /// database resume (`40613`) succeeds without false breaker trips, paired with faster statement/tx
    /// retries (4 attempts, 250ms–5s).
    #[must_use]
    pub fn azure_sql_serverless() -> Self {
        let statement_retry = preset_retry(
            4,
            Delay::decorrelated_jitter(Duration::from_millis(250), Duration::from_secs(5)),
        );
        let acquire_retry = preset_retry(
            6,
            Delay::decorrelated_jitter(Duration::from_secs(1), Duration::from_secs(10)),
        );
        let mut policy = Self::new(statement_retry)
            .acquire_retry(acquire_retry)
            .rules(DriverRuleSet::azure_sql())
            .total_timeout(Duration::from_secs(60))
            .retry_pre_execution_writes(true);
        if let Ok(breaker) = DbCircuitBreaker::new(8, Duration::from_secs(20)) {
            policy = policy.breaker(breaker);
        }
        policy
    }

    /// Preset tuned for SQLite/libSQL busy contention: short 20ms–250ms jittered backoff without a
    /// circuit breaker (since `SQLITE_BUSY` reflects writer contention, not server outage).
    #[must_use]
    pub fn sqlite_busy() -> Self {
        let retry = preset_retry(
            6,
            Delay::decorrelated_jitter(Duration::from_millis(20), Duration::from_millis(250)),
        );
        Self::new(retry)
            .rules(DriverRuleSet::sqlite())
            .total_timeout(Duration::from_secs(5))
            .retry_pre_execution_writes(true)
    }

    /// Sets a separate [`RetryPolicy`] used specifically for [`neotales_dbapi::Pool::acquire_async`].
    #[must_use]
    pub fn acquire_retry(mut self, retry: RetryPolicy) -> Self {
        self.acquire_retry = Some(retry);
        self
    }

    /// Bounds total wall time across acquisition, attempts, and backoff sleeps.
    #[must_use]
    pub fn total_timeout(mut self, timeout: Duration) -> Self {
        self.total_timeout = Some(timeout);
        self
    }

    /// Installs a declarative [`DriverRuleSet`] as the classifier.
    #[must_use]
    pub fn rules(self, rules: DriverRuleSet) -> Self {
        self.classifier(Arc::new(rules))
    }

    /// Installs a custom [`ErrorClassifier`] implementation.
    #[must_use]
    pub fn classifier(mut self, classifier: Arc<dyn ErrorClassifier>) -> Self {
        self.classifier = classifier;
        self
    }

    /// Attaches a consecutive-failure [`DbCircuitBreaker`].
    #[must_use]
    pub fn breaker(mut self, breaker: DbCircuitBreaker) -> Self {
        self.breaker = Some(breaker);
        self
    }

    /// Attaches a concurrency [`Bulkhead`].
    #[must_use]
    pub fn bulkhead(mut self, bulkhead: Bulkhead) -> Self {
        self.bulkhead = Some(bulkhead);
        self
    }

    /// Attaches a [`RateLimiter`].
    #[must_use]
    pub fn rate_limiter(mut self, limiter: RateLimiter) -> Self {
        self.rate_limiter = Some(limiter);
        self
    }

    /// Enables retrying standalone `Pool::fetch_async` operations even without
    /// `ReplaySafety::ExplicitlyReplaySafe` (default `false`). Enabling this asserts that
    /// every fetch submitted through this pool is replay-safe, including `RETURNING` statements.
    #[must_use]
    pub const fn retry_fetches_by_default(mut self, enabled: bool) -> Self {
        self.retry_fetches_by_default = enabled;
        self
    }

    /// Enables retrying strictly pre-execution `Busy`/`Unavailable` failures on standalone
    /// `Pool::execute_async` calls even when not marked `ReplaySafety::ExplicitlyReplaySafe`
    /// (default `false`). Only acquisition `Busy`/`Unavailable` refusals qualify; errors
    /// after session dispatch are never replayed without an explicit replay-safe assertion.
    #[must_use]
    pub const fn retry_pre_execution_writes(mut self, enabled: bool) -> Self {
        self.retry_pre_execution_writes = enabled;
        self
    }

    /// Overrides the async runtime callbacks (sleep, random jitter, cancellation).
    #[must_use]
    pub fn runtime(mut self, runtime: AsyncRuntime) -> Self {
        self.runtime = runtime;
        self
    }

    /// Attaches an observer for sanitized [`ResilienceEvent`]s.
    #[must_use]
    pub fn on_event(mut self, observer: Arc<dyn Fn(ResilienceEvent) + Send + Sync>) -> Self {
        self.on_event = Some(observer);
        self
    }

    /// Builds a `neotales_dbapi::PoolPolicy` carrying this policy's statement [`RetryPolicy`] and
    /// Tokio retry runtime for direct use with `neotales_dbapi::PolicyPool`.
    #[cfg(feature = "tokio")]
    #[must_use]
    pub fn to_dbapi_pool_policy(&self) -> PoolPolicy {
        (PoolPolicy::default())
            .with_retry(DbapiRetryPolicy::Enabled {
                policy: self.retry,
                retry_timeouts: false,
            })
            .with_retry_runtime(Some(
                self.runtime.to_dbapi_retry_runtime(self.total_timeout),
            ))
    }

    pub(crate) fn emit(&self, event: ResilienceEvent) {
        if let Some(observer) = &self.on_event {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer(event)));
        }
    }

    pub(crate) fn emit_breaker_transition(&self, transition: Option<BreakerTransition>) {
        match transition {
            Some(BreakerTransition::Opened) => self.emit(ResilienceEvent::BreakerOpened),
            Some(BreakerTransition::HalfOpen) => self.emit(ResilienceEvent::BreakerHalfOpen),
            Some(BreakerTransition::Closed) => self.emit(ResilienceEvent::BreakerClosed),
            None => {}
        }
    }
}
