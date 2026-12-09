use std::{
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use neotales_resilience::{BreakerState, Clock, InvalidPolicy, SystemClock};

/// State change produced by [`DbCircuitBreaker`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BreakerTransition {
    /// Breaker moved from `Closed` or `HalfOpen` into `Open`.
    Opened,
    /// Breaker admitted one recovery probe in `HalfOpen`.
    HalfOpen,
    /// Breaker closed after a successful probe.
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug)]
struct Inner {
    phase: Phase,
    consecutive: u32,
    opened_at: Option<Instant>,
    probe_in_flight: bool,
}

impl Inner {
    const fn closed() -> Self {
        Self {
            phase: Phase::Closed,
            consecutive: 0,
            opened_at: None,
            probe_in_flight: false,
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Consecutive-failure circuit breaker for database pools and resilient transactions.
///
/// Dropping an unsettled [`BreakerGuard`] (for example when a future is cancelled) clears the
/// half-open probe flag automatically so the breaker never wedges in `HalfOpen`.
#[derive(Clone)]
pub struct DbCircuitBreaker {
    inner: Arc<Mutex<Inner>>,
    clock: Arc<dyn Clock>,
    threshold: u32,
    break_for: Duration,
}

impl fmt::Debug for DbCircuitBreaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbCircuitBreaker")
            .field("state", &self.state())
            .field("threshold", &self.threshold)
            .field("break_for", &self.break_for)
            .finish_non_exhaustive()
    }
}

impl DbCircuitBreaker {
    /// Builds a breaker using [`SystemClock`] that opens after `threshold` consecutive tripping
    /// failures and stays open for `break_for`.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] when `threshold` is zero.
    pub fn new(threshold: u32, break_for: Duration) -> Result<Self, InvalidPolicy> {
        Self::with_clock(threshold, break_for, Arc::new(SystemClock))
    }

    /// Builds a breaker using a caller-supplied [`Clock`] (such as [`crate::ManualClock`]).
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] when `threshold` is zero.
    pub fn with_clock(
        threshold: u32,
        break_for: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, InvalidPolicy> {
        if threshold == 0 {
            return Err(InvalidPolicy::ZeroThreshold);
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner::closed())),
            clock,
            threshold,
            break_for,
        })
    }

    /// Returns the observable circuit breaker state, promoting expired `Open` into `HalfOpen` when read.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        let now = self.clock.now();
        let mut inner = lock(&self.inner);
        match inner.phase {
            Phase::Closed => BreakerState::Closed,
            Phase::Open => {
                if inner
                    .opened_at
                    .is_some_and(|opened| now.saturating_duration_since(opened) >= self.break_for)
                {
                    inner.phase = Phase::HalfOpen;
                    BreakerState::HalfOpen
                } else {
                    BreakerState::Open
                }
            }
            Phase::HalfOpen => BreakerState::HalfOpen,
        }
    }

    /// Attempts to admit one call, returning a guard on admission and an optional transition into
    /// `HalfOpen` when the break interval has elapsed, or `None` when the breaker is `Open` or
    /// another half-open probe is already in flight.
    #[must_use]
    pub fn admit(&self) -> Option<(BreakerGuard, Option<BreakerTransition>)> {
        let now = self.clock.now();
        let mut inner = lock(&self.inner);
        match inner.phase {
            Phase::Closed => Some((self.guard(false), None)),
            Phase::Open => {
                let elapsed = inner
                    .opened_at
                    .is_some_and(|opened| now.saturating_duration_since(opened) >= self.break_for);
                if elapsed && !inner.probe_in_flight {
                    inner.phase = Phase::HalfOpen;
                    inner.probe_in_flight = true;
                    Some((self.guard(true), Some(BreakerTransition::HalfOpen)))
                } else {
                    None
                }
            }
            Phase::HalfOpen => {
                if inner.probe_in_flight {
                    None
                } else {
                    inner.probe_in_flight = true;
                    Some((self.guard(true), None))
                }
            }
        }
    }

    /// Records a successful call, closing the breaker and resetting consecutive failure counts.
    #[must_use]
    pub fn record_success(&self, mut guard: BreakerGuard) -> Option<BreakerTransition> {
        guard.settled = true;
        let mut inner = lock(&self.inner);
        if guard.probe {
            inner.probe_in_flight = false;
        }
        let was_open_or_half = inner.phase != Phase::Closed;
        inner.consecutive = 0;
        inner.phase = Phase::Closed;
        inner.opened_at = None;
        if was_open_or_half {
            Some(BreakerTransition::Closed)
        } else {
            None
        }
    }

    /// Records a failed call; increments the consecutive failure count only when `trips_breaker`
    /// is `true`.
    #[must_use]
    pub fn record_failure(
        &self,
        mut guard: BreakerGuard,
        trips_breaker: bool,
    ) -> Option<BreakerTransition> {
        guard.settled = true;
        let mut inner = lock(&self.inner);
        if guard.probe {
            inner.probe_in_flight = false;
        }
        if !trips_breaker {
            return None;
        }
        inner.consecutive = inner.consecutive.saturating_add(1);
        if guard.probe || inner.consecutive >= self.threshold {
            let transitioned = inner.phase != Phase::Open;
            inner.phase = Phase::Open;
            inner.opened_at = Some(self.clock.now());
            inner.consecutive = 0;
            if transitioned {
                return Some(BreakerTransition::Opened);
            }
        }
        None
    }

    /// Records caller cancellation without counting it as a failure.
    pub fn record_cancelled(&self, mut guard: BreakerGuard) {
        guard.settled = true;
        if guard.probe {
            lock(&self.inner).probe_in_flight = false;
        }
    }

    fn guard(&self, probe: bool) -> BreakerGuard {
        BreakerGuard {
            inner: Arc::clone(&self.inner),
            probe,
            settled: false,
        }
    }
}

/// RAII admission permit issued by [`DbCircuitBreaker::admit`].
#[derive(Debug)]
pub struct BreakerGuard {
    inner: Arc<Mutex<Inner>>,
    probe: bool,
    settled: bool,
}

impl Drop for BreakerGuard {
    fn drop(&mut self) {
        if self.probe && !self.settled {
            lock(&self.inner).probe_in_flight = false;
        }
    }
}
