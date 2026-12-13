use std::{
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use neotales_resilience::{BreakerState, Clock, InvalidPolicy, SystemClock};

/// State change produced by [`DbCircuitBreaker`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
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
    generation: u64,
}

impl Inner {
    const fn closed() -> Self {
        Self {
            phase: Phase::Closed,
            consecutive: 0,
            opened_at: None,
            probe_in_flight: false,
            generation: 0,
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

    /// Returns the effective state without consuming the next probe's transition event.
    #[must_use]
    pub fn state(&self) -> BreakerState {
        let now = self.clock.now();
        let inner = lock(&self.inner);
        match inner.phase {
            Phase::Closed => BreakerState::Closed,
            Phase::Open => {
                if inner
                    .opened_at
                    .is_some_and(|opened| now.saturating_duration_since(opened) >= self.break_for)
                {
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
            Phase::Closed => Some((self.guard(false, inner.generation), None)),
            Phase::Open => {
                let elapsed = inner
                    .opened_at
                    .is_some_and(|opened| now.saturating_duration_since(opened) >= self.break_for);
                if elapsed && !inner.probe_in_flight {
                    inner.phase = Phase::HalfOpen;
                    inner.probe_in_flight = true;
                    Some((
                        self.guard(true, inner.generation),
                        Some(BreakerTransition::HalfOpen),
                    ))
                } else {
                    None
                }
            }
            Phase::HalfOpen => {
                if inner.probe_in_flight {
                    None
                } else {
                    inner.probe_in_flight = true;
                    Some((self.guard(true, inner.generation), None))
                }
            }
        }
    }

    /// Records a successful call, closing the breaker and resetting consecutive failure counts.
    #[must_use]
    pub fn record_success(&self, mut guard: BreakerGuard) -> Option<BreakerTransition> {
        if !Arc::ptr_eq(&self.inner, &guard.inner) {
            return None;
        }
        guard.settled = true;
        let mut inner = lock(&self.inner);
        if guard.generation != inner.generation {
            return None;
        }
        if inner.phase != Phase::Closed && !(guard.probe && inner.probe_in_flight) {
            return None;
        }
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
    ///
    /// # Panics
    /// Panics if the monotonic generation is exhausted after `u64::MAX` openings, rather than
    /// wrapping and allowing stale guards to settle a newer generation.
    #[must_use]
    pub fn record_failure(
        &self,
        mut guard: BreakerGuard,
        trips_breaker: bool,
    ) -> Option<BreakerTransition> {
        if !Arc::ptr_eq(&self.inner, &guard.inner) {
            return None;
        }
        // Clock implementations are caller code and may reenter this breaker. Sample before
        // settling the guard or holding the state lock, just as admit() and state() do.
        let now = self.clock.now();
        guard.settled = true;
        let mut inner = lock(&self.inner);
        if guard.generation != inner.generation {
            return None;
        }
        if guard.probe {
            inner.probe_in_flight = false;
        }
        if !trips_breaker {
            return None;
        }
        inner.consecutive = inner.consecutive.saturating_add(1);
        if guard.probe || inner.consecutive >= self.threshold {
            let generation = inner
                .generation
                .checked_add(1)
                .expect("circuit breaker generation exhausted");
            let transitioned = inner.phase != Phase::Open;
            inner.phase = Phase::Open;
            inner.generation = generation;
            inner.opened_at = Some(now);
            inner.consecutive = 0;
            if transitioned {
                return Some(BreakerTransition::Opened);
            }
        }
        None
    }

    /// Records caller cancellation without counting it as a failure.
    pub fn record_cancelled(&self, mut guard: BreakerGuard) {
        if !Arc::ptr_eq(&self.inner, &guard.inner) {
            return;
        }
        guard.settled = true;
        if guard.probe {
            let mut inner = lock(&self.inner);
            if guard.generation == inner.generation {
                inner.probe_in_flight = false;
            }
        }
    }

    fn guard(&self, probe: bool, generation: u64) -> BreakerGuard {
        BreakerGuard {
            inner: Arc::clone(&self.inner),
            probe,
            settled: false,
            generation,
        }
    }
}

/// RAII admission permit issued by [`DbCircuitBreaker::admit`].
#[derive(Debug)]
pub struct BreakerGuard {
    inner: Arc<Mutex<Inner>>,
    probe: bool,
    settled: bool,
    generation: u64,
}

impl Drop for BreakerGuard {
    fn drop(&mut self) {
        if self.probe && !self.settled {
            let mut inner = lock(&self.inner);
            if self.generation == inner.generation {
                inner.probe_in_flight = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ManualClock;

    // Private generation bounds cannot be reached through a practical black-box trace.
    #[test]
    fn exhausted_generation_panics_instead_of_reusing_stale_guard_epoch() {
        let breaker = DbCircuitBreaker::new(1, Duration::ZERO).unwrap();
        lock(&breaker.inner).generation = u64::MAX;
        let guard = breaker.admit().unwrap().0;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = breaker.record_failure(guard, true);
        }));
        assert!(result.is_err());
        assert_eq!(lock(&breaker.inner).generation, u64::MAX);
    }

    // Private state-machine interval accounting must not depend on late completion order.
    #[test]
    fn stale_failure_does_not_extend_open_interval_or_change_new_counters() {
        let clock = Arc::new(ManualClock::new());
        let breaker =
            DbCircuitBreaker::with_clock(1, Duration::from_secs(10), clock.clone()).unwrap();
        let (first, _) = breaker.admit().unwrap();
        let (old, _) = breaker.admit().unwrap();
        let _ = breaker.record_failure(first, true);
        clock.advance(Duration::from_secs(9));
        assert_eq!(breaker.record_failure(old, true), None);
        clock.advance(Duration::from_secs(1));
        let (probe, transition) = breaker.admit().unwrap();
        assert_eq!(transition, Some(BreakerTransition::HalfOpen));
        assert_eq!(
            breaker.record_failure(probe, true),
            Some(BreakerTransition::Opened)
        );
        assert!(breaker.admit().is_none());
        clock.advance(Duration::from_secs(10));
        let (probe, _) = breaker.admit().unwrap();
        assert_eq!(
            breaker.record_success(probe),
            Some(BreakerTransition::Closed)
        );
    }

    // Admission settlement is private state-machine logic; use a deterministic clock.
    #[test]
    fn stale_settlements_and_state_polling_preserve_probe() {
        for polls in 0..=3 {
            for stale_success in [false, true] {
                let clock = Arc::new(ManualClock::new());
                let breaker =
                    DbCircuitBreaker::with_clock(1, Duration::from_secs(1), clock.clone()).unwrap();
                let (first, _) = breaker.admit().unwrap();
                let (old, _) = breaker.admit().unwrap();
                let (older, _) = breaker.admit().unwrap();
                assert_eq!(
                    breaker.record_failure(first, true),
                    Some(BreakerTransition::Opened)
                );
                assert_eq!(breaker.record_success(old), None);
                assert_eq!(breaker.state(), BreakerState::Open);
                clock.advance(Duration::from_secs(1));
                for _ in 0..polls {
                    assert_eq!(breaker.state(), BreakerState::HalfOpen);
                }
                let (probe, transition) = breaker.admit().unwrap();
                assert_eq!(transition, Some(BreakerTransition::HalfOpen));
                if stale_success {
                    assert_eq!(breaker.record_success(older), None);
                } else {
                    assert_eq!(breaker.record_failure(older, true), None);
                }
                assert!(breaker.admit().is_none());
                assert_eq!(breaker.state(), BreakerState::HalfOpen);
                assert_eq!(
                    breaker.record_success(probe),
                    Some(BreakerTransition::Closed)
                );
                assert_eq!(breaker.state(), BreakerState::Closed);
            }
        }
    }
}
