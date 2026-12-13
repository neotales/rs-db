//! Public contract gate for the local breaker and any future upstream adapter.
use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use neotales_dbapi_resilience::{
    BreakerState, BreakerTransition, Clock, DbCircuitBreaker, ManualClock,
};

const INTERVAL: Duration = Duration::from_secs(10);

fn fixture(threshold: u32) -> (DbCircuitBreaker, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new());
    let breaker = DbCircuitBreaker::with_clock(threshold, INTERVAL, clock.clone()).unwrap();
    (breaker, clock)
}

fn fail(breaker: &DbCircuitBreaker, trips: bool) -> Option<BreakerTransition> {
    breaker.record_failure(breaker.admit().unwrap().0, trips)
}

#[test]
fn thresholds_neutral_failures_success_reset_and_zero_duration() {
    assert!(DbCircuitBreaker::new(0, Duration::ZERO).is_err());
    assert!(DbCircuitBreaker::with_clock(0, INTERVAL, Arc::new(ManualClock::new())).is_err());
    let (breaker, _) = fixture(2);
    assert_eq!(fail(&breaker, true), None);
    assert_eq!(fail(&breaker, false), None);
    assert_eq!(breaker.state(), BreakerState::Closed);
    assert_eq!(breaker.record_success(breaker.admit().unwrap().0), None);
    assert_eq!(fail(&breaker, true), None);
    assert_eq!(fail(&breaker, false), None);
    assert_eq!(fail(&breaker, true), Some(BreakerTransition::Opened));
    assert!(breaker.admit().is_none());

    let clock = Arc::new(ManualClock::new());
    let breaker = DbCircuitBreaker::with_clock(1, Duration::ZERO, clock).unwrap();
    assert_eq!(fail(&breaker, true), Some(BreakerTransition::Opened));
    assert_eq!(breaker.state(), BreakerState::HalfOpen);
    assert_eq!(
        breaker.admit().unwrap().1,
        Some(BreakerTransition::HalfOpen)
    );
}

#[test]
fn expiry_reads_probe_refusal_abandonment_and_fresh_interval() {
    let (breaker, clock) = fixture(1);
    assert_eq!(fail(&breaker, true), Some(BreakerTransition::Opened));
    clock.advance(INTERVAL.checked_sub(Duration::from_nanos(1)).unwrap());
    assert_eq!(breaker.state(), BreakerState::Open);
    assert!(breaker.admit().is_none());
    clock.advance(Duration::from_nanos(1));
    for _ in 0..10 {
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
    }
    let (probe, transition) = breaker.admit().unwrap();
    assert_eq!(transition, Some(BreakerTransition::HalfOpen));
    assert!(breaker.clone().admit().is_none());
    drop(probe);
    let (probe, transition) = breaker.admit().unwrap();
    assert_eq!(transition, None);
    breaker.clone().record_cancelled(probe);
    let (probe, transition) = breaker.admit().unwrap();
    assert_eq!(transition, None);
    assert_eq!(breaker.record_failure(probe, false), None);
    let (probe, transition) = breaker.admit().unwrap();
    assert_eq!(transition, None);
    assert_eq!(
        breaker.record_failure(probe, true),
        Some(BreakerTransition::Opened)
    );
    assert!(breaker.admit().is_none());
    clock.advance(INTERVAL);
    let (probe, transition) = breaker.admit().unwrap();
    assert_eq!(transition, Some(BreakerTransition::HalfOpen));
    assert_eq!(
        breaker.clone().record_success(probe),
        Some(BreakerTransition::Closed)
    );
    assert_eq!(breaker.state(), BreakerState::Closed);
}

#[test]
fn stale_settlements_before_and_after_recovery_and_wrong_owner() {
    for success in [false, true] {
        for recovered in [false, true] {
            let (breaker, clock) = fixture(1);
            let stale = breaker.admit().unwrap().0;
            assert_eq!(fail(&breaker, true), Some(BreakerTransition::Opened));
            if recovered {
                clock.advance(INTERVAL);
                let probe = breaker.admit().unwrap().0;
                assert_eq!(
                    breaker.record_success(probe),
                    Some(BreakerTransition::Closed)
                );
            }
            let transition = if success {
                breaker.record_success(stale)
            } else {
                breaker.record_failure(stale, true)
            };
            assert_eq!(transition, None);
            assert_eq!(
                breaker.state(),
                if recovered {
                    BreakerState::Closed
                } else {
                    BreakerState::Open
                }
            );
        }
    }
    for settlement in 0..3 {
        let (owner, clock) = fixture(1);
        let (other, _) = fixture(1);
        let _ = fail(&owner, true);
        clock.advance(INTERVAL);
        let probe = owner.admit().unwrap().0;
        match settlement {
            0 => assert_eq!(other.record_success(probe), None),
            1 => assert_eq!(other.record_failure(probe, true), None),
            _ => other.record_cancelled(probe),
        }
        let (probe, transition) = owner.admit().unwrap();
        assert_eq!(transition, None);
        assert_eq!(owner.record_success(probe), Some(BreakerTransition::Closed));
        assert_eq!(other.state(), BreakerState::Closed);
    }
}

#[test]
fn concurrent_clones_admit_exactly_one_probe() {
    let (breaker, clock) = fixture(1);
    let _ = fail(&breaker, true);
    clock.advance(INTERVAL);
    let barrier = Arc::new(Barrier::new(9));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let breaker = breaker.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let admission = breaker.admit();
                // Keep the winning guard alive until all contenders have tried.
                barrier.wait();
                admission
            })
        })
        .collect();
    barrier.wait();
    barrier.wait();
    let admissions: Vec<_> = threads
        .into_iter()
        .filter_map(|t| t.join().unwrap())
        .collect();
    assert_eq!(admissions.len(), 1);
    assert_eq!(admissions[0].1, Some(BreakerTransition::HalfOpen));
}

#[test]
fn reentrant_clock_never_runs_under_breaker_lock() {
    let (done, received) = mpsc::channel();
    std::thread::spawn(move || {
        // The hook settles a guard issued by this breaker, acquiring its mutex.
        struct SettlementClock {
            pending: Mutex<Option<(DbCircuitBreaker, neotales_dbapi_resilience::BreakerGuard)>>,
            callbacks: AtomicUsize,
        }
        impl Clock for SettlementClock {
            fn now(&self) -> Instant {
                let pending = self.pending.lock().unwrap().take();
                if let Some((breaker, guard)) = pending {
                    self.callbacks.fetch_add(1, Ordering::SeqCst);
                    let _ = breaker.record_success(guard);
                }
                Instant::now()
            }
        }
        let clock = Arc::new(SettlementClock {
            pending: Mutex::new(None),
            callbacks: AtomicUsize::new(0),
        });
        let breaker = DbCircuitBreaker::with_clock(1, INTERVAL, clock.clone()).unwrap();
        for method in 0..3 {
            let guard = breaker.admit().unwrap().0;
            let reentrant = breaker.admit().unwrap().0;
            *clock.pending.lock().unwrap() = Some((breaker.clone(), reentrant));
            match method {
                0 => {
                    let _ = breaker.state();
                }
                1 => {
                    drop(breaker.admit());
                }
                _ => {
                    let _ = breaker.record_failure(guard, true);
                    continue;
                }
            }
            drop(guard);
        }
        done.send(clock.callbacks.load(Ordering::SeqCst)).unwrap();
    });
    let callbacks = received
        .recv_timeout(Duration::from_secs(3))
        .expect("clock callback deadlocked");
    assert_eq!(callbacks, 3);
}

#[test]
fn guard_and_clone_are_send_static_across_await() {
    fn send_static<T: Send + 'static>(_: T) {}
    let (breaker, _) = fixture(1);
    let guard = breaker.admit().unwrap().0;
    send_static(async move {
        std::future::ready(()).await;
        let _ = breaker.record_success(guard);
    });
}
