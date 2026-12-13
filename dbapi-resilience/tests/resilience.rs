//! Integration tests for `neotales-dbapi-resilience` error classification, pool retries,
//! circuit breaking, bulkheads, and transaction replay.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[cfg(feature = "tokio")]
use neotales_dbapi::PolicyPool;
use neotales_dbapi::{
    Capabilities, DbError, DbFuture, Dialect, DriverCode, ErrorKind, Pool, QueryOptions, Reader,
    Row, Session, SqlState, Transaction, TxOptions,
};
use neotales_dbapi_resilience::{
    AsyncRuntime, BreakerState, Bulkhead, DbCircuitBreaker, DbResiliencePolicy, Delay,
    DriverRuleSet, ErrorClassifier, FailureDisposition, ManualClock, RateLimiter, ResilienceEvent,
    ResilientPool, ResilientPoolExt, RetryContext, RetryPolicy,
};

#[derive(Clone)]
enum StepOutcome {
    Ok(u64),
    Err(DbError),
}

struct ScriptedState {
    acquire_outcomes: VecDeque<Result<(), DbError>>,
    execute_outcomes: VecDeque<StepOutcome>,
    begin_outcomes: VecDeque<Result<(), DbError>>,
    tx_exec_outcomes: VecDeque<StepOutcome>,
    commit_outcomes: VecDeque<Result<(), DbError>>,
    acquire_calls: AtomicUsize,
    execute_calls: AtomicUsize,
    tx_begin_calls: AtomicUsize,
    tx_exec_calls: AtomicUsize,
    commit_calls: AtomicUsize,
    rollback_calls: AtomicUsize,
}

struct MockPool {
    state: Arc<Mutex<ScriptedState>>,
    driver: &'static str,
    dialect: Option<Dialect>,
}

impl MockPool {
    fn new(driver: &'static str, dialect: Option<Dialect>) -> (Self, Arc<Mutex<ScriptedState>>) {
        let shared = Arc::new(Mutex::new(ScriptedState {
            acquire_outcomes: VecDeque::new(),
            execute_outcomes: VecDeque::new(),
            begin_outcomes: VecDeque::new(),
            tx_exec_outcomes: VecDeque::new(),
            commit_outcomes: VecDeque::new(),
            acquire_calls: AtomicUsize::new(0),
            execute_calls: AtomicUsize::new(0),
            tx_begin_calls: AtomicUsize::new(0),
            tx_exec_calls: AtomicUsize::new(0),
            commit_calls: AtomicUsize::new(0),
            rollback_calls: AtomicUsize::new(0),
        }));
        let pool = Self {
            state: Arc::clone(&shared),
            driver,
            dialect,
        };
        (pool, shared)
    }
}

struct EmptyReader;
impl Reader for EmptyReader {
    fn next_row_async(&mut self) -> DbFuture<'_, Option<Row>> {
        Box::pin(async { Ok(None) })
    }
    fn has_next_set_async(&mut self) -> DbFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn finish_async(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

struct CaptureOptions(Arc<Mutex<Vec<usize>>>);
impl CaptureOptions {
    fn capture(&self, options: &QueryOptions) {
        if let neotales_dbapi::Value::Text(text) = options.parameters[0].value() {
            self.0.lock().unwrap().push(text.as_ptr() as usize);
        }
    }
}
impl Pool for CaptureOptions {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }
    fn execute_async<'a>(&'a self, _: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.capture(&options);
        Box::pin(async { Ok(1) })
    }
    fn fetch_async<'a>(
        &'a self,
        _: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.capture(&options);
        Box::pin(async { Ok(Box::new(EmptyReader) as Box<dyn Reader>) })
    }
}

#[tokio::test]
async fn single_attempt_moves_large_payload_while_retry_paths_keep_replayable_copy() {
    for retry in [false, true] {
        for fetch in [false, true] {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let policy =
                DbResiliencePolicy::new(RetryPolicy::new(2, Delay::fixed(Duration::ZERO)).unwrap());
            let pool = ResilientPool::new(CaptureOptions(captured.clone()), policy);
            let mut options = QueryOptions::new()
                .bind_text("x".repeat(1_048_576))
                .replay_safe();
            if !retry {
                options.retry = neotales_dbapi::RetrySetting::Off;
            }
            let neotales_dbapi::Value::Text(text) = options.parameters[0].value() else {
                panic!("text")
            };
            let original = text.as_ptr() as usize;
            if fetch {
                pool.fetch_async("SELECT ?", options).await.unwrap();
            } else {
                pool.execute_async("SELECT ?", options).await.unwrap();
            }
            let pointers = captured.lock().unwrap();
            assert_eq!(pointers.len(), 1);
            assert_eq!(pointers[0] == original, !retry);
        }
    }
}

struct MockSession {
    state: Arc<Mutex<ScriptedState>>,
    driver: &'static str,
    dialect: Option<Dialect>,
}

struct MockTx {
    state: Arc<Mutex<ScriptedState>>,
    driver: &'static str,
    dialect: Option<Dialect>,
}

impl Pool for MockPool {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            transactions: true,
            isolation_level: false,
            read_only_transactions: false,
            trusted_scripts: false,
        }
    }

    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn driver_name(&self) -> Option<&'static str> {
        Some(self.driver)
    }

    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        let state = Arc::clone(&self.state);
        let driver = self.driver;
        let dialect = self.dialect;
        Box::pin(async move {
            let next = {
                let mut guard = state.lock().unwrap();
                guard.acquire_calls.fetch_add(1, Ordering::Relaxed);
                guard.acquire_outcomes.pop_front().unwrap_or(Ok(()))
            };
            next?;
            Ok(Box::new(MockSession {
                state,
                driver,
                dialect,
            }) as Box<dyn Session>)
        })
    }

    fn execute_async<'a>(&'a self, _sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let next = {
                let mut guard = state.lock().unwrap();
                guard.execute_calls.fetch_add(1, Ordering::Relaxed);
                guard
                    .execute_outcomes
                    .pop_front()
                    .unwrap_or(StepOutcome::Ok(1))
            };
            match next {
                StepOutcome::Ok(rows) => Ok(rows),
                StepOutcome::Err(err) => Err(err),
            }
        })
    }
}

impl Session for MockSession {
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn driver_name(&self) -> Option<&'static str> {
        Some(self.driver)
    }

    fn execute_async<'a>(&'a mut self, _sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let next = {
                let mut guard = state.lock().unwrap();
                guard.execute_calls.fetch_add(1, Ordering::Relaxed);
                guard
                    .execute_outcomes
                    .pop_front()
                    .unwrap_or(StepOutcome::Ok(1))
            };
            match next {
                StepOutcome::Ok(rows) => Ok(rows),
                StepOutcome::Err(err) => Err(err),
            }
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyReader) as Box<dyn Reader + 'a>) })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn begin_async<'a>(
        &'a mut self,
        _options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let state = Arc::clone(&self.state);
        let driver = self.driver;
        let dialect = self.dialect;
        Box::pin(async move {
            let next = {
                let mut guard = state.lock().unwrap();
                guard.tx_begin_calls.fetch_add(1, Ordering::Relaxed);
                guard.begin_outcomes.pop_front().unwrap_or(Ok(()))
            };
            next?;
            Ok(Box::new(MockTx {
                state,
                driver,
                dialect,
            }) as Box<dyn Transaction<'a> + 'a>)
        })
    }
}

impl<'session> Transaction<'session> for MockTx {
    fn dialect(&self) -> Option<Dialect> {
        self.dialect
    }

    fn driver_name(&self) -> Option<&'static str> {
        Some(self.driver)
    }

    fn execute_async<'a>(&'a mut self, _sql: &'a str, _options: QueryOptions) -> DbFuture<'a, u64> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let next = {
                let mut guard = state.lock().unwrap();
                guard.tx_exec_calls.fetch_add(1, Ordering::Relaxed);
                guard
                    .tx_exec_outcomes
                    .pop_front()
                    .unwrap_or(StepOutcome::Ok(1))
            };
            match next {
                StepOutcome::Ok(rows) => Ok(rows),
                StepOutcome::Err(err) => Err(err),
            }
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyReader) as Box<dyn Reader + 'a>) })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _sql: &'a str,
        _options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut guard = state.lock().unwrap();
            guard.commit_calls.fetch_add(1, Ordering::Relaxed);
            guard.commit_outcomes.pop_front().unwrap_or(Ok(()))
        })
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let guard = state.lock().unwrap();
            guard.rollback_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn savepoint_async<'tx>(&'tx mut self, _name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async { Ok(()) })
    }

    fn release_savepoint_async<'tx>(&'tx mut self, _name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async { Ok(()) })
    }

    fn rollback_to_savepoint_async<'tx>(&'tx mut self, _name: &'tx str) -> DbFuture<'tx, ()> {
        Box::pin(async { Ok(()) })
    }
}

fn mssql_err(kind: ErrorKind, code: i64) -> DbError {
    DbError::new(kind)
        .with_driver("mssql")
        .with_numeric_code(code)
}

fn immediate_policy(attempts: u32) -> DbResiliencePolicy {
    DbResiliencePolicy::new(RetryPolicy::new(attempts, Delay::fixed(Duration::ZERO)).unwrap())
        .runtime(AsyncRuntime::immediate_for_tests())
}

#[tokio::test]
async fn cancellation_and_deadline_during_backoff_never_dispatch_again() {
    use std::{
        future::{Future, poll_fn},
        sync::atomic::AtomicBool,
        task::{Context, Poll, Waker},
    };
    for timeout in [false, true] {
        let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
        let expired = Arc::new(AtomicBool::new(false));
        let sleeps = Arc::new(AtomicUsize::new(0));
        let sleep_count = sleeps.clone();
        let timer_expired = expired.clone();
        let runtime = AsyncRuntime::new(
            move |_| {
                sleep_count.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::pending())
            },
            || 0,
            cancellation.clone(),
        )
        .with_timer(move |_| {
            let expired = timer_expired.clone();
            Box::pin(poll_fn(move |_| {
                if expired.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        });
        let breaker = DbCircuitBreaker::new(1, Duration::from_secs(10)).unwrap();
        let bulkhead = Bulkhead::new(1, 0);
        let policy = immediate_policy(3)
            .runtime(runtime)
            .total_timeout(Duration::from_secs(10))
            .breaker(breaker.clone())
            .bulkhead(bulkhead.clone());
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        state
            .lock()
            .unwrap()
            .execute_outcomes
            .push_back(StepOutcome::Err(mssql_err(ErrorKind::Unavailable, 40613)));
        let pool = mock.with_resilience(policy);
        let mut future = std::pin::pin!(
            pool.execute_async("UPDATE t SET x = 1", QueryOptions::new().replay_safe())
        );
        let mut cx = Context::from_waker(Waker::noop());
        // Drive through the retry engine's yielding checkpoint into the pending backoff.
        for _ in 0..10 {
            assert!(future.as_mut().poll(&mut cx).is_pending());
            if sleeps.load(Ordering::SeqCst) != 0 {
                break;
            }
        }
        assert_eq!(sleeps.load(Ordering::SeqCst), 1);
        if timeout {
            expired.store(true, Ordering::SeqCst);
        } else {
            cancellation.cancel();
        }
        let error = tokio::time::timeout(Duration::from_secs(1), future)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.kind(),
            if timeout {
                ErrorKind::Timeout
            } else {
                ErrorKind::Cancelled
            }
        );
        assert_eq!(
            state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            breaker.state(),
            if timeout {
                BreakerState::Open
            } else {
                BreakerState::Closed
            }
        );
        assert!(bulkhead.try_acquire().is_some());
    }
}

#[tokio::test]
async fn bulkhead_and_limiter_refusals_release_probe_without_duplicate_transition() {
    for rate_limited in [false, true] {
        let clock = Arc::new(ManualClock::new());
        let breaker =
            DbCircuitBreaker::with_clock(1, Duration::from_secs(10), clock.clone()).unwrap();
        let _ = breaker.record_failure(breaker.admit().unwrap().0, true);
        clock.advance(Duration::from_secs(10));
        let bulkhead = Bulkhead::new(1, 0);
        let held = bulkhead.try_acquire().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = events.clone();
        let mut policy = immediate_policy(3)
            .breaker(breaker.clone())
            .on_event(Arc::new(move |event| captured.lock().unwrap().push(event)));
        policy = if rate_limited {
            policy.rate_limiter(RateLimiter::fixed_window(0, Duration::from_secs(10)).unwrap())
        } else {
            policy.bulkhead(bulkhead)
        };
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        let pool = mock.with_resilience(policy);
        for _ in 0..2 {
            assert_eq!(
                pool.acquire_async().await.err().unwrap().kind(),
                ErrorKind::Busy
            );
        }
        assert_eq!(
            state.lock().unwrap().acquire_calls.load(Ordering::Relaxed),
            0
        );
        drop(held);
        let (probe, transition) = breaker.admit().expect("refusal must release probe");
        assert_eq!(transition, None);
        assert_eq!(
            breaker.record_success(probe),
            Some(neotales_dbapi_resilience::BreakerTransition::Closed)
        );
        let events = events.lock().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, ResilienceEvent::BreakerHalfOpen))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(
                    e,
                    ResilienceEvent::BulkheadRejected { .. } | ResilienceEvent::RateLimited { .. }
                ))
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn one_final_settlement_across_pool_and_transaction_retries() {
    for transaction in [false, true] {
        for succeeds in [false, true] {
            let breaker = DbCircuitBreaker::new(2, Duration::from_secs(10)).unwrap();
            // One preceding failure: settling even one intermediate retry would open this breaker.
            let _ = breaker.record_failure(breaker.admit().unwrap().0, true);
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            let outage = mssql_err(ErrorKind::Unavailable, 40613);
            {
                let mut s = state.lock().unwrap();
                let outcomes = if transaction {
                    &mut s.tx_exec_outcomes
                } else {
                    &mut s.execute_outcomes
                };
                outcomes.extend([StepOutcome::Err(outage), StepOutcome::Err(outage)]);
                outcomes.push_back(if succeeds {
                    StepOutcome::Ok(42)
                } else {
                    StepOutcome::Err(outage)
                });
            }
            let events = Arc::new(Mutex::new(Vec::new()));
            let captured = events.clone();
            let policy = immediate_policy(3)
                .breaker(breaker.clone())
                .on_event(Arc::new(move |event| captured.lock().unwrap().push(event)));
            let result = if transaction {
                mock.run_tx_resilient(&policy, TxOptions::default(), |tx| {
                    Box::pin(async move {
                        tx.execute_async("UPDATE t SET x = 1", QueryOptions::new())
                            .await
                    })
                })
                .await
            } else {
                mock.with_resilience(policy)
                    .execute_async("UPDATE t SET x = 1", QueryOptions::new().replay_safe())
                    .await
            };
            assert_eq!(result.is_ok(), succeeds);
            assert_eq!(
                breaker.state(),
                if succeeds {
                    BreakerState::Closed
                } else {
                    BreakerState::Open
                }
            );
            let s = state.lock().unwrap();
            let calls = if transaction {
                &s.tx_exec_calls
            } else {
                &s.execute_calls
            };
            assert_eq!(calls.load(Ordering::Relaxed), 3);
            let events = events.lock().unwrap();
            assert_eq!(
                events
                    .iter()
                    .filter(|e| matches!(e, ResilienceEvent::BreakerOpened))
                    .count(),
                usize::from(!succeeds)
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|e| matches!(e, ResilienceEvent::AttemptFailed { .. }))
                    .count(),
                // The final budget-exhausting error is not passed to the retry classifier.
                2
            );
        }
    }
}

#[tokio::test]
async fn unsafe_writes_and_unknown_effects_are_never_retried() {
    for kind in [
        ErrorKind::Unavailable,
        ErrorKind::WriteOutcomeUnknown,
        ErrorKind::CommitOutcomeUnknown,
    ] {
        for replay_safe in [false, true] {
            if kind == ErrorKind::Unavailable && replay_safe {
                continue;
            }
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            state
                .lock()
                .unwrap()
                .execute_outcomes
                .push_back(StepOutcome::Err(mssql_err(kind, 40143)));
            let pool = mock.with_resilience(immediate_policy(3));
            let options = if replay_safe {
                QueryOptions::new().replay_safe()
            } else {
                QueryOptions::new()
            };
            assert_eq!(
                pool.execute_async("UPDATE t SET x = x + 1", options)
                    .await
                    .unwrap_err()
                    .kind(),
                kind
            );
            assert_eq!(
                state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
                1
            );
        }
    }
}

#[test]
fn reentrant_panicking_observer_is_isolated_with_bounded_watchdog() {
    let (done, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            let clock = Arc::new(ManualClock::new());
            let breaker =
                DbCircuitBreaker::with_clock(1, Duration::from_secs(10), clock.clone()).unwrap();
            let observed_breaker = breaker.clone();
            let events = Arc::new(Mutex::new(Vec::new()));
            let captured = events.clone();
            let policy = immediate_policy(1)
                .breaker(breaker.clone())
                .on_event(Arc::new(move |event| {
                    // Reentrant reads and admission would deadlock if callbacks ran under the mutex.
                    let state = observed_breaker.state();
                    drop(observed_breaker.admit());
                    captured.lock().unwrap().push((event, state));
                    panic!("observer failure must not escape");
                }));
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            state
                .lock()
                .unwrap()
                .execute_outcomes
                .push_back(StepOutcome::Err(mssql_err(ErrorKind::Unavailable, 40613)));
            let pool = mock.with_resilience(policy);
            let first = pool
                .execute_async("UPDATE t SET x = 1", QueryOptions::new())
                .await
                .unwrap_err()
                .kind();
            let rejected = pool
                .execute_async("UPDATE t SET x = 1", QueryOptions::new())
                .await
                .unwrap_err()
                .kind();
            clock.advance(Duration::from_secs(10));
            let recovered = pool
                .execute_async("UPDATE t SET x = 1", QueryOptions::new())
                .await;
            let captured = events.lock().unwrap().clone();
            (first, rejected, recovered, breaker.state(), captured)
        });
        done.send(result).unwrap();
    });
    let (first, rejected, recovered, state, events) = received
        .recv_timeout(Duration::from_secs(3))
        .expect("observer deadlocked");
    assert_eq!(first, ErrorKind::Unavailable);
    assert_eq!(rejected, ErrorKind::Unavailable);
    assert_eq!(recovered.unwrap(), 1);
    assert_eq!(state, BreakerState::Closed);
    for expected in [
        ResilienceEvent::BreakerOpened,
        ResilienceEvent::BreakerHalfOpen,
        ResilienceEvent::BreakerClosed,
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|(event, _)| *event == expected)
                .count(),
            1
        );
    }
    assert_eq!(
        events
            .iter()
            .filter(|(event, _)| matches!(event, ResilienceEvent::BreakerRejected { .. }))
            .count(),
        1
    );
    // A one-attempt policy has no classifier callback / AttemptFailed event.
    assert_eq!(events.len(), 4);
}

#[test]
fn pool_and_transaction_futures_are_send_static_across_await() {
    fn send_static<T: Send + 'static>(_: T) {}
    let (mock, _) = MockPool::new("mssql", Some(Dialect::Mssql));
    let pool = mock.with_resilience(immediate_policy(3));
    send_static(async move {
        std::future::ready(()).await;
        let _ = pool.acquire_async().await;
        let _ = pool
            .execute_async("UPDATE t SET x = 1", QueryOptions::new())
            .await;
        let _ = pool.fetch_async("SELECT 1", QueryOptions::new()).await;
        let _ = pool
            .run_tx_resilient(&immediate_policy(3), TxOptions::default(), |tx| {
                Box::pin(async move {
                    tx.execute_async("UPDATE t SET x = 1", QueryOptions::new())
                        .await
                })
            })
            .await;
    });
}

#[tokio::test]
async fn azure_sql_serverless_40613_retries_acquire_and_recovers() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    {
        let mut s = state.lock().unwrap();
        s.acquire_outcomes
            .push_back(Err(mssql_err(ErrorKind::Unavailable, 40613)));
        s.acquire_outcomes
            .push_back(Err(mssql_err(ErrorKind::Unavailable, 40613)));
        s.acquire_outcomes.push_back(Ok(()));
    }

    let events = Arc::new(Mutex::new(Vec::new()));
    let observer_events = Arc::clone(&events);
    let policy = DbResiliencePolicy::azure_sql_serverless()
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(DbCircuitBreaker::new(3, Duration::from_secs(30)).unwrap())
        .on_event(Arc::new(move |ev| observer_events.lock().unwrap().push(ev)));
    let pool = mock.with_resilience(policy);

    let session = pool
        .acquire_async()
        .await
        .expect("acquire should recover on 3rd try");
    drop(session);

    let s = state.lock().unwrap();
    assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 3);
    assert_eq!(pool.breaker_state(), Some(BreakerState::Closed));

    let captured = events.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert!(matches!(
        captured[0],
        ResilienceEvent::AttemptFailed {
            context: RetryContext::Acquire,
            kind: ErrorKind::Unavailable,
            driver: Some("mssql"),
            will_retry: true,
            ..
        }
    ));
}

#[tokio::test]
async fn azure_sql_authentication_or_firewall_fails_fast_without_breaker_trip() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    {
        let mut s = state.lock().unwrap();
        s.acquire_outcomes
            .push_back(Err(mssql_err(ErrorKind::Authentication, 40615)));
        s.acquire_outcomes
            .push_back(Err(mssql_err(ErrorKind::Authentication, 18456)));
    }

    let policy = DbResiliencePolicy::azure_sql()
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(DbCircuitBreaker::new(1, Duration::from_secs(30)).unwrap());
    let pool = mock.with_resilience(policy);

    let err1 = pool.acquire_async().await.err().unwrap();
    assert_eq!(err1.kind(), ErrorKind::Authentication);
    assert_eq!(err1.numeric_code(), Some(40615));
    // Must not retry and must NOT trip the circuit breaker (threshold=1).
    assert_eq!(pool.breaker_state(), Some(BreakerState::Closed));
    let err2 = pool.acquire_async().await.err().unwrap();
    assert_eq!(err2.numeric_code(), Some(18456));
    assert_eq!(
        state.lock().unwrap().acquire_calls.load(Ordering::Relaxed),
        2
    );
}

#[tokio::test]
async fn transaction_replays_on_deadlock_without_tripping_breaker() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    {
        let mut s = state.lock().unwrap();
        s.tx_exec_outcomes
            .push_back(StepOutcome::Err(mssql_err(ErrorKind::Busy, 1205)));
        s.tx_exec_outcomes.push_back(StepOutcome::Ok(42));
    }

    let breaker = DbCircuitBreaker::new(1, Duration::from_secs(10)).unwrap();
    let policy = DbResiliencePolicy::azure_sql()
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(breaker.clone());

    let updated = mock
        .run_tx_resilient(&policy, TxOptions::default(), |tx| {
            Box::pin(async move {
                tx.execute_async("UPDATE x SET y = 1", QueryOptions::new())
                    .await
            })
        })
        .await
        .expect("transaction should succeed after deadlock replay");

    assert_eq!(updated, 42);
    assert_eq!(breaker.state(), BreakerState::Closed);
    let s = state.lock().unwrap();
    assert_eq!(s.tx_begin_calls.load(Ordering::Relaxed), 2);
    assert_eq!(s.tx_exec_calls.load(Ordering::Relaxed), 2);
    assert_eq!(s.rollback_calls.load(Ordering::Relaxed), 1);
    assert_eq!(s.commit_calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn commit_outcome_unknown_is_never_retried_and_trips_breaker() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    {
        let mut s = state.lock().unwrap();
        s.commit_outcomes
            .push_back(Err(mssql_err(ErrorKind::CommitOutcomeUnknown, 40197)));
    }

    let breaker = DbCircuitBreaker::new(1, Duration::from_secs(30)).unwrap();
    let policy = DbResiliencePolicy::azure_sql()
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(breaker.clone());

    let err = mock
        .run_tx_resilient(&policy, TxOptions::default(), |tx| {
            Box::pin(async move {
                tx.execute_async("UPDATE x SET y = 1", QueryOptions::new())
                    .await
            })
        })
        .await
        .expect_err("unknown commit outcome must fail immediately");

    assert_eq!(err.kind(), ErrorKind::CommitOutcomeUnknown);
    assert_eq!(breaker.state(), BreakerState::Open);
    assert_eq!(
        state.lock().unwrap().commit_calls.load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn polling_expired_state_never_suppresses_half_open_event() {
    for polls in 0..=3 {
        let clock = Arc::new(ManualClock::new());
        let breaker =
            DbCircuitBreaker::with_clock(1, Duration::from_secs(10), clock.clone()).unwrap();
        let (guard, _) = breaker.admit().unwrap();
        let _ = breaker.record_failure(guard, true);
        clock.advance(Duration::from_secs(10));
        for _ in 0..polls {
            assert_eq!(breaker.state(), BreakerState::HalfOpen);
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let observer = events.clone();
        let policy =
            DbResiliencePolicy::new(RetryPolicy::new(1, Delay::fixed(Duration::ZERO)).unwrap())
                .breaker(breaker)
                .on_event(Arc::new(move |event| observer.lock().unwrap().push(event)));
        let (mock, _) = MockPool::new("sqlite", Some(Dialect::Sqlite));
        let pool = ResilientPool::new(mock, policy);
        pool.execute_async("SELECT 1", QueryOptions::new())
            .await
            .unwrap();
        pool.execute_async("SELECT 1", QueryOptions::new())
            .await
            .unwrap();
        assert_eq!(
            events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| matches!(event, ResilienceEvent::BreakerHalfOpen))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn circuit_breaker_opens_and_recovers_after_break_interval() {
    let clock = Arc::new(ManualClock::new());
    let breaker = DbCircuitBreaker::with_clock(
        2,
        Duration::from_secs(10),
        Arc::clone(&clock) as Arc<dyn neotales_dbapi_resilience::Clock>,
    )
    .unwrap();

    let (mock, state) = MockPool::new("postgres", Some(Dialect::Postgres));
    let outage = DbError::new(ErrorKind::Unavailable)
        .with_driver("postgres")
        .with_sqlstate(SqlState::from_ascii("57P01").unwrap());
    {
        let mut s = state.lock().unwrap();
        s.execute_outcomes.push_back(StepOutcome::Err(outage));
        s.execute_outcomes.push_back(StepOutcome::Err(outage));
        s.execute_outcomes.push_back(StepOutcome::Ok(7));
    }

    let retry = RetryPolicy::new(1, Delay::fixed(Duration::ZERO)).unwrap();
    let policy = DbResiliencePolicy::new(retry)
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(breaker);
    let pool = ResilientPool::new(mock, policy);

    let opts = QueryOptions::new().replay_safe();
    assert_eq!(
        pool.execute_async("SELECT 1", opts.clone())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(pool.breaker_state(), Some(BreakerState::Closed));

    assert_eq!(
        pool.execute_async("SELECT 1", opts.clone())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(pool.breaker_state(), Some(BreakerState::Open));

    // Rejected immediately without touching MockPool.
    let rejected = pool
        .execute_async("SELECT 1", opts.clone())
        .await
        .unwrap_err();
    assert_eq!(rejected.kind(), ErrorKind::Unavailable);
    assert_eq!(rejected.driver(), Some("postgres"));
    assert_eq!(
        rejected.driver_code(),
        DriverCode::from_ascii("CIRCUIT_OPEN")
    );
    assert_eq!(
        state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
        2
    );

    // Advance past break_for -> HalfOpen probe succeeds -> Closed.
    clock.advance(Duration::from_secs(10));
    assert_eq!(pool.breaker_state(), Some(BreakerState::HalfOpen));
    assert_eq!(pool.execute_async("SELECT 1", opts).await.unwrap(), 7);
    assert_eq!(pool.breaker_state(), Some(BreakerState::Closed));
}

#[tokio::test]
async fn bulkhead_rejects_excess_concurrency_with_symbolic_code() {
    let (mock, _) = MockPool::new("sqlite", Some(Dialect::Sqlite));
    let retry = RetryPolicy::new(1, Delay::fixed(Duration::ZERO)).unwrap();
    let bulkhead = Bulkhead::new(1, 0);
    // Hold the sole permit externally so the next pool call rejects cleanly.
    let held_permit = bulkhead.try_acquire().expect("first permit");

    let policy = DbResiliencePolicy::new(retry)
        .runtime(AsyncRuntime::immediate_for_tests())
        .bulkhead(bulkhead);
    let pool = ResilientPool::new(mock, policy);

    let err = pool.acquire_async().await.err().unwrap();
    assert_eq!(err.kind(), ErrorKind::Busy);
    assert_eq!(err.driver(), Some("sqlite"));
    assert_eq!(err.driver_code(), DriverCode::from_ascii("BULKHEAD_FULL"));
    drop(held_permit);
}

#[test]
fn custom_driver_string_and_sqlstate_rules_work() {
    let rules = DriverRuleSet::default_all()
        .with_retryable_numeric_code("custom-db", 9001, true)
        .with_permanent_numeric_code("custom-db", 9002)
        .with_retryable_sqlstate("custom-db", "57P01", true);

    let transient_custom = DbError::new(ErrorKind::Server)
        .with_driver("CUSTOM-DB")
        .with_numeric_code(9001);
    assert_eq!(
        rules.classify(transient_custom, RetryContext::IdempotentWrite),
        FailureDisposition::Retryable {
            trips_breaker: true
        }
    );

    let permanent_custom = DbError::new(ErrorKind::Connection)
        .with_driver("custom-db")
        .with_numeric_code(9002);
    assert_eq!(
        rules.classify(permanent_custom, RetryContext::Acquire),
        FailureDisposition::Permanent {
            trips_breaker: false
        }
    );

    let sqlstate_custom = DbError::new(ErrorKind::Server)
        .with_driver("custom-db")
        .with_sqlstate(SqlState::from_ascii("57P01").unwrap());
    assert_eq!(
        rules.classify(sqlstate_custom, RetryContext::Read),
        FailureDisposition::Retryable {
            trips_breaker: true
        }
    );

    // NonIdempotentWrite never retries Connection drops even when Read would.
    let net_drop = DbError::new(ErrorKind::Unavailable)
        .with_driver("mssql")
        .with_numeric_code(40143);
    assert_eq!(
        rules.classify(net_drop, RetryContext::NonIdempotentWrite),
        FailureDisposition::Permanent {
            trips_breaker: true
        }
    );
    assert_eq!(
        rules.classify(net_drop, RetryContext::IdempotentWrite),
        FailureDisposition::Retryable {
            trips_breaker: true
        }
    );
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn to_dbapi_pool_policy_wires_core_policy_pool_with_tokio_runtime() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    {
        let mut s = state.lock().unwrap();
        s.execute_outcomes
            .push_back(StepOutcome::Err(mssql_err(ErrorKind::Unavailable, 40613)));
        s.execute_outcomes.push_back(StepOutcome::Ok(9));
    }

    let retry = RetryPolicy::new(3, Delay::fixed(Duration::from_millis(1))).unwrap();
    let policy = DbResiliencePolicy::new(retry).total_timeout(Duration::from_secs(5));
    let policy_pool = PolicyPool::new(mock, policy.to_dbapi_pool_policy());

    let updated = policy_pool
        .execute_async("UPDATE t SET x = 1", QueryOptions::new().replay_safe())
        .await
        .expect("PolicyPool should retry ErrorKind::Unavailable via tokio_retry_runtime");
    assert_eq!(updated, 9);
    assert_eq!(
        state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
        2
    );
}

#[tokio::test]
async fn fetch_all_async_routes_through_resilient_fetch_path() {
    let (mock, _) = MockPool::new("mssql", Some(Dialect::Mssql));
    let retry = RetryPolicy::new(1, Delay::fixed(Duration::ZERO)).unwrap();
    let breaker = DbCircuitBreaker::new(1, Duration::from_secs(30)).unwrap();
    // Trip the breaker via an open probe failure, then verify fetch_all_async is rejected.
    let (guard, _) = breaker.admit().unwrap();
    let _ = breaker.record_failure(guard, true);

    let policy = DbResiliencePolicy::new(retry)
        .runtime(AsyncRuntime::immediate_for_tests())
        .breaker(breaker);
    let pool = ResilientPool::new(mock, policy);

    let err = pool
        .fetch_all_async("SELECT 1", QueryOptions::new())
        .await
        .expect_err("open breaker must reject fetch_all_async");
    assert_eq!(err.kind(), ErrorKind::Unavailable);
    assert_eq!(err.driver(), Some("mssql"));
    assert_eq!(err.driver_code(), DriverCode::from_ascii("CIRCUIT_OPEN"));
}
