//! Integration tests for `neotales-dbapi-resilience` error classification, pool retries,
//! circuit breaking, bulkheads, and transaction replay.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    Pending,
    Controlled(Arc<AtomicBool>),
}

async fn controlled_ready(flag: Arc<AtomicBool>) {
    std::future::poll_fn(move |_| {
        if flag.load(Ordering::SeqCst) {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
}

// Independent pending switches let tests interrupt different lifecycle stages.
#[allow(clippy::struct_excessive_bools)]
struct ScriptedState {
    acquire_outcomes: VecDeque<Result<(), DbError>>,
    execute_outcomes: VecDeque<StepOutcome>,
    begin_outcomes: VecDeque<Result<(), DbError>>,
    tx_exec_outcomes: VecDeque<StepOutcome>,
    commit_outcomes: VecDeque<Result<(), DbError>>,
    rollback_outcomes: VecDeque<Result<(), DbError>>,
    acquire_calls: AtomicUsize,
    execute_calls: AtomicUsize,
    tx_begin_calls: AtomicUsize,
    tx_exec_calls: AtomicUsize,
    commit_calls: AtomicUsize,
    rollback_calls: AtomicUsize,
    pending_commit: bool,
    controlled_commit: Option<Arc<AtomicBool>>,
    pending_acquire: bool,
    pending_rollback: bool,
    fetch_rows: Option<Vec<Row>>,
    pending_read: bool,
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
            rollback_outcomes: VecDeque::new(),
            acquire_calls: AtomicUsize::new(0),
            execute_calls: AtomicUsize::new(0),
            tx_begin_calls: AtomicUsize::new(0),
            tx_exec_calls: AtomicUsize::new(0),
            commit_calls: AtomicUsize::new(0),
            rollback_calls: AtomicUsize::new(0),
            pending_commit: false,
            controlled_commit: None,
            pending_acquire: false,
            pending_rollback: false,
            fetch_rows: None,
            pending_read: false,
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
struct PendingReader;
impl Reader for PendingReader {
    fn next_row_async(&mut self) -> DbFuture<'_, Option<Row>> {
        Box::pin(std::future::pending())
    }
    fn has_next_set_async(&mut self) -> DbFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn finish_async(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}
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
        let captured = self.0.clone();
        Box::pin(async move { Ok(Box::new(CaptureOptions(captured)) as Box<dyn Session>) })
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

impl Session for CaptureOptions {
    fn execute_async<'a>(&'a mut self, _: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.capture(&options);
        Box::pin(async { Ok(1) })
    }
    fn fetch_async<'a>(
        &'a mut self,
        _: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.capture(&options);
        Box::pin(async { Ok(Box::new(EmptyReader) as Box<dyn Reader>) })
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
    }
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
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
        Capabilities::default()
            .with_transactions(true)
            .with_isolation_level(false)
            .with_read_only_transactions(false)
            .with_trusted_scripts(false)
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
            let pending = state.lock().unwrap().pending_acquire;
            if pending {
                state
                    .lock()
                    .unwrap()
                    .acquire_calls
                    .fetch_add(1, Ordering::Relaxed);
                std::future::pending::<()>().await;
            }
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
                StepOutcome::Pending => std::future::pending().await,
                StepOutcome::Controlled(flag) => {
                    controlled_ready(flag).await;
                    Ok(1)
                }
            }
        })
    }

    fn fetch_async<'a>(
        &'a self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            self.execute_async(sql, options).await?;
            if self.state.lock().unwrap().pending_read {
                return Ok(Box::new(PendingReader) as Box<dyn Reader>);
            }
            Ok(Box::new(EmptyReader) as Box<dyn Reader>)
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
                StepOutcome::Pending => std::future::pending().await,
                StepOutcome::Controlled(flag) => {
                    controlled_ready(flag).await;
                    Ok(1)
                }
            }
        })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            self.execute_async(sql, options).await?;
            if self.state.lock().unwrap().pending_read {
                return Ok(Box::new(PendingReader) as Box<dyn Reader>);
            }
            if let Some(rows) = self.state.lock().unwrap().fetch_rows.take() {
                return Ok(Box::new(neotales_dbapi::BufferedReader::new(rows)) as Box<dyn Reader>);
            }
            Ok(Box::new(EmptyReader) as Box<dyn Reader + 'a>)
        })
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
                StepOutcome::Pending => std::future::pending().await,
                StepOutcome::Controlled(flag) => {
                    controlled_ready(flag).await;
                    Ok(1)
                }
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
            let controlled = state.lock().unwrap().controlled_commit.clone();
            if let Some(flag) = controlled {
                state
                    .lock()
                    .unwrap()
                    .commit_calls
                    .fetch_add(1, Ordering::Relaxed);
                controlled_ready(flag).await;
                return Ok(());
            }
            let pending = state.lock().unwrap().pending_commit;
            if pending {
                state
                    .lock()
                    .unwrap()
                    .commit_calls
                    .fetch_add(1, Ordering::Relaxed);
                std::future::pending::<()>().await;
            }
            let mut guard = state.lock().unwrap();
            guard.commit_calls.fetch_add(1, Ordering::Relaxed);
            guard.commit_outcomes.pop_front().unwrap_or(Ok(()))
        })
    }

    fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let pending = state.lock().unwrap().pending_rollback;
            if pending {
                state
                    .lock()
                    .unwrap()
                    .rollback_calls
                    .fetch_add(1, Ordering::Relaxed);
                std::future::pending::<()>().await;
            }
            let mut guard = state.lock().unwrap();
            guard.rollback_calls.fetch_add(1, Ordering::Relaxed);
            guard.rollback_outcomes.pop_front().unwrap_or(Ok(()))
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

#[tokio::test]
async fn returned_unknown_survives_interrupted_rollback() {
    use std::{
        future::{Future, poll_fn},
        sync::atomic::AtomicBool,
        task::{Context, Poll, Waker},
    };
    for timeout in [false, true] {
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        state.lock().unwrap().pending_rollback = true;
        let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
        let expired = Arc::new(AtomicBool::new(false));
        let timer_flag = expired.clone();
        let runtime = AsyncRuntime::immediate_for_tests()
            .with_cancellation(cancellation.clone())
            .with_timer(move |_| {
                let flag = timer_flag.clone();
                Box::pin(poll_fn(move |_| {
                    if flag.load(Ordering::SeqCst) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }))
            });
        let policy = immediate_policy(3)
            .runtime(runtime)
            .total_timeout(Duration::from_secs(1))
            .classifier(Arc::new(AlwaysRetry));
        let mut future =
            std::pin::pin!(mock.run_tx_resilient(&policy, TxOptions::default(), |_| {
                Box::pin(async { Err::<(), _>(DbError::new(ErrorKind::CommitOutcomeUnknown)) })
            }));
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(
            state.lock().unwrap().rollback_calls.load(Ordering::Relaxed),
            1
        );
        if timeout {
            expired.store(true, Ordering::SeqCst);
        } else {
            cancellation.cancel();
        }
        assert_eq!(
            future.await.unwrap_err().kind(),
            ErrorKind::CommitOutcomeUnknown
        );
        let s = state.lock().unwrap();
        assert_eq!(s.tx_begin_calls.load(Ordering::Relaxed), 1);
        assert_eq!(s.commit_calls.load(Ordering::Relaxed), 0);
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

#[derive(Debug)]
struct AlwaysRetry;
impl ErrorClassifier for AlwaysRetry {
    fn classify(&self, error: DbError, _: RetryContext) -> FailureDisposition {
        // The safety fence must run before arbitrary user code, including at settlement.
        assert!(
            !error.is_outcome_unknown(),
            "unknown reached custom classifier"
        );
        FailureDisposition::retryable(true)
    }
}

#[tokio::test]
async fn custom_classifier_cannot_replay_unknown_effects() {
    for kind in [
        ErrorKind::WriteOutcomeUnknown,
        ErrorKind::CommitOutcomeUnknown,
    ] {
        for fetch in [false, true] {
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            state
                .lock()
                .unwrap()
                .execute_outcomes
                .push_back(StepOutcome::Err(DbError::new(kind)));
            let pool = mock.with_resilience(immediate_policy(3).classifier(Arc::new(AlwaysRetry)));
            let options = QueryOptions::new().replay_safe();
            let error = if fetch {
                pool.fetch_async("UPDATE t SET x = 1 RETURNING x", options)
                    .await
                    .err()
                    .unwrap()
            } else {
                pool.execute_async("UPDATE t SET x = 1", options)
                    .await
                    .unwrap_err()
            };
            assert_eq!(error.kind(), kind);
            assert_eq!(
                state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
                1
            );
        }
    }
}

#[tokio::test]
// One matrix keeps interruption stages and their settlement controls together.
#[allow(clippy::too_many_lines)]
async fn pending_dispatch_interruptions_preserve_uncertain_outcome() {
    use std::{
        future::{Future, poll_fn},
        sync::atomic::AtomicBool,
        task::{Context, Poll, Waker},
    };
    for stage in [
        "execute",
        "returning",
        "drain",
        "commit",
        "acquire",
        "checkout_execute",
        "checkout_fetch",
    ] {
        for timeout in [false, true] {
            let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
            let expired = Arc::new(AtomicBool::new(false));
            let timer_flag = expired.clone();
            let runtime = AsyncRuntime::immediate_for_tests()
                .with_cancellation(cancellation.clone())
                .with_timer(move |_| {
                    let flag = timer_flag.clone();
                    Box::pin(poll_fn(move |_| {
                        if flag.load(Ordering::SeqCst) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }))
                });
            let bulkhead = Bulkhead::new(1, 0);
            let breaker = DbCircuitBreaker::new(1, Duration::from_secs(10)).unwrap();
            let policy = immediate_policy(3)
                .runtime(runtime)
                .total_timeout(Duration::from_secs(1))
                .bulkhead(bulkhead.clone())
                .breaker(breaker.clone());
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            {
                let mut s = state.lock().unwrap();
                s.pending_acquire =
                    matches!(stage, "acquire" | "checkout_execute" | "checkout_fetch");
                s.pending_commit = stage == "commit";
                s.pending_read = stage == "drain";
                if stage == "execute" || stage == "returning" {
                    s.execute_outcomes.push_back(StepOutcome::Pending);
                }
            }
            let pool = ResilientPool::new(mock, policy.clone());
            let mut future: std::pin::Pin<Box<dyn Future<Output = ErrorKind> + '_>> = match stage {
                "execute" | "checkout_execute" => Box::pin(async {
                    pool.execute_async("UPDATE t SET x=1", QueryOptions::new().replay_safe())
                        .await
                        .unwrap_err()
                        .kind()
                }),
                "returning" | "checkout_fetch" | "drain" => Box::pin(async {
                    pool.fetch_async("UPDATE t SET x=1 RETURNING x", QueryOptions::new())
                        .await
                        .err()
                        .unwrap()
                        .kind()
                }),
                "commit" => Box::pin(async {
                    pool.inner()
                        .run_tx_resilient(&policy, TxOptions::default(), |_| {
                            Box::pin(async { Ok(1) })
                        })
                        .await
                        .unwrap_err()
                        .kind()
                }),
                _ => Box::pin(async { pool.acquire_async().await.err().unwrap().kind() }),
            };
            let mut cx = Context::from_waker(Waker::noop());
            assert!(future.as_mut().poll(&mut cx).is_pending(), "{stage}");
            if timeout {
                expired.store(true, Ordering::SeqCst);
            } else {
                cancellation.cancel();
            }
            let kind = tokio::time::timeout(Duration::from_secs(1), future)
                .await
                .unwrap();
            assert_eq!(
                kind,
                match stage {
                    "commit" => ErrorKind::CommitOutcomeUnknown,
                    "acquire" | "checkout_execute" | "checkout_fetch" if timeout =>
                        ErrorKind::Timeout,
                    "acquire" | "checkout_execute" | "checkout_fetch" => ErrorKind::Cancelled,
                    _ => ErrorKind::WriteOutcomeUnknown,
                },
                "{stage}, timeout={timeout}"
            );
            let s = state.lock().unwrap();
            assert_eq!(
                s.execute_calls.load(Ordering::Relaxed),
                usize::from(stage == "execute" || stage == "returning" || stage == "drain")
            );
            assert_eq!(
                s.commit_calls.load(Ordering::Relaxed),
                usize::from(stage == "commit")
            );
            assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 1);
            drop(s);
            assert!(bulkhead.try_acquire().is_some());
            assert_eq!(
                breaker.state(),
                if timeout {
                    BreakerState::Open
                } else {
                    BreakerState::Closed
                }
            );
        }
    }
}

#[tokio::test]
async fn ready_success_wins_concurrent_interruption_once() {
    use std::{
        future::{Future, poll_fn},
        task::{Context, Poll, Waker},
    };
    for stage in ["execute", "returning", "commit"] {
        for timeout in [false, true] {
            let ready = Arc::new(AtomicBool::new(false));
            let expired = Arc::new(AtomicBool::new(false));
            let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
            let timer_flag = expired.clone();
            let runtime = AsyncRuntime::immediate_for_tests()
                .with_cancellation(cancellation.clone())
                .with_timer(move |_| {
                    let flag = timer_flag.clone();
                    Box::pin(poll_fn(move |_| {
                        if flag.load(Ordering::SeqCst) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }))
                });
            let breaker = DbCircuitBreaker::new(2, Duration::from_secs(10)).unwrap();
            let _ = breaker.record_failure(breaker.admit().unwrap().0, true);
            let bulkhead = Bulkhead::new(1, 0);
            let policy = immediate_policy(3)
                .runtime(runtime)
                .total_timeout(Duration::from_secs(1))
                .breaker(breaker.clone())
                .bulkhead(bulkhead.clone());
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            {
                let mut s = state.lock().unwrap();
                if stage == "commit" {
                    s.controlled_commit = Some(ready.clone());
                } else {
                    s.execute_outcomes
                        .push_back(StepOutcome::Controlled(ready.clone()));
                }
            }
            let pool = ResilientPool::new(mock, policy.clone());
            let mut future: std::pin::Pin<Box<dyn Future<Output = Result<(), DbError>> + '_>> =
                match stage {
                    "execute" => Box::pin(async {
                        pool.execute_async("UPDATE t SET x=1", QueryOptions::new().replay_safe())
                            .await
                            .map(|_| ())
                    }),
                    "returning" => Box::pin(async {
                        pool.fetch_async(
                            "UPDATE t SET x=1 RETURNING x",
                            QueryOptions::new().replay_safe(),
                        )
                        .await
                        .map(|_| ())
                    }),
                    _ => Box::pin(async {
                        pool.inner()
                            .run_tx_resilient(&policy, TxOptions::default(), |_| {
                                Box::pin(async { Ok(()) })
                            })
                            .await
                    }),
                };
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            ready.store(true, Ordering::SeqCst);
            if timeout {
                expired.store(true, Ordering::SeqCst);
            } else {
                cancellation.cancel();
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(1), future)
                    .await
                    .unwrap()
                    .is_ok(),
                "{stage} timeout={timeout}"
            );
            let s = state.lock().unwrap();
            assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 1);
            assert_eq!(
                s.execute_calls.load(Ordering::Relaxed),
                usize::from(stage != "commit")
            );
            assert_eq!(
                s.commit_calls.load(Ordering::Relaxed),
                usize::from(stage == "commit")
            );
            drop(s);
            assert!(bulkhead.try_acquire().is_some());
            let _ = breaker.record_failure(breaker.admit().unwrap().0, true);
            assert_eq!(breaker.state(), BreakerState::Closed);
        }
    }
}

#[tokio::test]
async fn presets_retry_marked_select_and_explicit_whole_pool_fetch_assertion() {
    for preset in [
        DbResiliencePolicy::standard(),
        DbResiliencePolicy::azure_sql(),
        DbResiliencePolicy::azure_sql_serverless(),
        DbResiliencePolicy::sqlite_busy(),
    ] {
        for whole_pool in [false, true] {
            let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
            state
                .lock()
                .unwrap()
                .execute_outcomes
                .push_back(StepOutcome::Err(DbError::new(ErrorKind::Connection)));
            let policy = preset
                .clone()
                .runtime(AsyncRuntime::immediate_for_tests())
                .classifier(Arc::new(AlwaysRetry))
                .retry_fetches_by_default(whole_pool);
            let pool = mock.with_resilience(policy);
            let options = if whole_pool {
                QueryOptions::new()
            } else {
                QueryOptions::new().replay_safe()
            };
            assert!(pool.fetch_async("SELECT x FROM t", options).await.is_ok());
            let s = state.lock().unwrap();
            assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 2);
            assert_eq!(s.execute_calls.load(Ordering::Relaxed), 2);
        }
    }
}

#[tokio::test]
async fn presets_do_not_replay_unmarked_returning_and_retry_off_wins() {
    for preset in [
        DbResiliencePolicy::standard(),
        DbResiliencePolicy::azure_sql(),
        DbResiliencePolicy::azure_sql_serverless(),
        DbResiliencePolicy::sqlite_busy(),
    ] {
        for marked in [false, true] {
            for off in [false, true] {
                let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
                state
                    .lock()
                    .unwrap()
                    .execute_outcomes
                    .push_back(StepOutcome::Err(DbError::new(ErrorKind::Connection)));
                let policy = preset
                    .clone()
                    .runtime(AsyncRuntime::immediate_for_tests())
                    .classifier(Arc::new(AlwaysRetry));
                let pool = mock.with_resilience(policy);
                let mut options = QueryOptions::new();
                if marked {
                    options = options.replay_safe();
                }
                if off {
                    options.retry = neotales_dbapi::RetrySetting::Off;
                }
                let result = pool
                    .fetch_async("UPDATE t SET x=x+1 RETURNING x", options)
                    .await;
                assert_eq!(result.is_ok(), marked && !off);
                assert_eq!(
                    state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
                    if marked && !off { 2 } else { 1 }
                );
            }
        }
    }
}

#[tokio::test]
async fn unmarked_writes_retry_only_proven_checkout_refusals() {
    for fetch in [false, true] {
        for pre_dispatch in [false, true] {
            for enabled in [false, true] {
                let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
                let err = DbError::new(ErrorKind::Busy);
                if pre_dispatch {
                    state.lock().unwrap().acquire_outcomes.push_back(Err(err));
                } else {
                    state
                        .lock()
                        .unwrap()
                        .execute_outcomes
                        .push_back(StepOutcome::Err(err));
                }
                let pool = mock.with_resilience(
                    immediate_policy(3)
                        .classifier(Arc::new(AlwaysRetry))
                        .retry_pre_execution_writes(enabled),
                );
                let success = if fetch {
                    pool.fetch_async("UPDATE t SET x=x+1 RETURNING x", QueryOptions::new())
                        .await
                        .is_ok()
                } else {
                    pool.execute_async("UPDATE t SET x=x+1", QueryOptions::new())
                        .await
                        .is_ok()
                };
                assert_eq!(success, pre_dispatch && enabled);
                let s = state.lock().unwrap();
                assert_eq!(
                    s.acquire_calls.load(Ordering::Relaxed),
                    if pre_dispatch && enabled { 2 } else { 1 }
                );
                assert_eq!(
                    s.execute_calls.load(Ordering::Relaxed),
                    usize::from(!pre_dispatch || enabled)
                );
            }
        }
    }
}

#[tokio::test]
async fn session_fetch_is_drained_and_checked_against_the_batch_limit() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    state.lock().unwrap().fetch_rows = Some(vec![
        Row::new(vec![("x".into(), neotales_dbapi::Value::I64(1))]).unwrap(),
        Row::new(vec![("x".into(), neotales_dbapi::Value::I64(2))]).unwrap(),
    ]);
    let pool = mock.with_resilience(immediate_policy(1));
    let mut options = QueryOptions::new();
    options.limit =
        neotales_dbapi::LimitSetting::Set(neotales_dbapi::RowLimit::limit_rows(1).unwrap());
    assert_eq!(
        pool.fetch_async("SELECT x", options)
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::Overflow
    );
    assert_eq!(
        state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn custom_classifier_cannot_replay_unknown_transaction_commit() {
    for kind in [
        ErrorKind::WriteOutcomeUnknown,
        ErrorKind::CommitOutcomeUnknown,
    ] {
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        state
            .lock()
            .unwrap()
            .commit_outcomes
            .push_back(Err(DbError::new(kind)));
        let policy = immediate_policy(3).classifier(Arc::new(AlwaysRetry));
        let error = mock
            .run_tx_resilient(&policy, TxOptions::default(), |_| {
                Box::pin(async { Ok(()) })
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(
            state.lock().unwrap().commit_calls.load(Ordering::Relaxed),
            1
        );
    }
}

#[tokio::test]
async fn rollback_unknown_overrides_retryable_closure_error() {
    for kind in [
        ErrorKind::WriteOutcomeUnknown,
        ErrorKind::CommitOutcomeUnknown,
    ] {
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        state
            .lock()
            .unwrap()
            .rollback_outcomes
            .push_back(Err(DbError::new(kind)));
        let policy = immediate_policy(3).classifier(Arc::new(AlwaysRetry));
        let error = mock
            .run_tx_resilient(&policy, TxOptions::default(), |_| {
                Box::pin(async { Err::<(), _>(DbError::new(ErrorKind::Busy)) })
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind(), kind);
        let s = state.lock().unwrap();
        assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 1);
        assert_eq!(s.tx_begin_calls.load(Ordering::Relaxed), 1);
        assert_eq!(s.rollback_calls.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn connection_failure_on_rollback_is_unresolved() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    state
        .lock()
        .unwrap()
        .rollback_outcomes
        .push_back(Err(DbError::new(ErrorKind::Connection)));
    let breaker = DbCircuitBreaker::new(1, Duration::from_secs(10)).unwrap();
    let policy = immediate_policy(3)
        .classifier(Arc::new(AlwaysRetry))
        .breaker(breaker.clone());
    let error = mock
        .run_tx_resilient(&policy, TxOptions::default(), |_| {
            Box::pin(async { Err::<(), _>(DbError::new(ErrorKind::Busy)) })
        })
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WriteOutcomeUnknown);
    let state = state.lock().unwrap();
    assert_eq!(state.acquire_calls.load(Ordering::Relaxed), 1);
    assert_eq!(state.rollback_calls.load(Ordering::Relaxed), 1);
    assert_eq!(breaker.state(), BreakerState::Open);
}

#[derive(Debug)]
struct HiddenError(DbError);

impl From<DbError> for HiddenError {
    fn from(error: DbError) -> Self {
        Self(error)
    }
}

#[derive(Debug)]
struct NoClassification;

impl ErrorClassifier for NoClassification {
    fn classify(&self, _: DbError, _: RetryContext) -> FailureDisposition {
        panic!("recorded uncertainty must bypass the classifier");
    }
}

#[tokio::test]
async fn unresolved_transaction_is_not_replayed_when_extractor_hides_core_error() {
    for rollback_failure in [false, true] {
        let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
        if rollback_failure {
            state
                .lock()
                .unwrap()
                .rollback_outcomes
                .push_back(Err(DbError::new(ErrorKind::Connection)));
        } else {
            state
                .lock()
                .unwrap()
                .commit_outcomes
                .push_back(Err(DbError::new(ErrorKind::CommitOutcomeUnknown)));
        }
        let breaker = DbCircuitBreaker::new(1, Duration::from_secs(10)).unwrap();
        let bulkhead = Bulkhead::new(1, 0);
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = events.clone();
        let policy = immediate_policy(3)
            .classifier(Arc::new(NoClassification))
            .breaker(breaker.clone())
            .bulkhead(bulkhead.clone())
            .on_event(Arc::new(move |event| captured.lock().unwrap().push(event)));
        let error = mock
            .run_tx_resilient_with(
                &policy,
                TxOptions::default(),
                |_| Some(DbError::new(ErrorKind::Busy)),
                |_| {
                    Box::pin(async move {
                        if rollback_failure {
                            Err::<(), _>(HiddenError(DbError::new(ErrorKind::Busy)))
                        } else {
                            Ok(())
                        }
                    })
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.0.kind(),
            if rollback_failure {
                ErrorKind::WriteOutcomeUnknown
            } else {
                ErrorKind::CommitOutcomeUnknown
            }
        );
        let s = state.lock().unwrap();
        assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 1);
        assert_eq!(s.tx_begin_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            s.rollback_calls.load(Ordering::Relaxed),
            usize::from(rollback_failure)
        );
        assert_eq!(
            s.commit_calls.load(Ordering::Relaxed),
            usize::from(!rollback_failure)
        );
        drop(s);
        assert_eq!(breaker.state(), BreakerState::Open);
        assert!(bulkhead.try_acquire().is_some());
        let events = events.lock().unwrap();
        let failures: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                ResilienceEvent::AttemptFailed {
                    kind, will_retry, ..
                } => Some((*kind, *will_retry)),
                _ => None,
            })
            .collect();
        assert_eq!(failures, [(error.0.kind(), false)]);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, ResilienceEvent::BreakerOpened))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn confirmed_rollback_preserves_application_error() {
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    let error = mock
        .run_tx_resilient_with(
            &immediate_policy(1),
            TxOptions::default(),
            |_| None,
            |_| Box::pin(async { Err::<(), _>(HiddenError(DbError::new(ErrorKind::Constraint))) }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.0.kind(), ErrorKind::Constraint);
    assert_eq!(
        state.lock().unwrap().rollback_calls.load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn inner_policy_session_handles_explicit_telemetry_and_capture() {
    use neotales_dbapi::{PolicyPool, PoolPolicy, QuerySetting};
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    let events = Arc::new(Mutex::new(Vec::new()));
    let seen = events.clone();
    let hooks = Arc::new(AtomicUsize::new(0));
    let policy = PoolPolicy::new().with_observer(Some(Arc::new(move |event| {
        seen.lock()
            .unwrap()
            .push((event.operation, event.sql.clone()));
    })));
    let pool = PolicyPool::new(mock, policy).with_resilience(immediate_policy(1));
    for fetch in [false, true] {
        let hook_count = hooks.clone();
        let options = QueryOptions::new()
            .telemetry(QuerySetting::On)
            .sql_capture(QuerySetting::On)
            .sql_hook(Arc::new(move |_| {
                hook_count.fetch_add(1, Ordering::Relaxed);
                Some("redacted".into())
            }));
        if fetch {
            assert!(pool.fetch_async("SELECT x", options).await.is_ok());
        } else {
            assert!(
                pool.execute_async("UPDATE t SET x=1", options)
                    .await
                    .is_ok()
            );
        }
    }
    let s = state.lock().unwrap();
    assert_eq!(s.acquire_calls.load(Ordering::Relaxed), 2);
    assert_eq!(s.execute_calls.load(Ordering::Relaxed), 2);
    assert_eq!(hooks.load(Ordering::Relaxed), 2);
    assert_eq!(
        events.lock().unwrap().as_slice(),
        &[
            (
                neotales_dbapi::Operation::Execute,
                Some("redacted".to_string())
            ),
            (
                neotales_dbapi::Operation::Fetch,
                Some("redacted".to_string())
            ),
        ]
    );
}

struct CheckoutOnly;
impl Pool for CheckoutOnly {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn pool_checkout_interruption_is_not_a_dispatched_write() {
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
    let policy = immediate_policy(3)
        .runtime(AsyncRuntime::immediate_for_tests().with_cancellation(cancellation.clone()));
    let pool = CheckoutOnly.with_resilience(policy);
    let mut future = std::pin::pin!(pool.execute_async("UPDATE t SET x=1", QueryOptions::new()));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    cancellation.cancel();
    assert_eq!(future.await.unwrap_err().kind(), ErrorKind::Cancelled);
}

#[tokio::test]
async fn retry_intent_event_does_not_promise_another_dispatch() {
    let cancellation = Arc::new(neotales_dbapi_resilience::Cancellation::new());
    let observer_cancel = cancellation.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let capture = events.clone();
    let policy = immediate_policy(3)
        .runtime(AsyncRuntime::immediate_for_tests().with_cancellation(cancellation))
        .on_event(Arc::new(move |event| {
            capture.lock().unwrap().push(event);
            observer_cancel.cancel();
        }));
    let (mock, state) = MockPool::new("mssql", Some(Dialect::Mssql));
    state
        .lock()
        .unwrap()
        .execute_outcomes
        .push_back(StepOutcome::Err(mssql_err(ErrorKind::Unavailable, 40613)));
    let pool = mock.with_resilience(policy);
    assert_eq!(
        pool.execute_async("UPDATE t SET x=1", QueryOptions::new().replay_safe())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Cancelled
    );
    assert_eq!(
        state.lock().unwrap().execute_calls.load(Ordering::Relaxed),
        1
    );
    assert!(matches!(
        events.lock().unwrap().as_slice(),
        [ResilienceEvent::AttemptFailed {
            will_retry: true,
            ..
        }]
    ));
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
        FailureDisposition::retryable(true)
    );

    let permanent_custom = DbError::new(ErrorKind::Connection)
        .with_driver("custom-db")
        .with_numeric_code(9002);
    assert_eq!(
        rules.classify(permanent_custom, RetryContext::Acquire),
        FailureDisposition::permanent(false)
    );

    let sqlstate_custom = DbError::new(ErrorKind::Server)
        .with_driver("custom-db")
        .with_sqlstate(SqlState::from_ascii("57P01").unwrap());
    assert_eq!(
        rules.classify(sqlstate_custom, RetryContext::Read),
        FailureDisposition::retryable(true)
    );

    // NonIdempotentWrite never retries Connection drops even when Read would.
    let net_drop = DbError::new(ErrorKind::Unavailable)
        .with_driver("mssql")
        .with_numeric_code(40143);
    assert_eq!(
        rules.classify(net_drop, RetryContext::NonIdempotentWrite),
        FailureDisposition::permanent(true)
    );
    assert_eq!(
        rules.classify(net_drop, RetryContext::IdempotentWrite),
        FailureDisposition::retryable(true)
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
