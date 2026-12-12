//! Lock ownership contract under deterministic failure, cancellation and panic.

use neotales_dbapi::{
    BufferedReader, Capabilities, DbError, DbFuture, DbType, Dialect, DiscardableSession,
    ErrorKind, PolicyPool, Pool, PoolPolicy, QueryOptions, Reader, RetrySetting, Row, Session,
    Transaction, TxOptions, Value,
    advisory::{AdvisoryLock, LockError},
};
use std::{
    future::{Future, pending},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Pool,
    Acquire,
    Begin,
    Work,
    Commit,
    Rollback,
    Release,
}

struct State {
    dialect: Dialect,
    discardable: bool,
    fail: Vec<Step>,
    pause: Option<Step>,
    acquire_value: Value,
    release_value: Value,
    malformed: bool,
    calls: Vec<Step>,
    discarded: usize,
    drops: usize,
    active: bool,
}

#[derive(Clone)]
struct FakePool(Arc<Mutex<State>>);

impl FakePool {
    fn new(dialect: Dialect) -> Self {
        Self(Arc::new(Mutex::new(State {
            dialect,
            discardable: true,
            fail: vec![],
            pause: None,
            acquire_value: Value::I64(1),
            release_value: Value::I64(1),
            malformed: false,
            calls: vec![],
            discarded: 0,
            drops: 0,
            active: false,
        })))
    }
}

async fn step(state: &Arc<Mutex<State>>, step: Step) -> Result<(), DbError> {
    let (pause, fail) = {
        let mut state = state.lock().unwrap();
        state.calls.push(step);
        (state.pause == Some(step), state.fail.contains(&step))
    };
    if pause {
        pending::<()>().await;
    }
    if fail {
        Err(DbError::new(if step == Step::Commit {
            ErrorKind::CommitOutcomeUnknown
        } else if step == Step::Work {
            ErrorKind::Constraint
        } else {
            ErrorKind::Connection
        }))
    } else {
        Ok(())
    }
}

fn run<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("unexpected pending fake operation"),
    }
}

impl Pool for FakePool {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    fn dialect(&self) -> Option<Dialect> {
        Some(self.0.lock().unwrap().dialect)
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        Box::pin(async move {
            step(&self.0, Step::Pool).await?;
            Ok(Box::new(FakeSession(self.0.clone())) as Box<dyn Session>)
        })
    }
}

struct FakeSession(Arc<Mutex<State>>);
impl Drop for FakeSession {
    fn drop(&mut self) {
        self.0.lock().unwrap().drops += 1;
    }
}
impl DiscardableSession for FakeSession {
    fn discard(&mut self) {
        let mut state = self.0.lock().unwrap();
        state.discarded += 1;
        state.active = false;
    }
}

impl Session for FakeSession {
    fn dialect(&self) -> Option<Dialect> {
        Some(self.0.lock().unwrap().dialect)
    }
    fn as_discardable(&mut self) -> Option<&mut dyn DiscardableSession> {
        if self.0.lock().unwrap().discardable {
            Some(self)
        } else {
            None
        }
    }
    fn execute_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
        Box::pin(async {
            step(&self.0, Step::Work).await?;
            Ok(1)
        })
    }
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            assert_eq!(options.retry, RetrySetting::Off);
            let acquire = sql == "SELECT GET_LOCK(?, ?)";
            assert!(acquire || sql == "SELECT RELEASE_LOCK(?)");
            assert_eq!(
                options.parameters[0].value(),
                &Value::Text("stable-lock".into())
            );
            if acquire {
                assert_eq!(options.parameters[1].value(), &Value::I64(3));
                self.0.lock().unwrap().active = true;
            }
            step(
                &self.0,
                if acquire {
                    Step::Acquire
                } else {
                    Step::Release
                },
            )
            .await?;
            let row = {
                let mut state = self.0.lock().unwrap();
                let value = if acquire {
                    state.acquire_value.clone()
                } else {
                    state.release_value.clone()
                };
                if value == Value::I64(0) || (!acquire && value == Value::I64(1)) {
                    state.active = false;
                }
                let mut values = vec![("result".into(), value)];
                if state.malformed {
                    values.push(("extra".into(), Value::I64(1)));
                }
                Row::new(values)?
            };
            Ok(Box::new(BufferedReader::new(vec![row])) as Box<dyn Reader>)
        })
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async { panic!("no trusted script") })
    }
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        Box::pin(async {
            step(&self.0, Step::Begin).await?;
            Ok(Box::new(FakeTx {
                session: self,
                done: false,
            }) as Box<dyn Transaction<'a>>)
        })
    }
    fn begin_app_locked_async<'a>(
        &'a mut self,
        resource: &'a str,
        timeout: Duration,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        assert_eq!(resource, "stable-lock");
        assert_eq!(timeout, Duration::from_secs(3));
        self.begin_async(options)
    }
}

struct FakeTx<'a> {
    session: &'a mut FakeSession,
    done: bool,
}
impl Drop for FakeTx<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.session.discard();
        }
    }
}
impl<'s> Transaction<'s> for FakeTx<'s> {
    fn dialect(&self) -> Option<Dialect> {
        Session::dialect(self.session)
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.session.execute_async(sql, options)
    }
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        Box::pin(async move {
            assert_eq!(
                sql,
                "SELECT 1::bigint FROM (SELECT pg_catalog.pg_advisory_xact_lock(?1)) AS l"
            );
            assert_eq!(options.parameters[0].value(), &Value::I64(42));
            assert_eq!(
                options.resolved_timeout(neotales_dbapi::PoolDefaults::default()),
                Some(Duration::from_secs(3))
            );
            assert_eq!(options.retry, RetrySetting::Off);
            step(&self.session.0, Step::Acquire).await?;
            Ok(Box::new(BufferedReader::new(vec![Row::new(vec![(
                "ok".into(),
                Value::I64(1),
            )])?])) as Box<dyn Reader>)
        })
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        Box::pin(async { panic!("no script") })
    }
    fn commit_async(mut self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            step(&self.session.0, Step::Commit).await?;
            self.done = true;
            Ok(())
        })
    }
    fn rollback_async(mut self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            step(&self.session.0, Step::Rollback).await?;
            self.done = true;
            Ok(())
        })
    }
}

fn lock() -> AdvisoryLock {
    AdvisoryLock::new("stable-lock", 42, Duration::from_secs(3)).unwrap()
}

#[test]
fn validates_identity_timeout_and_redacts_debug() {
    for name in ["", "a\0b", &"x".repeat(65), &"é".repeat(33)] {
        assert!(AdvisoryLock::new(name, 1, Duration::from_secs(1)).is_err());
    }
    for duration in [
        Duration::ZERO,
        Duration::from_millis(1500),
        Duration::from_secs(2_147_484),
    ] {
        assert!(AdvisoryLock::new("valid", 1, duration).is_err());
    }
    assert!(AdvisoryLock::new("é".repeat(32), 1, Duration::from_secs(2_147_483)).is_ok());
    assert!(!format!("{:?}", lock()).contains("stable-lock"));
}

#[test]
fn mysql_success_and_policy_forwarding_release_exactly_once() {
    for dialect in [Dialect::MySql, Dialect::MariaDb] {
        let pool = FakePool::new(dialect);
        let policy = PolicyPool::new(pool.clone(), PoolPolicy::default());
        assert_eq!(
            run(lock().session(&policy, |session| Box::pin(async move {
                session.execute_async("work", QueryOptions::new()).await
            })))
            .unwrap(),
            1
        );
        assert_eq!(
            pool.0.lock().unwrap().calls,
            [Step::Pool, Step::Acquire, Step::Work, Step::Release]
        );
        assert_eq!(pool.0.lock().unwrap().discarded, 0);
        assert!(!pool.0.lock().unwrap().active);
        run(lock().transaction(&policy, TxOptions::default(), |tx| {
            Box::pin(async move { tx.execute_async("work", QueryOptions::new()).await })
        }))
        .unwrap();
        assert_eq!(pool.0.lock().unwrap().discarded, 0);
    }
}

#[test]
fn failures_collect_primary_rollback_and_release_without_replay() {
    for failure in [
        Step::Pool,
        Step::Acquire,
        Step::Begin,
        Step::Work,
        Step::Commit,
        Step::Release,
    ] {
        let pool = FakePool::new(Dialect::MySql);
        pool.0.lock().unwrap().fail = vec![failure];
        let result = run(lock().transaction(&pool, TxOptions::default(), |tx| {
            Box::pin(async move { tx.execute_async("work", QueryOptions::new()).await })
        }));
        if failure == Step::Release {
            assert!(matches!(result, Err(LockError::ReleaseAfterSuccess(_))));
        } else {
            let Err(LockError::Failed { primary, .. }) = result else {
                panic!("missing primary")
            };
            assert_eq!(
                primary.kind(),
                if failure == Step::Commit {
                    ErrorKind::CommitOutcomeUnknown
                } else if failure == Step::Work {
                    ErrorKind::Constraint
                } else {
                    ErrorKind::Connection
                }
            );
        }
        let state = pool.0.lock().unwrap();
        assert_eq!(
            state
                .calls
                .iter()
                .filter(|step| **step == Step::Work)
                .count(),
            usize::from(![Step::Pool, Step::Acquire, Step::Begin].contains(&failure))
        );
        assert_eq!(
            state.calls.contains(&Step::Release),
            ![Step::Pool, Step::Acquire].contains(&failure)
        );
        assert!(!state.active);
        if [Step::Acquire, Step::Release].contains(&failure) {
            assert!(state.discarded > 0);
        }
    }
    let pool = FakePool::new(Dialect::MariaDb);
    pool.0.lock().unwrap().fail = vec![Step::Work, Step::Rollback, Step::Release];
    let Err(error @ LockError::Failed { .. }) =
        run(lock().transaction(&pool, TxOptions::default(), |tx| {
            Box::pin(async move { tx.execute_async("work", QueryOptions::new()).await })
        }))
    else {
        panic!("expected combined failure")
    };
    assert!(std::error::Error::source(&error).is_some());
    let LockError::Failed {
        primary,
        rollback,
        release,
    } = error
    else {
        unreachable!()
    };
    assert_eq!(primary.kind(), ErrorKind::Constraint);
    assert!(rollback.is_some());
    assert!(release.is_some());
    assert!(pool.0.lock().unwrap().discarded > 0);
}

#[test]
fn malformed_acquire_and_release_never_recycle_an_uncertain_lease() {
    for value in [
        Value::I64(0),
        Value::Null(DbType::I64),
        Value::Text("1".into()),
        Value::I64(-1),
    ] {
        let pool = FakePool::new(Dialect::MySql);
        pool.0.lock().unwrap().acquire_value = value.clone();
        let Err(LockError::Failed { primary, .. }) =
            run(lock().session(&pool, |_| Box::pin(async { Ok(()) })))
        else {
            panic!("expected acquire rejection");
        };
        assert_eq!(
            primary.kind(),
            if value == Value::I64(0) {
                ErrorKind::Timeout
            } else {
                ErrorKind::Decode
            }
        );
        assert_eq!(
            pool.0.lock().unwrap().discarded,
            usize::from(value != Value::I64(0))
        );
        let pool = FakePool::new(Dialect::MySql);
        pool.0.lock().unwrap().release_value = value;
        assert!(matches!(
            run(lock().session(&pool, |_| Box::pin(async { Ok(()) }))),
            Err(LockError::ReleaseAfterSuccess(_))
        ));
        assert_eq!(pool.0.lock().unwrap().discarded, 1);
    }
    let pool = FakePool::new(Dialect::MySql);
    pool.0.lock().unwrap().malformed = true;
    assert!(run(lock().session(&pool, |_| Box::pin(async { Ok(()) }))).is_err());
    assert_eq!(pool.0.lock().unwrap().discarded, 1);
}

#[test]
fn cancelling_every_await_after_arming_discards_before_lease_drop() {
    for pause in [
        Step::Acquire,
        Step::Begin,
        Step::Work,
        Step::Commit,
        Step::Rollback,
        Step::Release,
    ] {
        let pool = FakePool::new(Dialect::MySql);
        pool.0.lock().unwrap().pause = Some(pause);
        if pause == Step::Rollback {
            pool.0.lock().unwrap().fail = vec![Step::Work];
        }
        let lock = lock();
        let mut future = Box::pin(lock.transaction(&pool, TxOptions::default(), |tx| {
            Box::pin(async move { tx.execute_async("work", QueryOptions::new()).await })
        }));
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(future);
        let state = pool.0.lock().unwrap();
        assert!(state.discarded >= 1, "{pause:?}");
        assert_eq!(state.drops, 1);
        assert!(!state.active);
    }
    let pool = FakePool::new(Dialect::MariaDb);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ =
            run(lock().session::<(), _>(&pool, |_| Box::pin(async { panic!("callback panic") })));
    }));
    assert!(panic.is_err());
    assert_eq!(pool.0.lock().unwrap().discarded, 1);

    let pool = FakePool::new(Dialect::MySql);
    pool.0.lock().unwrap().pause = Some(Step::Pool);
    let lock = lock();
    let mut future = Box::pin(lock.session(&pool, |_| Box::pin(async { Ok(()) })));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(future);
    let state = pool.0.lock().unwrap();
    assert_eq!(state.discarded, 0);
    assert_eq!(state.drops, 0);
}

#[test]
fn session_primary_and_release_failure_remain_independent() {
    let pool = FakePool::new(Dialect::MySql);
    pool.0.lock().unwrap().fail = vec![Step::Work, Step::Release];
    let Err(error) = run(lock().session(&pool, |session| {
        Box::pin(async move { session.execute_async("work", QueryOptions::new()).await })
    })) else {
        panic!("expected failure")
    };
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<DbError>()
            .unwrap()
            .kind(),
        ErrorKind::Constraint
    );
    assert!(
        matches!(error, LockError::Failed { primary, rollback: None, release: Some(_) }
        if primary.kind() == ErrorKind::Constraint)
    );
    assert_eq!(pool.0.lock().unwrap().discarded, 1);
}

#[test]
fn provider_modes_fail_closed_and_transaction_locks_use_the_right_boundary() {
    for dialect in [Dialect::Postgres, Dialect::Mssql] {
        let pool = FakePool::new(dialect);
        assert!(run(lock().session(&pool, |_| Box::pin(async { Ok(()) }))).is_err());
        assert!(pool.0.lock().unwrap().calls.is_empty());
        let policy = PolicyPool::new(pool.clone(), PoolPolicy::default());
        run(lock().transaction(&policy, TxOptions::default(), |_| {
            Box::pin(async { Ok(()) })
        }))
        .unwrap();
        let state = pool.0.lock().unwrap();
        assert_eq!(
            state.calls.contains(&Step::Acquire),
            dialect == Dialect::Postgres
        );
        assert!(!state.calls.contains(&Step::Release));
        assert!(state.calls.contains(&Step::Commit));
    }
    let pool = FakePool::new(Dialect::Postgres);
    pool.0.lock().unwrap().fail = vec![Step::Acquire, Step::Rollback];
    assert!(matches!(
        run(lock().transaction(&pool, TxOptions::default(), |_| Box::pin(async { Ok(()) }))),
        Err(LockError::Failed {
            rollback: Some(_),
            release: None,
            ..
        })
    ));
    for dialect in [
        Dialect::Sqlite,
        Dialect::LibSql,
        Dialect::D1,
        Dialect::ClickHouse,
    ] {
        let pool = FakePool::new(dialect);
        assert!(
            run(lock().transaction(&pool, TxOptions::default(), |_| Box::pin(async { Ok(()) })))
                .is_err()
        );
        assert!(pool.0.lock().unwrap().calls.is_empty());
    }
    let pool = FakePool::new(Dialect::MySql);
    pool.0.lock().unwrap().discardable = false;
    assert!(run(lock().session(&pool, |_| Box::pin(async { Ok(()) }))).is_err());
    assert!(!pool.0.lock().unwrap().calls.contains(&Step::Acquire));
}
