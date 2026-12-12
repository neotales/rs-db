//! Detailed transaction lifecycle failures through public pool/session entry points.
use neotales_dbapi::{
    DbError, DbFuture, ErrorKind, Pool, PoolQueryExt, QueryOptions, Reader, Session,
    SessionQueryExt, Transaction, TransactionError, TxOptions,
};
use std::{
    future::Future,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

fn run<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("fixture yielded"),
    }
}
#[derive(Default)]
struct State {
    acquire: Option<DbError>,
    begin: Option<DbError>,
    commit: Option<DbError>,
    rollback: Option<DbError>,
    commits: usize,
    rollbacks: usize,
    acquisitions: usize,
}
struct TestPool(Arc<Mutex<State>>);
struct TestSession(Arc<Mutex<State>>);
struct TestTx(Arc<Mutex<State>>);
impl Pool for TestPool {
    fn capabilities(&self) -> neotales_dbapi::Capabilities {
        neotales_dbapi::Capabilities::default()
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            {
                let mut state = state.lock().unwrap();
                state.acquisitions += 1;
                if let Some(err) = state.acquire {
                    return Err(err);
                }
            }
            Ok(Box::new(TestSession(state)) as Box<dyn Session>)
        })
    }
}
macro_rules! unused_operations {
    () => {
        fn execute_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
            unreachable!()
        }
        fn fetch_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
            unreachable!()
        }
        fn execute_trusted_script_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, ()> {
            unreachable!()
        }
    };
}
impl Session for TestSession {
    unused_operations!();
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        let state = Arc::clone(&self.0);
        Box::pin(async move {
            if let Some(err) = state.lock().unwrap().begin {
                return Err(err);
            }
            Ok(Box::new(TestTx(state)) as Box<dyn Transaction<'a>>)
        })
    }
}
impl<'s> Transaction<'s> for TestTx {
    unused_operations!();
    fn commit_async(self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            state.commits += 1;
            state.commit.map_or(Ok(()), Err)
        })
    }
    fn rollback_async(self: Box<Self>) -> DbFuture<'s, ()> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            state.rollbacks += 1;
            state.rollback.map_or(Ok(()), Err)
        })
    }
}
#[test]
fn work_error_and_rollback_failure_are_retained_and_debug_redacts_domain_data() {
    let state = Arc::new(Mutex::new(State {
        rollback: Some(DbError::new(ErrorKind::Connection)),
        ..Default::default()
    }));
    let pool = TestPool(Arc::clone(&state));
    let error = run(pool.try_transaction(TxOptions::default(), async |_| {
        Err::<(), _>("PRIVATE DOMAIN DATA")
    }))
    .unwrap_err();
    assert!(!format!("{error:?} {error}").contains("PRIVATE"));
    assert!(
        matches!(error, TransactionError::Work { source: "PRIVATE DOMAIN DATA", rollback: Some(err) } if err.kind() == ErrorKind::Connection)
    );
    assert_eq!(state.lock().unwrap().commits, 0);
    assert_eq!(state.lock().unwrap().rollbacks, 1);
    assert_eq!(state.lock().unwrap().acquisitions, 1);
}
#[test]
fn acquisition_begin_and_commit_stages_never_run_rollback() {
    for stage in ["acquire", "begin", "commit"] {
        let mut initial = State::default();
        let failure = DbError::new(if stage == "commit" {
            ErrorKind::CommitOutcomeUnknown
        } else {
            ErrorKind::Connection
        });
        match stage {
            "acquire" => initial.acquire = Some(failure),
            "begin" => initial.begin = Some(failure),
            _ => initial.commit = Some(failure),
        }
        let state = Arc::new(Mutex::new(initial));
        let pool = TestPool(Arc::clone(&state));
        let pool: &dyn Pool = &pool;
        let error = run(pool.try_transaction(TxOptions::default(), async |_| Ok::<_, String>(7)))
            .unwrap_err();
        match stage {
            "acquire" => assert!(matches!(error, TransactionError::Acquire(_))),
            "begin" => assert!(matches!(error, TransactionError::Begin(_))),
            _ => {
                assert!(matches!(error, TransactionError::Commit(_)));
                assert!(error.is_outcome_unknown());
            }
        }
        assert_eq!(state.lock().unwrap().rollbacks, 0);
        assert_eq!(state.lock().unwrap().acquisitions, 1);
    }
}
#[test]
fn concrete_and_dynamic_sessions_preserve_domain_errors_and_old_transaction_inference() {
    let state = Arc::new(Mutex::new(State::default()));
    let mut session = TestSession(Arc::clone(&state));
    assert_eq!(
        run(session.try_transaction(TxOptions::default(), async |_| Ok::<_, String>(7))).unwrap(),
        7
    );
    let session: &mut dyn Session = &mut session;
    let error =
        run(session.try_transaction(TxOptions::default(), async |_| Err::<(), _>("domain")))
            .unwrap_err();
    assert_eq!(error.into_source(), Some("domain"));
    run(session.transaction(TxOptions::default(), async |_| Ok(()))).unwrap();
    assert_eq!(state.lock().unwrap().commits, 2);
    assert_eq!(state.lock().unwrap().rollbacks, 1);
}
