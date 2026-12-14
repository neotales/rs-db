//! Foreign-key lease ownership under failures and cancellation.
use std::future::{Future, pending};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use neotales_dbapi::{DbError, Dialect, ErrorKind, QueryOptions, Row, TxOptions, Value};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    None,
    Begin,
    Work,
    WorkInvalidates,
    Rollback,
    RollbackPending,
    Commit,
    CommitInvalidates,
    Restore,
    Pending,
    OffPending,
    BeginPending,
    CommitPending,
    RestorePending,
    VerifyPending,
    Unsupported,
    OffFailure,
    VerifyFailure,
    VerifyFalse,
}

struct State {
    fk: bool,
    invalid: bool,
    fault: Fault,
    writes: usize,
    reads: usize,
}

struct Session(Arc<Mutex<State>>);
struct Tx(Arc<Mutex<State>>);

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
    }
}

macro_rules! suite {
    ($module:ident, $api:path) => {
        mod $module {
            use super::*;
            use api::SessionQueryExt as _;
            use $api as api;

            impl api::Session for Session {
                fn supports_schema_session_invalidation(&self) -> bool {
                    self.0.lock().unwrap().fault != Fault::Unsupported
                }
                fn invalidate_schema_session(&mut self) {
                    self.0.lock().unwrap().invalid = true;
                }
                fn dialect(&self) -> Option<Dialect> {
                    Some(Dialect::Sqlite)
                }
                fn execute_async<'a>(
                    &'a mut self,
                    sql: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, u64> {
                    Box::pin(async move {
                        let fault = self.0.lock().unwrap().fault;
                        if (sql.ends_with("off") && fault == Fault::OffPending)
                            || (sql.ends_with("on") && fault == Fault::RestorePending)
                        {
                            pending::<()>().await;
                        }
                        let mut s = self.0.lock().unwrap();
                        if s.invalid {
                            return Err(DbError::new(ErrorKind::Unsupported));
                        }
                        if sql.ends_with("off") {
                            s.fk = false;
                        }
                        if sql.ends_with("off") && s.fault == Fault::OffFailure {
                            return Err(DbError::new(ErrorKind::Connection).with_numeric_code(74));
                        }
                        if sql.ends_with("on") {
                            if s.fault == Fault::Restore {
                                return Err(
                                    DbError::new(ErrorKind::Connection).with_numeric_code(71)
                                );
                            }
                            s.fk = true;
                        }
                        Ok(0)
                    })
                }
                fn fetch_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, Box<dyn api::Reader + 'a>> {
                    Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
                }
                fn fetch_first_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, Option<Row>> {
                    Box::pin(async move {
                        let should_wait = {
                            let mut s = self.0.lock().unwrap();
                            s.reads += 1;
                            s.reads > 1 && s.fault == Fault::VerifyPending
                        };
                        if should_wait {
                            pending::<()>().await;
                        }
                        let s = self.0.lock().unwrap();
                        if s.invalid {
                            return Err(DbError::new(ErrorKind::Unsupported));
                        }
                        if s.reads > 1 && s.fault == Fault::VerifyFailure {
                            return Err(DbError::new(ErrorKind::Connection).with_numeric_code(75));
                        }
                        let fk = s.fk && !(s.reads > 1 && s.fault == Fault::VerifyFalse);
                        Ok(Some(
                            Row::new(vec![("foreign_keys".into(), Value::I64(i64::from(fk)))])
                                .unwrap(),
                        ))
                    })
                }
                fn execute_trusted_script_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, ()> {
                    Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
                }
                fn begin_async<'a>(
                    &'a mut self,
                    _: TxOptions,
                ) -> api::DbFuture<'a, Box<dyn api::Transaction<'a> + 'a>> {
                    Box::pin(async move {
                        if self.0.lock().unwrap().fault == Fault::BeginPending {
                            pending::<()>().await;
                        }
                        if self.0.lock().unwrap().fault == Fault::Begin {
                            return Err(DbError::new(ErrorKind::Connection));
                        }
                        Ok(Box::new(Tx(self.0.clone())) as Box<dyn api::Transaction<'a>>)
                    })
                }
            }

            impl<'s> api::Transaction<'s> for Tx {
                fn execute_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, u64> {
                    Box::pin(async move {
                        let fault = {
                            let mut state = self.0.lock().unwrap();
                            state.writes += 1;
                            if state.writes == 1 {
                                Fault::None
                            } else {
                                state.fault
                            }
                        };
                        if fault == Fault::Pending {
                            pending::<()>().await;
                        }
                        if matches!(
                            fault,
                            Fault::Work | Fault::Rollback | Fault::RollbackPending
                        ) {
                            return Err(DbError::new(ErrorKind::Constraint));
                        }
                        if fault == Fault::WorkInvalidates {
                            self.0.lock().unwrap().invalid = true;
                            return Err(DbError::new(ErrorKind::Constraint).with_numeric_code(76));
                        }
                        Ok(0)
                    })
                }
                fn fetch_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, Box<dyn api::Reader + 'a>> {
                    Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
                }
                fn fetch_all_async<'a>(
                    &'a mut self,
                    sql: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, Vec<Row>> {
                    Box::pin(async move {
                        if sql.contains("pragma_table_xinfo") {
                            return Ok(vec![
                                Row::new(vec![
                                    ("name".into(), Value::Text("value".into())),
                                    ("hidden".into(), Value::I64(0)),
                                ])
                                .unwrap(),
                            ]);
                        }
                        Ok(vec![])
                    })
                }
                fn fetch_first_async<'a>(
                    &'a mut self,
                    sql: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, Option<Row>> {
                    Box::pin(async move {
                        let value = if sql.starts_with("select sql from") {
                            Value::Text("create table items (value integer)".into())
                        } else if sql == "pragma legacy_alter_table" {
                            Value::I64(1)
                        } else {
                            Value::I64(0)
                        };
                        Ok(Some(Row::new(vec![("value".into(), value)]).unwrap()))
                    })
                }
                fn execute_trusted_script_async<'a>(
                    &'a mut self,
                    _: &'a str,
                    _: QueryOptions,
                ) -> api::DbFuture<'a, ()> {
                    Box::pin(async { Err(DbError::new(ErrorKind::Unsupported)) })
                }
                fn commit_async(self: Box<Self>) -> api::DbFuture<'s, ()> {
                    Box::pin(async move {
                        if self.0.lock().unwrap().fault == Fault::CommitPending {
                            pending::<()>().await;
                        }
                        if self.0.lock().unwrap().fault == Fault::CommitInvalidates {
                            self.0.lock().unwrap().invalid = true;
                            return Err(DbError::new(ErrorKind::Connection).with_numeric_code(72));
                        }
                        if self.0.lock().unwrap().fault == Fault::Commit {
                            return Err(DbError::new(ErrorKind::Connection).with_numeric_code(72));
                        }
                        Ok(())
                    })
                }
                fn rollback_async(self: Box<Self>) -> api::DbFuture<'s, ()> {
                    Box::pin(async move {
                        if self.0.lock().unwrap().fault == Fault::RollbackPending {
                            pending::<()>().await;
                        }
                        if self.0.lock().unwrap().fault == Fault::Rollback {
                            return Err(DbError::new(ErrorKind::Connection).with_numeric_code(73));
                        }
                        Ok(())
                    })
                }
            }

            #[test]
            // Keep the same matrix applied to both schema execution routes and both APIs.
            #[allow(clippy::too_many_lines)]
            fn failures_and_cancellation_quarantine_or_restore() {
                for rebuild in [false, true] {
                    for fault in [
                        Fault::None,
                        Fault::Begin,
                        Fault::Work,
                        Fault::WorkInvalidates,
                        Fault::Rollback,
                        Fault::RollbackPending,
                        Fault::Commit,
                        Fault::CommitInvalidates,
                        Fault::Restore,
                        Fault::Pending,
                        Fault::OffPending,
                        Fault::BeginPending,
                        Fault::CommitPending,
                        Fault::RestorePending,
                        Fault::VerifyPending,
                        Fault::Unsupported,
                        Fault::OffFailure,
                        Fault::VerifyFailure,
                        Fault::VerifyFalse,
                    ] {
                        let state = Arc::new(Mutex::new(State {
                            fk: true,
                            invalid: false,
                            fault,
                            writes: 0,
                            reads: 0,
                        }));
                        let mut session = Session(state.clone());
                        let mut operation = Box::pin(async {
                            if rebuild {
                                session
                                    .schema()
                                    .alter("items", |t| {
                                        t.integer("value").change();
                                    })
                                    .await
                            } else {
                                session
                                    .schema()
                                    .without_foreign_key_constraints(async |tx| {
                                        tx.execute_async("first", QueryOptions::new()).await?;
                                        tx.execute_async("second", QueryOptions::new()).await?;
                                        Ok(())
                                    })
                                    .await
                            }
                        });
                        let mut cx = Context::from_waker(Waker::noop());
                        if matches!(
                            fault,
                            Fault::Pending
                                | Fault::RollbackPending
                                | Fault::OffPending
                                | Fault::BeginPending
                                | Fault::CommitPending
                                | Fault::RestorePending
                                | Fault::VerifyPending
                        ) {
                            assert!(operation.as_mut().poll(&mut cx).is_pending());
                            drop(operation);
                        } else {
                            let result = block_on(operation);
                            if fault == Fault::None {
                                assert!(result.is_ok());
                            } else {
                                assert!(result.is_err(), "{fault:?}");
                            }
                            if matches!(fault, Fault::Commit | Fault::CommitInvalidates) {
                                assert_eq!(
                                    result.unwrap_err().kind(),
                                    ErrorKind::CommitOutcomeUnknown
                                );
                            }
                            if fault == Fault::Restore || fault == Fault::Rollback {
                                assert_eq!(
                                    result.unwrap_err().kind(),
                                    ErrorKind::WriteOutcomeUnknown
                                );
                            }
                            if fault == Fault::Restore {
                                assert_eq!(result.unwrap_err().numeric_code(), Some(71));
                            }
                            if matches!(fault, Fault::Commit | Fault::CommitInvalidates) {
                                assert_eq!(result.unwrap_err().numeric_code(), Some(72));
                            }
                            if fault == Fault::Rollback {
                                assert_eq!(result.unwrap_err().numeric_code(), Some(73));
                            }
                            if fault == Fault::OffFailure {
                                assert_eq!(result.unwrap_err().numeric_code(), Some(74));
                            }
                            if fault == Fault::WorkInvalidates {
                                assert_eq!(result.unwrap_err().kind(), ErrorKind::Constraint);
                                assert_eq!(result.unwrap_err().numeric_code(), Some(76));
                            }
                            if fault == Fault::VerifyFailure {
                                assert_eq!(result.unwrap_err().numeric_code(), Some(75));
                            }
                            if matches!(fault, Fault::VerifyFailure | Fault::VerifyFalse) {
                                assert_eq!(
                                    result.unwrap_err().kind(),
                                    ErrorKind::WriteOutcomeUnknown
                                );
                            }
                        }
                        let s = state.lock().unwrap();
                        assert!(s.fk || s.invalid, "{fault:?}: unprotected session");
                        if matches!(
                            fault,
                            Fault::Pending
                                | Fault::RollbackPending
                                | Fault::OffPending
                                | Fault::BeginPending
                                | Fault::CommitPending
                                | Fault::RestorePending
                                | Fault::VerifyPending
                                | Fault::Restore
                                | Fault::Rollback
                                | Fault::Commit
                                | Fault::CommitInvalidates
                                | Fault::WorkInvalidates
                                | Fault::VerifyFailure
                                | Fault::VerifyFalse
                        ) {
                            assert!(s.invalid, "{fault:?}");
                        }
                        if fault == Fault::Unsupported {
                            assert!(s.fk && !s.invalid && s.writes == 0);
                        }
                        if fault == Fault::Restore {
                            assert_eq!(s.reads, 2, "verify even after restore error");
                        }
                        drop(s);
                        let probe = block_on(api::Session::execute_async(
                            &mut session,
                            "probe",
                            QueryOptions::new(),
                        ));
                        assert_eq!(probe.is_err(), state.lock().unwrap().invalid);
                    }
                }
            }

            #[test]
            fn initially_disabled_is_left_disabled_without_invalidation_support() {
                for rebuild in [false, true] {
                    let state = Arc::new(Mutex::new(State {
                        fk: false,
                        invalid: false,
                        fault: Fault::Unsupported,
                        writes: 0,
                        reads: 0,
                    }));
                    let mut session = Session(state.clone());
                    let result = block_on(async {
                        if rebuild {
                            session
                                .schema()
                                .alter("items", |t| {
                                    t.integer("value").change();
                                })
                                .await
                        } else {
                            session
                                .schema()
                                .without_foreign_key_constraints(async |_| Ok(()))
                                .await
                        }
                    });
                    assert!(result.is_ok());
                    let s = state.lock().unwrap();
                    assert!(!s.fk && !s.invalid);
                    assert_eq!(s.reads, 1);
                }
            }
        }
    };
}

suite!(send, neotales_dbapi);
suite!(local, neotales_dbapi::local);
