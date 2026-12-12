// Unit scope: private recovery state machine and critical exact ledger bounds.
use super::*;
use neotales_dbapi::{BufferedReader, DbFuture, Reader, Row, Transaction, TxOptions};
use neotales_migration::Migration;

struct Interrupted {
    checksum: String,
    dirty_checksum: String,
    barrier: bool,
    dirty: bool,
    writes: usize,
    fetches: usize,
    readbacks: usize,
    fail_barrier: bool,
}

impl Session for Interrupted {
    fn execute_async<'a>(&'a mut self, sql: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
        assert!(sql.starts_with("UPDATE "));
        if sql.contains("SET barrier_version") {
            if self.fail_barrier {
                self.fail_barrier = false;
                return Box::pin(async { Err(DbError::new(ErrorKind::Connection)) });
            }
            self.barrier = true;
        } else {
            assert!(sql.contains("SET dirty_version=NULL"));
            assert!(
                self.barrier && self.readbacks > 0,
                "validate readback before clearing"
            );
            self.dirty = false;
        }
        self.writes += 1;
        Box::pin(async { Ok(1) })
    }

    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.fetches += 1;
        let null_i = Value::Null(DbType::I64);
        let null_s = Value::Null(DbType::Text);
        let text = |s: &str| Value::Text(s.to_owned());
        let barrier = vec![
            (
                "barrier_version",
                if self.barrier {
                    Value::I64(5)
                } else {
                    null_i.clone()
                },
            ),
            (
                "barrier_checksum",
                if self.barrier {
                    text(&self.checksum)
                } else {
                    null_s.clone()
                },
            ),
        ];
        let fields = if sql.starts_with("SELECT version AS version") {
            if self.barrier {
                self.readbacks += 1;
            }
            vec![
                ("version", Value::I64(5)),
                ("checksum", text(&self.checksum)),
                ("fingerprint", text("fp")),
            ]
        } else if sql.starts_with("SELECT barrier_version AS") {
            barrier
        } else {
            let mut fields = barrier;
            fields.extend([
                ("fingerprint", text("fp")),
                (
                    "dirty_version",
                    if self.dirty { Value::I64(5) } else { null_i },
                ),
                (
                    "dirty_checksum",
                    if self.dirty {
                        text(&self.dirty_checksum)
                    } else {
                        null_s.clone()
                    },
                ),
                (
                    "dirty_direction",
                    if self.dirty {
                        text("up")
                    } else {
                        null_s.clone()
                    },
                ),
                (
                    "dirty_stage",
                    if self.dirty {
                        text("script_done")
                    } else {
                        null_s
                    },
                ),
            ]);
            fields
        };
        let row = Row::new(fields.into_iter().map(|(n, v)| (n.to_owned(), v)).collect()).unwrap();
        Box::pin(async move { Ok(Box::new(BufferedReader::new(vec![row])) as Box<dyn Reader>) })
    }

    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        panic!("reconciliation never replays scripts");
    }
    fn begin_async<'a>(&'a mut self, _: TxOptions) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        panic!("autocommit recovery");
    }
}

fn interrupted(m: &Migration) -> Interrupted {
    Interrupted {
        checksum: m.checksum().to_owned(),
        dirty_checksum: m.checksum().to_owned(),
        barrier: false,
        dirty: true,
        writes: 0,
        fetches: 0,
        readbacks: 0,
        fail_barrier: false,
    }
}

#[tokio::test]
async fn baseline_insert_without_barrier_recovers_and_readbacks_before_clear() {
    let baseline = Migration::new(5, "base", "SELECT 1", None)
        .unwrap()
        .into_baseline();
    let migrations = Migrations::new(vec![baseline.clone()]).unwrap();
    let backend = MySqlBackend::new("app", "history", Duration::from_secs(1)).unwrap();
    let ledger = Ledger::new("app", "history");
    let mut session = interrupted(&baseline);
    session.fail_barrier = true;
    assert!(
        backend
            .reconcile_locked(
                &mut session,
                &ledger,
                "mod",
                "fp",
                &migrations,
                ReconcileOutcome::Applied
            )
            .await
            .is_err()
    );
    assert!(session.dirty);
    backend
        .reconcile_locked(
            &mut session,
            &ledger,
            "mod",
            "fp",
            &migrations,
            ReconcileOutcome::Applied,
        )
        .await
        .unwrap();
    assert!(session.barrier && !session.dirty);
    assert_eq!(session.writes, 2);
    for change_dirty in [false, true] {
        let mut session = interrupted(&baseline);
        if change_dirty {
            session.dirty_checksum = "wrong".into();
        } else {
            session.checksum = "wrong".into();
        }
        assert!(
            backend
                .reconcile_locked(
                    &mut session,
                    &ledger,
                    "mod",
                    "fp",
                    &migrations,
                    ReconcileOutcome::Applied
                )
                .await
                .is_err()
        );
        assert_eq!(session.writes, 0);
        assert!(session.dirty);
    }
}

#[test]
fn projected_history_checks_row_and_exact_byte_boundaries() {
    let m = Migration::new(1, "m", "SELECT 1", None).unwrap();
    let definitions = |count| {
        Migrations::new(
            (1..=count)
                .map(|n| Migration::new(n, format!("m{n}"), "SELECT 1", None).unwrap())
                .collect(),
        )
        .unwrap()
    };
    let row = Row::new(vec![
        ("version".into(), Value::I64(1)),
        ("checksum".into(), Value::Text(m.checksum().into())),
        ("fingerprint".into(), Value::Text("x".repeat(255))),
    ])
    .unwrap();
    let cost = row.encoded_bytes().unwrap();
    let max = 65_536usize.min(16_777_216 / cost);
    assert!(preflight_history(&definitions(u64::try_from(max).unwrap()), &"x".repeat(255)).is_ok());
    assert!(
        preflight_history(
            &definitions(u64::try_from(max + 1).unwrap()),
            &"x".repeat(255)
        )
        .is_err()
    );
    assert!(preflight_history(&definitions(65_536), "fp").is_ok());
    assert!(preflight_history(&definitions(65_537), "fp").is_err());
}

#[tokio::test]
async fn oversized_up_rejects_before_any_session_operation() {
    let definitions = Migrations::new(
        (1..=65_537)
            .map(|n| Migration::new(n, format!("m{n}"), "SELECT 1", None).unwrap())
            .collect(),
    )
    .unwrap();
    let mut session = interrupted(&definitions.as_slice()[0]);
    let backend = MySqlBackend::new("app", "history", Duration::from_secs(1)).unwrap();
    let ledger = Ledger::new("app", "history");
    assert!(matches!(
        backend
            .up_locked(&mut session, &ledger, "mod", "fp", &[], &definitions)
            .await,
        Err(Error::InvalidDefinitions)
    ));
    assert_eq!((session.writes, session.fetches), (0, 0));
    let byte_overflow = Migrations::new(definitions.as_slice()[..50_000].to_vec()).unwrap();
    assert!(matches!(
        backend
            .up_locked(
                &mut session,
                &ledger,
                "mod",
                &"x".repeat(255),
                &[],
                &byte_overflow
            )
            .await,
        Err(Error::InvalidDefinitions)
    ));
    assert_eq!((session.writes, session.fetches), (0, 0));
}

#[test]
fn partial_baseline_rule_rejects_every_other_shape() {
    let baseline = Migration::new(5, "base", "SELECT 1", None)
        .unwrap()
        .into_baseline();
    let definitions = Migrations::new(vec![baseline.clone()]).unwrap();
    let identity = Applied {
        version: 5,
        checksum: baseline.checksum().into(),
    };
    let raw = PersistedHistory {
        applied: vec![identity.clone()],
        binding_fingerprint: "fp".into(),
        barrier: None,
    };
    let dirty = DirtyState {
        direction: DirtyDirection::Up,
        stage: DirtyStage::Started,
        version: 5,
        checksum: baseline.checksum().into(),
    };
    for stage in [
        DirtyStage::Started,
        DirtyStage::ScriptDone,
        DirtyStage::ScriptFailed,
    ] {
        let mut marker = dirty.clone();
        marker.stage = stage;
        reconciliation_history(&definitions, &raw, &marker, "fp").unwrap();
    }
    let mut down = dirty.clone();
    down.direction = DirtyDirection::Down;
    assert!(reconciliation_history(&definitions, &raw, &down, "fp").is_err());
    assert!(reconciliation_history(&definitions, &raw, &dirty, "other").is_err());
    let mut extra = raw.clone();
    extra.applied.push(identity);
    assert!(reconciliation_history(&definitions, &extra, &dirty, "fp").is_err());
    let normal = Migration::new(5, "base", "SELECT 1", None).unwrap();
    let normal_raw = PersistedHistory {
        applied: vec![Applied {
            version: 5,
            checksum: normal.checksum().into(),
        }],
        ..raw
    };
    let normal_dirty = DirtyState {
        checksum: normal.checksum().into(),
        ..dirty
    };
    // A normal first migration is valid *without* a barrier, never a baseline repair.
    let state = reconciliation_history(
        &Migrations::new(vec![normal]).unwrap(),
        &normal_raw,
        &normal_dirty,
        "fp",
    )
    .unwrap();
    assert!(state.barrier().is_none());
}
