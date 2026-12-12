use super::{Error, SqlServerBackend, ensure_supported_version, valid_identifier, valid_identity};
use neotales_dbapi::{BufferedReader, DbFuture, QueryOptions, Reader, Row, Transaction, Value};
use std::collections::VecDeque;
use std::time::Duration;

// Unit scope: definitions-aware inspection's checksum-pinned reconstruction branch.
#[test]
fn inspected_baseline_and_normal_history_round_trip_separately() {
    use neotales_migration::{Applied, Migration, Migrations, PersistedHistory};
    for baseline in [false, true] {
        let first = Migration::new(5, "first", "SELECT 1", None).unwrap();
        let first = if baseline {
            first.into_baseline()
        } else {
            first
        };
        let raw = PersistedHistory {
            applied: vec![Applied {
                version: 5,
                checksum: first.checksum().into(),
            }],
            binding_fingerprint: "fp".into(),
            barrier: None,
        };
        let definitions = Migrations::new(vec![first]).unwrap();
        let validated = super::execution::validated_inspection(&definitions, raw.clone()).unwrap();
        assert_eq!(validated.barrier.is_some(), baseline);
        definitions.validate_persisted(&validated).unwrap();
        let mut wrong = raw;
        wrong.applied[0].checksum = "wrong".into();
        assert!(super::execution::validated_inspection(&definitions, wrong).is_err());
    }
}

// Unit scope: application-lock acquisition must precede every inspection read.
#[tokio::test]
async fn inspection_requires_the_cooperating_lock_before_reading() {
    use neotales_dbapi::{DbError, ErrorKind, Session, TxOptions};
    struct LockedSession(bool);
    impl Session for LockedSession {
        fn begin_app_locked_async<'a>(
            &'a mut self,
            resource: &'a str,
            timeout: Duration,
            _: TxOptions,
        ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
            assert!(resource.starts_with("neotales-migration-mssql/lock/v1/"));
            assert_eq!(timeout, Duration::from_secs(1));
            self.0 = true;
            Box::pin(async { Err(DbError::new(ErrorKind::Timeout)) })
        }
        fn begin_async<'a>(
            &'a mut self,
            _: TxOptions,
        ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
            panic!("unlocked inspection is forbidden");
        }
        fn fetch_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
            panic!("no reads before lock");
        }
        fn execute_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
            panic!("no writes");
        }
        fn execute_trusted_script_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, ()> {
            panic!("no scripts");
        }
    }
    let backend = SqlServerBackend::new("dbo", "history", Duration::from_secs(1)).unwrap();
    let mut session = LockedSession(false);
    assert!(matches!(
        backend.inspect_session(&mut session, "app").await,
        Err(Error::LockTimeout)
    ));
    assert!(session.0);
}

#[test]
fn configuration_rejects_unsafe_or_oversized_names() {
    for schema in ["", "Upper", "has-dash", "sys", "information_schema", "x"] {
        let table = "history";
        let result = SqlServerBackend::new(schema, table, Duration::from_secs(1));
        assert_eq!(
            result.is_err(),
            matches!(
                schema,
                "" | "Upper" | "has-dash" | "sys" | "information_schema"
            ),
            "schema {schema:?}"
        );
    }
    assert!(SqlServerBackend::new("dbo", "history", Duration::from_secs(1)).is_ok());
    assert!(SqlServerBackend::new("dbo", "t".repeat(120), Duration::from_secs(1)).is_ok());
    assert!(SqlServerBackend::new("dbo", "t".repeat(121), Duration::from_secs(1)).is_err());
    assert!(
        SqlServerBackend::new("dbo", "m".repeat(113), Duration::from_secs(1)).is_ok(),
        "table plus _modules must still fit sysname"
    );
}

#[test]
fn configuration_rejects_invalid_lock_timeouts() {
    for timeout in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_micros(1500),
        Duration::from_millis(i32::MAX as u64 + 1),
    ] {
        assert_eq!(
            SqlServerBackend::new("dbo", "history", timeout)
                .unwrap_err()
                .to_string(),
            "invalid backend configuration"
        );
    }
    assert!(SqlServerBackend::new("dbo", "history", Duration::from_millis(1)).is_ok());
    assert!(SqlServerBackend::new("dbo", "history", Duration::from_secs(2)).is_ok());
}

#[test]
fn lock_resource_is_stable_and_identity_bound() {
    let first = SqlServerBackend::new("dbo", "history", Duration::from_secs(1)).unwrap();
    let second = SqlServerBackend::new("dbo", "history", Duration::from_secs(2)).unwrap();
    let other = SqlServerBackend::new("dbo", "other", Duration::from_secs(1)).unwrap();
    assert_eq!(first.lock_resource(), second.lock_resource());
    assert_ne!(first.lock_resource(), other.lock_resource());
    assert!(
        first
            .lock_resource()
            .starts_with("neotales-migration-mssql/lock/v1/")
    );
    assert!(first.lock_resource().len() <= 255);
}

#[test]
fn identities_reject_trailing_spaces_and_nul() {
    for value in ["app", "app ", " ", "", &"a".repeat(255)] {
        let expected = matches!(value, "app" | "a") || value.len() == 255;
        assert_eq!(valid_identity(value), expected, "{value:?}");
    }
    assert!(!valid_identity("app\0"));
    assert!(!valid_identity(&format!("{} ", "a".repeat(255))));
}

#[test]
fn identifiers_are_conservative() {
    for value in ["a", "_a", "a0", "a_b"] {
        assert!(valid_identifier(value, 128));
    }
    for value in ["", "A", "0a", "a-b", "a b"] {
        assert!(!valid_identifier(value, 128));
    }
    assert!(!valid_identifier(&"a".repeat(129), 128));
}

#[tokio::test]
async fn version_gate_supports_sql_server_14_plus_and_inspect_avoids_ddl() {
    const VERSION_SQL: &str =
        "SELECT CAST(SERVERPROPERTY(N'ProductMajorVersion') AS int) AS version";
    struct ReplyTx(VecDeque<(&'static str, Vec<Row>)>);
    impl<'session> Transaction<'session> for ReplyTx {
        fn fetch_async<'a>(
            &'a mut self,
            sql: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
            let (expected, rows) = self.0.pop_front().expect("unexpected fetch");
            assert_eq!(sql, expected);
            Box::pin(async move { Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader>) })
        }
        fn execute_async<'a>(&'a mut self, _: &'a str, _: QueryOptions) -> DbFuture<'a, u64> {
            panic!("no writes allowed");
        }
        fn execute_trusted_script_async<'a>(
            &'a mut self,
            _: &'a str,
            _: QueryOptions,
        ) -> DbFuture<'a, ()> {
            panic!("no scripts allowed");
        }
        fn commit_async(self: Box<Self>) -> DbFuture<'session, ()> {
            panic!("private helper test");
        }
        fn rollback_async(self: Box<Self>) -> DbFuture<'session, ()> {
            panic!("private helper test");
        }
    }
    let row = |name: &str, value: Value| Row::new(vec![(name.to_owned(), value)]).unwrap();

    for bad in [13, 12, 0, -1] {
        let mut tx = ReplyTx(VecDeque::from([(
            VERSION_SQL,
            vec![row("version", Value::I64(bad))],
        )]));
        assert!(matches!(
            ensure_supported_version(&mut tx).await,
            Err(Error::UnsupportedVersion)
        ));
    }
    for good in [14, 15, 16, 17] {
        let mut tx = ReplyTx(VecDeque::from([(
            VERSION_SQL,
            vec![row("version", Value::I64(good))],
        )]));
        ensure_supported_version(&mut tx).await.unwrap();
    }

    let backend = SqlServerBackend::new("dbo", "history", Duration::from_secs(1)).unwrap();
    let mut tx = ReplyTx(VecDeque::from([
        (VERSION_SQL, vec![row("version", Value::I64(14))]),
        (
            "SELECT OBJECT_ID(N'[dbo].[history]') AS id",
            vec![row("id", Value::Null(neotales_dbapi::DbType::I64))],
        ),
        (
            "SELECT OBJECT_ID(N'[dbo].[history_modules]') AS id",
            vec![row("id", Value::Null(neotales_dbapi::DbType::I64))],
        ),
    ]));
    assert_eq!(backend.inspect_locked(&mut tx, "mod").await.unwrap(), None);
    assert_eq!(tx.0.len(), 0);
}
