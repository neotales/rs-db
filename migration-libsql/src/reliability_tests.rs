// Unit scope: private transactional branching without a remote service.
use super::*;
use neotales_dbapi::{BufferedReader, DbFuture, PoolDefaults, Reader, Value};
use neotales_migration::Migration;
use std::collections::VecDeque;

struct Replies {
    rows: VecDeque<Vec<Row>>,
    inserts: usize,
    scripts: usize,
    allow_write: bool,
}
impl<'s> Transaction<'s> for Replies {
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), DbError> {
        neotales_dbapi::trusted_sql::preflight(sql, neotales_dbapi::Dialect::LibSql)
    }
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        let limit = options.resolved_limit(PoolDefaults::default());
        assert!(limit.bytes() <= 16 * 1024 * 1024);
        if sql.starts_with("SELECT version,checksum") {
            assert!(sql.ends_with("LIMIT 2"));
            assert_eq!(limit.rows(), 2);
        }
        let rows = self.rows.pop_front().expect("unexpected query");
        Box::pin(async move { Ok(Box::new(BufferedReader::new(rows)) as Box<dyn Reader>) })
    }
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        assert!(
            self.allow_write,
            "unchanged up must not mutate history or metadata"
        );
        assert!(!sql.starts_with("UPDATE main.\"migration_log\""));
        if sql.starts_with("INSERT INTO main.\"migration_log\" ") {
            assert_eq!(options.parameters.len(), 6);
            assert!(!matches!(options.parameters[4].value(), Value::Null(_)));
            assert!(!matches!(options.parameters[5].value(), Value::Null(_)));
            self.inserts += 1;
        }
        Box::pin(async { Ok(1) })
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: QueryOptions,
    ) -> DbFuture<'a, ()> {
        assert!(self.allow_write);
        self.scripts += 1;
        Box::pin(async { Ok(()) })
    }
    fn commit_async(self: Box<Self>) -> DbFuture<'s, ()> {
        panic!("private helper")
    }
    fn rollback_async(self: Box<Self>) -> DbFuture<'s, ()> {
        panic!("private helper")
    }
}
fn row(fields: Vec<(&str, Value)>) -> Row {
    Row::new(fields.into_iter().map(|(n, v)| (n.to_owned(), v)).collect()).unwrap()
}
fn metadata(m: &Migration, count: i64) -> Row {
    row(vec![
        ("fingerprint", Value::Text("fp".into())),
        ("barrier", Value::Text("5".into())),
        ("barrier_checksum", Value::Text(m.checksum().into())),
        ("applied_count", Value::I64(count)),
        ("head_version", Value::Text("5".into())),
        ("head_checksum", Value::Text(m.checksum().into())),
    ])
}
fn history(m: &Migration) -> Row {
    row(vec![
        ("version", Value::I64(5)),
        ("checksum", Value::Text(m.checksum().into())),
        ("fingerprint", Value::Text("fp".into())),
        ("barrier", Value::Text("5".into())),
        ("barrier_checksum", Value::Text(m.checksum().into())),
    ])
}
fn replies(rows: Vec<Vec<Row>>) -> Replies {
    Replies {
        rows: rows.into(),
        inserts: 0,
        scripts: 0,
        allow_write: false,
    }
}

#[tokio::test]
async fn invalid_last_script_prevents_dispatch_and_ledger_progress() {
    let baseline = Migration::new(5, "base", "SELECT 1", None)
        .unwrap()
        .into_baseline();
    let backend = LibsqlBackend::new("migration_log").unwrap();
    let mut tx = replies(vec![
        vec![row(vec![("exists", Value::I64(1))])],
        vec![row(vec![("exists", Value::I64(1))])],
        vec![metadata(&baseline, 1)],
        vec![history(&baseline)],
    ]);
    let definitions = Migrations::new(vec![
        baseline,
        Migration::new(6, "valid", "SELECT 2", None).unwrap(),
        Migration::new(7, "invalid", "SELECT 3; COMMIT", None).unwrap(),
    ])
    .unwrap();
    assert!(
        backend
            .up_inner(&mut tx, "app", &definitions, "fp", &[])
            .await
            .is_err()
    );
    assert_eq!(tx.scripts, 0);
    assert_eq!(tx.inserts, 0);
}
#[tokio::test]
async fn unchanged_up_is_read_only_and_append_inserts_known_barrier() {
    let baseline = Migration::new(5, "base", "SELECT 1", None)
        .unwrap()
        .into_baseline();
    let backend = LibsqlBackend::new("migration_log").unwrap();
    for append in [false, true] {
        let mut tx = replies(vec![
            vec![row(vec![("exists", Value::I64(1))])],
            vec![row(vec![("exists", Value::I64(1))])],
            vec![metadata(&baseline, 1)],
            vec![history(&baseline)],
        ]);
        tx.allow_write = append;
        let mut definitions = vec![baseline.clone()];
        if append {
            definitions.push(Migration::new(6, "next", "SELECT 2", None).unwrap());
        }
        let ms = Migrations::new(definitions).unwrap();
        backend
            .up_inner(&mut tx, "app", &ms, "fp", &[])
            .await
            .unwrap();
        assert!(tx.rows.is_empty());
        assert_eq!(tx.inserts, usize::from(append));
        assert_eq!(tx.scripts, usize::from(append));
    }
}
#[tokio::test]
async fn oversized_metadata_count_rejected_before_history_and_extra_row_probed() {
    let baseline = Migration::new(5, "base", "SELECT 1", None)
        .unwrap()
        .into_baseline();
    let backend = LibsqlBackend::new("migration_log").unwrap();
    for count in [-1, 2, 65_537] {
        let mut tx = replies(vec![vec![metadata(&baseline, count)]]);
        assert!(matches!(
            backend.read_persisted_bounded(&mut tx, "app", 1).await,
            Err(Error::History)
        ));
        assert!(tx.rows.is_empty());
    }
    let mut tx = replies(vec![
        vec![metadata(&baseline, 1)],
        vec![history(&baseline), history(&baseline)],
    ]);
    assert!(matches!(
        backend.read_persisted_bounded(&mut tx, "app", 1).await,
        Err(Error::History)
    ));
    assert!(tx.rows.is_empty());
}
#[tokio::test]
async fn empty_module_is_registered_once() {
    let backend = LibsqlBackend::new("migration_log").unwrap();
    let ms = Migrations::new(vec![]).unwrap();
    let mut tx = replies(vec![
        vec![row(vec![("exists", Value::I64(1))])],
        vec![],
        vec![],
    ]);
    tx.allow_write = true;
    backend
        .up_inner(&mut tx, "app", &ms, "fp", &[])
        .await
        .unwrap();
    assert!(tx.rows.is_empty());
    assert_eq!(tx.scripts, 0);
}
