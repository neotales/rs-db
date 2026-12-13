//! Runtime selection and trusted static DDL contracts.
use neotales_dbapi::schema::prelude::*;
use neotales_dbapi::{Dialect, DialectSwitch, ErrorKind};

#[test]
fn precedence_order_duplicates_and_unknown() {
    for switch in [
        DialectSwitch::new().default(0).sqlite_family(1).sqlite(2),
        DialectSwitch::new().sqlite(2).sqlite_family(1).default(0),
    ] {
        assert_eq!(*switch.resolve(Dialect::Sqlite).unwrap(), 2);
        assert_eq!(*switch.resolve(Dialect::LibSql).unwrap(), 1);
        assert_eq!(*switch.resolve(Dialect::D1).unwrap(), 1);
        assert_eq!(*switch.resolve(Dialect::Postgres).unwrap(), 0);
        assert_eq!(
            switch.resolve(None).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    assert_eq!(
        DialectSwitch::new()
            .mysql(1)
            .mysql_family(2)
            .select(Dialect::MySql)
            .unwrap(),
        1
    );
    assert_eq!(
        DialectSwitch::new()
            .mysql(1)
            .mysql_family(2)
            .select(Dialect::MariaDb)
            .unwrap(),
        2
    );
    assert_eq!(
        DialectSwitch::new()
            .sqlite(1)
            .sqlite(2)
            .default(3)
            .select(Dialect::Postgres)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        DialectSwitch::new()
            .sqlite(1)
            .select(Dialect::LibSql)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
}

#[test]
fn every_duplicate_slot_is_sticky_even_if_another_slot_would_win() {
    let switches = [
        DialectSwitch::new().sqlite(1).sqlite(2),
        DialectSwitch::new().libsql(1).libsql(2),
        DialectSwitch::new().d1(1).d1(2),
        DialectSwitch::new().sqlite_family(1).sqlite_family(2),
        DialectSwitch::new().postgres(1).postgres(2),
        DialectSwitch::new().mysql(1).mysql(2),
        DialectSwitch::new().mariadb(1).mariadb(2),
        DialectSwitch::new().mysql_family(1).mysql_family(2),
        DialectSwitch::new().mssql(1).mssql(2),
        DialectSwitch::new().clickhouse(1).clickhouse(2),
        DialectSwitch::new().default(1).default(2),
    ];
    for switch in switches {
        assert_eq!(
            switch.resolve(None).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            switch
                .default(3)
                .select(Dialect::Postgres)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
}

#[test]
fn owned_payload_has_no_bounds_and_debug_is_redacted() {
    struct Payload(std::rc::Rc<()>);
    let payload = Payload(std::rc::Rc::new(()));
    let switch = DialectSwitch::new().sqlite(payload);
    assert!(format!("{switch:?}").contains("configured"));
    let payload = switch.select(Dialect::Sqlite).unwrap();
    assert_eq!(std::rc::Rc::strong_count(&payload.0), 1);
    let sql = DialectSql::new().postgres("SECRET BODY");
    assert!(!format!("{sql:?}").contains("SECRET"));
}

#[test]
fn selected_branch_validation_skips_and_preview_redaction() {
    let plan = SchemaBuilder::new()
        .dialect_sql(
            DialectSql::new()
                .sqlite("CREATE TABLE secret_body (id int)")
                .noop_for(Dialect::D1),
        )
        .build();
    assert!(plan.to_sql(Dialect::Postgres).is_err());
    assert!(plan.to_sql(Dialect::D1).unwrap().is_empty());
    let preview = plan
        .preview(Dialect::D1, &SchemaCompileOptions::default())
        .unwrap();
    assert!(matches!(
        preview.operations[0].outcome,
        SchemaOpPreview::Skipped
    ));
    let preview = plan
        .preview(Dialect::Sqlite, &SchemaCompileOptions::default())
        .unwrap();
    assert!(!format!("{preview:?}").contains("secret_body"));
    match &preview.operations[0].outcome {
        SchemaOpPreview::TrustedScript(sql) => assert!(sql.statements()[0].contains("secret_body")),
        _ => panic!("expected trusted static submission"),
    }
    for branch in [
        DialectBranch::from(""),
        DialectBranch::from(" \n"),
        DialectBranch::from("SELECT \0"),
        DialectBranch::statements(Vec::<String>::new()),
        DialectBranch::script(""),
        DialectBranch::batches(Vec::<String>::new()),
    ] {
        let plan = SchemaBuilder::new()
            .dialect_sql(DialectSql::new().default(branch))
            .build();
        assert_eq!(
            plan.to_sql(Dialect::Mssql).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
}

#[test]
fn native_bodies_and_sql_server_boundaries() {
    let trigger = "CREATE TRIGGER audit AFTER INSERT ON orders BEGIN INSERT INTO log VALUES (new.id); UPDATE orders SET id = id; END;";
    let pg = "CREATE FUNCTION app.f() RETURNS trigger LANGUAGE plpgsql AS $body$ BEGIN RETURN NEW; END; $body$;";
    let plan = SchemaBuilder::new().dialect_sql(
        DialectSql::new().sqlite(trigger).postgres(DialectBranch::statements([
            pg, "CREATE TRIGGER t AFTER INSERT ON app.orders FOR EACH ROW EXECUTE FUNCTION app.f();",
        ])).mssql(DialectBranch::script("SELECT 'GO';\r\nGO\r\nSELECT 2;\nGO\n"))
    ).build();
    assert_eq!(plan.to_sql(Dialect::Sqlite).unwrap(), [trigger]);
    assert_eq!(plan.to_sql(Dialect::Postgres).unwrap().len(), 2);
    assert!(plan.to_script(Dialect::Postgres).unwrap().contains(pg));
    let sql = plan.to_sql(Dialect::Mssql).unwrap();
    assert_eq!(sql.len(), 2);
    let script = plan.to_script(Dialect::Mssql).unwrap();
    assert_eq!(
        neotales_dbapi::sql_server_batches::split_batches(&script)
            .unwrap()
            .len(),
        2
    );
    for script in [
        "SELECT 1\nGO 2",
        "SELECT 1\nGO bad",
        "SELECT 1\nGO;",
        "SELECT 1\nGO/* comment */",
        "SELECT 'unterminated",
        "GO\n",
    ] {
        assert!(
            SchemaBuilder::new()
                .dialect_sql(DialectSql::new().mssql(DialectBranch::script(script)))
                .build()
                .to_sql(Dialect::Mssql)
                .is_err()
        );
    }
    assert!(plan.to_down_plan().is_none());
    let raw_script = SchemaBuilder::new()
        .raw("SELECT 1\nGO\nSELECT 2\nGO\n")
        .dialect_sql(DialectSql::new().mssql("SELECT 3"))
        .build();
    assert!(raw_script.to_script(Dialect::Mssql).is_err());
}

#[test]
fn trusted_preflight_rejects_control_and_unterminated_tails() {
    for dialect in [Dialect::Sqlite, Dialect::LibSql, Dialect::Postgres] {
        for sql in [
            "",
            "-- only comment",
            "SELECT 1; COMMIT",
            "SELECT 1; BEGIN",
            "SELECT 'unterminated",
            "SELECT 1 /*",
            "ATTACH 'other' AS other",
        ] {
            assert!(neotales_dbapi::trusted_sql::preflight(sql, dialect).is_err());
        }
    }
    // SQLite comments and bracket identifiers do not use PostgreSQL/T-SQL nesting rules.
    assert!(
        neotales_dbapi::trusted_sql::preflight(
            "SELECT 1; /* outer /* inner */ COMMIT; -- */",
            Dialect::Sqlite
        )
        .is_err()
    );
    assert!(
        neotales_dbapi::trusted_sql::preflight("SELECT [name]]; COMMIT; -- ]", Dialect::Sqlite)
            .is_err()
    );
}

struct CountingSession(usize);
impl neotales_dbapi::Session for CountingSession {
    fn dialect(&self) -> Option<Dialect> {
        Some(Dialect::MySql)
    }
    fn preflight_trusted_script(&self, sql: &str) -> Result<(), neotales_dbapi::DbError> {
        neotales_dbapi::trusted_sql::preflight(sql, Dialect::Sqlite)
    }
    fn execute_async<'a>(
        &'a mut self,
        _: &'a str,
        _: neotales_dbapi::QueryOptions,
    ) -> neotales_dbapi::DbFuture<'a, u64> {
        self.0 += 1;
        Box::pin(async { Ok(0) })
    }
    fn fetch_async<'a>(
        &'a mut self,
        _: &'a str,
        _: neotales_dbapi::QueryOptions,
    ) -> neotales_dbapi::DbFuture<'a, Box<dyn neotales_dbapi::Reader + 'a>> {
        self.0 += 1;
        Box::pin(async { Err(neotales_dbapi::DbError::new(ErrorKind::Unsupported)) })
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        _: &'a str,
        _: neotales_dbapi::QueryOptions,
    ) -> neotales_dbapi::DbFuture<'a, ()> {
        self.0 += 1;
        Box::pin(async { Ok(()) })
    }
    fn begin_async<'a>(
        &'a mut self,
        _: neotales_dbapi::TxOptions,
    ) -> neotales_dbapi::DbFuture<'a, Box<dyn neotales_dbapi::Transaction<'a> + 'a>> {
        self.0 += 1;
        Box::pin(async { Err(neotales_dbapi::DbError::new(ErrorKind::Unsupported)) })
    }
}

#[test]
fn invalid_last_trusted_step_prevents_all_dispatch() {
    use neotales_dbapi::SessionQueryExt as _;
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };
    let mut session = CountingSession(0);
    let plan = SchemaBuilder::new()
        .create("valid", |t| {
            t.integer("id");
        })
        .dialect_sql(DialectSql::new().mysql("SELECT 1; COMMIT"))
        .build();
    {
        let mut future = std::pin::pin!(session.schema().apply(&plan).execute());
        assert!(matches!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(_))
        ));
    }
    assert_eq!(session.0, 0);
}
