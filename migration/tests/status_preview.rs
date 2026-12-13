//! Status and dry runs never need a writer or a driver.
use neotales_dbapi::{
    Dialect, ErrorKind,
    query::Ident,
    schema::{SchemaBuilder, SchemaCompileOptions, SchemaOpPreview},
};
use neotales_migration::{
    Applied, Error, Migration, Migrations, PersistedHistory, SchemaDirection, SchemaMigration,
    SchemaMigrationError,
};

fn definition(version: u64, down: bool) -> Migration {
    Migration::new(
        version,
        format!("step_{version}"),
        "PRIVATE UP SQL",
        down.then(|| "PRIVATE DOWN SQL".into()),
    )
    .unwrap()
}
fn history(suite: &Migrations, count: usize) -> PersistedHistory {
    PersistedHistory {
        applied: suite.as_slice()[..count]
            .iter()
            .map(|m| Applied {
                version: m.version(),
                checksum: m.checksum().into(),
            })
            .collect(),
        binding_fingerprint: "binding".into(),
        barrier: None,
    }
}
#[test]
fn status_absent_partial_current_and_drift() {
    let suite = Migrations::new(vec![definition(1, true), definition(2, false)]).unwrap();
    let empty = suite.status(None, "binding").unwrap();
    assert!(empty.applied().is_empty());
    assert!(empty.head().is_none());
    assert_eq!(empty.pending().len(), 2);
    assert_eq!(empty.dry_run_up().unwrap().len(), 2);
    assert_eq!(empty.dry_run_down(1), Err(Error::Baseline));
    let partial = history(&suite, 1);
    let status = suite.status(Some(&partial), "binding").unwrap();
    assert_eq!(status.head().unwrap().name(), "step_1");
    assert!(status.applied()[0].is_reversible());
    assert_eq!(status.pending()[0].version(), 2);
    assert!(!status.pending()[0].is_reversible());
    assert_eq!(status.dry_run_down(1).unwrap()[0].sql(), "PRIVATE DOWN SQL");
    assert_eq!(status.state().applied().len(), 1);
    let current = history(&suite, 2);
    let status = suite.status(Some(&current), "binding").unwrap();
    assert!(status.pending().is_empty());
    assert!(status.dry_run_up().unwrap().is_empty());
    assert_eq!(status.dry_run_down(1), Err(Error::MissingDown));
    assert!(matches!(
        suite.status(Some(&current), "changed"),
        Err(Error::BindingDrift)
    ));
    let mut changed = partial.clone();
    changed.applied[0].checksum = "modified".into();
    assert!(matches!(
        suite.status(Some(&changed), "binding"),
        Err(Error::Modified)
    ));
    changed = partial;
    changed.applied[0].version = 9;
    assert!(matches!(
        suite.status(Some(&changed), "binding"),
        Err(Error::HistoryDrift)
    ));
    let debug = format!("{suite:?} {:?} {status:?}", empty.dry_run_up().unwrap());
    assert!(!debug.contains("PRIVATE"));
    assert!(debug.contains("[redacted sql]"));
    assert_eq!(suite.as_slice()[0].up_sql(), "PRIVATE UP SQL");
    assert_eq!(suite.as_slice()[0].down_sql(), Some("PRIVATE DOWN SQL"));
}
#[test]
fn status_preserves_baseline_barrier() {
    let suite = Migrations::new(vec![
        definition(10, false).into_baseline(),
        definition(11, true),
    ])
    .unwrap();
    let mut persisted = history(&suite, 2);
    persisted.barrier = persisted.applied.first().cloned();
    let status = suite.status(Some(&persisted), "binding").unwrap();
    assert_eq!(status.barrier().unwrap().version, 10);
    assert_eq!(status.dry_run_down(1).unwrap()[0].version, 11);
    assert_eq!(status.dry_run_down(2), Err(Error::Baseline));
    persisted.barrier = None;
    assert!(matches!(
        suite.status(Some(&persisted), "binding"),
        Err(Error::InvalidBaseline)
    ));
}
#[test]
fn schema_preview_classifies_each_operation_and_keeps_strict_compilation() {
    let plan = SchemaBuilder::new()
        .create("users", |t| {
            t.id();
        })
        .table("users", |t| {
            t.string("name").length(160).change();
        })
        .create_schema("tenant")
        .raw("")
        .build();
    let preview = plan
        .preview(Dialect::Sqlite, &SchemaCompileOptions::default())
        .unwrap();
    assert_eq!(preview.operations.len(), 4);
    for (index, operation) in preview.operations.iter().enumerate() {
        assert_eq!(operation.op_index, index);
        assert_eq!(operation.dialect, Dialect::Sqlite);
    }
    assert!(matches!(
        preview.operations[0].outcome,
        SchemaOpPreview::Static(_)
    ));
    assert!(matches!(
        preview.operations[1].outcome,
        SchemaOpPreview::RequiresLiveInspection
    ));
    assert!(matches!(
        preview.operations[2].outcome,
        SchemaOpPreview::Unsupported
    ));
    assert!(matches!(
        preview.operations[3].outcome,
        SchemaOpPreview::Invalid(_)
    ));
    assert_eq!(
        plan.to_sql(Dialect::Sqlite).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    let plan = SchemaBuilder::new()
        .create("users", |t| {
            t.id();
        })
        .build();
    let options = SchemaCompileOptions::default()
        .default_schema(Dialect::Postgres, Ident::new("tenant").unwrap());
    let preview = plan.preview(Dialect::Postgres, &options).unwrap();
    let SchemaOpPreview::Static(sql) = &preview.operations[0].outcome else {
        panic!("expected static SQL")
    };
    assert!(sql[0].contains("\"tenant\".\"users\""));
    assert_eq!(
        *sql,
        plan.to_sql_with_options(Dialect::Postgres, &options)
            .unwrap()
    );
}
#[test]
fn detailed_schema_failures_have_safe_location_and_direction() {
    let up = SchemaMigration::new(7, "private", |b| {
        b.raw("PRIVATE SQL").create_schema("tenant")
    });
    assert!(matches!(
        up.compile_detailed(Dialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            version: 7,
            op_index: 1,
            direction: SchemaDirection::Up,
            cause: ErrorKind::Unsupported,
            ..
        })
    ));
    let down = SchemaMigration::new(8, "private", |b| b.raw("PRIVATE SQL"))
        .with_down(|b| b.create_schema("tenant"));
    assert!(matches!(
        down.compile_detailed(Dialect::Sqlite, &SchemaCompileOptions::default()),
        Err(SchemaMigrationError::Compile {
            version: 8,
            op_index: 0,
            direction: SchemaDirection::Down,
            cause: ErrorKind::Unsupported,
            ..
        })
    ));
    assert!(!format!("{down:?}").contains("PRIVATE SQL"));
}
