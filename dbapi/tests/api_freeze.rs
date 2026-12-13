//! External construction and matching contracts for the 0.1 API.
use std::time::Duration;

use neotales_dbapi::{
    Capabilities, DbEvent, Dialect, ExecuteOptions, Operation, PoolDefaults, PoolPolicy,
    TelemetryOutcome, TxOptions,
    schema::{SchemaOpPreview, SchemaOperationPreview, SchemaPlanPreview},
};

#[test]
fn public_records_use_constructors_and_fluent_overrides() {
    let capabilities = Capabilities::new()
        .with_transactions(true)
        .with_isolation_level(true)
        .with_read_only_transactions(true)
        .with_trusted_scripts(true);
    assert!(capabilities.transactions && capabilities.trusted_scripts);
    let options = TxOptions::new()
        .with_isolation(Some(neotales_dbapi::IsolationLevel::Serializable))
        .with_read_only(Some(true));
    assert_eq!(options.read_only, Some(true));
    let execute = ExecuteOptions::new().with_timeout_ms(Some(10));
    assert_eq!(execute.timeout_ms, Some(10));
    let defaults = PoolDefaults::new().with_timeout(Some(Duration::from_secs(1)));
    let policy = PoolPolicy::new()
        .with_default_timeout(defaults.timeout)
        .with_telemetry_enabled(true);
    assert!(policy.telemetry_enabled);
    let event = DbEvent::new(
        Operation::Execute,
        Duration::ZERO,
        TelemetryOutcome::Success,
    )
    .with_sql(None);
    let DbEvent { operation, .. } = event;
    assert!(matches!(operation, Operation::Execute));

    let operation = SchemaOperationPreview::new(
        0,
        Dialect::Sqlite,
        SchemaOpPreview::Static(vec!["SELECT 1".into()]),
    );
    let preview = SchemaPlanPreview::new(vec![operation]);
    let SchemaPlanPreview { operations, .. } = preview;
    let classification = match &operations[0].outcome {
        SchemaOpPreview::Static(sql) => sql.len(),
        _ => 0, // Unknown outcomes are not evidence that static compilation succeeded.
    };
    assert_eq!(classification, 1);
}

#[cfg(all(feature = "pool", not(target_arch = "wasm32")))]
#[test]
fn pool_config_has_fluent_overrides_without_literals() {
    use neotales_dbapi::pool::PoolConfig;
    let config = PoolConfig::new(2)
        .with_connect_timeout(Duration::from_secs(3))
        .with_idle_ttl(Duration::from_secs(30))
        .with_max_lifetime(Some(Duration::from_secs(60)))
        .with_reset_timeout(Duration::from_secs(1))
        .with_test_before_acquire(true)
        .with_max_connections(3);
    config.validate().unwrap();
    assert_eq!(config.max_connections, 3);
}

#[test]
#[allow(clippy::match_like_matches_macro)] // Exercise explicit wildcard arms as an external caller.
fn frozen_enums_allow_conservative_external_matching() {
    fn supported(dialect: Dialect) -> bool {
        match dialect {
            Dialect::Sqlite => true,
            _ => false,
        }
    }
    fn retryable(kind: neotales_dbapi::ErrorKind) -> bool {
        match kind {
            neotales_dbapi::ErrorKind::Busy => true,
            _ => false,
        }
    }
    assert!(supported(Dialect::Sqlite));
    assert!(!supported(Dialect::Postgres));
    assert!(!retryable(neotales_dbapi::ErrorKind::Unsupported));
}

#[test]
#[cfg(feature = "model")]
fn relation_budgets_have_defaults_setters_and_open_patterns() {
    use neotales_dbapi::model::RelationBudget;

    assert_eq!(RelationBudget::default().max_edges, 10_000);
    let budget = RelationBudget::new()
        .with_max_edges(12)
        .with_max_related(13)
        .with_max_output_items(14);
    let RelationBudget { max_edges, .. } = budget;
    assert_eq!(max_edges, 12);
    assert_eq!(budget.max_related, 13);
    assert_eq!(budget.max_output_items, 14);
}

#[test]
fn extensible_records_have_external_constructors_setters_and_patterns() {
    use neotales_dbapi::{
        query::{Cte, JoinClause, JoinKind, OrderBy, Select},
        schema::{IndexColumn, IndexDirection},
    };

    let index = IndexColumn::new("id")
        .direction(IndexDirection::Desc)
        .prefix(8);
    let IndexColumn {
        name, prefix_len, ..
    } = index;
    assert_eq!(name, "id");
    assert_eq!(prefix_len, Some(8));

    let order = OrderBy::desc("id").nulls_last();
    let OrderBy { nulls, .. } = order;
    assert!(nulls.is_some());

    let join = JoinClause::new(
        JoinKind::Inner,
        neotales_dbapi::query::TableRef::new("items").unwrap(),
    )
    .with_on(
        neotales_dbapi::query::col("items.owner_id").eq(neotales_dbapi::query::col("owners.id")),
    );
    let JoinClause { on, .. } = join;
    assert!(on.is_some());

    let cte = Cte::new(
        neotales_dbapi::query::Ident::new("recent").unwrap(),
        Select::new(),
    )
    .recursive(true);
    let Cte { recursive, .. } = cte;
    assert!(recursive);
}
