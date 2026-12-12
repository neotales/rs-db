//! Rollback traverses the validated prefix, not consecutive version numbers.
use neotales_migration::{Applied, Error, Migration, Migrations};

#[test]
fn rollback_partial_zero_multi_missing_down_and_baseline() {
    let make = |version, down| Migration::new(version, format!("m{version}"), "UP", down).unwrap();
    let definitions = Migrations::new(vec![
        make(10, Some("DOWN10".into())).into_baseline(),
        make(30, Some("DOWN30".into())),
        make(90, Some("DOWN90".into())),
        make(100, None),
    ])
    .unwrap();
    let applied = definitions
        .as_slice()
        .iter()
        .map(|m| Applied {
            version: m.version(),
            checksum: m.checksum().into(),
        })
        .collect::<Vec<_>>();
    let state = definitions
        .validate_state(applied[..3].to_vec(), "fp".into(), Some(applied[0].clone()))
        .unwrap();
    assert!(definitions.plan_down(&state, "fp", 0).unwrap().is_empty());
    let plan = definitions.plan_down(&state, "fp", 2).unwrap();
    assert_eq!(
        plan.iter()
            .map(|p| (p.version, p.sql.as_str()))
            .collect::<Vec<_>>(),
        [(90, "DOWN90"), (30, "DOWN30")]
    );
    assert_eq!(definitions.plan_down(&state, "fp", 3), Err(Error::Baseline));
    assert_eq!(definitions.plan_down(&state, "fp", 4), Err(Error::Baseline));
    let full = definitions
        .validate_state(applied.clone(), "fp".into(), Some(applied[0].clone()))
        .unwrap();
    assert_eq!(
        definitions.plan_down(&full, "fp", 1),
        Err(Error::MissingDown)
    );
    assert!(definitions.plan_down(&full, "fp", 0).unwrap().is_empty());
    let mut drifted = applied[..2].to_vec();
    drifted[1].version = 11;
    assert_eq!(
        definitions.validate_state(drifted, "fp".into(), Some(applied[0].clone())),
        Err(Error::HistoryDrift)
    );
}
