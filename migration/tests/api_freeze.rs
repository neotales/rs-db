//! External records remain constructible while new variants/fields remain possible.
use neotales_dbapi::ErrorKind;
use neotales_migration::{
    FlattenAssessment, FlattenDecision, Migrations, Planned, SchemaDirection, SchemaMigrationError,
};

#[test]
#[allow(clippy::match_like_matches_macro)] // Explicit wildcard is the contract under test.
fn planning_records_have_public_constructors() {
    let planned = Planned::new(1, "SELECT 1".into()).with_version(2);
    let Planned { version, .. } = planned;
    assert_eq!(version, 2);
    let state = Migrations::new(vec![])
        .unwrap()
        .validate_state(vec![], String::new(), None)
        .unwrap();
    let assessment = FlattenAssessment::new(FlattenDecision::FreshBaseline, state);
    let FlattenAssessment { decision, .. } = assessment;
    let fresh = match decision {
        FlattenDecision::FreshBaseline => true,
        _ => false,
    };
    assert!(fresh);
}

#[test]
fn compile_variant_uses_a_factory_and_open_payload_pattern() {
    let error = SchemaMigrationError::compile(3, 2, SchemaDirection::Down, ErrorKind::Unsupported);
    let location = match error {
        SchemaMigrationError::Compile {
            version,
            op_index,
            direction,
            ..
        } => {
            // A binary direction deliberately remains closed.
            let down = match direction {
                SchemaDirection::Up => false,
                SchemaDirection::Down => true,
            };
            Some((version, op_index, down))
        }
        _ => None,
    };
    assert_eq!(location, Some((3, 2, true)));
}
