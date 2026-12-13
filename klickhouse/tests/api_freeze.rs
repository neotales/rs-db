//! External construction of extensible connection options.
use klickhouse::{ClientOptions, NativeParameter, QueryEvent};

#[test]
fn client_options_have_complete_fluent_construction() {
    let options = ClientOptions::new()
        .with_username("reader".into())
        .with_password(String::new())
        .with_default_database(String::new())
        .with_tcp_nodelay(false)
        .with_settings(indexmap::IndexMap::new());
    let ClientOptions { tcp_nodelay, .. } = &options;
    assert!(!tcp_nodelay);
    assert_eq!(options.username, "reader");
}

#[test]
fn protocol_events_and_parameters_have_open_matching_contracts() {
    let event = QueryEvent::EndOfStream;
    assert!(matches!(event, QueryEvent::EndOfStream));
    let parameter = NativeParameter::Text("bound");
    let text = match parameter {
        NativeParameter::Text(value) => Some(value),
        _ => None,
    };
    assert_eq!(text, Some("bound"));
}
