//! External construction of extensible connection options.
use klickhouse::ClientOptions;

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
