//! External construction of extensible combined migration errors.
#![forbid(unsafe_code)]

use neotales_dbapi::DbError;
use neotales_migration_clickhouse::{DirtyState, Error};

#[test]
fn combined_errors_have_external_construction_and_open_matching() {
    let _: fn(DirtyState, DbError, Error) -> Error = Error::failed_stage;
    let error = Error::operation_and_release(Error::Configuration, Error::LockTimeout);
    match error {
        Error::OperationAndRelease {
            operation, release, ..
        } => {
            assert!(matches!(*operation, Error::Configuration));
            assert!(matches!(*release, Error::LockTimeout));
        }
        _ => panic!("expected combined failure"),
    }
}
