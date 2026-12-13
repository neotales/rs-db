use std::sync::Arc;

use crate::connection::Conn;
use crate::{Connection, Result};

/// A guard for loading SQLite extensions on implementations that support them.
///
/// The remote-only fork returns an error when enabling extension loading.
///
/// # Example
///
/// ```no_run
/// use libsql::{Connection, LoadExtensionGuard};
///
/// fn try_enable(connection: &Connection) -> Result<(), libsql::Error> {
///     let _guard = LoadExtensionGuard::new(connection)?;
///     Ok(())
/// }
/// ```
pub struct LoadExtensionGuard {
    pub(crate) conn: Arc<dyn Conn + Send + Sync>,
}

impl LoadExtensionGuard {
    pub fn new(conn: &Connection) -> Result<LoadExtensionGuard> {
        let conn = conn.conn.clone();
        conn.enable_load_extension(true).map(|_| Self { conn })
    }
}

impl Drop for LoadExtensionGuard {
    fn drop(&mut self) {
        let _ = self.conn.enable_load_extension(false);
    }
}
