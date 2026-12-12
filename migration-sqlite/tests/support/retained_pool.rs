//! Retains one physical checkout so TEMP-shadow tests exercise the migrator rather than
//! the production provider's checkout cleanup. Never use this adapter outside these tests.
use neotales_dbapi::{
    Capabilities, DbFuture, ImmediateTransaction, Pool, QueryOptions, Reader, Session, SqlitePool,
    Transaction, TxOptions,
};
use neotales_dbapi_sqlite::SqlitePoolProvider;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Slot = Arc<Mutex<Option<Box<dyn ImmediateTransaction>>>>;

pub(crate) struct RetainedPool {
    slot: Slot,
    capabilities: Capabilities,
}

impl RetainedPool {
    pub(crate) async fn new(provider: &SqlitePoolProvider) -> Self {
        Self {
            slot: Arc::new(Mutex::new(Some(
                provider.acquire_sqlite_async().await.unwrap(),
            ))),
            capabilities: provider.capabilities(),
        }
    }
    fn take(&self) -> Lease {
        Lease {
            inner: Some(
                self.slot
                    .lock()
                    .unwrap()
                    .take()
                    .expect("sequential fixture"),
            ),
            slot: self.slot.clone(),
        }
    }
    pub(crate) async fn acquire_sqlite(
        &self,
    ) -> Result<Box<dyn ImmediateTransaction>, neotales_dbapi::DbError> {
        self.acquire_sqlite_async().await
    }
}

impl Pool for RetainedPool {
    fn capabilities(&self) -> Capabilities {
        self.capabilities
    }
    fn acquire_async(&self) -> DbFuture<'_, Box<dyn Session>> {
        let lease = self.take();
        Box::pin(async move { Ok(Box::new(lease) as Box<dyn Session>) })
    }
}
impl SqlitePool for RetainedPool {
    fn busy_timeout(&self) -> Duration {
        Duration::from_millis(100)
    }
    fn acquire_sqlite_async(&self) -> DbFuture<'_, Box<dyn ImmediateTransaction>> {
        let lease = self.take();
        Box::pin(async move { Ok(Box::new(lease) as Box<dyn ImmediateTransaction>) })
    }
}
struct Lease {
    inner: Option<Box<dyn ImmediateTransaction>>,
    slot: Slot,
}
impl Drop for Lease {
    fn drop(&mut self) {
        *self.slot.lock().unwrap() = self.inner.take();
    }
}
impl Session for Lease {
    fn execute_async<'a>(&'a mut self, sql: &'a str, options: QueryOptions) -> DbFuture<'a, u64> {
        self.inner.as_mut().unwrap().execute_async(sql, options)
    }
    fn fetch_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, Box<dyn Reader + 'a>> {
        self.inner.as_mut().unwrap().fetch_async(sql, options)
    }
    fn execute_trusted_script_async<'a>(
        &'a mut self,
        sql: &'a str,
        options: QueryOptions,
    ) -> DbFuture<'a, ()> {
        self.inner
            .as_mut()
            .unwrap()
            .execute_trusted_script_async(sql, options)
    }
    fn begin_async<'a>(
        &'a mut self,
        options: TxOptions,
    ) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        self.inner.as_mut().unwrap().begin_async(options)
    }
}
impl ImmediateTransaction for Lease {
    fn begin_immediate_async<'a>(&'a mut self) -> DbFuture<'a, Box<dyn Transaction<'a> + 'a>> {
        self.inner.as_mut().unwrap().begin_immediate_async()
    }
}
