//! Executor adapters preserve the effective budget of resilience-wrapped pools.
use neotales_dbapi::{Executor, Pool, PoolDefaults, RowLimit};
use neotales_dbapi_resilience::{DbResiliencePolicy, ResilientPool};
use neotales_dbapi_resilience::{Delay, RetryPolicy};
use std::sync::Arc;

struct BoundedPool(RowLimit);
impl Pool for BoundedPool {
    fn acquire_async(&self) -> neotales_dbapi::DbFuture<'_, Box<dyn neotales_dbapi::Session>> {
        panic!("reading effective defaults must not acquire a lease");
    }
    fn capabilities(&self) -> neotales_dbapi::Capabilities {
        neotales_dbapi::Capabilities::default()
    }
    fn defaults(&self) -> PoolDefaults {
        PoolDefaults {
            limit: self.0,
            ..Default::default()
        }
    }
}
#[test]
fn borrowed_and_shared_executors_keep_resilient_pool_defaults() {
    let cap = RowLimit::new(1, 32).unwrap().with_max_columns(1).unwrap();
    let pool = ResilientPool::new(
        BoundedPool(cap),
        DbResiliencePolicy::new(
            RetryPolicy::new(1, Delay::Fixed(std::time::Duration::ZERO)).unwrap(),
        ),
    );
    assert_eq!(Executor::fetch_defaults(&&pool), cap);
    let shared: Arc<dyn Pool> = Arc::new(pool);
    assert_eq!(Executor::fetch_defaults(&shared), cap);
}
