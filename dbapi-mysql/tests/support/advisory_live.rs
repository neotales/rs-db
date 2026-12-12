//! Package-local MySQL-family live lock ownership contract.

use neotales_dbapi::{
    DbError, ErrorKind, Pool, QueryOptions, Session, TxOptions,
    advisory::{AdvisoryLock, LockError},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

async fn second_connection_acquires(session: &mut dyn Session) {
    let value = session
        .fetch_scalar_async(
            "SELECT GET_LOCK(?, ?)",
            QueryOptions::new()
                .bind_text("dbapi-advisory-live")
                .bind_i64(2),
        )
        .await
        .unwrap();
    assert_eq!(value, neotales_dbapi::Value::I64(1));
    assert_eq!(
        session
            .fetch_scalar_async(
                "SELECT RELEASE_LOCK(?)",
                QueryOptions::new().bind_text("dbapi-advisory-live"),
            )
            .await
            .unwrap(),
        neotales_dbapi::Value::I64(1)
    );
}

pub(crate) async fn contract(pool: &dyn Pool) {
    let lock = AdvisoryLock::new("dbapi-advisory-live", 101, Duration::from_secs(2)).unwrap();
    // Keep this lease across every call so acquisition proves cross-connection release.
    let mut second = pool.acquire_async().await.unwrap();
    lock.session(pool, |_| Box::pin(async { Ok(()) }))
        .await
        .unwrap();
    second_connection_acquires(second.as_mut()).await;
    lock.transaction(pool, TxOptions::default(), |_| Box::pin(async { Ok(()) }))
        .await
        .unwrap();
    second_connection_acquires(second.as_mut()).await;
    let result = lock
        .transaction::<(), _>(pool, TxOptions::default(), |_| {
            Box::pin(async { Err(DbError::new(ErrorKind::Cancelled)) })
        })
        .await;
    assert!(matches!(
        result,
        Err(LockError::Failed {
            rollback: None,
            release: None,
            ..
        })
    ));
    second_connection_acquires(second.as_mut()).await;

    let cancelled_id = Arc::new(AtomicI64::new(0));
    let observed_id = cancelled_id.clone();
    let interrupted = tokio::time::timeout(
        Duration::from_millis(250),
        lock.session::<(), _>(pool, move |session| {
            Box::pin(async move {
                let value = session
                    .fetch_scalar_async("SELECT CONNECTION_ID()", QueryOptions::new())
                    .await?;
                let neotales_dbapi::Value::I64(id) = value else {
                    return Err(DbError::new(ErrorKind::Decode));
                };
                observed_id.store(id, Ordering::SeqCst);
                std::future::pending().await
            })
        }),
    )
    .await;
    assert!(interrupted.is_err());
    assert!(
        cancelled_id.load(Ordering::SeqCst) > 0,
        "callback must have acquired the lock"
    );
    second_connection_acquires(second.as_mut()).await;
    let mut next = pool.acquire_async().await.unwrap();
    let id = next
        .fetch_scalar_async("SELECT CONNECTION_ID()", QueryOptions::new())
        .await
        .unwrap();
    assert_ne!(
        id,
        neotales_dbapi::Value::I64(cancelled_id.load(Ordering::SeqCst)),
        "cancelled physical lease must never be reused"
    );
}
