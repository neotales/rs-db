//! Real #[model] execution against the local pinned sqld; never a cloud workload.
use neotales_dbapi::{
    model::{Fill, ModelError, load_has_many},
    prelude::*,
};

#[path = "support/models.rs"]
mod models;
#[path = "support/sqld.rs"]
mod sqld;
use models::{Person, Post};
use neotales_dbapi_libsql::LibsqlPoolProvider;

#[test]
#[ignore = "requires Docker; run tests/live.sh"]
fn sqld_fixture_cleanup_after_failure() {
    sqld::assert_cleanup_on_failure();
}

#[tokio::test]
#[ignore = "requires Docker; run tests/live.sh"]
async fn sqld_model_live_contract() {
    let container = sqld::start_sqld();
    let port = sqld::loopback_proxy(sqld::bridge_address(&container)).await;
    let pool = sqld::connect(port).await;
    let person = models::schema_and_model(&pool).await;
    let other = pool
        .model::<Person>()
        .create()
        .fill(Fill::new().set(Person::name, "Grace"))
        .returning()
        .await
        .unwrap();
    pool.model::<Post>()
        .create()
        .set(Post::person_id, person.id)
        .set(Post::title, "First")
        .execute()
        .await
        .unwrap();
    pool.model::<Post>()
        .create()
        .set(Post::person_id, other.id)
        .set(Post::title, "Other parent")
        .execute()
        .await
        .unwrap();
    let parents = pool.model::<Person>().all().await.unwrap();
    let mut session = pool.acquire_async().await.unwrap();
    let children = load_has_many(&mut session.as_mut(), &parents, Person::posts)
        .await
        .unwrap();
    assert_eq!(children[&person.id].len(), 1);
    assert_eq!(children[&person.id][0].title, "First");
    assert_eq!(children[&other.id].len(), 1);
    assert_eq!(children[&other.id][0].title, "Other parent");
    assert_eq!(
        pool.model::<Person>()
            .filter(Person::name.eq("Ada"))
            .count()
            .await
            .unwrap(),
        1
    );
    drop(session);

    assert_eq!(pool.model::<Person>().delete(person.id).await.unwrap(), 1);
    assert!(
        !pool
            .model::<Person>()
            .filter(Person::id.eq(person.id))
            .exists()
            .await
            .unwrap()
    );
    assert_eq!(
        pool.model::<Person>().only_trashed().count().await.unwrap(),
        1
    );
    assert_eq!(
        pool.model::<Person>().with_trashed().count().await.unwrap(),
        2
    );
    assert_eq!(pool.model::<Person>().restore(person.id).await.unwrap(), 1);
    assert_eq!(pool.model::<Person>().count().await.unwrap(), 2);

    transactions_and_fresh_session(&pool, &person).await;
    pool.close();
}

async fn transactions_and_fresh_session(pool: &LibsqlPoolProvider, person: &Person) {
    // A domain failure is not converted to DbError. Roll the savepoint back
    // explicitly before handling it and continuing the outer transaction.
    pool.try_transaction(TxOptions::default(), async |tx| {
        tx.savepoint_async("domain_step").await?;
        tx.model::<Post>()
            .create()
            .set(Post::person_id, person.id)
            .set(Post::title, "rolled back")
            .execute()
            .await?;
        let domain = tx.model::<Person>().find_or_fail(-1).await;
        assert!(matches!(domain, Err(ModelError::NotFound { .. })));
        tx.rollback_to_savepoint_async("domain_step").await?;
        tx.release_savepoint_async("domain_step").await?;
        tx.model::<Post>()
            .create()
            .set(Post::person_id, person.id)
            .set(Post::title, "committed")
            .execute()
            .await?;
        Ok::<_, ModelError>(())
    })
    .await
    .unwrap();
    // A separate failing domain transaction must not commit its earlier write.
    let result = pool
        .try_transaction(TxOptions::default(), async |tx| {
            tx.model::<Post>()
                .create()
                .set(Post::person_id, person.id)
                .set(Post::title, "outer rollback")
                .execute()
                .await?;
            tx.model::<Person>().find_or_fail(-1).await.map(|_| ())
        })
        .await;
    assert!(matches!(
        result,
        Err(neotales_dbapi::TransactionError::Work {
            source: ModelError::NotFound { .. },
            rollback: None
        })
    ));
    let mut fresh = pool.acquire_async().await.unwrap();
    assert_eq!(fresh.model::<Post>().count().await.unwrap(), 3);
    assert!(
        fresh
            .model::<Post>()
            .filter(Post::title.eq("committed"))
            .exists()
            .await
            .unwrap()
    );
    assert!(
        !fresh
            .model::<Post>()
            .filter(Post::title.eq("rolled back"))
            .exists()
            .await
            .unwrap()
    );
    assert!(
        !fresh
            .model::<Post>()
            .filter(Post::title.eq("outer rollback"))
            .exists()
            .await
            .unwrap()
    );
    drop(fresh);
}
