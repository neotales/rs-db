//! Small model subset shared by plaintext and authenticated TLS live fixtures.
use neotales_dbapi::{model::Fill, prelude::*};
use neotales_dbapi_libsql::LibsqlPoolProvider;

#[neotales_dbapi::model(table = "live_people", timestamps, soft_deletes)]
#[derive(Debug)]
pub(crate) struct Person {
    #[default]
    #[has_many(Post, name = "posts", foreign_key = "person_id")]
    pub id: i64,
    #[fillable]
    pub name: String,
    pub created_at: String,
    pub updated_at: String,
    pub deleted_at: Option<String>,
}

#[neotales_dbapi::model(table = "live_posts")]
#[derive(Debug)]
pub(crate) struct Post {
    #[default]
    pub id: i64,
    pub person_id: i64,
    pub title: String,
}

pub(crate) async fn schema_and_model(pool: &LibsqlPoolProvider) -> Person {
    pool.schema()
        .create("live_people", |t| {
            t.id();
            t.string("name");
            t.timestamps();
            t.soft_deletes();
        })
        .await
        .unwrap();
    pool.schema()
        .create("live_posts", |t| {
            t.id();
            t.big_integer("person_id");
            t.string("title");
        })
        .await
        .unwrap();
    let person = pool
        .model::<Person>()
        .create()
        .fill(Fill::new().set(Person::name, "Ada"))
        .returning()
        .await
        .unwrap();
    assert_eq!(person.name, "Ada");
    assert!(!person.created_at.is_empty());
    assert!(!person.updated_at.is_empty());
    assert!(person.deleted_at.is_none());
    assert!(
        pool.model::<Person>()
            .filter(Person::id.eq(person.id))
            .exists()
            .await
            .unwrap()
    );
    assert_eq!(pool.model::<Person>().count().await.unwrap(), 1);
    assert_eq!(pool.model::<Person>().all().await.unwrap().len(), 1);
    assert_eq!(
        pool.model::<Person>().first_or_fail().await.unwrap().id,
        person.id
    );
    person
}
