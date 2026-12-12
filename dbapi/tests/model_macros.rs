//! Attribute expansion contracts; legacy derive fixtures remain unchanged.
#![cfg(feature = "model-macros")]
use neotales_dbapi as renamed;
use renamed::{
    DbError, DbType, ErrorKind, FromRow, Row, Value,
    model::{Model, ModelHooks},
    query::{Insert, Query, ToRow},
};

#[renamed::model(table = "credentials")]
#[derive(Clone, ::core::fmt::Debug)]
struct SecretRecord {
    id: i64,
    #[hidden]
    password_hash: String,
    #[hidden]
    api_token: String,
}

#[renamed::model(table = "ordinary")]
#[derive(Debug)]
struct OrdinaryRecord {
    id: i64,
    name: String,
}

#[renamed::model(table = "ordinary", schema = "app")]
struct QualifiedRecord {
    id: i64,
    #[fillable]
    name: String,
}

#[test]
fn derived_columns_preserve_schema_assignment_ownership() {
    assert_eq!(QualifiedRecord::name.schema_name(), Some("app"));
    let fill = renamed::model::Fill::<QualifiedRecord>::new().set(QualifiedRecord::name, "Ada");
    assert_eq!(fill.get("name"), Some(&Value::Text("Ada".into())));
    let fill =
        renamed::model::Fill::<QualifiedRecord>::new().set(OrdinaryRecord::name, "wrong schema");
    assert!(fill.get("name").is_none());
}
#[test]
fn model_debug_redacts_hidden_fields_only() {
    let output = format!(
        "{:?}",
        SecretRecord {
            id: 7,
            password_hash: "unique-secret-marker".into(),
            api_token: "unique-token-marker".into(),
        }
        .clone()
    );
    assert!(output.contains("id: 7"));
    assert!(output.contains("password_hash: \"[hidden]\""));
    assert!(!output.contains("unique-secret-marker"));
    assert!(!output.contains("unique-token-marker"));
    assert!(output.contains("api_token: \"[hidden]\""));
    let output = format!(
        "{:?}",
        OrdinaryRecord {
            id: 1,
            name: "visible".into()
        }
    );
    assert!(output.contains("name: \"visible\""));
}

#[allow(dead_code)]
mod shadowed_prelude {
    enum Option {}
    enum Result {}
    struct Some;
    struct None;
    struct Ok;
    struct Err;
    struct Vec;
    struct String;
    struct Box;
    trait Default {}
    trait Clone {}
    trait Copy {}
    trait Debug {}
    trait PartialEq {}
    trait Eq {}

    #[neotales_dbapi::model(table = "shadowed_debug")]
    #[derive(::core::fmt::Debug)]
    struct DebugRecord {
        id: i64,
        #[hidden]
        secret: ::std::string::String,
    }

    #[test]
    fn hidden_debug_is_fully_hygienic() {
        let debug = ::std::format!(
            "{:?}",
            DebugRecord {
                id: 1,
                secret: "hidden-marker".into()
            }
        );
        assert!(debug.contains("[hidden]"));
        assert!(!debug.contains("hidden-marker"));
    }

    #[derive(::core::clone::Clone)]
    struct Level(i64);
    impl ::core::convert::TryFrom<i64> for Level {
        type Error = ();
        fn try_from(value: i64) -> ::core::result::Result<Self, ()> {
            ::core::result::Result::Ok(Self(value))
        }
    }
    impl From<Level> for i64 {
        fn from(value: Level) -> Self {
            value.0
        }
    }
    #[neotales_dbapi::model(table = "shadowed", schema = "app", timestamps, soft_deletes)]
    struct Record {
        #[default]
        #[has_many(Record, name = "children", foreign_key = "parent")]
        #[has_one(Record, name = "child", foreign_key = "parent")]
        #[belongs_to_many(
            Record,
            name = "peers",
            table = "edges",
            parent_fk = "parent",
            related_fk = "child"
        )]
        id: i64,
        #[belongs_to(Record, name = "owner")]
        parent: i64,
        #[belongs_to(Record, name = "optional_owner")]
        optional_parent: ::core::option::Option<i64>,
        #[cast(i64)]
        level: Level,
        #[skip]
        cache: ::std::string::String,
        #[default]
        #[skip_if_none]
        label: ::core::option::Option<::std::string::String>,
        created_at: ::std::string::String,
        updated_at: ::std::string::String,
        deleted_at: ::core::option::Option<::std::string::String>,
    }

    #[test]
    fn generated_items_do_not_resolve_in_caller_prelude() {
        use neotales_dbapi::model::Model;
        assert_eq!(
            <Record as Model>::SCHEMA,
            ::core::option::Option::Some("app")
        );
        assert_eq!(<Record as Model>::FIELDS.len(), 8);
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Level(i64);
impl TryFrom<i64> for Level {
    type Error = ();
    fn try_from(value: i64) -> Result<Self, ()> {
        if value >= 0 { Ok(Self(value)) } else { Err(()) }
    }
}
#[allow(clippy::from_over_into)] // The public cast contract requires Into, not necessarily From.
impl Into<i64> for Level {
    fn into(self) -> i64 {
        self.0
    }
}

#[renamed::model(table = "people", crate = "renamed", timestamps, soft_deletes)]
#[derive(Clone, Debug, PartialEq)]
struct Person {
    #[skip]
    cached: String,
    #[default]
    #[has_one(Profile, name = "profile", foreign_key = "owner")]
    #[has_many(Profile, name = "profiles", foreign_key = "owner")]
    #[belongs_to_many(
        Profile,
        name = "memberships",
        table = "members",
        parent_fk = "person",
        related_fk = "profile"
    )]
    id: i64,
    #[fillable]
    #[column("display_name")]
    name: String,
    #[cast(i64)]
    #[fillable]
    level: Level,
    #[hidden]
    #[guarded]
    secret: String,
    #[default]
    #[skip_if_none]
    nickname: Option<String>,
    #[column("created")]
    created_at: String,
    updated_at: String,
    deleted_at: Option<String>,
}
#[renamed::model(primary_key = "profile_id", hooks)]
#[derive(Clone, Debug)]
struct Profile {
    #[default]
    profile_id: i64,
    #[belongs_to(Person, name = "person")]
    owner: Option<i64>,
}
impl ModelHooks for Profile {}

#[renamed::model(schema = "app", crate = "renamed")]
#[derive(Debug, PartialEq)]
#[repr(C)]
struct RawName {
    #[skip]
    cache: String,
    #[key]
    #[column("pk")]
    r#type: i64,
    #[default]
    r#match: String,
}

#[test]
fn raw_identifiers_key_flags_and_cached_skipped_ordinals() {
    use std::sync::Arc;
    let schema: Arc<[Arc<str>]> = Arc::from([Arc::from("pk"), Arc::from("match")]);
    let first = Row::from_shared(
        Arc::clone(&schema),
        vec![Value::I64(1), Value::Text("one".into())],
    )
    .unwrap();
    let second = Row::from_shared(schema, vec![Value::I64(2), Value::Text("two".into())]).unwrap();
    let third = Row::new(vec![("pk".into(), Value::I64(3))]).unwrap();
    let decoded = RawName::from_rows(&[first, second, third]).unwrap();
    assert_eq!(
        decoded[1],
        RawName {
            cache: String::new(),
            r#type: 2,
            r#match: "two".into()
        }
    );
    assert_eq!(decoded[2].r#match, "");
    assert_eq!(*decoded[1].key(), 2);
    assert_eq!(RawName::TABLE, "raw_name");
    assert_eq!(RawName::r#type.column_name(), "pk");
    assert_eq!(RawName::r#match.column_name(), "match");
    let built = Insert::into(RawName::table())
        .row(decoded[0].to_named_row())
        .render(renamed::Dialect::Postgres)
        .unwrap();
    assert_eq!(
        built.sql(),
        "INSERT INTO \"app\".\"raw_name\" (\"pk\", \"match\") VALUES ($1, $2)"
    );
}

fn row(level: Value) -> Row {
    Row::new(vec![
        ("id".into(), Value::I64(1)),
        ("display_name".into(), Value::Text("Ada".into())),
        ("level".into(), level),
        ("secret".into(), Value::Text("secret".into())),
        ("created".into(), Value::Text("stamp".into())),
        ("updated_at".into(), Value::Text("stamp".into())),
        ("deleted_at".into(), Value::Null(DbType::Text)),
    ])
    .unwrap()
}
#[test]
fn normalized_codegen_supports_skips_cached_ordinals_casts_hidden_and_renames() {
    let rows = [row(Value::I64(2)), row(Value::I64(3))];
    let decoded = Person::from_rows(&rows).unwrap();
    assert_eq!(decoded[0], Person::from_row(&rows[0]).unwrap());
    assert_eq!(decoded[1].level, Level(3));
    assert_eq!(decoded[0].cached, "");
    assert_eq!(Person::CREATED_AT, Some("created"));
    assert_eq!(Person::primary_key(), Some("id"));
    assert_eq!(Profile::primary_key(), Some("profile_id"));
    assert!(!Person::columns().contains(&"cached"));
    assert_eq!(Person::level.column_name(), "level");
    assert_eq!(Person::name.column_name(), "display_name");
    let visible = decoded[0].visible_attributes();
    assert_eq!(
        visible.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        [
            "id",
            "display_name",
            "level",
            "created",
            "updated_at",
            "deleted_at"
        ]
    );
    assert_eq!(visible[2].1, Value::I64(2));
    let query = Insert::into(Person::table()).row(decoded[0].to_named_row());
    let (sql, options) = query
        .render(renamed::Dialect::Sqlite)
        .unwrap()
        .into_sql_and_options();
    assert!(!sql.contains("nickname"));
    assert!(
        options
            .parameters
            .iter()
            .any(|parameter| parameter.value() == &Value::I64(2))
    );
    let profile = Profile {
        profile_id: 1,
        owner: Some(7),
    };
    assert_eq!((Profile::person.foreign_key)(&profile), Some(7));
    let _ = (Person::profiles, Person::profile, Person::memberships);
}
#[test]
fn default_only_applies_to_missing_and_reverse_cast_is_checked() {
    assert_eq!(
        Person::from_row(&row(Value::I64(-1))).unwrap_err().kind(),
        ErrorKind::Decode
    );
    assert_eq!(
        Person::from_rows(&[row(Value::I64(-1))])
            .unwrap_err()
            .kind(),
        ErrorKind::Decode
    );
    let null_id = Row::new(vec![
        ("profile_id".into(), Value::Null(DbType::I64)),
        ("owner".into(), Value::I64(1)),
    ])
    .unwrap();
    assert_eq!(
        Profile::from_row(&null_id).unwrap_err().kind(),
        ErrorKind::Null
    );
    let missing = Row::new(vec![("owner".into(), Value::I64(1))]).unwrap();
    assert_eq!(Profile::from_rows(&[missing]).unwrap()[0].profile_id, 0);
    let field = Person::FIELDS
        .iter()
        .find(|field| field.column == "level")
        .unwrap();
    let result: Result<(), DbError> = (field.validate)(&Value::I64(-1));
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Decode);
}
