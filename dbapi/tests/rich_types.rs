//! Tests for rich typed SQL values (`DbUuid`, `DbDate`, `DbTimestamp`, `DbTimestampTz`,
//! `DbDecimal`, `DbJson`) and optional crate conversions (`uuid`, `chrono`, `time`,
//! `rust_decimal`, `serde_json`).

#[cfg(any(
    feature = "uuid",
    feature = "chrono",
    feature = "time",
    feature = "rust_decimal",
    feature = "serde_json"
))]
use neotales_dbapi::FromValue;
use neotales_dbapi::{
    DbDate, DbDecimal, DbJson, DbTimestamp, DbTimestampTz, DbType, DbUuid, Dialect, ErrorKind,
    InvalidArgumentReason, Parameter, Row, Value,
    query::{Query, Select, TypedCol},
};

#[test]
fn core_rich_wrappers_validate_encode_and_decode_round_trips() {
    let uuid = DbUuid::parse("01234567-89ab-cdef-0123-456789abcdef").unwrap();
    let date = DbDate::parse("2024-02-29").unwrap();
    let ts = DbTimestamp::parse("2024-02-29T12:34:56.789").unwrap();
    let tstz = DbTimestampTz::parse("2024-02-29T14:34:56.789+02:00").unwrap();
    assert_eq!(ts.unix_micros(), tstz.unix_micros());
    let dec = DbDecimal::new("12345.6789").unwrap();
    let json = DbJson::new(r#"{"ok":true}"#).unwrap();

    // Reject invalid payloads
    assert_eq!(
        Parameter::decimal("NaN").unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        Parameter::json("{bad").unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        Parameter::date(10_000_000).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        Parameter::new(DbType::Uuid, Value::I64(1))
            .unwrap_err()
            .reason(),
        Some(InvalidArgumentReason::ParameterTypeMismatch)
    );

    // Parameter construction + row round-trip (both native Value::* and canonical Value::Text)
    let typed_row = Row::new(vec![
        ("u".to_owned(), Value::from(uuid)),
        ("d".to_owned(), Value::from(date)),
        ("t".to_owned(), Value::from(ts)),
        ("tz".to_owned(), Value::from(tstz)),
        ("dec".to_owned(), Value::from(dec.clone())),
        ("j".to_owned(), Value::from(json.clone())),
    ])
    .unwrap();
    assert!(typed_row.encoded_bytes().unwrap() > 16 + 4 + 8 + 8);
    assert!(typed_row.estimated_heap_bytes() > 0);
    assert_eq!(typed_row.read::<DbUuid>("u").unwrap(), uuid);
    assert_eq!(typed_row.read::<DbDate>("d").unwrap(), date);
    assert_eq!(typed_row.read::<DbTimestamp>("t").unwrap(), ts);
    assert_eq!(typed_row.read::<DbTimestampTz>("tz").unwrap(), tstz);
    assert_eq!(typed_row.read::<DbDecimal>("dec").unwrap(), dec);
    assert_eq!(typed_row.read::<DbJson>("j").unwrap(), json);

    // Text-backed decoding compatibility (used by SQLite/LibSQL/D1 untyped expressions)
    let text_row = Row::new(vec![
        ("u".to_owned(), Value::Text(uuid.to_string())),
        ("d".to_owned(), Value::Text(date.to_string())),
        ("t".to_owned(), Value::Text(ts.to_string())),
        ("tz".to_owned(), Value::Text(tstz.to_string())),
        ("dec".to_owned(), Value::Text(dec.to_string())),
        ("j".to_owned(), Value::Text(json.to_string())),
    ])
    .unwrap();
    assert_eq!(text_row.read::<DbUuid>("u").unwrap(), uuid);
    assert_eq!(text_row.read::<DbDate>("d").unwrap(), date);
    assert_eq!(text_row.read::<DbTimestamp>("t").unwrap(), ts);
    assert_eq!(text_row.read::<DbTimestampTz>("tz").unwrap(), tstz);
    assert_eq!(text_row.read::<DbDecimal>("dec").unwrap(), dec);
    assert_eq!(text_row.read::<DbJson>("j").unwrap(), json);

    // Option<T> typed nulls + TypedCol binding
    let null_row = Row::new(vec![
        ("u".to_owned(), Value::Null(DbType::Uuid)),
        ("d".to_owned(), Value::Null(DbType::I64)),
    ])
    .unwrap();
    assert_eq!(null_row.read::<Option<DbUuid>>("u").unwrap(), None);
    assert_eq!(
        null_row.read::<Option<DbDate>>("d").unwrap_err().kind(),
        ErrorKind::WrongType
    );

    let col_uuid = TypedCol::<DbUuid>::new("items", "id");
    let built = Select::from_table("items")
        .select_all()
        .where_expr(col_uuid.eq(uuid))
        .render(Dialect::Postgres)
        .unwrap();
    assert_eq!(built.parameters(), &[Parameter::from(uuid)]);
}

#[cfg(feature = "uuid")]
#[test]
fn uuid_feature_round_trips() {
    let id = uuid::Uuid::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
    let param = Parameter::from(id);
    assert_eq!(param.db_type(), DbType::Uuid);
    assert_eq!(uuid::Uuid::from_value(param.value()).unwrap(), id);
    let col = TypedCol::<Option<uuid::Uuid>>::new("t", "id");
    let _ = col.eq(id);
    let _ = col.eq(None::<uuid::Uuid>);
}

#[cfg(feature = "chrono")]
#[test]
fn chrono_feature_round_trips() {
    let date = chrono::NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
    let ts = date.and_hms_micro_opt(12, 34, 56, 789_000).unwrap();
    let tstz = ts.and_utc();
    assert_eq!(
        chrono::NaiveDate::from_value(Parameter::try_from(date).unwrap().value()).unwrap(),
        date
    );
    assert_eq!(
        chrono::NaiveDateTime::from_value(Parameter::try_from(ts).unwrap().value()).unwrap(),
        ts
    );
    assert_eq!(
        chrono::DateTime::<chrono::Utc>::from_value(Parameter::try_from(tstz).unwrap().value())
            .unwrap(),
        tstz
    );
}

#[cfg(feature = "time")]
#[test]
fn time_feature_round_trips() {
    let date = time::Date::from_calendar_date(2024, time::Month::February, 29).unwrap();
    let tm = time::Time::from_hms_micro(12, 34, 56, 789_000).unwrap();
    let ts = time::PrimitiveDateTime::new(date, tm);
    let tstz = ts.assume_utc();
    assert_eq!(
        time::Date::from_value(Parameter::try_from(date).unwrap().value()).unwrap(),
        date
    );
    assert_eq!(
        time::PrimitiveDateTime::from_value(Parameter::try_from(ts).unwrap().value()).unwrap(),
        ts
    );
    assert_eq!(
        time::OffsetDateTime::from_value(Parameter::try_from(tstz).unwrap().value()).unwrap(),
        tstz
    );
}

#[cfg(feature = "rust_decimal")]
#[test]
fn rust_decimal_feature_round_trips() {
    use std::str::FromStr as _;
    let dec = rust_decimal::Decimal::from_str("-987654.3210").unwrap();
    let p = Parameter::try_from(dec).unwrap();
    assert_eq!(p.db_type(), DbType::Decimal);
    assert_eq!(rust_decimal::Decimal::from_value(p.value()).unwrap(), dec);
}

#[cfg(feature = "serde_json")]
#[test]
fn serde_json_feature_round_trips() {
    let val = serde_json::json!({"user": "Ada", "scores": [1, 2, 3]});
    let p = Parameter::try_from(val.clone()).unwrap();
    assert_eq!(p.db_type(), DbType::Json);
    assert_eq!(serde_json::Value::from_value(p.value()).unwrap(), val);
}

#[test]
fn rich_wrappers_reject_invalid_wire_values() {
    use neotales_dbapi::{DbDate, DbDecimal, DbJson, DbTimestamp, DbTimestampTz, FromValue, Value};

    assert!(DbDate::from_value(&Value::Date(i32::MAX)).is_err());
    assert!(DbTimestamp::from_value(&Value::Timestamp(i64::MAX)).is_err());
    assert!(DbTimestampTz::from_value(&Value::TimestampTz(i64::MIN)).is_err());
    assert!(DbDecimal::from_value(&Value::Decimal("not-a-decimal".to_owned())).is_err());
    assert!(DbJson::from_value(&Value::Json("{bad".to_owned())).is_err());
}
