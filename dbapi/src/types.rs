//! Zero-dependency wrapper types and optional third-party conversions for rich SQL values.
//!
//! [`DbUuid`], [`DbDate`], [`DbTimestamp`], [`DbTimestampTz`], [`DbDecimal`], and [`DbJson`] let
//! callers bind and decode strongly typed SQL values without enabling external crate features.
//! Optional features (`uuid`, `chrono`, `time`, `rust_decimal`, and `serde_json`) implement
//! [`FromValue`], [`StaticDbType`], [`Parameter`], and [`ColumnValue`] conversions directly on
//! those ecosystem types.

use std::fmt;

use crate::{
    DbError, DbType, ErrorKind, FromValue, Parameter, StaticDbType, Value,
    query::{ColumnValue, Expr, IntoQueryValue, IntoSqlParam},
    wire,
};

/// 128-bit SQL `UUID` value wrapper.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DbUuid(pub [u8; 16]);

impl DbUuid {
    /// Creates a [`DbUuid`] from raw big-endian UUID bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Parses a hyphenated or 32-hex-digit UUID string.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `input` is not a valid UUID string.
    pub fn parse(input: &str) -> Result<Self, DbError> {
        wire::parse_uuid_str(input)
            .map(Self)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }

    /// Returns the raw 16 bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for DbUuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&wire::format_uuid_bytes(&self.0))
    }
}

/// SQL `DATE` represented as whole days since the Unix epoch (`1970-01-01`).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DbDate(i32);

impl DbDate {
    /// Creates a validated [`DbDate`] from days since `1970-01-01` (years `1..=9999`).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `unix_days` is outside Gregorian `0001-01-01..=9999-12-31`.
    pub fn from_unix_days(unix_days: i32) -> Result<Self, DbError> {
        if wire::is_valid_unix_days(unix_days) {
            Ok(Self(unix_days))
        } else {
            Err(DbError::new(ErrorKind::InvalidArgument))
        }
    }

    /// Creates a validated [`DbDate`] from calendar `(year, month, day)`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] for invalid calendar dates.
    pub fn from_ymd(year: i32, month: u8, day: u8) -> Result<Self, DbError> {
        wire::unix_days_from_civil(year, month, day)
            .map(Self)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }

    /// Parses an ISO-8601 `YYYY-MM-DD` string.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if invalid.
    pub fn parse(input: &str) -> Result<Self, DbError> {
        wire::parse_iso_date(input)
            .map(Self)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }

    /// Returns days since `1970-01-01`.
    #[must_use]
    pub const fn unix_days(self) -> i32 {
        self.0
    }
}

impl fmt::Display for DbDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match wire::format_unix_date(self.0) {
            Some(s) => f.write_str(&s),
            None => write!(f, "<invalid DbDate({})>", self.0),
        }
    }
}

/// Timezone-naive SQL `TIMESTAMP` represented as microseconds since `1970-01-01T00:00:00`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DbTimestamp(i64);

impl DbTimestamp {
    /// Creates a validated [`DbTimestamp`] from microseconds since `1970-01-01T00:00:00`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if outside years `1..=9999`.
    pub fn from_unix_micros(micros: i64) -> Result<Self, DbError> {
        if wire::is_valid_unix_micros(micros) {
            Ok(Self(micros))
        } else {
            Err(DbError::new(ErrorKind::InvalidArgument))
        }
    }

    /// Parses an ISO-8601 timestamp (`YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if invalid.
    pub fn parse(input: &str) -> Result<Self, DbError> {
        wire::parse_iso_timestamp(input)
            .map(Self)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }

    /// Returns microseconds since `1970-01-01T00:00:00`.
    #[must_use]
    pub const fn unix_micros(self) -> i64 {
        self.0
    }
}

impl fmt::Display for DbTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match wire::format_unix_timestamp(self.0) {
            Some(s) => f.write_str(&s),
            None => write!(f, "<invalid DbTimestamp({})>", self.0),
        }
    }
}

/// Timezone-aware SQL `TIMESTAMPTZ` represented as UTC microseconds since `1970-01-01T00:00:00Z`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DbTimestampTz(i64);

impl DbTimestampTz {
    /// Creates a validated [`DbTimestampTz`] from UTC microseconds since Unix epoch.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if outside years `1..=9999`.
    pub fn from_unix_micros(micros: i64) -> Result<Self, DbError> {
        if wire::is_valid_unix_micros(micros) {
            Ok(Self(micros))
        } else {
            Err(DbError::new(ErrorKind::InvalidArgument))
        }
    }

    /// Parses an ISO-8601 timestamp with optional UTC offset (`Z`, `+HH:MM`, `-HH:MM`, etc.).
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if invalid.
    pub fn parse(input: &str) -> Result<Self, DbError> {
        wire::parse_iso_timestamptz(input)
            .map(Self)
            .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))
    }

    /// Returns UTC microseconds since Unix epoch.
    #[must_use]
    pub const fn unix_micros(self) -> i64 {
        self.0
    }
}

impl fmt::Display for DbTimestampTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match wire::format_unix_timestamptz(self.0) {
            Some(s) => f.write_str(&s),
            None => write!(f, "<invalid DbTimestampTz({})>", self.0),
        }
    }
}

/// Validated base-10 SQL `DECIMAL` / `NUMERIC` string wrapper.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DbDecimal(String);

impl fmt::Debug for DbDecimal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DbDecimal([redacted; len={}])", self.0.len())
    }
}

impl DbDecimal {
    /// Validates and wraps a canonical decimal string.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `input` is not a finite decimal string.
    pub fn new(input: impl Into<String>) -> Result<Self, DbError> {
        let s = input.into();
        if wire::validate_decimal_str(&s) {
            Ok(Self(s))
        } else {
            Err(DbError::new(ErrorKind::InvalidArgument))
        }
    }

    /// Returns the decimal string representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consumes `self` into the inner `String`.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl AsRef<str> for DbDecimal {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DbDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated RFC 8259 SQL `JSON` / `JSONB` string wrapper.
#[derive(Clone, Eq, Hash, PartialEq)]
pub struct DbJson(String);

impl fmt::Debug for DbJson {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DbJson([redacted; len={}])", self.0.len())
    }
}

impl DbJson {
    /// Validates and wraps a JSON payload string.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `input` is not valid RFC 8259 JSON.
    pub fn new(input: impl Into<String>) -> Result<Self, DbError> {
        let s = input.into();
        if wire::validate_json_str(&s) {
            Ok(Self(s))
        } else {
            Err(DbError::new(ErrorKind::InvalidArgument))
        }
    }

    /// Returns the JSON string representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consumes `self` into the inner `String`.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl AsRef<str> for DbJson {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DbJson {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

macro_rules! impl_wrapper_traits {
    ($ty:ty, $db_ty:expr, $variant:ident, $parse_text:expr, $validate_wire:expr) => {
        impl StaticDbType for $ty {
            const DB_TYPE: DbType = $db_ty;
        }

        impl From<$ty> for Value {
            fn from(value: $ty) -> Self {
                Self::$variant(value.0)
            }
        }

        impl From<$ty> for Parameter {
            fn from(value: $ty) -> Self {
                Self {
                    db_type: $db_ty,
                    value: Value::$variant(value.0),
                }
            }
        }

        impl IntoQueryValue for $ty {
            fn into_query_value(self) -> Value {
                Value::$variant(self.0)
            }
        }

        impl IntoSqlParam for $ty {
            fn into_sql_param(self) -> Result<Parameter, DbError> {
                Parameter::new($db_ty, Value::$variant(self.0))
            }
        }

        impl ColumnValue<$ty> for $ty {
            fn into_column_value_expr(self) -> Expr {
                Expr::Param(self.into_query_value())
            }
        }

        impl ColumnValue<Option<$ty>> for $ty {
            fn into_column_value_expr(self) -> Expr {
                Expr::Param(self.into_query_value())
            }
        }

        impl ColumnValue<Option<$ty>> for Option<$ty> {
            fn into_column_value_expr(self) -> Expr {
                match self {
                    Some(v) => Expr::Param(v.into_query_value()),
                    None => Expr::typed_null($db_ty),
                }
            }
        }

        impl FromValue for $ty {
            const DB_TYPE: DbType = $db_ty;

            fn from_value(value: &Value) -> Result<Self, DbError> {
                match value {
                    Value::Null(dt) if *dt == $db_ty || *dt == DbType::Untyped => {
                        Err(DbError::new(ErrorKind::Null))
                    }
                    Value::Null(_) => Err(DbError::new(ErrorKind::WrongType)),
                    Value::$variant(v) => {
                        if ($validate_wire)(v) {
                            Ok(Self(v.clone()))
                        } else {
                            Err(DbError::new(ErrorKind::Decode))
                        }
                    }
                    Value::Text(text) => $parse_text(text),
                    _ => Err(DbError::new(ErrorKind::WrongType)),
                }
            }
        }
    };
}

impl_wrapper_traits!(
    DbUuid,
    DbType::Uuid,
    Uuid,
    |text: &str| {
        wire::parse_uuid_str(text)
            .map(DbUuid)
            .ok_or_else(|| DbError::new(ErrorKind::Decode))
    },
    |_bytes: &[u8; 16]| true
);
impl_wrapper_traits!(
    DbDate,
    DbType::Date,
    Date,
    |text: &str| {
        wire::parse_iso_date(text)
            .map(DbDate)
            .ok_or_else(|| DbError::new(ErrorKind::Decode))
    },
    |days: &i32| wire::is_valid_unix_days(*days)
);
impl_wrapper_traits!(
    DbTimestamp,
    DbType::Timestamp,
    Timestamp,
    |text: &str| {
        wire::parse_iso_timestamp(text)
            .map(DbTimestamp)
            .ok_or_else(|| DbError::new(ErrorKind::Decode))
    },
    |micros: &i64| wire::is_valid_unix_micros(*micros)
);
impl_wrapper_traits!(
    DbTimestampTz,
    DbType::TimestampTz,
    TimestampTz,
    |text: &str| {
        wire::parse_iso_timestamptz(text)
            .map(DbTimestampTz)
            .ok_or_else(|| DbError::new(ErrorKind::Decode))
    },
    |micros: &i64| wire::is_valid_unix_micros(*micros)
);
impl_wrapper_traits!(
    DbDecimal,
    DbType::Decimal,
    Decimal,
    |text: &str| {
        if wire::validate_decimal_str(text) {
            Ok(DbDecimal(text.to_owned()))
        } else {
            Err(DbError::new(ErrorKind::Decode))
        }
    },
    |text: &String| wire::validate_decimal_str(text)
);
impl_wrapper_traits!(
    DbJson,
    DbType::Json,
    Json,
    |text: &str| {
        if wire::validate_json_str(text) {
            Ok(DbJson(text.to_owned()))
        } else {
            Err(DbError::new(ErrorKind::Decode))
        }
    },
    |text: &String| wire::validate_json_str(text)
);

#[cfg(feature = "uuid")]
mod uuid_impls {
    use super::{
        ColumnValue, DbError, DbType, DbUuid, Expr, FromValue, IntoQueryValue, IntoSqlParam,
        Parameter, StaticDbType, Value,
    };

    impl StaticDbType for uuid::Uuid {
        const DB_TYPE: DbType = DbType::Uuid;
    }

    impl From<uuid::Uuid> for Parameter {
        fn from(value: uuid::Uuid) -> Self {
            DbUuid(*value.as_bytes()).into()
        }
    }

    impl IntoQueryValue for uuid::Uuid {
        fn into_query_value(self) -> Value {
            Value::Uuid(*self.as_bytes())
        }
    }

    impl IntoSqlParam for uuid::Uuid {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Ok(Parameter::from(self))
        }
    }

    impl ColumnValue<Self> for uuid::Uuid {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for uuid::Uuid {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<uuid::Uuid>> for Option<uuid::Uuid> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Uuid),
            }
        }
    }

    impl FromValue for uuid::Uuid {
        const DB_TYPE: DbType = DbType::Uuid;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            DbUuid::from_value(value).map(|u| Self::from_bytes(u.0))
        }
    }
}

#[cfg(feature = "chrono")]
mod chrono_impls {
    use chrono::Datelike as _;

    use super::{
        ColumnValue, DbDate, DbError, DbTimestamp, DbTimestampTz, DbType, ErrorKind, Expr,
        FromValue, IntoQueryValue, IntoSqlParam, Parameter, StaticDbType, Value,
    };

    const CE_TO_UNIX_DAYS: i32 = 719_163;

    impl StaticDbType for chrono::NaiveDate {
        const DB_TYPE: DbType = DbType::Date;
    }

    impl TryFrom<chrono::NaiveDate> for Parameter {
        type Error = DbError;

        fn try_from(value: chrono::NaiveDate) -> Result<Self, Self::Error> {
            let days = value
                .num_days_from_ce()
                .checked_sub(CE_TO_UNIX_DAYS)
                .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
            Self::new(DbType::Date, Value::Date(days))
        }
    }

    impl IntoQueryValue for chrono::NaiveDate {
        fn into_query_value(self) -> Value {
            Value::Date(self.num_days_from_ce() - CE_TO_UNIX_DAYS)
        }
    }

    impl IntoSqlParam for chrono::NaiveDate {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for chrono::NaiveDate {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for chrono::NaiveDate {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<chrono::NaiveDate>> for Option<chrono::NaiveDate> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Date),
            }
        }
    }

    impl FromValue for chrono::NaiveDate {
        const DB_TYPE: DbType = DbType::Date;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let db_date = DbDate::from_value(value)?;
            db_date
                .0
                .checked_add(CE_TO_UNIX_DAYS)
                .and_then(Self::from_num_days_from_ce_opt)
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))
        }
    }

    impl StaticDbType for chrono::NaiveDateTime {
        const DB_TYPE: DbType = DbType::Timestamp;
    }

    impl TryFrom<chrono::NaiveDateTime> for Parameter {
        type Error = DbError;

        fn try_from(value: chrono::NaiveDateTime) -> Result<Self, Self::Error> {
            Self::new(
                DbType::Timestamp,
                Value::Timestamp(value.and_utc().timestamp_micros()),
            )
        }
    }

    impl IntoQueryValue for chrono::NaiveDateTime {
        fn into_query_value(self) -> Value {
            Value::Timestamp(self.and_utc().timestamp_micros())
        }
    }

    impl IntoSqlParam for chrono::NaiveDateTime {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for chrono::NaiveDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for chrono::NaiveDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<chrono::NaiveDateTime>> for Option<chrono::NaiveDateTime> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Timestamp),
            }
        }
    }

    impl FromValue for chrono::NaiveDateTime {
        const DB_TYPE: DbType = DbType::Timestamp;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let ts = DbTimestamp::from_value(value)?;
            chrono::DateTime::from_timestamp_micros(ts.0)
                .map(|dt| dt.naive_utc())
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))
        }
    }

    impl StaticDbType for chrono::DateTime<chrono::Utc> {
        const DB_TYPE: DbType = DbType::TimestampTz;
    }

    impl TryFrom<chrono::DateTime<chrono::Utc>> for Parameter {
        type Error = DbError;

        fn try_from(value: chrono::DateTime<chrono::Utc>) -> Result<Self, Self::Error> {
            Self::new(
                DbType::TimestampTz,
                Value::TimestampTz(value.timestamp_micros()),
            )
        }
    }

    impl IntoQueryValue for chrono::DateTime<chrono::Utc> {
        fn into_query_value(self) -> Value {
            Value::TimestampTz(self.timestamp_micros())
        }
    }

    impl IntoSqlParam for chrono::DateTime<chrono::Utc> {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for chrono::DateTime<chrono::Utc> {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for chrono::DateTime<chrono::Utc> {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<chrono::DateTime<chrono::Utc>>> for Option<chrono::DateTime<chrono::Utc>> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::TimestampTz),
            }
        }
    }

    impl FromValue for chrono::DateTime<chrono::Utc> {
        const DB_TYPE: DbType = DbType::TimestampTz;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let ts = DbTimestampTz::from_value(value)?;
            Self::from_timestamp_micros(ts.0).ok_or_else(|| DbError::new(ErrorKind::Overflow))
        }
    }
}

#[cfg(feature = "time")]
mod time_impls {
    use super::{
        ColumnValue, DbDate, DbError, DbTimestamp, DbTimestampTz, DbType, ErrorKind, Expr,
        FromValue, IntoQueryValue, IntoSqlParam, Parameter, StaticDbType, Value,
    };

    const UNIX_EPOCH_JULIAN_DAY: i32 = 2_440_588;

    impl StaticDbType for time::Date {
        const DB_TYPE: DbType = DbType::Date;
    }

    impl TryFrom<time::Date> for Parameter {
        type Error = DbError;

        fn try_from(value: time::Date) -> Result<Self, Self::Error> {
            let days = value.to_julian_day() - UNIX_EPOCH_JULIAN_DAY;
            Self::new(DbType::Date, Value::Date(days))
        }
    }

    impl IntoQueryValue for time::Date {
        fn into_query_value(self) -> Value {
            Value::Date(self.to_julian_day() - UNIX_EPOCH_JULIAN_DAY)
        }
    }

    impl IntoSqlParam for time::Date {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for time::Date {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for time::Date {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<time::Date>> for Option<time::Date> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Date),
            }
        }
    }

    impl FromValue for time::Date {
        const DB_TYPE: DbType = DbType::Date;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let db_date = DbDate::from_value(value)?;
            db_date
                .0
                .checked_add(UNIX_EPOCH_JULIAN_DAY)
                .and_then(|j| Self::from_julian_day(j).ok())
                .ok_or_else(|| DbError::new(ErrorKind::Overflow))
        }
    }

    impl StaticDbType for time::PrimitiveDateTime {
        const DB_TYPE: DbType = DbType::Timestamp;
    }

    impl TryFrom<time::PrimitiveDateTime> for Parameter {
        type Error = DbError;

        fn try_from(value: time::PrimitiveDateTime) -> Result<Self, Self::Error> {
            let nanos = value.assume_utc().unix_timestamp_nanos();
            let micros = i64::try_from(nanos.div_euclid(1_000))
                .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
            Self::new(DbType::Timestamp, Value::Timestamp(micros))
        }
    }

    impl IntoQueryValue for time::PrimitiveDateTime {
        fn into_query_value(self) -> Value {
            let nanos = self.assume_utc().unix_timestamp_nanos();
            let micros = i64::try_from(nanos.div_euclid(1_000)).unwrap_or(i64::MAX);
            Value::Timestamp(micros)
        }
    }

    impl IntoSqlParam for time::PrimitiveDateTime {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for time::PrimitiveDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for time::PrimitiveDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<time::PrimitiveDateTime>> for Option<time::PrimitiveDateTime> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Timestamp),
            }
        }
    }

    impl FromValue for time::PrimitiveDateTime {
        const DB_TYPE: DbType = DbType::Timestamp;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let ts = DbTimestamp::from_value(value)?;
            let nanos = i128::from(ts.0) * 1_000;
            let utc = time::OffsetDateTime::from_unix_timestamp_nanos(nanos)
                .map_err(|_| DbError::new(ErrorKind::Overflow))?;
            Ok(Self::new(utc.date(), utc.time()))
        }
    }

    impl StaticDbType for time::OffsetDateTime {
        const DB_TYPE: DbType = DbType::TimestampTz;
    }

    impl TryFrom<time::OffsetDateTime> for Parameter {
        type Error = DbError;

        fn try_from(value: time::OffsetDateTime) -> Result<Self, Self::Error> {
            let nanos = value.unix_timestamp_nanos();
            let micros = i64::try_from(nanos.div_euclid(1_000))
                .map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
            Self::new(DbType::TimestampTz, Value::TimestampTz(micros))
        }
    }

    impl IntoQueryValue for time::OffsetDateTime {
        fn into_query_value(self) -> Value {
            let nanos = self.unix_timestamp_nanos();
            let micros = i64::try_from(nanos.div_euclid(1_000)).unwrap_or(i64::MAX);
            Value::TimestampTz(micros)
        }
    }

    impl IntoSqlParam for time::OffsetDateTime {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for time::OffsetDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for time::OffsetDateTime {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<time::OffsetDateTime>> for Option<time::OffsetDateTime> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::TimestampTz),
            }
        }
    }

    impl FromValue for time::OffsetDateTime {
        const DB_TYPE: DbType = DbType::TimestampTz;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let ts = DbTimestampTz::from_value(value)?;
            let nanos = i128::from(ts.0) * 1_000;
            Self::from_unix_timestamp_nanos(nanos).map_err(|_| DbError::new(ErrorKind::Overflow))
        }
    }
}

#[cfg(feature = "rust_decimal")]
mod rust_decimal_impls {
    use std::str::FromStr as _;

    use super::{
        ColumnValue, DbDecimal, DbError, DbType, ErrorKind, Expr, FromValue, IntoQueryValue,
        IntoSqlParam, Parameter, StaticDbType, Value,
    };

    impl StaticDbType for rust_decimal::Decimal {
        const DB_TYPE: DbType = DbType::Decimal;
    }

    impl TryFrom<rust_decimal::Decimal> for Parameter {
        type Error = DbError;

        fn try_from(value: rust_decimal::Decimal) -> Result<Self, Self::Error> {
            Self::new(DbType::Decimal, Value::Decimal(value.to_string()))
        }
    }

    impl IntoQueryValue for rust_decimal::Decimal {
        fn into_query_value(self) -> Value {
            Value::Decimal(self.to_string())
        }
    }

    impl IntoSqlParam for rust_decimal::Decimal {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for rust_decimal::Decimal {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for rust_decimal::Decimal {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<rust_decimal::Decimal>> for Option<rust_decimal::Decimal> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Decimal),
            }
        }
    }

    impl FromValue for rust_decimal::Decimal {
        const DB_TYPE: DbType = DbType::Decimal;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let dec = DbDecimal::from_value(value)?;
            Self::from_str(dec.as_str()).map_err(|_| DbError::new(ErrorKind::Decode))
        }
    }
}

#[cfg(feature = "serde_json")]
mod serde_json_impls {
    use super::{
        ColumnValue, DbError, DbJson, DbType, ErrorKind, Expr, FromValue, IntoQueryValue,
        IntoSqlParam, Parameter, StaticDbType, Value,
    };

    impl StaticDbType for serde_json::Value {
        const DB_TYPE: DbType = DbType::Json;
    }

    impl TryFrom<serde_json::Value> for Parameter {
        type Error = DbError;

        fn try_from(value: serde_json::Value) -> Result<Self, Self::Error> {
            Self::new(DbType::Json, Value::Json(value.to_string()))
        }
    }

    impl IntoQueryValue for serde_json::Value {
        fn into_query_value(self) -> Value {
            Value::Json(self.to_string())
        }
    }

    impl IntoSqlParam for serde_json::Value {
        fn into_sql_param(self) -> Result<Parameter, DbError> {
            Parameter::try_from(self)
        }
    }

    impl ColumnValue<Self> for serde_json::Value {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<Self>> for serde_json::Value {
        fn into_column_value_expr(self) -> Expr {
            Expr::Param(self.into_query_value())
        }
    }

    impl ColumnValue<Option<serde_json::Value>> for Option<serde_json::Value> {
        fn into_column_value_expr(self) -> Expr {
            match self {
                Some(v) => Expr::Param(v.into_query_value()),
                None => Expr::typed_null(DbType::Json),
            }
        }
    }

    impl FromValue for serde_json::Value {
        const DB_TYPE: DbType = DbType::Json;

        fn from_value(value: &Value) -> Result<Self, DbError> {
            let json = DbJson::from_value(value)?;
            serde_json::from_str(json.as_str()).map_err(|_| DbError::new(ErrorKind::Decode))
        }
    }
}
