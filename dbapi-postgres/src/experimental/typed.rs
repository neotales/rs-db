//! Typed operations on the same exclusive quiet connection. No SQL rewriting.
use futures_util::TryStreamExt as _;
use neotales_dbapi::{
    ConstraintKind, DbError, DbType, ErrorKind, Parameter, Row, RowLimit, SqlState, Value,
    collect::BoundedRowCollector,
    wire::{
        MAX_NUMERIC_CHARS, PG_EPOCH_UNIX_DAYS, decode_pg_numeric_binary_bounded, format_unix_date,
        validate_decimal_str, validate_json_str,
    },
};
use pg::types::{Format, FromSql, IsNull, Type, to_sql_checked};

use super::{DecodePolicy, Error, Lease, ToSql, TransactionState, operation_error, pg};
use std::{future::Future, sync::Arc, time::Duration};

pub(super) fn error(kind: ErrorKind) -> DbError {
    DbError::new(kind).with_driver("postgres")
}

fn incomplete_local_result(error: DbError) -> DbError {
    // No terminal command status has been consumed; even a local RETURNING bound can
    // interrupt a statement whose effects are already durable.
    error.with_kind(ErrorKind::WriteOutcomeUnknown)
}

pub(super) fn classify_sqlstate(code: Option<&str>, dispatched: bool) -> DbError {
    let parsed_state = code.and_then(SqlState::from_ascii);
    let mut err = match code {
        Some("23505") => DbError::constraint(ConstraintKind::Unique),
        Some("23503") => DbError::constraint(ConstraintKind::ForeignKey),
        Some("23502") => DbError::constraint(ConstraintKind::NotNull),
        Some("23514") => DbError::constraint(ConstraintKind::Check),
        Some(c) if c.starts_with("23") => DbError::new(ErrorKind::Constraint),
        Some("22003") => DbError::new(ErrorKind::Overflow),
        Some("22P02" | "42804") => DbError::new(ErrorKind::WrongType),
        Some("42P01" | "42703" | "42883") => DbError::new(ErrorKind::Missing),
        Some("42501") => DbError::new(ErrorKind::Unsupported),
        Some(c) if c.starts_with("28") => DbError::new(ErrorKind::Authentication),
        Some(c) if c.starts_with("42") => DbError::new(ErrorKind::InvalidArgument),
        Some("55P03" | "40P01" | "40001") => DbError::new(ErrorKind::Busy),
        Some("57P01" | "57P02" | "57P03" | "53000" | "53100" | "53200" | "53300" | "53400") => {
            DbError::new(ErrorKind::Unavailable)
        }
        Some("57014") => DbError::new(ErrorKind::Cancelled),
        Some(c) if c.starts_with("08") => DbError::new(if dispatched {
            ErrorKind::WriteOutcomeUnknown
        } else {
            ErrorKind::Connection
        }),
        Some(c) if c.starts_with("P0") || c.starts_with("XX") => DbError::new(ErrorKind::Server),
        _ => DbError::new(ErrorKind::Decode),
    }
    .with_driver("postgres");
    if let Some(state) = parsed_state {
        err = err.with_sqlstate(state);
    }
    err
}

#[cfg(test)]
pub(super) fn sqlstate_error(code: Option<&str>) -> DbError {
    classify_sqlstate(code, false)
}

pub(super) fn driver_error(cause: &pg::Error, dispatched: bool) -> DbError {
    let raw_code = cause.code().map(pg::error::SqlState::code);
    if operation_error(cause) == Error::OutcomeUnknown {
        let mut err = error(if dispatched {
            ErrorKind::WriteOutcomeUnknown
        } else {
            ErrorKind::Connection
        });
        if let Some(state) = raw_code.and_then(SqlState::from_ascii) {
            err = err.with_sqlstate(state);
        }
        return err;
    }
    classify_sqlstate(raw_code, dispatched)
}

fn parameter_type(parameter: &Parameter) -> Result<Type, DbError> {
    Ok(match parameter.db_type() {
        DbType::Bool => Type::BOOL,
        DbType::I64 => Type::INT8,
        DbType::F64 => Type::FLOAT8,
        DbType::Text => Type::TEXT,
        DbType::Bytes => Type::BYTEA,
        DbType::Uuid => Type::UUID,
        DbType::Date => Type::DATE,
        DbType::Timestamp => Type::TIMESTAMP,
        DbType::TimestampTz => Type::TIMESTAMPTZ,
        DbType::Decimal => Type::NUMERIC,
        DbType::Json => Type::JSONB,
        DbType::Untyped => Type::UNKNOWN,
        _ => return Err(error(ErrorKind::Unsupported)),
    })
}

#[derive(Debug)]
struct PgUuid([u8; 16]);

impl ToSql for PgUuid {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut pg::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::UUID | Type::UNKNOWN)
    }

    to_sql_checked!();
}

#[derive(Debug)]
struct PgDate(i32);

impl ToSql for PgDate {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut pg::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let pg_days = i32::try_from(i64::from(self.0) - PG_EPOCH_UNIX_DAYS)?;
        out.extend_from_slice(&pg_days.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::DATE | Type::UNKNOWN)
    }

    to_sql_checked!();
}

#[derive(Debug)]
struct PgTimestamp(i64);

impl ToSql for PgTimestamp {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut pg::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let pg_micros = self
            .0
            .checked_sub(PG_EPOCH_UNIX_DAYS * 86_400_000_000)
            .ok_or("timestamp out of PostgreSQL range")?;
        out.extend_from_slice(&pg_micros.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::TIMESTAMP | Type::TIMESTAMPTZ | Type::UNKNOWN)
    }

    to_sql_checked!();
}

#[derive(Debug)]
struct PgNumericText<'a>(&'a str);

impl ToSql for PgNumericText<'_> {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut pg::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC | Type::UNKNOWN)
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}

#[derive(Debug)]
struct PgJsonBinary<'a>(&'a str);

impl ToSql for PgJsonBinary<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut pg::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        if *ty == Type::JSONB {
            out.extend_from_slice(&[1u8]);
        }
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::JSON | Type::JSONB | Type::UNKNOWN)
    }

    to_sql_checked!();
}

fn bind(parameters: &[Parameter]) -> Result<Vec<Box<dyn ToSql + Sync + Send + '_>>, DbError> {
    parameters
        .iter()
        .map(
            |parameter| -> Result<Box<dyn ToSql + Sync + Send>, DbError> {
                Ok(match parameter.value() {
                    Value::Bool(value) => Box::new(*value),
                    Value::I64(value) => Box::new(*value),
                    Value::F64(value) => Box::new(*value),
                    Value::Text(value) => Box::new(value.as_str()),
                    Value::Bytes(value) => Box::new(value.as_slice()),
                    Value::Uuid(value) => Box::new(PgUuid(*value)),
                    Value::Date(value) => Box::new(PgDate(*value)),
                    Value::Timestamp(value) | Value::TimestampTz(value) => {
                        Box::new(PgTimestamp(*value))
                    }
                    Value::Decimal(value) => Box::new(PgNumericText(value.as_str())),
                    Value::Json(value) => Box::new(PgJsonBinary(value.as_str())),
                    Value::Null(DbType::Bool) => Box::new(Option::<bool>::None),
                    Value::Null(DbType::I64) => Box::new(Option::<i64>::None),
                    Value::Null(DbType::F64) => Box::new(Option::<f64>::None),
                    Value::Null(DbType::Text | DbType::Untyped) => Box::new(Option::<&str>::None),
                    Value::Null(DbType::Bytes) => Box::new(Option::<&[u8]>::None),
                    Value::Null(DbType::Uuid) => Box::new(Option::<PgUuid>::None),
                    Value::Null(DbType::Date) => Box::new(Option::<PgDate>::None),
                    Value::Null(DbType::Timestamp | DbType::TimestampTz) => {
                        Box::new(Option::<PgTimestamp>::None)
                    }
                    Value::Null(DbType::Decimal) => Box::new(Option::<PgNumericText<'_>>::None),
                    Value::Null(DbType::Json) => Box::new(Option::<PgJsonBinary<'_>>::None),
                    _ => return Err(error(ErrorKind::Unsupported)),
                })
            },
        )
        .collect()
}

// Recognize only leading SQL trivia; PostgreSQL remains authoritative for syntax
// and the maximum statement count. No token or placeholder rewriting is needed.
fn has_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index].is_ascii_whitespace() || bytes[index] == b';' {
            index += 1;
        } else if bytes[index..].starts_with(b"--") {
            index += 2;
            while index < bytes.len() && !matches!(bytes[index], b'\n' | b'\r') {
                index += 1;
            }
        } else if bytes[index..].starts_with(b"/*") {
            index += 2;
            let mut depth = 1;
            while index < bytes.len() && depth != 0 {
                if bytes[index..].starts_with(b"/*") {
                    depth += 1;
                    index += 2;
                } else if bytes[index..].starts_with(b"*/") {
                    depth -= 1;
                    index += 2;
                } else {
                    index += 1;
                }
            }
            if depth != 0 {
                // Let the server reject malformed comments, not reinterpret them.
                return true;
            }
        } else {
            return true;
        }
    }
    false
}

async fn prepare(
    client: &pg::Client,
    sql: &str,
    parameters: &[Parameter],
    transaction: bool,
) -> Result<pg::Statement, DbError> {
    if !transaction {
        return prepare_inner(client, sql, parameters).await;
    }
    control(
        client,
        "SAVEPOINT neotales_arity",
        pg::CommandTag::Savepoint,
        pg::TransactionStatus::Active,
    )
    .await?;
    let result = prepare_inner(client, sql, parameters).await;
    if result
        .as_ref()
        .is_err_and(|error| error.kind() == ErrorKind::Connection)
    {
        return result;
    }
    // A successful full Parse can coexist with an expected failed inference
    // probe. Always restore this internal savepoint before Execute. Session-level
    // prepared statements survive ROLLBACK TO; the caller's preceding writes do too.
    control(
        client,
        "ROLLBACK TO SAVEPOINT neotales_arity",
        pg::CommandTag::Rollback,
        pg::TransactionStatus::Active,
    )
    .await?;
    control(
        client,
        "RELEASE SAVEPOINT neotales_arity",
        pg::CommandTag::Release,
        pg::TransactionStatus::Active,
    )
    .await?;
    result
}

pub(super) async fn control(
    client: &pg::Client,
    sql: &str,
    tag: pg::CommandTag,
    status: pg::TransactionStatus,
) -> Result<(), DbError> {
    let completion = client
        .batch_complete(sql)
        .await
        .map_err(|_| error(ErrorKind::Connection))?;
    if completion.commands != 1 || completion.tag != tag || completion.status != status {
        return Err(error(ErrorKind::Connection));
    }
    Ok(())
}

async fn prepare_inner(
    client: &pg::Client,
    sql: &str,
    parameters: &[Parameter],
) -> Result<pg::Statement, DbError> {
    // PostgreSQL's protocol encodes the Bind parameter count as a u16.
    if parameters.len() > usize::from(u16::MAX) || !has_statement(sql) {
        return Err(error(ErrorKind::InvalidArgument));
    }
    let types: Vec<_> = parameters
        .iter()
        .map(parameter_type)
        .collect::<Result<_, _>>()?;
    let statement = client
        .prepare_typed(sql, &types)
        .await
        .map_err(|cause| driver_error(&cause, false))?;
    if statement.params().len() != types.len()
        || !statement
            .params()
            .iter()
            .zip(&types)
            .all(|(actual, expected)| *expected == Type::UNKNOWN || actual == expected)
    {
        return Err(error(ErrorKind::InvalidArgument));
    }
    if !types.is_empty() {
        // PostgreSQL accepts *unused* supplied parameter type declarations. A
        // simple params().len() check on the full typed preparation misses extra
        // bindings. Remove the last declaration in a second Parse (never Execute):
        // an unused declaration disappears from ParameterDescription, while an
        // actually referenced parameter remains or needs its type for inference.
        match client.prepare_typed(sql, &types[..types.len() - 1]).await {
            Ok(probe) if probe.params().len() != types.len() => {
                return Err(error(ErrorKind::InvalidArgument));
            }
            Ok(_) => {}
            Err(cause)
                if cause.as_db_error().is_some_and(|cause| {
                    cause.parsed_severity() == Some(pg::error::Severity::Error)
                        && matches!(cause.code().code(), "42P18" | "42725" | "42804" | "42P08")
                }) =>
            {
                // The full typed Parse succeeded. Removing a referenced type can
                // make it indeterminate, ambiguous, inconsistent, or leave a
                // polymorphic argument UNKNOWN (42804). Accept only these
                // inference failures with authoritative, nonfatal ERROR severity;
                // never swallow fatal, missing-severity, or transport failures.
            }
            Err(cause) => return Err(driver_error(&cause, false)),
        }
    }
    Ok(statement)
}

struct TypedCall<'a> {
    lease: &'a mut Lease,
    finished: bool,
}

impl TypedCall<'_> {
    fn client(&self) -> &pg::Client {
        &self
            .lease
            .connection
            .as_ref()
            .expect("checked lease owns a connection")
            .client
    }

    fn finish<T>(mut self, result: &Result<T, DbError>, dispatched: bool) {
        self.lease.finish_typed(result, dispatched);
        self.finished = true;
    }
}

impl Drop for TypedCall<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.lease.poisoned = true;
            self.lease.in_flight = false;
            self.lease.connection.take();
        }
    }
}

impl Lease {
    fn typed_call(&mut self) -> Result<TypedCall<'_>, DbError> {
        if self.transaction == TransactionState::Aborted {
            return Err(error(ErrorKind::Connection));
        }
        self.check().map_err(|_| error(ErrorKind::Connection))?;
        Ok(TypedCall {
            lease: self,
            finished: false,
        })
    }

    fn finish_typed<T>(&mut self, result: &Result<T, DbError>, dispatched: bool) {
        self.in_flight = false;
        if let Err(cause) = result {
            if self.transaction != TransactionState::Autocommit
                && !matches!(
                    cause.kind(),
                    ErrorKind::Connection
                        | ErrorKind::WriteOutcomeUnknown
                        | ErrorKind::Timeout
                        | ErrorKind::Overflow
                )
            {
                // Preflight was restored to its savepoint. A dispatched,
                // authoritative server rejection instead leaves the transaction
                // aborted: only verified rollback or a failed commit may follow.
                if dispatched {
                    self.transaction = TransactionState::Aborted;
                }
                return;
            }
            self.poisoned = true;
            // Do not keep an interrupted result stream or a pending statement
            // alive. The worker still owns capacity until its socket is dropped.
            self.connection.take();
        }
    }

    /// Executes exactly one native PostgreSQL `$n` statement with typed dbapi
    /// parameters. Slice position is parameter number; repeated/reordered uses
    /// are not rewritten. Extra or missing bindings fail before Execute.
    /// Empty/comment-only input (including bare semicolons) is `InvalidArgument`.
    /// Returns the command's affected-row count only after `ReadyForQuery`.
    /// Result rows, if any, are discarded without collecting them.
    ///
    /// Uses server-side typed preparation (and an arity probe), not SQL text
    /// interpolation. Errors/interruption permanently poison this lease; no
    /// retry occurs. The server ceiling applies; wrap the future in a client
    /// deadline to bound transport stalls. Dropping it can leave a write unknown.
    /// Use `Lease::begin` for transactions; raw/script transaction control is not
    /// supported. Transaction arity probes are protected by an internal savepoint.
    ///
    /// # Errors
    /// Returns sanitized dbapi categories. `WriteOutcomeUnknown` means Execute
    /// may have run but lacks an authoritative outcome; reconcile before retrying.
    /// Preparation failures have not dispatched the user statement. A known server
    /// rejection is classified by SQLSTATE without retaining its message.
    pub async fn execute(&mut self, sql: &str, parameters: &[Parameter]) -> Result<u64, DbError> {
        self.execute_bounded(sql, parameters, None).await
    }

    pub(crate) async fn execute_bounded(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        budget: Option<Duration>,
    ) -> Result<u64, DbError> {
        let transaction = self.transaction != TransactionState::Autocommit;
        let call = self.typed_call()?;
        let client = call.client();
        let mut dispatched = false;
        let operation = async {
            let statement = prepare(client, sql, parameters, transaction).await?;
            let values = bind(parameters)?;
            let values = values
                .iter()
                .map(|value| value.as_ref() as &(dyn ToSql + Sync));
            dispatched = true;
            let stream = client
                .query_raw(&statement, values)
                .await
                .map_err(|cause| driver_error(&cause, true))?;
            tokio::pin!(stream);
            while stream
                .try_next()
                .await
                .map_err(|cause| driver_error(&cause, true))?
                .is_some()
            {}
            completed(
                stream.command_tag(),
                stream.transaction_status(),
                transaction,
            )?;
            stream
                .rows_affected()
                .ok_or_else(|| error(ErrorKind::WriteOutcomeUnknown))
        };
        let result = within(budget, operation)
            .await
            .unwrap_or_else(|| Err(expired(dispatched)));
        call.finish(&result, dispatched);
        result
    }

    /// Fetches one native `$n` statement into detached dbapi rows. Supports exact
    /// `BOOL`, `INT8`, finite `FLOAT8`, `TEXT`/`VARCHAR`, `BYTEA`, and matching typed
    /// nulls. Unsupported result types fail during preparation, before Execute.
    /// Duplicate names remain accessible by ordinal; name lookup is ambiguous.
    /// Empty/comment-only input is `InvalidArgument`; scripts are rejected.
    ///
    /// Pulls `query_raw` incrementally. Limits count aggregate rows and column-name
    /// UTF-8 bytes plus non-null binary payload bytes per row (bool 1, integer/float
    /// 8, text/bytes length). Checks occur before copying each cell. Allocation
    /// overhead, metadata, and driver wire buffers are not counted; this is not a
    /// bound on a single incoming wire message or total process memory.
    ///
    /// Success requires stream exhaustion through `ReadyForQuery`, never merely
    /// receipt of rows or `CommandComplete`. No partial rows escape on failure.
    /// Any SQL can write: exceeding a cap or failing to decode before completion
    /// returns `WriteOutcomeUnknown` and discards, rather than draining unbounded
    /// results or pretending the statement was read-only. Dropping the future also
    /// requires reconciliation and permanently prevents reuse. No retry occurs.
    /// Use `Lease::begin` for transaction ownership and safe arity-probe recovery.
    ///
    /// ```no_run
    /// use neotales_dbapi::{DbType, Parameter, RowLimit, Value};
    /// use neotales_dbapi_postgres::experimental::Lease;
    /// # async fn example(lease: &mut Lease) -> Result<(), neotales_dbapi::DbError> {
    /// let parameters = [Parameter::new(DbType::I64, Value::I64(7))?];
    /// let rows = lease.fetch("SELECT $1 AS number", &parameters,
    ///     RowLimit::new(1, 14)?).await?;
    /// assert_eq!(rows[0].get::<i64>("number")?, 7);
    /// // The owner must recycle only after success, or drop/discard after error.
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    /// Returns sanitized dbapi categories. Arity/type/preparation errors occur
    /// before Execute. After dispatch, transport loss or local bounds/decode failure
    /// without authoritative completion is `WriteOutcomeUnknown`. The server
    /// ceiling applies; callers should also supply a client deadline.
    pub async fn fetch(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        limit: RowLimit,
    ) -> Result<Vec<Row>, DbError> {
        self.fetch_bounded(sql, parameters, limit, None).await
    }

    pub(crate) async fn fetch_bounded(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        limit: RowLimit,
        budget: Option<Duration>,
    ) -> Result<Vec<Row>, DbError> {
        let transaction = self.transaction != TransactionState::Autocommit;
        let policy = self.pool.0.decode_policy;
        let call = self.typed_call()?;
        let client = call.client();
        let mut dispatched = false;
        let operation = async {
            let statement = prepare(client, sql, parameters, transaction).await?;
            if policy == DecodePolicy::Strict
                && statement
                    .columns()
                    .iter()
                    .any(|column| !supported(column.type_()))
            {
                return Err(error(ErrorKind::WrongType));
            }
            if statement.columns().len() > limit.max_columns() {
                return Err(error(ErrorKind::Overflow));
            }
            let shared_names: Arc<[Arc<str>]> = statement
                .columns()
                .iter()
                .map(|column| Arc::<str>::from(column.name()))
                .collect();
            let values = bind(parameters)?;
            let values = values
                .iter()
                .map(|value| value.as_ref() as &(dyn ToSql + Sync));
            let all_binary = statement
                .columns()
                .iter()
                .all(|column| supported(column.type_()));
            dispatched = true;
            let stream = if all_binary {
                client
                    .query_raw(&statement, values)
                    .await
                    .map_err(|cause| driver_error(&cause, true))?
            } else {
                let result_formats: Vec<i16> = statement
                    .columns()
                    .iter()
                    .map(|column| i16::from(supported(column.type_())))
                    .collect();
                client
                    .query_raw_with_formats(&statement, values, &result_formats)
                    .await
                    .map_err(|cause| driver_error(&cause, true))?
            };
            tokio::pin!(stream);
            let mut collector = BoundedRowCollector::new(limit);
            while let Some(row) = stream
                .try_next()
                .await
                .map_err(|cause| driver_error(&cause, true))?
            {
                let detached = detach(&row, &shared_names, &collector, limit.bytes(), policy)
                    .map_err(incomplete_local_result)?;
                collector
                    .push_row(detached)
                    .map_err(incomplete_local_result)?;
            }
            completed(
                stream.command_tag(),
                stream.transaction_status(),
                transaction,
            )?;
            if stream.rows_affected().is_none() {
                return Err(error(ErrorKind::WriteOutcomeUnknown));
            }
            Ok(collector.into_rows())
        };
        let result = within(budget, operation)
            .await
            .unwrap_or_else(|| Err(expired(dispatched)));
        call.finish(&result, dispatched);
        result
    }

    /// Executes a trusted, unparameterized SQL script on this lease. Unlike
    /// `execute`/`fetch`, this permits multiple statements. SQL is never rewritten;
    /// scripts must not override the configured ceiling. No automatic retry.
    /// Errors/interruption permanently poison the lease. Completion requires
    /// the driver's final `ReadyForQuery`; socket close is not rollback.
    ///
    /// # Errors
    /// Returns sanitized SQLSTATE categories, or `WriteOutcomeUnknown` if a
    /// dispatched script lacks an authoritative outcome. An error can follow
    /// earlier completed statements; do not infer that nothing took effect.
    pub async fn execute_trusted_script(&mut self, sql: &str) -> Result<(), DbError> {
        self.script_bounded(sql, None).await
    }

    pub(crate) async fn script_bounded(
        &mut self,
        sql: &str,
        budget: Option<Duration>,
    ) -> Result<(), DbError> {
        let transaction = self.transaction != TransactionState::Autocommit;
        let call = self.typed_call()?;
        let client = call.client();
        let operation = async {
            let stream = client
                .simple_query_raw(sql)
                .await
                .map_err(|cause| driver_error(&cause, true))?;
            tokio::pin!(stream);
            let mut acknowledged = false;
            loop {
                match stream.try_next().await {
                    Ok(Some(pg::SimpleQueryMessage::CommandComplete(_))) => acknowledged = true,
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(cause) => {
                        // Earlier commands may have ended the original
                        // transaction before a later ErrorResponse arrived.
                        return Err(if stream.transaction_control() {
                            error(ErrorKind::WriteOutcomeUnknown)
                        } else {
                            driver_error(&cause, true)
                        });
                    }
                }
            }
            if !acknowledged || stream.transaction_control() {
                return Err(error(ErrorKind::WriteOutcomeUnknown));
            }
            completed(
                stream.command_tag(),
                stream.transaction_status(),
                transaction,
            )
        };
        let result = within(budget, operation)
            .await
            .unwrap_or_else(|| Err(expired(true)));
        call.finish(&result, true);
        result
    }
}

fn completed(
    tag: pg::CommandTag,
    status: Option<pg::TransactionStatus>,
    transaction: bool,
) -> Result<(), DbError> {
    let expected = if transaction {
        pg::TransactionStatus::Active
    } else {
        pg::TransactionStatus::Idle
    };
    if tag.is_transaction_control() || status != Some(expected) {
        return Err(error(ErrorKind::WriteOutcomeUnknown));
    }
    Ok(())
}

fn expired(dispatched: bool) -> DbError {
    error(if dispatched {
        ErrorKind::WriteOutcomeUnknown
    } else {
        ErrorKind::Timeout
    })
}

async fn within<T>(
    budget: Option<Duration>,
    operation: impl Future<Output = Result<T, DbError>>,
) -> Option<Result<T, DbError>> {
    match budget {
        Some(budget) => tokio::time::timeout(budget, operation).await.ok(),
        None => Some(operation.await),
    }
}
fn unwrap_domain(mut ty: &Type) -> &Type {
    for _ in 0..16 {
        if let pg::types::Kind::Domain(inner) = ty.kind() {
            ty = inner;
        } else {
            break;
        }
    }
    ty
}

fn supported(kind: &Type) -> bool {
    let base = unwrap_domain(kind);
    matches!(base.kind(), pg::types::Kind::Enum(_))
        || matches!(
            *base,
            Type::BOOL
                | Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::OID
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::TEXT
                | Type::VARCHAR
                | Type::CHAR
                | Type::BPCHAR
                | Type::NAME
                | Type::UNKNOWN
                | Type::JSON
                | Type::JSONB
                | Type::UUID
                | Type::NUMERIC
                | Type::DATE
                | Type::TIMESTAMP
                | Type::TIMESTAMPTZ
                | Type::BYTEA
        )
}

/// Borrow a cell's raw wire payload to check the budget before allocating.
struct WireBytes<'a>(&'a [u8]);

impl<'a> FromSql<'a> for WireBytes<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

fn detach(
    row: &pg::Row,
    shared_names: &Arc<[Arc<str>]>,
    collector: &BoundedRowCollector,
    limit: usize,
    policy: DecodePolicy,
) -> Result<Row, DbError> {
    let unknown = || error(ErrorKind::WriteOutcomeUnknown);
    if row.columns().len() != shared_names.len() {
        return Err(unknown());
    }
    let mut values = Vec::with_capacity(shared_names.len());
    let mut pending_bytes = 0usize;
    for (index, column) in row.columns().iter().enumerate() {
        let col_type = column.type_();
        let base_type = unwrap_domain(col_type);
        let raw: Option<WireBytes<'_>> = row.try_get(index).map_err(|_| unknown())?;
        let cell_raw_len = raw.as_ref().map_or(0, |raw| {
            if *base_type == Type::JSONB {
                raw.0.len().saturating_sub(1)
            } else {
                raw.0.len()
            }
        });
        let used_before_payload = collector
            .byte_count()
            .saturating_add(pending_bytes)
            .saturating_add(column.name().len());
        let remaining_budget = limit.saturating_sub(used_before_payload);
        pending_bytes = pending_bytes
            .checked_add(column.name().len())
            .and_then(|total| total.checked_add(cell_raw_len))
            .ok_or_else(|| error(ErrorKind::Overflow))?;
        if collector.byte_count().saturating_add(pending_bytes) > limit && raw.is_some() {
            // Check raw payload upper bound only for variable-length payloads exceeding limit;
            // final exact encoded_bytes check happens in BoundedRowCollector::push_row.
            if !supported(col_type)
                || matches!(base_type.kind(), pg::types::Kind::Enum(_))
                || matches!(
                    *base_type,
                    Type::TEXT
                        | Type::VARCHAR
                        | Type::CHAR
                        | Type::BPCHAR
                        | Type::NAME
                        | Type::UNKNOWN
                        | Type::JSON
                        | Type::JSONB
                        | Type::BYTEA
                        | Type::NUMERIC
                )
            {
                return Err(error(ErrorKind::Overflow));
            }
        }
        let value = decode_pg_cell(col_type, raw.map(|w| w.0), remaining_budget, policy)?;
        value.validate().map_err(|_| unknown())?;
        values.push(value);
    }
    Row::from_shared(Arc::clone(shared_names), values).map_err(|_| unknown())
}

fn null_db_type(kind: &Type) -> DbType {
    match *unwrap_domain(kind) {
        Type::BOOL => DbType::Bool,
        Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => DbType::I64,
        Type::FLOAT4 | Type::FLOAT8 => DbType::F64,
        Type::BYTEA => DbType::Bytes,
        Type::UUID => DbType::Uuid,
        Type::DATE => DbType::Date,
        Type::TIMESTAMP => DbType::Timestamp,
        Type::TIMESTAMPTZ => DbType::TimestampTz,
        Type::NUMERIC => DbType::Decimal,
        Type::JSON | Type::JSONB => DbType::Json,
        _ => DbType::Text,
    }
}

fn decode_pg_cell(
    kind: &Type,
    raw: Option<&[u8]>,
    remaining_budget: usize,
    policy: DecodePolicy,
) -> Result<Value, DbError> {
    let Some(bytes) = raw else {
        return Ok(Value::Null(null_db_type(kind)));
    };
    let unknown = || error(ErrorKind::WriteOutcomeUnknown);
    if !supported(kind) {
        return match policy {
            DecodePolicy::Strict => Err(unknown()),
            DecodePolicy::TextFallback => {
                let text = std::str::from_utf8(bytes).map_err(|_| unknown())?;
                Ok(Value::Text(text.to_owned()))
            }
        };
    }
    let base = unwrap_domain(kind);
    if matches!(base.kind(), pg::types::Kind::Enum(_)) {
        let text = std::str::from_utf8(bytes).map_err(|_| unknown())?;
        return Ok(Value::Text(text.to_owned()));
    }
    match *base {
        Type::BOOL => {
            if bytes.len() != 1 {
                return Err(unknown());
            }
            Ok(Value::Bool(bytes[0] != 0))
        }
        Type::INT2 => {
            let octets: [u8; 2] = bytes.try_into().map_err(|_| unknown())?;
            Ok(Value::I64(i64::from(i16::from_be_bytes(octets))))
        }
        Type::INT4 => {
            let octets: [u8; 4] = bytes.try_into().map_err(|_| unknown())?;
            Ok(Value::I64(i64::from(i32::from_be_bytes(octets))))
        }
        Type::INT8 => {
            let octets: [u8; 8] = bytes.try_into().map_err(|_| unknown())?;
            Ok(Value::I64(i64::from_be_bytes(octets)))
        }
        Type::OID => {
            let octets: [u8; 4] = bytes.try_into().map_err(|_| unknown())?;
            Ok(Value::I64(i64::from(u32::from_be_bytes(octets))))
        }
        Type::FLOAT4 => {
            let octets: [u8; 4] = bytes.try_into().map_err(|_| unknown())?;
            let val = f64::from(f32::from_be_bytes(octets));
            if !val.is_finite() {
                return Err(unknown());
            }
            Ok(Value::F64(val))
        }
        Type::FLOAT8 => {
            let octets: [u8; 8] = bytes.try_into().map_err(|_| unknown())?;
            let val = f64::from_be_bytes(octets);
            if !val.is_finite() {
                return Err(unknown());
            }
            Ok(Value::F64(val))
        }
        Type::BYTEA => Ok(Value::Bytes(bytes.to_vec())),
        Type::TEXT | Type::VARCHAR | Type::CHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            let text = std::str::from_utf8(bytes).map_err(|_| unknown())?;
            Ok(Value::Text(text.to_owned()))
        }
        Type::JSON => {
            let text = std::str::from_utf8(bytes).map_err(|_| unknown())?;
            if validate_json_str(text) {
                Ok(Value::Json(text.to_owned()))
            } else {
                Err(unknown())
            }
        }
        Type::JSONB => {
            if bytes.first() != Some(&1) {
                return Err(unknown());
            }
            let text = std::str::from_utf8(&bytes[1..]).map_err(|_| unknown())?;
            if validate_json_str(text) {
                Ok(Value::Json(text.to_owned()))
            } else {
                Err(unknown())
            }
        }
        Type::UUID | Type::NUMERIC | Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            decode_pg_rich_cell(base, bytes, remaining_budget)
        }
        _ => Err(unknown()),
    }
}

fn decode_pg_rich_cell(
    kind: &Type,
    bytes: &[u8],
    remaining_budget: usize,
) -> Result<Value, DbError> {
    let unknown = || error(ErrorKind::WriteOutcomeUnknown);
    match *kind {
        Type::UUID => {
            let octets: [u8; 16] = bytes.try_into().map_err(|_| unknown())?;
            Ok(Value::Uuid(octets))
        }
        Type::NUMERIC => {
            let text =
                decode_pg_numeric_binary_bounded(bytes, remaining_budget.min(MAX_NUMERIC_CHARS))
                    .map_err(|err| {
                        if err.kind() == ErrorKind::Overflow {
                            error(ErrorKind::Overflow)
                        } else {
                            unknown()
                        }
                    })?;
            if validate_decimal_str(&text) {
                Ok(Value::Decimal(text))
            } else {
                Ok(Value::Text(text))
            }
        }
        Type::DATE => {
            let octets: [u8; 4] = bytes.try_into().map_err(|_| unknown())?;
            let pg_days = i32::from_be_bytes(octets);
            let unix_days =
                i32::try_from(i64::from(pg_days) + PG_EPOCH_UNIX_DAYS).map_err(|_| unknown())?;
            if format_unix_date(unix_days).is_none() {
                return Err(unknown());
            }
            Ok(Value::Date(unix_days))
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let octets: [u8; 8] = bytes.try_into().map_err(|_| unknown())?;
            let pg_micros = i64::from_be_bytes(octets);
            let unix_micros = pg_micros
                .checked_add(PG_EPOCH_UNIX_DAYS * 86_400_000_000)
                .ok_or_else(unknown)?;
            if *kind == Type::TIMESTAMPTZ {
                Ok(Value::TimestampTz(unix_micros))
            } else {
                Ok(Value::Timestamp(unix_micros))
            }
        }
        _ => Err(unknown()),
    }
}

#[cfg(test)]
mod tests {
    async fn backend_message(socket: &mut tokio::net::TcpStream, tag: u8, body: &[u8]) {
        use tokio::io::AsyncWriteExt;
        socket.write_all(&[tag]).await.unwrap();
        socket
            .write_all(&u32::try_from(body.len() + 4).unwrap().to_be_bytes())
            .await
            .unwrap();
        socket.write_all(body).await.unwrap();
    }

    async fn frontend_message(socket: &mut tokio::net::TcpStream) -> Option<u8> {
        use tokio::io::AsyncReadExt;
        let tag = socket.read_u8().await.ok()?;
        let length = socket.read_u32().await.unwrap();
        assert!((4..=4096).contains(&length));
        let mut body = vec![0; usize::try_from(length - 4).unwrap()];
        socket.read_exact(&mut body).await.unwrap();
        Some(tag)
    }

    async fn returning_peer(mut socket: tokio::net::TcpStream, preflight: bool) {
        use tokio::io::AsyncReadExt;
        let length = socket.read_u32().await.unwrap();
        let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
        socket.read_exact(&mut startup).await.unwrap();
        backend_message(&mut socket, b'R', &0u32.to_be_bytes()).await;
        backend_message(&mut socket, b'K', &[0; 8]).await;
        backend_message(&mut socket, b'Z', b"I").await;
        // Parse, Describe, Sync: no Execute has been sent.
        while frontend_message(&mut socket)
            .await
            .expect("prepare must reach Sync")
            != b'S'
        {}
        backend_message(&mut socket, b'1', &[]).await;
        backend_message(&mut socket, b't', &0u16.to_be_bytes()).await;
        let count: u16 = if preflight { 2 } else { 1 };
        let mut description = count.to_be_bytes().to_vec();
        for name in ["id", "extra"].iter().take(usize::from(count)) {
            description.extend_from_slice(name.as_bytes());
            description.push(0);
            description.extend_from_slice(&0u32.to_be_bytes());
            description.extend_from_slice(&0u16.to_be_bytes());
            description.extend_from_slice(&20u32.to_be_bytes()); // INT8
            description.extend_from_slice(&8u16.to_be_bytes());
            description.extend_from_slice(&(-1i32).to_be_bytes());
            description.extend_from_slice(&0u16.to_be_bytes());
        }
        backend_message(&mut socket, b'T', &description).await;
        backend_message(&mut socket, b'Z', b"I").await;
        if preflight {
            while let Some(tag) = frontend_message(&mut socket).await {
                assert_ne!(
                    tag, b'B',
                    "column preflight must reject before Bind/Execute"
                );
                assert_ne!(tag, b'E');
            }
        } else {
            while frontend_message(&mut socket)
                .await
                .expect("execute must reach Sync")
                != b'S'
            {}
            backend_message(&mut socket, b'2', &[]).await;
            for id in [1i64, 2] {
                let mut row = 1u16.to_be_bytes().to_vec();
                row.extend_from_slice(&8u32.to_be_bytes());
                row.extend_from_slice(&id.to_be_bytes());
                backend_message(&mut socket, b'D', &row).await;
            }
            // Deliberately withhold CommandComplete/ReadyForQuery.
            while frontend_message(&mut socket).await.is_some() {}
        }
    }

    #[tokio::test]
    async fn returning_overflow_before_terminal_status_is_unknown_and_preflight_is_clean() {
        use super::super::{Config, Lease, Pool, Profile, TransactionState, spawn_driver};
        for preflight in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let peer = tokio::spawn(async move {
                returning_peer(listener.accept().await.unwrap().0, preflight).await;
            });
            let mut config = Config::new();
            config
                .host("127.0.0.1")
                .port(port)
                .user("app")
                .dbname("app");
            let pool = Pool::loopback_plaintext_for_tests(
                config,
                1,
                Profile::normal(Duration::from_secs(2), Duration::from_millis(100)).unwrap(),
            )
            .unwrap();
            // Build a lease around the real transport without unrelated initializer queries.
            let (client, driver, canceller) = pool.establish().await.unwrap();
            let permit = pool.0.slots.clone().acquire_owned().await.unwrap();
            let connection = spawn_driver(client, driver, permit, canceller);
            let mut lease = Lease {
                pool,
                connection: Some(connection),
                in_flight: false,
                poisoned: false,
                transaction: TransactionState::Autocommit,
            };
            let limit = neotales_dbapi::RowLimit::new(1, 1024)
                .unwrap()
                .with_max_columns(1)
                .unwrap();
            let error = tokio::time::timeout(
                Duration::from_secs(2),
                lease.fetch("INSERT INTO t VALUES (1), (2) RETURNING id", &[], limit),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(
                error.kind(),
                if preflight {
                    ErrorKind::Overflow
                } else {
                    ErrorKind::WriteOutcomeUnknown
                }
            );
            drop(lease);
            tokio::time::timeout(Duration::from_secs(2), peer)
                .await
                .unwrap()
                .unwrap();
        }
    }
    #[test]
    fn returning_local_overflow_is_unknown_but_preflight_and_sqlstate_are_not() {
        use neotales_dbapi::collect::BoundedRowCollector;
        use neotales_dbapi::{DbError, ErrorKind, Row, RowLimit, Value};
        let mut collector = BoundedRowCollector::new(RowLimit::new(1, 1024).unwrap());
        collector
            .push_row(Row::new(vec![("id".into(), Value::I64(1))]).unwrap())
            .unwrap();
        let overflow = collector
            .push_row(Row::new(vec![("id".into(), Value::I64(2))]).unwrap())
            .unwrap_err();
        assert_eq!(
            super::incomplete_local_result(overflow).kind(),
            ErrorKind::WriteOutcomeUnknown
        );
        assert_eq!(
            super::error(ErrorKind::Overflow).kind(),
            ErrorKind::Overflow
        );
        assert_eq!(
            super::classify_sqlstate(Some("22003"), true).kind(),
            ErrorKind::Overflow
        );
        assert_eq!(
            super::incomplete_local_result(DbError::new(ErrorKind::Decode)).kind(),
            ErrorKind::WriteOutcomeUnknown
        );
    }
    use super::pg::types::{Kind, Type};
    use super::{
        DecodePolicy, PG_EPOCH_UNIX_DAYS, bind, decode_pg_cell, parameter_type, supported,
    };
    use crate::{PoolOptions, Profile};
    use neotales_dbapi::wire::{format_unix_date, parse_iso_date};
    use neotales_dbapi::{DbType, ErrorKind, Parameter, Value};
    use std::time::Duration;

    #[test]
    fn rich_types_bind_and_decode_offline() {
        let uuid_bytes = [0x11u8; 16];
        let date_days = parse_iso_date("2024-02-29").unwrap();
        let ts_micros = 1_709_210_096_125_000_i64;
        let params = [
            Parameter::uuid(uuid_bytes),
            Parameter::date(date_days).unwrap(),
            Parameter::timestamp(ts_micros).unwrap(),
            Parameter::timestamp_tz(ts_micros).unwrap(),
            Parameter::decimal("12.34").unwrap(),
            Parameter::json(r#"{"ok":true}"#).unwrap(),
            Parameter::null(DbType::Uuid),
        ];
        let types: Vec<_> = params
            .iter()
            .map(parameter_type)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            types,
            vec![
                Type::UUID,
                Type::DATE,
                Type::TIMESTAMP,
                Type::TIMESTAMPTZ,
                Type::NUMERIC,
                Type::JSONB,
                Type::UUID,
            ]
        );
        let bound = bind(&params).unwrap();
        assert_eq!(bound.len(), 7);

        assert_eq!(
            decode_pg_cell(
                &Type::UUID,
                Some(&uuid_bytes),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::Uuid(uuid_bytes)
        );
        let pg_days = i32::try_from(i64::from(date_days) - PG_EPOCH_UNIX_DAYS).unwrap();
        assert_eq!(
            decode_pg_cell(
                &Type::DATE,
                Some(&pg_days.to_be_bytes()),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::Date(date_days)
        );
        assert_eq!(format_unix_date(date_days).as_deref(), Some("2024-02-29"));
        let pg_micros = ts_micros - PG_EPOCH_UNIX_DAYS * 86_400_000_000;
        assert_eq!(
            decode_pg_cell(
                &Type::TIMESTAMP,
                Some(&pg_micros.to_be_bytes()),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::Timestamp(ts_micros)
        );
        assert_eq!(
            decode_pg_cell(
                &Type::TIMESTAMPTZ,
                Some(&pg_micros.to_be_bytes()),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::TimestampTz(ts_micros)
        );
        assert_eq!(
            decode_pg_cell(
                &Type::JSONB,
                Some(b"\x01{\"a\":1}"),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::Json(r#"{"a":1}"#.to_owned())
        );
        assert_eq!(
            decode_pg_cell(&Type::UUID, None, usize::MAX, DecodePolicy::Strict).unwrap(),
            Value::Null(DbType::Uuid)
        );
    }

    #[test]
    fn enum_domain_and_text_fallback_decode_offline() {
        assert_eq!(DecodePolicy::default(), DecodePolicy::Strict);
        let profile = Profile::normal(Duration::from_secs(5), Duration::from_secs(1)).unwrap();
        let default_opts = PoolOptions::new(2, profile, Duration::from_secs(60)).unwrap();
        assert_eq!(
            default_opts.configured_decode_policy(),
            DecodePolicy::Strict
        );
        let text_opts = default_opts.decode_policy(DecodePolicy::TextFallback);
        assert_eq!(
            text_opts.configured_decode_policy(),
            DecodePolicy::TextFallback
        );

        let enum_ty = Type::new(
            "mood".to_owned(),
            90_001,
            Kind::Enum(vec!["happy".to_owned(), "sad".to_owned()]),
            "public".to_owned(),
        );
        assert!(supported(&enum_ty));
        assert_eq!(
            decode_pg_cell(&enum_ty, Some(b"happy"), usize::MAX, DecodePolicy::Strict).unwrap(),
            Value::Text("happy".to_owned())
        );
        assert_eq!(
            decode_pg_cell(&enum_ty, None, usize::MAX, DecodePolicy::Strict).unwrap(),
            Value::Null(DbType::Text)
        );

        let domain_i4 = Type::new(
            "pos_int".to_owned(),
            90_002,
            Kind::Domain(Type::INT4),
            "public".to_owned(),
        );
        let nested_domain = Type::new(
            "nested_pos_int".to_owned(),
            90_003,
            Kind::Domain(domain_i4),
            "public".to_owned(),
        );
        assert!(supported(&nested_domain));
        assert_eq!(
            decode_pg_cell(
                &nested_domain,
                Some(&42_i32.to_be_bytes()),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap(),
            Value::I64(42)
        );
        assert_eq!(
            decode_pg_cell(&nested_domain, None, usize::MAX, DecodePolicy::Strict).unwrap(),
            Value::Null(DbType::I64)
        );

        assert!(!supported(&Type::INET));
        assert_eq!(
            decode_pg_cell(
                &Type::INET,
                Some(b"127.0.0.1/32"),
                usize::MAX,
                DecodePolicy::Strict
            )
            .unwrap_err()
            .kind(),
            ErrorKind::WriteOutcomeUnknown
        );
        assert_eq!(
            decode_pg_cell(
                &Type::INET,
                Some(b"127.0.0.1/32"),
                usize::MAX,
                DecodePolicy::TextFallback
            )
            .unwrap(),
            Value::Text("127.0.0.1/32".to_owned())
        );
        assert_eq!(
            decode_pg_cell(&Type::INET, None, usize::MAX, DecodePolicy::TextFallback).unwrap(),
            Value::Null(DbType::Text)
        );
        assert!(
            decode_pg_cell(
                &Type::INET,
                Some(&[0xff]),
                usize::MAX,
                DecodePolicy::TextFallback
            )
            .is_err()
        );
    }

    #[test]
    fn sqlstate_classification_preserves_driver_and_state() {
        use super::{SqlState, classify_sqlstate};
        let admin = classify_sqlstate(Some("57P01"), false);
        assert_eq!(admin.kind(), ErrorKind::Unavailable);
        assert_eq!(admin.driver(), Some("postgres"));
        assert_eq!(admin.sqlstate(), SqlState::from_ascii("57P01"));

        let deadlock = classify_sqlstate(Some("40P01"), true);
        assert_eq!(deadlock.kind(), ErrorKind::Busy);
        assert_eq!(
            deadlock
                .sqlstate()
                .map(|s| s.as_str().to_owned())
                .as_deref(),
            Some("40P01")
        );

        let auth = classify_sqlstate(Some("28P01"), false);
        assert_eq!(auth.kind(), ErrorKind::Authentication);

        let conn_dispatched = classify_sqlstate(Some("08006"), true);
        assert_eq!(conn_dispatched.kind(), ErrorKind::WriteOutcomeUnknown);
        assert_eq!(conn_dispatched.sqlstate(), SqlState::from_ascii("08006"));
    }

    #[test]
    fn sqlstate_classification_distinguishes_missing_unsupported_and_type_errors() {
        use super::sqlstate_error;
        use neotales_dbapi::ErrorKind;

        assert_eq!(sqlstate_error(Some("42P01")).kind(), ErrorKind::Missing);
        assert_eq!(sqlstate_error(Some("42703")).kind(), ErrorKind::Missing);
        assert_eq!(sqlstate_error(Some("42501")).kind(), ErrorKind::Unsupported);
        assert_eq!(sqlstate_error(Some("42804")).kind(), ErrorKind::WrongType);
        assert_eq!(sqlstate_error(Some("22P02")).kind(), ErrorKind::WrongType);
        assert_eq!(
            sqlstate_error(Some("42601")).kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(sqlstate_error(Some("23505")).kind(), ErrorKind::Constraint);
        assert_eq!(sqlstate_error(None).kind(), ErrorKind::Decode);
    }
}
