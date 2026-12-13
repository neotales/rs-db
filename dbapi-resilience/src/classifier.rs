use std::{collections::BTreeMap, fmt, sync::Arc};

use neotales_dbapi::{DbError, DriverCode, ErrorKind, SqlState};

/// Outcome of classifying a database error under a [`RetryContext`].
///
/// Use [`Self::retryable`] or [`Self::permanent`] rather than constructing payloads.
///
/// ```compile_fail,E0639
/// use neotales_dbapi_resilience::FailureDisposition;
/// let _ = FailureDisposition::Retryable { trips_breaker: false };
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FailureDisposition {
    /// Safe to retry according to the configured [`crate::RetryPolicy`].
    #[non_exhaustive]
    Retryable {
        /// Whether consecutive failures count toward opening a [`crate::DbCircuitBreaker`].
        ///
        /// Contention errors such as lock timeouts (`1205`) and serialization conflicts (`40001`)
        /// are typically `false`, whereas outage, failover, throttling, and transport failures are `true`.
        trips_breaker: bool,
    },
    /// Must fail immediately without retrying.
    #[non_exhaustive]
    Permanent {
        /// Whether this permanent failure still counts toward opening a [`crate::DbCircuitBreaker`].
        ///
        /// Auth/constraint/syntax errors are `false`; unknown-outcome or persistent timeouts are `true`.
        trips_breaker: bool,
    },
}

impl FailureDisposition {
    /// Creates a retryable classification with an explicit breaker disposition.
    #[must_use]
    pub const fn retryable(trips_breaker: bool) -> Self {
        Self::Retryable { trips_breaker }
    }

    /// Creates a permanent classification that never grants another attempt.
    #[must_use]
    pub const fn permanent(trips_breaker: bool) -> Self {
        Self::Permanent { trips_breaker }
    }

    /// Returns `true` when the failure is eligible for another attempt.
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Retryable { .. })
    }

    /// Returns `true` when the failure should count toward the consecutive breaker failure threshold.
    #[must_use]
    pub const fn trips_breaker(self) -> bool {
        match self {
            Self::Retryable { trips_breaker } | Self::Permanent { trips_breaker } => trips_breaker,
        }
    }

    const fn downgrade_to_permanent(self) -> Self {
        match self {
            Self::Retryable { trips_breaker } | Self::Permanent { trips_breaker } => {
                Self::Permanent { trips_breaker }
            }
        }
    }
}

/// Operation stage in which a [`DbError`] occurred, governing replay safety.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryContext {
    /// Opening or checking out a pooled connection before SQL dispatch.
    Acquire,
    /// Read-only query or fetch statement.
    Read,
    /// Write statement explicitly asserted as replay-safe by the caller.
    IdempotentWrite,
    /// Write statement not marked replay-safe.
    NonIdempotentWrite,
    /// Full unit-of-work transaction (`begin -> body -> commit`).
    Transaction,
}

/// Strategy trait mapping a sanitized [`DbError`] and [`RetryContext`] to a [`FailureDisposition`].
pub trait ErrorClassifier: Send + Sync + fmt::Debug {
    /// Determines whether an operation failing with `error` in `context` may be retried and whether
    /// it should count as a circuit-breaker failure.
    fn classify(&self, error: DbError, context: RetryContext) -> FailureDisposition;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuleDecision {
    disposition: FailureDisposition,
    /// When `false`, `NonIdempotentWrite` downgrades `Retryable` to `Permanent` (used for
    /// transport drops where the packet may already have reached the server).
    safe_on_non_idempotent_write: bool,
}

impl RuleDecision {
    const fn retryable(trips_breaker: bool, safe_on_non_idempotent_write: bool) -> Self {
        Self {
            disposition: FailureDisposition::Retryable { trips_breaker },
            safe_on_non_idempotent_write,
        }
    }

    const fn permanent(trips_breaker: bool) -> Self {
        Self {
            disposition: FailureDisposition::Permanent { trips_breaker },
            safe_on_non_idempotent_write: false,
        }
    }

    const fn resolve(self, context: RetryContext) -> FailureDisposition {
        if matches!(context, RetryContext::NonIdempotentWrite) && !self.safe_on_non_idempotent_write
        {
            return self.disposition.downgrade_to_permanent();
        }
        self.disposition
    }
}

/// Declarative, driver-aware lookup table classifying [`DbError`]s by driver kind string,
/// numeric/ASCII driver code, five-character `SQLSTATE`, and [`ErrorKind`] fallback.
#[derive(Clone)]
pub struct DriverRuleSet {
    numeric_rules: BTreeMap<(String, i64), RuleDecision>,
    ascii_rules: BTreeMap<(String, String), RuleDecision>,
    sqlstate_exact: BTreeMap<(String, [u8; 5]), RuleDecision>,
    sqlstate_class: BTreeMap<(String, [u8; 2]), RuleDecision>,
    retry_timeouts: bool,
    custom: Option<Arc<dyn ErrorClassifier>>,
}

impl fmt::Debug for DriverRuleSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverRuleSet")
            .field("numeric_rules", &self.numeric_rules.len())
            .field("ascii_rules", &self.ascii_rules.len())
            .field("sqlstate_exact", &self.sqlstate_exact.len())
            .field("sqlstate_class", &self.sqlstate_class.len())
            .field("retry_timeouts", &self.retry_timeouts)
            .field("has_custom_classifier", &self.custom.is_some())
            .finish()
    }
}

impl Default for DriverRuleSet {
    fn default() -> Self {
        Self::default_all()
    }
}

impl DriverRuleSet {
    /// Creates an empty rule set falling back solely to [`DbError::kind`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            numeric_rules: BTreeMap::new(),
            ascii_rules: BTreeMap::new(),
            sqlstate_exact: BTreeMap::new(),
            sqlstate_class: BTreeMap::new(),
            retry_timeouts: false,
            custom: None,
        }
    }

    /// Combines rules for all first-party providers (`mssql` / Azure SQL, `postgres`, `mysql`,
    /// `mariadb`, `sqlite`, `libsql`, `clickhouse`, and `d1`).
    #[must_use]
    pub fn default_all() -> Self {
        Self::new()
            .merge(Self::azure_sql())
            .merge(Self::postgres())
            .merge(Self::mysql())
            .merge(Self::mariadb())
            .merge(Self::sqlite())
            .merge(Self::clickhouse())
    }

    /// Rules tuned for SQL Server and Azure SQL Database / Azure SQL Serverless (`driver = "mssql"`).
    ///
    /// Covers serverless auto-pause resume (`40613`), service busy/throttling (`40197`, `40501`,
    /// `10928`, `10929`, `49918`–`49920`, `40540`–`40553`), failover (`42108`, `42109`, `6005`),
    /// lock deadlocks/timeouts/snapshot conflicts (`1205`, `1222`, `3960`), transport drops
    /// (`40143`, `10053`, `10054`, `10060`), and non-retryable auth/firewall rejections
    /// (`18456`, `40615`, `4060`).
    #[must_use]
    pub fn azure_sql() -> Self {
        let mut set = Self::new();
        // Contention: retryable, does not indicate service outage for breaker threshold.
        for code in [1205, 1222, 3960, 3961, 3971] {
            set.insert_numeric("mssql", code, RuleDecision::retryable(false, true));
        }
        // Azure SQL throttling, serverless wakeup, and replica failover prior to commit.
        for code in [
            921, 926, 942, 945, 6005, 10928, 10929, 10936, 17142, 40197, 40501, 40540, 40549,
            40550, 40551, 40552, 40553, 40613, 41301, 41302, 41305, 41325, 42108, 42109, 49918,
            49919, 49920,
        ] {
            set.insert_numeric("mssql", code, RuleDecision::retryable(true, true));
        }
        // Network/session disconnects: retryable for acquire/reads/idempotent writes/tx, not unsafe writes.
        for code in [20, 64, 233, 10053, 10054, 10060, 40143, 40627] {
            set.insert_numeric("mssql", code, RuleDecision::retryable(true, false));
        }
        // Permanent auth, firewall, permission, and login errors.
        for code in [
            229, 262, 297, 916, 4060, 15151, 18452, 18456, 18470, 18487, 18488, 40532, 40615,
        ] {
            set.insert_numeric("mssql", code, RuleDecision::permanent(false));
        }
        set
    }

    /// Rules tuned for PostgreSQL SQLSTATE codes (`driver = "postgres"`).
    #[must_use]
    pub fn postgres() -> Self {
        let mut set = Self::new();
        for state in ["40001", "40P01", "55P03"] {
            set.insert_sqlstate_exact("postgres", state, RuleDecision::retryable(false, true));
        }
        for state in [
            "57P01", "57P02", "57P03", "53000", "53100", "53200", "53300", "53400",
        ] {
            set.insert_sqlstate_exact("postgres", state, RuleDecision::retryable(true, true));
        }
        set.insert_sqlstate_class("postgres", "08", RuleDecision::retryable(true, false));
        for class in ["23", "28", "42", "P0", "XX"] {
            set.insert_sqlstate_class("postgres", class, RuleDecision::permanent(false));
        }
        set
    }

    /// Rules tuned for MySQL (`driver = "mysql"`).
    #[must_use]
    pub fn mysql() -> Self {
        Self::mysql_family("mysql")
    }

    /// Rules tuned for MariaDB (`driver = "mariadb"`).
    #[must_use]
    pub fn mariadb() -> Self {
        Self::mysql_family("mariadb")
    }

    fn mysql_family(driver: &str) -> Self {
        let mut set = Self::new();
        for code in [1205, 1213] {
            set.insert_numeric(driver, code, RuleDecision::retryable(false, true));
        }
        for code in [1040, 1053, 1203, 1290, 1836, 3169, 4031] {
            set.insert_numeric(driver, code, RuleDecision::retryable(true, true));
        }
        for code in [2006, 2013] {
            set.insert_numeric(driver, code, RuleDecision::retryable(true, false));
        }
        set.insert_sqlstate_class(driver, "08", RuleDecision::retryable(true, false));
        for code in [1044, 1045, 1142, 1143, 1227, 1698, 1644] {
            set.insert_numeric(driver, code, RuleDecision::permanent(false));
        }
        set.insert_sqlstate_class(driver, "23", RuleDecision::permanent(false));
        set
    }

    /// Rules tuned for SQLite and libSQL (`driver = "sqlite"` / `"libsql"`).
    #[must_use]
    pub fn sqlite() -> Self {
        let mut set = Self::new();
        for driver in ["sqlite", "libsql"] {
            for code in [5, 6, 261, 262, 517] {
                set.insert_numeric(driver, code, RuleDecision::retryable(false, true));
            }
            set.insert_ascii(driver, "SQLITE_BUSY", RuleDecision::retryable(false, true));
            set.insert_ascii(driver, "WAL_CONFLICT", RuleDecision::retryable(false, true));
        }
        set.insert_ascii("d1", "SQLITE_BUSY", RuleDecision::retryable(false, true));
        set.insert_ascii("d1", "D1_OVERLOADED", RuleDecision::retryable(true, true));
        set
    }

    /// Rules tuned for `ClickHouse` (`driver = "clickhouse"`).
    #[must_use]
    pub fn clickhouse() -> Self {
        let mut set = Self::new();
        for code in [202, 203, 241, 242, 252] {
            set.insert_numeric("clickhouse", code, RuleDecision::retryable(true, true));
        }
        for code in [209, 210] {
            set.insert_numeric("clickhouse", code, RuleDecision::retryable(true, false));
        }
        for code in [497, 516] {
            set.insert_numeric("clickhouse", code, RuleDecision::permanent(false));
        }
        set
    }

    /// Merges another rule set into `self`, overwriting colliding keys with `other`.
    #[must_use]
    pub fn merge(mut self, other: Self) -> Self {
        self.numeric_rules.extend(other.numeric_rules);
        self.ascii_rules.extend(other.ascii_rules);
        self.sqlstate_exact.extend(other.sqlstate_exact);
        self.sqlstate_class.extend(other.sqlstate_class);
        self.retry_timeouts |= other.retry_timeouts;
        if let Some(custom) = other.custom {
            self.custom = Some(custom);
        }
        self
    }

    /// Configures whether [`ErrorKind::Timeout`] errors are retryable outside `NonIdempotentWrite`.
    #[must_use]
    pub const fn with_retry_timeouts(mut self, retry_timeouts: bool) -> Self {
        self.retry_timeouts = retry_timeouts;
        self
    }

    /// Marks `(driver, code)` as retryable (for example, a custom driver `"custom-db"` and code `9001`).
    #[must_use]
    pub fn with_retryable_numeric_code(
        mut self,
        driver: impl AsRef<str>,
        code: i64,
        trips_breaker: bool,
    ) -> Self {
        self.insert_numeric(
            driver.as_ref(),
            code,
            RuleDecision::retryable(trips_breaker, true),
        );
        self
    }

    /// Marks `(driver, code)` as permanent (never retried, does not trip breaker).
    #[must_use]
    pub fn with_permanent_numeric_code(mut self, driver: impl AsRef<str>, code: i64) -> Self {
        self.insert_numeric(driver.as_ref(), code, RuleDecision::permanent(false));
        self
    }

    /// Marks a sanitized ASCII symbolic `(driver, code)` as retryable.
    #[must_use]
    pub fn with_retryable_ascii_code(
        mut self,
        driver: impl AsRef<str>,
        code: impl Into<String>,
        trips_breaker: bool,
    ) -> Self {
        self.insert_ascii(
            driver.as_ref(),
            code.into(),
            RuleDecision::retryable(trips_breaker, true),
        );
        self
    }

    /// Marks a sanitized ASCII symbolic `(driver, code)` as permanent.
    #[must_use]
    pub fn with_permanent_ascii_code(
        mut self,
        driver: impl AsRef<str>,
        code: impl Into<String>,
    ) -> Self {
        self.insert_ascii(driver.as_ref(), code.into(), RuleDecision::permanent(false));
        self
    }

    /// Marks a five-character SQLSTATE or two-character class prefix as retryable for `driver`.
    #[must_use]
    pub fn with_retryable_sqlstate(
        mut self,
        driver: impl AsRef<str>,
        sqlstate: &str,
        trips_breaker: bool,
    ) -> Self {
        let decision = RuleDecision::retryable(trips_breaker, true);
        if sqlstate.len() == 2 {
            self.insert_sqlstate_class(driver.as_ref(), sqlstate, decision);
        } else if SqlState::from_ascii(sqlstate).is_some() {
            self.insert_sqlstate_exact(driver.as_ref(), sqlstate, decision);
        }
        self
    }

    /// Marks a five-character SQLSTATE or two-character class prefix as permanent for `driver`.
    #[must_use]
    pub fn with_permanent_sqlstate(mut self, driver: impl AsRef<str>, sqlstate: &str) -> Self {
        let decision = RuleDecision::permanent(false);
        if sqlstate.len() == 2 {
            self.insert_sqlstate_class(driver.as_ref(), sqlstate, decision);
        } else if SqlState::from_ascii(sqlstate).is_some() {
            self.insert_sqlstate_exact(driver.as_ref(), sqlstate, decision);
        }
        self
    }

    /// Installs a custom classifier fallback consulted before generic [`ErrorKind`] matching.
    #[must_use]
    pub fn with_custom(mut self, custom: Arc<dyn ErrorClassifier>) -> Self {
        self.custom = Some(custom);
        self
    }

    fn insert_numeric(&mut self, driver: &str, code: i64, decision: RuleDecision) {
        self.numeric_rules
            .insert((driver.to_ascii_lowercase(), code), decision);
    }

    fn insert_ascii(&mut self, driver: &str, code: impl Into<String>, decision: RuleDecision) {
        self.ascii_rules
            .insert((driver.to_ascii_lowercase(), code.into()), decision);
    }

    fn insert_sqlstate_exact(&mut self, driver: &str, sqlstate: &str, decision: RuleDecision) {
        if let Some(parsed) = SqlState::from_ascii(sqlstate) {
            self.sqlstate_exact
                .insert((driver.to_ascii_lowercase(), parsed.bytes()), decision);
        }
    }

    fn insert_sqlstate_class(&mut self, driver: &str, class: &str, decision: RuleDecision) {
        let bytes = class.as_bytes();
        if bytes.len() == 2 && bytes.iter().all(u8::is_ascii_alphanumeric) {
            self.sqlstate_class.insert(
                (driver.to_ascii_lowercase(), [bytes[0], bytes[1]]),
                decision,
            );
        }
    }

    fn lookup_driver_rule(&self, driver: &str, error: DbError) -> Option<RuleDecision> {
        let driver_key = driver.to_ascii_lowercase();
        if let Some(code) = error.driver_code() {
            match code {
                DriverCode::Numeric(n) => {
                    if let Some(decision) = self.numeric_rules.get(&(driver_key.clone(), n)) {
                        return Some(*decision);
                    }
                }
                DriverCode::Text(ref text) => {
                    if let Some(decision) = self
                        .ascii_rules
                        .get(&(driver_key.clone(), text.as_str().to_owned()))
                    {
                        return Some(*decision);
                    }
                }
                _ => return Some(RuleDecision::permanent(false)),
            }
        }
        if let Some(sqlstate) = error.sqlstate() {
            if let Some(decision) = self
                .sqlstate_exact
                .get(&(driver_key.clone(), sqlstate.bytes()))
            {
                return Some(*decision);
            }
            let b = sqlstate.bytes();
            if let Some(decision) = self.sqlstate_class.get(&(driver_key, [b[0], b[1]])) {
                return Some(*decision);
            }
        }
        None
    }

    fn fallback_decision(&self, kind: ErrorKind) -> RuleDecision {
        match kind {
            ErrorKind::Busy => RuleDecision::retryable(false, true),
            ErrorKind::Unavailable => RuleDecision::retryable(true, true),
            ErrorKind::Connection => RuleDecision::retryable(true, false),
            ErrorKind::Timeout => {
                if self.retry_timeouts {
                    RuleDecision::retryable(true, false)
                } else {
                    RuleDecision::permanent(true)
                }
            }
            ErrorKind::WriteOutcomeUnknown | ErrorKind::CommitOutcomeUnknown => {
                RuleDecision::permanent(true)
            }
            _ => RuleDecision::permanent(false),
        }
    }
}

impl ErrorClassifier for DriverRuleSet {
    fn classify(&self, error: DbError, context: RetryContext) -> FailureDisposition {
        // A driver code or custom classifier must not turn a future error category
        // (whose replay semantics we do not understand) into permission to retry.
        match error.kind() {
            ErrorKind::InvalidArgument
            | ErrorKind::Constraint
            | ErrorKind::Busy
            | ErrorKind::Unavailable
            | ErrorKind::Connection
            | ErrorKind::Timeout
            | ErrorKind::WriteOutcomeUnknown
            | ErrorKind::CommitOutcomeUnknown
            | ErrorKind::Cancelled
            | ErrorKind::Unsupported
            | ErrorKind::Authentication
            | ErrorKind::Server
            | ErrorKind::Reentrant
            | ErrorKind::Decode
            | ErrorKind::Missing
            | ErrorKind::NoRows
            | ErrorKind::TooManyRows
            | ErrorKind::Ambiguous
            | ErrorKind::Null
            | ErrorKind::Overflow
            | ErrorKind::WrongType => {}
            _ => return FailureDisposition::permanent(false),
        }
        // Explicit safety invariant: unknown write/commit outcomes must never be replayed
        // automatically by a declarative rule set.
        if error.is_outcome_unknown() {
            return FailureDisposition::Permanent {
                trips_breaker: true,
            };
        }

        if let Some(driver) = error.driver()
            && let Some(decision) = self.lookup_driver_rule(driver, error)
        {
            return decision.resolve(context);
        }

        if let Some(custom) = &self.custom {
            let custom_disp = custom.classify(error, context);
            if matches!(context, RetryContext::NonIdempotentWrite)
                && matches!(error.kind(), ErrorKind::Connection | ErrorKind::Timeout)
            {
                return custom_disp.downgrade_to_permanent();
            }
            return custom_disp;
        }

        self.fallback_decision(error.kind()).resolve(context)
    }
}
