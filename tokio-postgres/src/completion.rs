//! Coarse, non-sensitive command and transaction completion metadata.

use crate::Error;

/// Transaction status from an authoritative ReadyForQuery message.
///
/// Consumers must allow future protocol status classifications.
///
/// ```compile_fail
/// use neotales_tokio_postgres::TransactionStatus;
/// fn active(status: TransactionStatus) -> bool {
///     match status {
///         TransactionStatus::Idle => false,
///         TransactionStatus::Active | TransactionStatus::Failed => true,
///     }
/// }
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TransactionStatus {
    /// No transaction is active.
    Idle,
    /// A transaction is active.
    Active,
    /// A transaction is active but aborted.
    Failed,
}

impl TransactionStatus {
    pub(crate) fn parse(value: u8) -> Result<Self, Error> {
        match value {
            b'I' => Ok(Self::Idle),
            b'T' => Ok(Self::Active),
            b'E' => Ok(Self::Failed),
            _ => Err(Error::unexpected_message()),
        }
    }
}

/// Classified server CommandComplete tag; no original server string is retained.
///
/// Consumers must allow future command classifications.
///
/// ```compile_fail
/// use neotales_tokio_postgres::CommandTag;
/// fn control(tag: CommandTag) -> bool {
///     match tag {
///         CommandTag::Other => false,
///         CommandTag::Begin | CommandTag::Commit | CommandTag::Rollback
///         | CommandTag::Savepoint | CommandTag::Release | CommandTag::TwoPhase => true,
///     }
/// }
/// ```
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum CommandTag {
    /// BEGIN / START TRANSACTION completed.
    Begin,
    /// COMMIT completed (not an aborted transaction's ROLLBACK).
    Commit,
    /// ROLLBACK or ROLLBACK TO SAVEPOINT completed.
    Rollback,
    /// SAVEPOINT completed.
    Savepoint,
    /// RELEASE SAVEPOINT completed.
    Release,
    /// PREPARE TRANSACTION / COMMIT PREPARED / ROLLBACK PREPARED.
    TwoPhase,
    /// Any non-transaction-control command, or no command yet.
    #[default]
    Other,
}

impl CommandTag {
    pub(crate) fn parse(value: &str) -> Self {
        match value {
            "BEGIN" => Self::Begin,
            "COMMIT" => Self::Commit,
            "ROLLBACK" => Self::Rollback,
            "SAVEPOINT" => Self::Savepoint,
            "RELEASE" => Self::Release,
            "PREPARE TRANSACTION" | "COMMIT PREPARED" | "ROLLBACK PREPARED" => Self::TwoPhase,
            _ => Self::Other,
        }
    }

    /// Whether this command manages transaction ownership or savepoints.
    pub fn is_transaction_control(self) -> bool {
        self != Self::Other
    }
}

/// Bounded summary produced only after a simple-query script reaches ReadyForQuery.
///
/// Construct synthetic reports with [`Self::new`], rather than a struct literal.
///
/// ```compile_fail
/// use neotales_tokio_postgres::{BatchCompletion, CommandTag, TransactionStatus};
/// let report = BatchCompletion {
///     commands: 1,
///     tag: CommandTag::Commit,
///     status: TransactionStatus::Idle,
///     transaction_control: true,
/// };
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct BatchCompletion {
    /// Number of actual CommandComplete messages (empty queries count as zero).
    pub commands: u64,
    /// The last command's classified tag.
    pub tag: CommandTag,
    /// Final transaction status.
    pub status: TransactionStatus,
    /// Whether any command in the script managed transaction ownership/savepoints.
    pub transaction_control: bool,
}

impl BatchCompletion {
    /// Creates a report from observed completion metadata.
    ///
    /// This does not validate a server response or establish that a command ran.
    pub const fn new(
        commands: u64,
        tag: CommandTag,
        status: TransactionStatus,
        transaction_control: bool,
    ) -> Self {
        Self {
            commands,
            tag,
            status,
            transaction_control,
        }
    }

    /// Number of actual CommandComplete messages.
    pub const fn commands(&self) -> u64 {
        self.commands
    }

    /// The last command's classified tag.
    pub const fn tag(&self) -> CommandTag {
        self.tag
    }

    /// Final authoritative transaction status.
    pub const fn status(&self) -> TransactionStatus {
        self.status
    }

    /// Whether any command managed transaction ownership or savepoints.
    pub const fn transaction_control(&self) -> bool {
        self.transaction_control
    }
}
