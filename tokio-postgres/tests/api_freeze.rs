//! External construction and matching of completion metadata.
#![forbid(unsafe_code)]

use neotales_tokio_postgres::{BatchCompletion, CommandTag, TransactionStatus};

#[test]
fn completion_reports_have_external_construction_and_accessors() {
    let report = BatchCompletion::new(2, CommandTag::Commit, TransactionStatus::Idle, true);
    assert_eq!(report.commands(), 2);
    assert_eq!(report.tag(), CommandTag::Commit);
    assert_eq!(report.status(), TransactionStatus::Idle);
    assert!(report.transaction_control());
    let BatchCompletion { commands, .. } = report;
    assert_eq!(commands, 2);
    assert_eq!(CommandTag::default(), CommandTag::Other);
    assert!(matches!(report.tag(), CommandTag::Commit));
    assert_eq!(tag_kind(report.tag()), "commit");
    assert_eq!(status_kind(report.status()), "idle");
}

fn tag_kind(tag: CommandTag) -> &'static str {
    match tag {
        CommandTag::Commit => "commit",
        _ => "other",
    }
}

fn status_kind(status: TransactionStatus) -> &'static str {
    match status {
        TransactionStatus::Idle => "idle",
        _ => "other",
    }
}
