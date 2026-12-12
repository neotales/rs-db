//! Critical SQL parser and CA-file boundary regressions.
use super::*;

#[test]
fn alter_rejects_trailing_statements_and_preserves_referential_actions() {
    for suffix in [
        "DELETE FROM [users]",
        "UPDATE [users] SET [role] = 'admin'",
        "GRANT CONTROL TO [u]",
        "DBCC CHECKDB",
        "SET NOEXEC ON",
        "REVOKE SELECT FROM [u]",
        "DENY CONTROL TO [u]",
        "BULK INSERT [t]",
        "BACKUP DATABASE [d]",
        "RESTORE DATABASE [d]",
        "KILL 1",
        "PRINT 'x'",
        "DISABLE TRIGGER ALL ON DATABASE",
        "ENABLE TRIGGER [tr] ON [a]",
        "SETUSER 'guest'",
        "OPEN MASTER KEY DECRYPTION BY PASSWORD = 'synthetic'",
        "CLOSE SYMMETRIC KEY [k]",
        "ADD SIGNATURE TO [p] BY CERTIFICATE [c]",
        "ON DELETE FROM [users]",
        "ON UPDATE [users] SET [x] = 1",
    ] {
        let error = check_single_ddl(&format!("ALTER TABLE [a] ADD [x] INT {suffix}")).unwrap_err();
        assert!(
            matches!(
                error.kind(),
                ErrorKind::Unsupported | ErrorKind::InvalidArgument
            ),
            "{suffix}"
        );
    }
    for action in ["CASCADE", "NO ACTION", "SET NULL", "SET DEFAULT"] {
        let sql = format!(
            "ALTER TABLE [posts] ADD CONSTRAINT [fk] FOREIGN KEY ([user_id]) REFERENCES [users] ([id]) ON DELETE {action} ON UPDATE NO ACTION"
        );
        assert!(check_single_ddl(&sql).is_ok(), "{sql}");
    }
    for action in ["ENABLE", "DISABLE"] {
        for kind in ["TRIGGER", "CONSTRAINT"] {
            assert!(check_single_ddl(&format!("ALTER TABLE [a] {action} {kind} [x]")).is_ok());
            assert!(
                check_single_ddl(&format!(
                    "ALTER TABLE [a] {action} {kind} [x] {action} TRIGGER ALL ON DATABASE"
                ))
                .is_err()
            );
        }
    }
}

#[test]
fn fetch_and_trusted_batches_validate_all_statements() {
    for sql in [
        "SELECT 1; DROP TABLE [users]",
        "SELECT 1; DELETE FROM [users]",
        "SELECT 1; SHUTDOWN",
        "SELECT 1; dbo.proc",
        "SELECT 1 DROP TABLE [users]",
        "DROP TABLE [users]",
        "DELETE FROM [users]",
        "SELECT 1 UPDATE [users] SET [x] = 1",
        "SELECT 1 DISABLE TRIGGER ALL ON DATABASE",
        "SELECT 1 ENABLE TRIGGER [tr] ON [a]",
        "SELECT 1 SETUSER 'guest'",
        "SELECT 1 OPEN MASTER KEY",
        "SELECT 1 CLOSE SYMMETRIC KEY [k]",
        "SELECT 1 ADD SIGNATURE TO [p] BY CERTIFICATE [c]",
    ] {
        assert!(
            check_fetch_statement(sql, &scan_sql(sql).unwrap()).is_err(),
            "{sql}"
        );
    }
    for sql in ["SELECT 1; SHUTDOWN", "SELECT 1; dbo.evil_proc"] {
        assert!(preflight_trusted_script(sql).is_err(), "{sql}");
    }
    for sql in [
        "CREATE TABLE [a] ([x] INT); ALTER TABLE [a] ADD [y] INT; DROP TABLE [a]",
        "SELECT 1; SELECT 2",
    ] {
        assert!(preflight_trusted_script(sql).is_ok(), "{sql}");
    }
    for sql in [
        "SELECT 1",
        "WITH [a] AS (SELECT 1 AS [x]) SELECT [x] FROM [a]",
        "VALUES (1)",
        "INSERT INTO [a] ([x]) OUTPUT INSERTED.[x] VALUES (1)",
        "SELECT 'DROP TABLE users', [update] FROM [a]",
    ] {
        assert!(
            check_fetch_statement(sql, &scan_sql(sql).unwrap()).is_ok(),
            "{sql}"
        );
    }
}

#[test]
fn plaintext_is_numeric_loopback_only() {
    assert!(!is_loopback_host("localhost"));
    assert!(!is_loopback_host("LOCALHOST"));
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host("::1"));
    assert!(!is_loopback_host("192.0.2.1"));
}

#[cfg(unix)]
#[test]
fn ca_fifo_is_rejected_without_waiting_for_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ca.pem");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR,
        0,
    )
    .unwrap();
    let start = std::time::Instant::now();
    assert!(read_ca_bundle_bounded(&path).is_err());
    assert!(start.elapsed() < Duration::from_secs(1));
}
