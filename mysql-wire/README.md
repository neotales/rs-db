# neotales-mysql-wire

Clean-room pure-Rust implementation of the MySQL classic v10 wire protocol for
`neotales-dbapi`, built on Tokio TCP streams and `neotales-dbapi-tls` (`rustls`).

- `#![forbid(unsafe_code)]`
- Zero SQL/secret logging and sanitized `DbError` classification
- Supports TLS verification (`WebPKI` / PEM CA), explicit insecure TLS, and plaintext
- Text protocol (`COM_QUERY`) for scripts/utilities and prepared binary protocol
  (`COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`) for parameterized queries
- `mysql_native_password`, `caching_sha2_password` (fast auth + TLS cleartext fallback),
  and `mysql_clear_password` (TLS only; fails closed on plaintext)
