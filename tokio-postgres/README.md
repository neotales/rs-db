# neotales-tokio-postgres

Forks `tokio-postgres` 0.7.18 for the quiet PostgreSQL provider and its TLS adapter.

By [x0craft](https://github.com/x0craft). Upstream by Steven Fackler and the rust-postgres contributors.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-db)

[![crates.io](https://img.shields.io/crates/v/neotales-tokio-postgres.svg)](https://crates.io/crates/neotales-tokio-postgres) [![docs.rs](https://docs.rs/neotales-tokio-postgres/badge.svg)](https://docs.rs/neotales-tokio-postgres/) [![CI](https://github.com/neotales/rs-db/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/neotales/rs-db/actions/workflows/ci.yml)

## Install

```sh
cargo add neotales-tokio-postgres
```

## What you can do 🔌

**Build a connection configuration without connecting.** The fork has its own Rust library name, so upstream `tokio-postgres` can coexist in a dependency graph.

```rust
use neotales_tokio_postgres::{config::SslMode, Config};

let mut config = Config::new();
config.host("db.example.com").user("app").dbname("app");
config.ssl_mode(SslMode::Require);
assert_eq!(config.get_dbname(), Some("app"));
assert_eq!(config.get_ssl_mode(), SslMode::Require);
```

`SslMode::Require` alone does not verify certificates. Use
[neotales-dbapi-postgres](https://docs.rs/neotales-dbapi-postgres/) for application traffic.
The provider owns verified TLS, bounded rows, deadlines, and connection reset.
Raw fork errors can contain server-provided strings.

The [fork maintenance record](https://github.com/neotales/rs-db/blob/dev/tokio-postgres/FORK.md)
lists patches, compatibility limits, and conformance checks.
Upstream is not responsible for local changes.

## Licence

[MIT](https://github.com/neotales/rs-db/blob/dev/tokio-postgres/LICENSE-MIT) /
[Apache-2.0](https://github.com/neotales/rs-db/blob/dev/tokio-postgres/LICENSE-APACHE), retained from upstream.
