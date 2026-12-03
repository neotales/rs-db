#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod auth;
mod codec;
mod packet;
mod protocol;

pub use codec::DecodePolicy;
pub use neotales_dbapi_tls::{TlsConnector, TlsMode, TrustRoots};
pub use protocol::{WireConfig, WireConn};
