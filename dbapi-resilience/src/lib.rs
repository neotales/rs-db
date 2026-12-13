//! Driver-aware retry policies, error classification, circuit breaking, and transaction replay for
//! `neotales-dbapi`.

#![cfg_attr(feature = "tokio", doc = include_str!("../README.md"))]

mod breaker;
mod classifier;
mod ext;
mod policy;
mod pool;
mod runtime;

pub use breaker::{BreakerGuard, BreakerTransition, DbCircuitBreaker};
pub use classifier::{DriverRuleSet, ErrorClassifier, FailureDisposition, RetryContext};
pub use ext::{ResilientPoolExt, TxFuture};
pub use policy::{DbResiliencePolicy, ResilienceEvent};
pub use pool::ResilientPool;
#[cfg(feature = "tokio")]
pub use runtime::tokio_retry_runtime;
pub use runtime::{AsyncRuntime, RuntimeWait};

pub use neotales_resilience::{
    BreakerState, Bulkhead, Cancellation, Clock, Delay, InvalidPolicy, ManualClock, RateLimiter,
    RetryPolicy, SystemClock,
};
