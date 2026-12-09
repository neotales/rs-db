use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use neotales_dbapi::RetryRuntime;
use neotales_resilience::Cancellation;

/// A boxed sendable wait future used by [`AsyncRuntime`].
pub type RuntimeWait = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Runtime callbacks for backoff sleeps, total-budget timers, cancellation, and jitter.
///
/// With the default `tokio` feature enabled, [`AsyncRuntime::default`] wires `tokio::time::sleep`
/// and `getrandom` automatically.
#[derive(Clone)]
pub struct AsyncRuntime {
    pub(crate) sleep: Arc<dyn Fn(Duration) -> RuntimeWait + Send + Sync>,
    pub(crate) timer: Arc<dyn Fn(Duration) -> RuntimeWait + Send + Sync>,
    pub(crate) random: Arc<dyn Fn() -> u64 + Send + Sync>,
    pub(crate) cancellation: Arc<Cancellation>,
}

impl fmt::Debug for AsyncRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncRuntime")
            .field("cancelled", &self.cancellation.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Default for AsyncRuntime {
    fn default() -> Self {
        #[cfg(feature = "tokio")]
        {
            Self::tokio()
        }
        #[cfg(not(feature = "tokio"))]
        {
            Self::immediate_for_tests()
        }
    }
}

impl AsyncRuntime {
    /// Builds a runtime adapter from caller-supplied sleeper, random source, and cancellation flag.
    #[must_use]
    pub fn new(
        sleep: impl Fn(Duration) -> RuntimeWait + Send + Sync + 'static,
        random: impl Fn() -> u64 + Send + Sync + 'static,
        cancellation: Arc<Cancellation>,
    ) -> Self {
        let sleep = Arc::new(sleep);
        let timer = Arc::clone(&sleep);
        Self {
            sleep,
            timer,
            random: Arc::new(random),
            cancellation,
        }
    }

    /// Builds a Tokio-backed async runtime using `tokio::time::sleep` and OS CSPRNG jitter.
    #[cfg(feature = "tokio")]
    #[must_use]
    pub fn tokio() -> Self {
        let sleep: Arc<dyn Fn(Duration) -> RuntimeWait + Send + Sync> =
            Arc::new(|delay| Box::pin(tokio::time::sleep(delay)));
        Self {
            sleep: Arc::clone(&sleep),
            timer: sleep,
            random: Arc::new(os_random_u64),
            cancellation: Arc::new(Cancellation::new()),
        }
    }

    /// Builds a deterministic test runtime whose backoff sleepers resolve immediately with an
    /// incrementing RNG and a non-expiring total-budget timer (override with [`Self::with_timer`]).
    #[must_use]
    pub fn immediate_for_tests() -> Self {
        let counter = Arc::new(AtomicU64::new(1));
        Self {
            sleep: Arc::new(|_| Box::pin(std::future::ready(()))),
            timer: Arc::new(|_| Box::pin(std::future::pending())),
            random: Arc::new(move || counter.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)),
            cancellation: Arc::new(Cancellation::new()),
        }
    }

    /// Overrides the total-budget timer factory used when `total_timeout` is configured.
    #[must_use]
    pub fn with_timer(
        mut self,
        timer: impl Fn(Duration) -> RuntimeWait + Send + Sync + 'static,
    ) -> Self {
        self.timer = Arc::new(timer);
        self
    }

    /// Replaces the caller cancellation flag shared with retry operations.
    #[must_use]
    pub fn with_cancellation(mut self, cancellation: Arc<Cancellation>) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Returns a timer future that fires after `total_timeout`, or remains pending forever when `None`.
    pub(crate) fn timer(&self, total_timeout: Option<Duration>) -> RuntimeWait {
        match total_timeout {
            Some(duration) => (self.timer)(duration),
            None => Box::pin(std::future::pending()),
        }
    }

    /// Converts this runtime adapter into a core `neotales_dbapi::RetryRuntime`.
    #[must_use]
    pub fn to_dbapi_retry_runtime(&self, total_timeout: Option<Duration>) -> RetryRuntime {
        let sleep = Arc::clone(&self.sleep);
        let timer = Arc::clone(&self.timer);
        let random = Arc::clone(&self.random);
        RetryRuntime::new(
            Arc::clone(&self.cancellation),
            move || match total_timeout {
                Some(duration) => timer(duration),
                None => Box::pin(std::future::pending()),
            },
            move |delay| sleep(delay),
            move || random(),
        )
    }
}

/// Builds a Tokio-backed [`RetryRuntime`] suitable for wiring directly into `neotales_dbapi::PoolPolicy`.
#[cfg(feature = "tokio")]
#[must_use]
pub fn tokio_retry_runtime(
    total_timeout: Option<Duration>,
    cancellation: Arc<Cancellation>,
) -> RetryRuntime {
    AsyncRuntime::tokio()
        .with_cancellation(cancellation)
        .to_dbapi_retry_runtime(total_timeout)
}

#[cfg(feature = "tokio")]
fn os_random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    if getrandom::fill(&mut bytes).is_ok() {
        return u64::from_le_bytes(bytes);
    }
    0x517c_c1b7_2722_0a95
}
