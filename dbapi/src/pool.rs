//! Shared bounded async connection pool with cancel-safe quarantine and tracked reset.

use std::{
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::{DbError, DbFuture, ErrorKind, InvalidArgumentReason};

const MAX_POOL_CONNECTIONS: usize = 1_024;
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_IDLE_TTL: Duration = Duration::from_secs(60);
const DEFAULT_RESET_TIMEOUT: Duration = Duration::from_secs(5);

/// Validated configuration for [`AsyncPool`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PoolConfig {
    /// Maximum concurrent physical connections (`1..=1024`).
    pub max_connections: usize,
    /// Total deadline for acquiring a slot, dialing, and initializing a connection.
    pub connect_timeout: Duration,
    /// Maximum time an idle connection may sit unused before lazy eviction.
    pub idle_ttl: Duration,
    /// Optional hard maximum lifetime for any pooled connection.
    pub max_lifetime: Option<Duration>,
    /// Deadline for background `reset()` before returning a connection to the idle list.
    pub reset_timeout: Duration,
    /// Whether to run `ping()` on idle connections before handing them out.
    pub test_before_acquire: bool,
}

impl PoolConfig {
    /// Sets `max_connections`; all other fields retain their current values.
    #[must_use]
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections;
        self
    }
    /// Sets `connect_timeout`; all other fields retain their current values.
    #[must_use]
    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }
    /// Sets `idle_ttl`; all other fields retain their current values.
    #[must_use]
    pub fn with_idle_ttl(mut self, idle_ttl: Duration) -> Self {
        self.idle_ttl = idle_ttl;
        self
    }
    /// Sets `max_lifetime`; all other fields retain their current values.
    #[must_use]
    pub fn with_max_lifetime(mut self, max_lifetime: Option<Duration>) -> Self {
        self.max_lifetime = max_lifetime;
        self
    }
    /// Sets `reset_timeout`; all other fields retain their current values.
    #[must_use]
    pub fn with_reset_timeout(mut self, reset_timeout: Duration) -> Self {
        self.reset_timeout = reset_timeout;
        self
    }
    /// Sets `test_before_acquire`; all other fields retain their current values.
    #[must_use]
    pub fn with_test_before_acquire(mut self, test_before_acquire: bool) -> Self {
        self.test_before_acquire = test_before_acquire;
        self
    }
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 5,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            idle_ttl: DEFAULT_IDLE_TTL,
            max_lifetime: None,
            reset_timeout: DEFAULT_RESET_TIMEOUT,
            test_before_acquire: false,
        }
    }
}

impl PoolConfig {
    /// Creates a configuration with safe defaults and the given capacity.
    #[must_use]
    pub fn new(max_connections: usize) -> Self {
        Self {
            max_connections,
            ..Self::default()
        }
    }

    /// Sets the acquire/connect deadline.
    #[must_use]
    pub const fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the idle expiration duration.
    #[must_use]
    pub const fn idle_ttl(mut self, ttl: Duration) -> Self {
        self.idle_ttl = ttl;
        self
    }

    /// Sets an optional maximum connection lifetime.
    #[must_use]
    pub const fn max_lifetime(mut self, lifetime: Option<Duration>) -> Self {
        self.max_lifetime = lifetime;
        self
    }

    /// Sets the background reset deadline.
    #[must_use]
    pub const fn reset_timeout(mut self, timeout: Duration) -> Self {
        self.reset_timeout = timeout;
        self
    }

    /// Enables or disables `ping()` before handing out an idle connection.
    #[must_use]
    pub const fn test_before_acquire(mut self, enabled: bool) -> Self {
        self.test_before_acquire = enabled;
        self
    }

    /// Validates all numeric bounds.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if capacity or any duration is zero or out of range.
    pub fn validate(&self) -> Result<(), DbError> {
        if Instant::now().checked_add(self.connect_timeout).is_none() {
            return Err(DbError::invalid(InvalidArgumentReason::DeadlineOutOfRange));
        }
        if self.max_connections == 0
            || self.max_connections > MAX_POOL_CONNECTIONS
            || self.max_connections > Semaphore::MAX_PERMITS
            || self.connect_timeout.is_zero()
            || self.idle_ttl.is_zero()
            || self.reset_timeout.is_zero()
            || self.max_lifetime.is_some_and(|ttl| ttl.is_zero())
        {
            return Err(DbError::new(ErrorKind::InvalidArgument));
        }
        Ok(())
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    // Exact platform bounds check.
    #[tokio::test]
    async fn connect_timeout_overflow_is_invalid_not_a_panic() {
        assert!(
            PoolConfig::new(1)
                .connect_timeout(Duration::from_secs(1))
                .validate()
                .is_ok()
        );
        assert_eq!(
            PoolConfig::new(1)
                .connect_timeout(Duration::MAX)
                .validate()
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
}

/// A physical database connection managed by [`AsyncPool`].
pub trait ManagedConnection: Send + 'static {
    /// Returns `false` if the underlying transport or worker is known to be dead.
    fn is_alive(&self) -> bool {
        true
    }

    /// Lightweight health check run before reusing an idle connection when `test_before_acquire` is enabled.
    fn ping(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Resets session state before returning a clean connection to the idle pool.
    fn reset(&mut self) -> DbFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

/// Factory for opening and initializing [`ManagedConnection`] instances.
pub trait ConnectionManager: Send + Sync + 'static {
    /// Concrete connection type managed by this factory.
    type Conn: ManagedConnection;

    /// Opens and initializes a fresh physical connection.
    fn connect(&self) -> DbFuture<'_, Self::Conn>;
}

struct IdleEntry<C> {
    conn: C,
    created_at: Instant,
    idle_since: Instant,
}

impl<C: ManagedConnection> IdleEntry<C> {
    fn is_reusable(&self, config: &PoolConfig) -> bool {
        self.conn.is_alive()
            && self.idle_since.elapsed() <= config.idle_ttl
            && config
                .max_lifetime
                .is_none_or(|max| self.created_at.elapsed() <= max)
    }
}

struct PooledEntry<C> {
    conn: C,
    created_at: Instant,
    _permit: OwnedSemaphorePermit,
}

impl<C: ManagedConnection> PooledEntry<C> {
    fn is_reusable(&self, config: &PoolConfig) -> bool {
        self.conn.is_alive()
            && config
                .max_lifetime
                .is_none_or(|max| self.created_at.elapsed() <= max)
    }
}

#[derive(Default)]
struct CleanupTracker {
    pending: AtomicUsize,
    first_failure: Mutex<Option<DbError>>,
    changed: Notify,
}

impl CleanupTracker {
    fn record_failure(&self, error: DbError) {
        let mut guard = crate::mutex_lock(&self.first_failure);
        if guard.is_none() {
            *guard = Some(error);
        }
    }
}

struct PendingCleanupGuard {
    cleanup: Arc<CleanupTracker>,
    finished: bool,
    closed: Arc<AtomicBool>,
}

impl PendingCleanupGuard {
    fn finish(&mut self, result: Result<(), DbError>) {
        if let Err(error) = result
            && !self.closed.load(Ordering::Acquire)
        {
            self.cleanup.record_failure(error);
        }
        self.finished = true;
    }
}

impl Drop for PendingCleanupGuard {
    fn drop(&mut self) {
        if !self.finished && !self.closed.load(Ordering::Acquire) {
            self.cleanup
                .record_failure(DbError::new(ErrorKind::Connection));
        }
        self.cleanup.pending.fetch_sub(1, Ordering::AcqRel);
        self.cleanup.changed.notify_waiters();
    }
}

struct PoolState<C> {
    closed: bool,
    idle: Vec<IdleEntry<C>>,
}

struct Shared<M: ConnectionManager> {
    manager: M,
    config: PoolConfig,
    slots: Arc<Semaphore>,
    state: Mutex<PoolState<M::Conn>>,
    closed: Arc<AtomicBool>,
    cleanup: Arc<CleanupTracker>,
}

impl<M: ConnectionManager> Shared<M> {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn return_idle(&self, conn: M::Conn, created_at: Instant) {
        if self.is_closed() || !conn.is_alive() {
            return;
        }
        let entry = IdleEntry {
            conn,
            created_at,
            idle_since: Instant::now(),
        };
        let mut state = crate::mutex_lock(&self.state);
        if !state.closed {
            state.idle.push(entry);
        }
    }

    fn spawn_reset(&self, mut entry: PooledEntry<M::Conn>, shared: Arc<Self>) {
        if self.is_closed() || !entry.conn.is_alive() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.cleanup.pending.fetch_add(1, Ordering::AcqRel);
        let mut pending = PendingCleanupGuard {
            cleanup: Arc::clone(&self.cleanup),
            finished: false,
            closed: Arc::clone(&self.closed),
        };
        let reset_timeout = self.config.reset_timeout;
        handle.spawn(async move {
            let outcome = tokio::time::timeout(reset_timeout, entry.conn.reset()).await;
            let PooledEntry {
                conn,
                created_at,
                _permit: permit,
            } = entry;
            match outcome {
                Ok(Ok(())) => {
                    pending.finish(Ok(()));
                    // Return connection to idle list BEFORE releasing the permit so an awakened
                    // waiter finds it ready instead of dialing a duplicate connection.
                    shared.return_idle(conn, created_at);
                }
                Ok(Err(error)) => {
                    pending.finish(Err(error));
                }
                Err(_) => {
                    pending.finish(Err(DbError::new(ErrorKind::Timeout)));
                }
            }
            drop(permit);
        });
    }
}

/// Bounded asynchronous connection pool with cancel-safe quarantine and tracked cleanup.
pub struct AsyncPool<M: ConnectionManager> {
    shared: Arc<Shared<M>>,
}

impl<M: ConnectionManager> Clone for AsyncPool<M> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<M: ConnectionManager> fmt::Debug for AsyncPool<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AsyncPool")
            .field("max_connections", &self.shared.config.max_connections)
            .field("closed", &self.shared.is_closed())
            .field("unused_slots", &self.unused_slots())
            .finish_non_exhaustive()
    }
}

impl<M: ConnectionManager> AsyncPool<M> {
    /// Creates a new lazy pool using `manager` and `config`.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidArgument`] if `config` is invalid.
    pub fn new(manager: M, config: PoolConfig) -> Result<Self, DbError> {
        config.validate()?;
        Ok(Self {
            shared: Arc::new(Shared {
                manager,
                slots: Arc::new(Semaphore::new(config.max_connections)),
                config,
                state: Mutex::new(PoolState {
                    closed: false,
                    idle: Vec::new(),
                }),
                closed: Arc::new(AtomicBool::new(false)),
                cleanup: Arc::new(CleanupTracker::default()),
            }),
        })
    }

    /// Returns a reference to the underlying [`ConnectionManager`].
    #[must_use]
    pub fn manager(&self) -> &M {
        &self.shared.manager
    }

    /// Returns the pool configuration.
    #[must_use]
    pub fn config(&self) -> &PoolConfig {
        &self.shared.config
    }

    /// Returns the number of currently unused connection capacity permits.
    #[must_use]
    pub fn unused_slots(&self) -> usize {
        self.shared.slots.available_permits()
    }

    /// Closes the pool, wakes waiting acquirers, and drops all idle connections.
    pub fn close(&self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.slots.close();
        let drained = {
            let mut state = crate::mutex_lock(&self.shared.state);
            state.closed = true;
            std::mem::take(&mut state.idle)
        };
        drop(drained);
    }

    /// Waits for all in-flight background `reset()` tasks spawned by dropped leases to complete.
    ///
    /// # Errors
    /// Returns the first sanitized error encountered during background resets, if any.
    pub async fn wait_for_cleanup(&self) -> Result<(), DbError> {
        loop {
            let notified = self.shared.cleanup.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.shared.cleanup.pending.load(Ordering::Acquire) == 0 {
                break;
            }
            notified.await;
        }
        let failure = *crate::mutex_lock(&self.shared.cleanup.first_failure);
        failure.map_or(Ok(()), Err)
    }

    /// Acquires an exclusive [`Lease`] within [`PoolConfig::connect_timeout`].
    ///
    /// # Errors
    /// Returns [`ErrorKind::Connection`] if the pool is closed or dialing fails, or
    /// [`ErrorKind::Timeout`] if the acquire deadline expires.
    pub async fn acquire(&self) -> Result<Lease<M>, DbError> {
        let deadline = Instant::now()
            .checked_add(self.shared.config.connect_timeout)
            .ok_or_else(|| DbError::invalid(InvalidArgumentReason::DeadlineOutOfRange))?;
        if self.shared.is_closed() {
            return Err(DbError::new(ErrorKind::Connection));
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(DbError::new(ErrorKind::Timeout));
        }
        let permit =
            tokio::time::timeout(remaining, Arc::clone(&self.shared.slots).acquire_owned())
                .await
                .map_err(|_| DbError::new(ErrorKind::Timeout))?
                .map_err(|_| DbError::new(ErrorKind::Connection))?;

        loop {
            if self.shared.is_closed() {
                return Err(DbError::new(ErrorKind::Connection));
            }
            let popped = {
                let mut state = crate::mutex_lock(&self.shared.state);
                if state.closed {
                    return Err(DbError::new(ErrorKind::Connection));
                }
                state.idle.pop()
            };
            let Some(mut entry) = popped else {
                break;
            };
            if !entry.is_reusable(&self.shared.config) {
                drop(entry);
                continue;
            }
            if self.shared.config.test_before_acquire {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    drop(entry);
                    return Err(DbError::new(ErrorKind::Timeout));
                }
                match tokio::time::timeout(remaining, entry.conn.ping()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        drop(entry);
                        continue;
                    }
                    Err(_) => {
                        drop(entry);
                        return Err(DbError::new(ErrorKind::Timeout));
                    }
                }
                if self.shared.is_closed() {
                    drop(entry);
                    return Err(DbError::new(ErrorKind::Connection));
                }
            }
            return Ok(Lease {
                entry: Some(PooledEntry {
                    conn: entry.conn,
                    created_at: entry.created_at,
                    _permit: permit,
                }),
                shared: Arc::clone(&self.shared),
                dirty: false,
            });
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(DbError::new(ErrorKind::Timeout));
        }
        let conn = tokio::time::timeout(remaining, self.shared.manager.connect())
            .await
            .map_err(|_| DbError::new(ErrorKind::Timeout))??;

        if self.shared.is_closed() {
            drop(conn);
            return Err(DbError::new(ErrorKind::Connection));
        }

        Ok(Lease {
            entry: Some(PooledEntry {
                conn,
                created_at: Instant::now(),
                _permit: permit,
            }),
            shared: Arc::clone(&self.shared),
            dirty: false,
        })
    }
}

/// An exclusive connection lease borrowed from [`AsyncPool`].
///
/// Dropping a clean lease spawns a bounded background `reset()` before recycling; dropping a dirty
/// or discarded lease closes the connection immediately.
pub struct Lease<M: ConnectionManager> {
    entry: Option<PooledEntry<M::Conn>>,
    shared: Arc<Shared<M>>,
    dirty: bool,
}

impl<M: ConnectionManager> fmt::Debug for Lease<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Lease")
            .field("active", &self.entry.is_some())
            .field("dirty", &self.dirty)
            .finish_non_exhaustive()
    }
}

impl<M: ConnectionManager> Lease<M> {
    /// Marks this lease as tainted so it will be closed rather than recycled when dropped.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Returns whether this lease has been marked dirty or lost its connection.
    #[must_use]
    pub fn is_dirty(&self) -> bool {
        self.dirty || self.entry.is_none()
    }

    /// Returns a shared reference to the underlying connection if still present.
    #[must_use]
    pub fn conn(&self) -> Option<&M::Conn> {
        self.entry.as_ref().map(|entry| &entry.conn)
    }

    /// Discards the underlying connection immediately instead of recycling it on drop.
    pub fn discard(&mut self) {
        self.dirty = true;
        self.entry.take();
    }

    /// Borrows the connection inside a cancel-safe drop guard for one async operation.
    ///
    /// While the guard is held, the connection is temporarily moved out of the lease and
    /// `dirty` is set. If the awaiting future is dropped/cancelled before [`InFlightGuard::finish`]
    /// is called, the connection is immediately closed rather than returned to the pool.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Connection`] if the connection was already discarded.
    pub fn guard(&mut self) -> Result<InFlightGuard<'_, M>, DbError> {
        let entry = self
            .entry
            .take()
            .ok_or_else(|| DbError::new(ErrorKind::Connection))?;
        let was_dirty = self.dirty;
        self.dirty = true;
        Ok(InFlightGuard {
            lease: self,
            entry: Some(entry),
            was_dirty,
        })
    }
}

impl<M: ConnectionManager> Drop for Lease<M> {
    fn drop(&mut self) {
        let Some(entry) = self.entry.take() else {
            return;
        };
        if self.dirty || !entry.is_reusable(&self.shared.config) {
            return;
        }
        self.shared.spawn_reset(entry, Arc::clone(&self.shared));
    }
}

/// Cancel-safe guard owning a connection during an in-flight async operation.
pub struct InFlightGuard<'a, M: ConnectionManager> {
    lease: &'a mut Lease<M>,
    entry: Option<PooledEntry<M::Conn>>,
    was_dirty: bool,
}

impl<M: ConnectionManager> fmt::Debug for InFlightGuard<'_, M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InFlightGuard")
            .field("active", &self.entry.is_some())
            .finish_non_exhaustive()
    }
}

impl<M: ConnectionManager> InFlightGuard<'_, M> {
    /// Returns a mutable reference to the underlying connection.
    ///
    /// # Panics
    /// Never panics while the guard is alive before [`Self::finish`] or [`Self::discard`].
    #[must_use]
    pub fn conn_mut(&mut self) -> &mut M::Conn {
        &mut self
            .entry
            .as_mut()
            .expect("InFlightGuard connection missing")
            .conn
    }

    /// Completes the guarded operation and restores the connection to the lease.
    ///
    /// If `preserve_clean` is `true`, restores the lease's previous dirty flag; otherwise leaves
    /// the lease marked dirty (still usable if needed, or discarded on drop).
    pub fn finish(mut self, preserve_clean: bool) {
        if let Some(entry) = self.entry.take() {
            self.lease.entry = Some(entry);
            self.lease.dirty = if preserve_clean { self.was_dirty } else { true };
        }
    }

    /// Discards the guarded connection immediately without returning it to the lease.
    pub fn discard(mut self) {
        self.entry.take();
        self.lease.dirty = true;
    }
}

impl<M: ConnectionManager> Drop for InFlightGuard<'_, M> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            // Dropped without calling finish(): treat as cancelled/interrupted and close socket.
            drop(entry);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        task::{Context, Poll, Waker},
        time::Duration,
    };

    use super::*;

    struct FakeConn {
        id: usize,
        alive: Arc<AtomicBool>,
        resets: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        fail_reset: bool,
    }

    impl ManagedConnection for FakeConn {
        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::Acquire)
        }

        fn reset(&mut self) -> DbFuture<'_, ()> {
            self.resets.fetch_add(1, Ordering::AcqRel);
            let fail = self.fail_reset;
            Box::pin(async move {
                if fail {
                    Err(DbError::new(ErrorKind::Connection))
                } else {
                    Ok(())
                }
            })
        }
    }

    impl Drop for FakeConn {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
        }
    }

    struct FakeManager {
        next_id: AtomicUsize,
        resets: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        fail_reset: AtomicBool,
    }

    impl FakeManager {
        fn new() -> Self {
            Self {
                next_id: AtomicUsize::new(1),
                resets: Arc::new(AtomicUsize::new(0)),
                drops: Arc::new(AtomicUsize::new(0)),
                fail_reset: AtomicBool::new(false),
            }
        }
    }

    impl ConnectionManager for FakeManager {
        type Conn = FakeConn;

        fn connect(&self) -> DbFuture<'_, Self::Conn> {
            let id = self.next_id.fetch_add(1, Ordering::AcqRel);
            let resets = Arc::clone(&self.resets);
            let drops = Arc::clone(&self.drops);
            let fail_reset = self.fail_reset.load(Ordering::Acquire);
            Box::pin(async move {
                Ok(FakeConn {
                    id,
                    alive: Arc::new(AtomicBool::new(true)),
                    resets,
                    drops,
                    fail_reset,
                })
            })
        }
    }

    // Exercise acquisition's defensive check independently of constructor validation.
    #[tokio::test]
    async fn acquire_rejects_unrepresentable_deadline_without_dialing() {
        assert_eq!(
            AsyncPool::new(
                FakeManager::new(),
                PoolConfig::new(1).connect_timeout(Duration::MAX)
            )
            .unwrap_err()
            .kind(),
            ErrorKind::InvalidArgument
        );
        let mut pool = AsyncPool::new(FakeManager::new(), PoolConfig::new(1)).unwrap();
        Arc::get_mut(&mut pool.shared)
            .unwrap()
            .config
            .connect_timeout = Duration::MAX;
        assert_eq!(
            pool.acquire().await.unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(pool.manager().next_id.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn recycles_clean_leases_and_quarantines_cancelled_guarded_futures() {
        let pool = AsyncPool::new(FakeManager::new(), PoolConfig::new(1)).unwrap();

        let lease1 = pool.acquire().await.unwrap();
        assert_eq!(lease1.conn().unwrap().id, 1);
        drop(lease1);
        pool.wait_for_cleanup().await.unwrap();
        assert_eq!(pool.manager().resets.load(Ordering::Acquire), 1);

        let mut lease2 = pool.acquire().await.unwrap();
        assert_eq!(lease2.conn().unwrap().id, 1);

        // Simulate cancelling an in-flight guarded future mid-await.
        {
            let mut fut = Box::pin(async {
                let _guard = lease2.guard().unwrap();
                std::future::pending::<()>().await;
            });
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
            drop(fut);
        }
        assert!(lease2.is_dirty());
        assert_eq!(pool.manager().drops.load(Ordering::Acquire), 1);
        assert_eq!(pool.unused_slots(), 1);
        drop(lease2);

        // Next acquire opens a fresh connection (#2) because #1 was quarantined.
        let lease3 = pool.acquire().await.unwrap();
        assert_eq!(lease3.conn().unwrap().id, 2);
        drop(lease3);
        pool.wait_for_cleanup().await.unwrap();
        pool.close();
        assert!(pool.acquire().await.is_err());
    }

    #[tokio::test]
    async fn capacity_saturation_times_out_and_failed_reset_surfaces_in_wait() {
        let config = PoolConfig::new(1).connect_timeout(Duration::from_millis(25));
        let pool = AsyncPool::new(FakeManager::new(), config).unwrap();
        pool.manager().fail_reset.store(true, Ordering::Release);

        let lease = pool.acquire().await.unwrap();
        let err = pool.acquire().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Timeout);
        drop(lease);

        let cleanup_err = pool.wait_for_cleanup().await.unwrap_err();
        assert_eq!(cleanup_err.kind(), ErrorKind::Connection);
    }

    #[tokio::test]
    async fn queued_waiter_wakes_on_idle_return_after_reset() {
        let config = PoolConfig::new(1).connect_timeout(Duration::from_millis(200));
        let pool = AsyncPool::new(FakeManager::new(), config).unwrap();

        let lease1 = pool.acquire().await.unwrap();
        assert_eq!(lease1.conn().unwrap().id, 1);

        let waiter_pool = pool.clone();
        let waiter = tokio::spawn(async move { waiter_pool.acquire().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(lease1);

        let lease2 = waiter.await.unwrap().unwrap();
        assert_eq!(lease2.conn().unwrap().id, 1);
        assert_eq!(pool.manager().resets.load(Ordering::Acquire), 1);
        drop(lease2);
        pool.wait_for_cleanup().await.unwrap();
    }
}
