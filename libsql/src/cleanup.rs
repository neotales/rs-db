//! Bounded ownership of drop-triggered remote cleanup.
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};

/// Tracks remote cleanup through completion or deadline-driven cancellation.
#[derive(Debug)]
pub struct RemoteCleanup {
    slots: Arc<Semaphore>,
    pending: AtomicUsize,
    failed: AtomicBool,
    changed: Notify,
    timeout: Duration,
}

impl RemoteCleanup {
    /// Creates a bounded cleanup owner.
    pub fn new(capacity: usize, timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(capacity)),
            pending: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            changed: Notify::new(),
            timeout,
        })
    }

    /// Starts bounded cleanup. Rejected work is dropped synchronously.
    pub fn spawn(self: &Arc<Self>, work: impl Future<Output = ()> + Send + 'static) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.failed.store(true, Ordering::Release);
            return;
        };
        let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() else {
            self.failed.store(true, Ordering::Release);
            return;
        };
        self.pending.fetch_add(1, Ordering::AcqRel);
        let pending = Pending(Arc::clone(self));
        let timeout = self.timeout;
        runtime.spawn(async move {
            let _permit = permit;
            let _pending = pending;
            if tokio::time::timeout(timeout, work).await.is_err() {
                _pending.0.failed.store(true, Ordering::Release);
            }
        });
    }

    /// Waits for every owned task, returning false if cleanup was aborted.
    pub async fn wait(&self) -> bool {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pending.load(Ordering::Acquire) == 0 {
                return !self.failed.load(Ordering::Acquire);
            }
            notified.await;
        }
    }

    /// Records an aborted child cleanup in a parent owner.
    pub fn record_failure(&self) {
        self.failed.store(true, Ordering::Release);
    }
}

struct Pending(Arc<RemoteCleanup>);

impl Drop for Pending {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stalled_cleanup_is_bounded_tracked_and_aborted() {
        let owner = RemoteCleanup::new(1, Duration::from_millis(10));
        owner.spawn(std::future::pending());
        assert_eq!(owner.pending.load(Ordering::Acquire), 1);
        owner.spawn(std::future::pending());
        assert_eq!(owner.pending.load(Ordering::Acquire), 1);
        assert!(!owner.wait().await);
        assert_eq!(owner.pending.load(Ordering::Acquire), 0);
        assert_eq!(owner.slots.available_permits(), 1);
    }
}
