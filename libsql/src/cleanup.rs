//! Bounded ownership of drop-triggered remote cleanup.
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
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
    retained: Mutex<Vec<Box<dyn Send + std::fmt::Debug>>>,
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
            retained: Mutex::new(Vec::new()),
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
        {
            let _lock = self
                .retained
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.pending.fetch_add(1, Ordering::AcqRel);
        }
        let pending = Pending {
            owner: Arc::clone(self),
            completed: false,
        };
        let timeout = self.timeout;
        runtime.spawn(async move {
            let _permit = permit;
            let mut pending = pending;
            pending.completed = tokio::time::timeout(timeout, work).await.is_ok();
        });
    }

    /// Keeps admission or other resources until the actual tasks finish or are cancelled.
    /// Cancelling a separate waiter cannot release these resources.
    pub fn retain_until_complete(&self, resource: impl Send + std::fmt::Debug + 'static) {
        let mut retained = self
            .retained
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.pending.load(Ordering::Acquire) != 0 {
            retained.push(Box::new(resource));
        }
    }

    /// Waits for every owned task, returning false if cleanup was aborted.
    pub async fn wait(&self) -> bool {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let _lock = self
                    .retained
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if self.pending.load(Ordering::Acquire) == 0 {
                    return !self.failed.load(Ordering::Acquire);
                }
            }
            notified.await;
        }
    }

    /// Records an aborted child cleanup in a parent owner.
    pub fn record_failure(&self) {
        self.failed.store(true, Ordering::Release);
    }
}

struct Pending {
    owner: Arc<RemoteCleanup>,
    completed: bool,
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut retained = self
            .owner
            .retained
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.completed {
            self.owner.failed.store(true, Ordering::Release);
        }
        if self.owner.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            retained.clear();
        }
        drop(retained);
        self.owner.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_shutdown_is_not_successful_cleanup() {
        let owner = RemoteCleanup::new(1, Duration::from_secs(60));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            owner.spawn(std::future::pending());
        });
        drop(runtime);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(!runtime.block_on(owner.wait()));
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_release_task_owned_admission() {
        let owner = RemoteCleanup::new(1, Duration::from_secs(60));
        let admission = Arc::new(Semaphore::new(1));
        let (send, receive) = tokio::sync::oneshot::channel();
        owner.spawn(async {
            let _ = receive.await;
        });
        owner.retain_until_complete(admission.clone().acquire_owned().await.unwrap());
        let waiting = Arc::clone(&owner);
        let waiter = tokio::spawn(async move { waiting.wait().await });
        waiter.abort();
        let _ = waiter.await;
        assert_eq!(admission.available_permits(), 0);
        send.send(()).unwrap();
        assert!(owner.wait().await);
        assert_eq!(admission.available_permits(), 1);
    }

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
