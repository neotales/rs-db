//! Bounded ownership of drop-triggered remote cleanup.
use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};

/// Tracks remote cleanup through completion or deadline-driven cancellation.
#[derive(Debug)]
pub struct RemoteCleanup {
    slots: Arc<Semaphore>,
    pending: AtomicUsize,
    releasing: AtomicUsize,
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
            releasing: AtomicUsize::new(0),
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
        let mut resource = Some(resource);
        let mut retained = self
            .retained
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.pending.load(Ordering::Acquire) != 0 {
            retained.push(Box::new(resource.take().expect("present resource")));
        }
        drop(retained);
        drop(resource);
    }

    /// Waits for every owned task and retained resource release.
    /// Returns false if cleanup was aborted.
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
                if self.pending.load(Ordering::Acquire) == 0
                    && self.releasing.load(Ordering::Acquire) == 0
                {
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

// pending is settled under the mutex; releasing keeps waiters blocked while
// arbitrary retained destructors run outside it, including during unwinding.
struct FinishGuard<'a> {
    owner: &'a RemoteCleanup,
    releasing: bool,
    completed: bool,
}

impl Drop for FinishGuard<'_> {
    fn drop(&mut self) {
        if !self.completed || std::thread::panicking() {
            self.owner.failed.store(true, Ordering::Release);
        }
        if self.releasing {
            self.owner.releasing.fetch_sub(1, Ordering::AcqRel);
        }
        self.owner.changed.notify_waiters();
    }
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
        let resources = if self.owner.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.owner.releasing.fetch_add(1, Ordering::AcqRel);
            Some(std::mem::take(&mut *retained))
        } else {
            None
        };
        let mut finish = FinishGuard {
            owner: &self.owner,
            releasing: resources.is_some(),
            completed: false,
        };
        drop(retained);
        if let Some(resources) = resources {
            // Arbitrary public retention hooks may reenter this owner from Drop.
            // Keep waiters pending until their resources have actually been released.
            drop(resources);
        }
        finish.completed = self.completed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Private completion boundary: a retained destructor must not strand waiters.
    #[tokio::test]
    async fn panicking_retained_destructor_finishes_failed_cleanup() {
        #[derive(Debug)]
        struct PanickingDrop;
        impl Drop for PanickingDrop {
            fn drop(&mut self) {
                panic!("synthetic retained destructor panic");
            }
        }
        let owner = RemoteCleanup::new(1, Duration::from_secs(1));
        owner.pending.store(1, Ordering::Release);
        owner.retain_until_complete(PanickingDrop);
        let pending = Pending {
            owner: owner.clone(),
            completed: true,
        };
        let waiting = owner.clone();
        let waiter = tokio::spawn(async move { waiting.wait().await });
        tokio::task::yield_now().await;
        let error = tokio::spawn(async move { drop(pending) })
            .await
            .unwrap_err();
        assert!(error.is_panic());
        assert!(
            !tokio::time::timeout(Duration::from_millis(100), waiter)
                .await
                .expect("retained destructor panic stranded an existing waiter")
                .unwrap()
        );
        assert!(
            !tokio::time::timeout(Duration::from_millis(100), owner.wait())
                .await
                .expect("retained destructor panic stranded cleanup")
        );
        assert_eq!(owner.pending.load(Ordering::Acquire), 0);
        assert_eq!(owner.releasing.load(Ordering::Acquire), 0);
    }

    // Private completion branching: Drop must be allowed to reenter the tracker.
    #[tokio::test]
    async fn retained_destructors_reenter_without_holding_the_mutex() {
        #[derive(Debug)]
        struct Reentrant {
            owner: Arc<RemoteCleanup>,
            dropped: Arc<AtomicBool>,
        }
        impl Drop for Reentrant {
            fn drop(&mut self) {
                // try_lock makes the regression fail instead of hanging the suite.
                assert!(self.owner.retained.try_lock().is_ok());
                self.owner.retain_until_complete(());
                self.dropped.store(true, Ordering::Release);
            }
        }
        let owner = RemoteCleanup::new(1, Duration::from_secs(1));
        let dropped = Arc::new(AtomicBool::new(false));
        // Both the no-task and last-task paths must release outside the mutex.
        owner.retain_until_complete(Reentrant {
            owner: owner.clone(),
            dropped: dropped.clone(),
        });
        assert!(dropped.swap(false, Ordering::AcqRel));
        let (send, receive) = tokio::sync::oneshot::channel();
        owner.spawn(async {
            let _ = receive.await;
        });
        owner.retain_until_complete(Reentrant {
            owner: owner.clone(),
            dropped: dropped.clone(),
        });
        send.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), owner.wait())
                .await
                .unwrap()
        );
        assert!(dropped.load(Ordering::Acquire));
    }

    // Private completion boundary: zero tasks must not wake waiters before Drop finishes.
    #[test]
    fn wait_includes_resource_release_outside_the_mutex() {
        #[derive(Debug)]
        struct BlockingDrop {
            started: std::sync::mpsc::SyncSender<()>,
            release: std::sync::mpsc::Receiver<()>,
        }
        impl Drop for BlockingDrop {
            fn drop(&mut self) {
                self.started.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }
        let owner = RemoteCleanup::new(1, Duration::from_secs(5));
        let (started, dropping) = std::sync::mpsc::sync_channel(1);
        let (release, finish) = std::sync::mpsc::sync_channel(1);
        let cleanup = owner.clone();
        let worker = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    cleanup.spawn(async {});
                    cleanup.retain_until_complete(BlockingDrop {
                        started,
                        release: finish,
                    });
                    cleanup.wait().await
                })
        });
        dropping.recv_timeout(Duration::from_secs(5)).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let waiting = runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(20), owner.wait()).await
        });
        release.send(()).unwrap();
        assert!(
            waiting.is_err(),
            "wait returned before retained resources were released"
        );
        assert!(worker.join().unwrap());
        assert!(runtime.block_on(owner.wait()));
    }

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
