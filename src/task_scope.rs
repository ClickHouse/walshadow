//! Tasks bound to their owner's lifetime. Clippy bans bare `tokio::spawn`,
//! whose dropped handle leaves task running

use std::future::Future;

use tokio_util::sync::CancellationToken;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};

/// Run `task` until it finishes or returned handle drops
#[expect(clippy::disallowed_methods, reason = "sole owned spawn")]
pub fn spawn<F>(task: F) -> AbortOnDropHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    AbortOnDropHandle::new(tokio::spawn(task))
}

/// Run `task` with no owner. Only for tasks that end on their own, such as a
/// tokio_postgres connection once its client drops, or live as long as runtime
#[expect(clippy::disallowed_methods, reason = "sole unowned spawn")]
pub fn detach<F>(task: F)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(task);
}

/// Work that must not outlive its owner. Clones share one scope, and owner
/// calls [`close`](Self::close) on every exit
#[derive(Clone, Default)]
pub struct TaskScope {
    tracker: TaskTracker,
    cancel: CancellationToken,
}

impl TaskScope {
    /// Run `task` until it finishes or scope closes
    pub fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        self.tracker
            .spawn(self.cancel.clone().run_until_cancelled_owned(task));
    }

    /// Whether every spawned task has ended
    pub fn is_empty(&self) -> bool {
        self.tracker.is_empty()
    }

    /// Cancel tasks at their next await and wait for all to end. Later
    /// spawns end at once
    pub async fn close(&self) {
        self.cancel.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn close_ends_pending_and_later_tasks() {
        let scope = TaskScope::default();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        scope.spawn(async move { _ = rx.await });
        tokio::task::yield_now().await;
        assert!(!scope.is_empty());
        scope.close().await;
        assert!(scope.is_empty());
        assert!(tx.is_closed(), "pending task dropped unfinished");
        scope.spawn(std::future::pending());
        scope.close().await;
        assert!(scope.is_empty());
    }
}
