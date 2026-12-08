//! Tasks bound to their owner's lifetime. Clippy bans bare `tokio::spawn`,
//! whose dropped handle leaves task running

use std::future::Future;

use tokio_util::task::AbortOnDropHandle;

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
/// tokio_postgres connection once its client drops
#[expect(clippy::disallowed_methods, reason = "sole unowned spawn")]
pub fn detach<F>(task: F)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(task);
}
