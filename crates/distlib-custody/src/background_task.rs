//! A task that runs for as long as whatever started it.

use tokio::task::AbortHandle;
use tracing::Instrument as _;

/// A spawned task, stopped when this is dropped. The default is none at all.
#[derive(Debug, Default)]
pub(crate) struct BackgroundTask(Option<AbortHandle>);

impl BackgroundTask {
    /// Spawns `task` in the current span.
    pub(crate) fn spawn(task: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(Some(tokio::spawn(task.in_current_span()).abort_handle()))
    }

    /// Stops the task; once stopped, or with none, does nothing.
    pub(crate) fn stop(&self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

impl Drop for BackgroundTask {
    fn drop(&mut self) {
        self.stop();
    }
}
