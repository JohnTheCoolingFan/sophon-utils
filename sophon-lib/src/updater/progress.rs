use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub enum Message {
    PatchProgress { total: u64, progress: u64 },
    RemovingUnused { total: u64, progress: u64 },
}

#[derive(Clone)]
pub(crate) struct ProgressCounter {
    callback: Arc<dyn Fn(Message) + Send + Sync>,
    progress: Arc<Progress>,
}

struct Progress {
    total_files: u64,
    total_unused: u64,
    patched: AtomicU64,
    removed: AtomicU64,
}

impl ProgressCounter {
    pub(crate) fn new(
        callback: Arc<dyn Fn(Message) + Send + Sync>,
        total_files: u64,
        total_unused: u64,
    ) -> Self {
        let progress = Arc::new(Progress {
            total_files,
            total_unused,
            patched: AtomicU64::new(0),
            removed: AtomicU64::new(0),
        });
        Self { callback, progress }
    }

    pub(crate) fn new_ignore() -> Self {
        Self::new(Arc::new(drop), 0, 0)
    }

    pub(crate) fn file_patched(&self) {
        let msg = Message::PatchProgress {
            total: self.progress.total_files,
            progress: self.progress.patched.fetch_add(1, Relaxed) + 1,
        };
        (self.callback)(msg);
    }

    pub(crate) fn file_removed(&self) {
        let msg = Message::RemovingUnused {
            total: self.progress.total_unused,
            progress: self.progress.removed.fetch_add(1, Relaxed) + 1,
        };
        (self.callback)(msg);
    }
}
