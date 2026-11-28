use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub enum Message {
    PatchProgress { total: u64, progress: u64 },
    DownloadProgress { total: u64, progress: u64 },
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
    total_bytes: AtomicU64,
    patched: AtomicU64,
    removed: AtomicU64,
    downloaded: AtomicU64,
}

impl ProgressCounter {
    pub(crate) fn new(
        callback: Arc<dyn Fn(Message) + Send + Sync>,
        total_files: u64,
        total_unused: u64,
        total_bytes: u64,
    ) -> Self {
        let progress = Arc::new(Progress {
            total_files,
            total_unused,
            total_bytes: AtomicU64::new(total_bytes),
            patched: AtomicU64::new(0),
            removed: AtomicU64::new(0),
            downloaded: AtomicU64::new(0),
        });
        Self { callback, progress }
    }

    pub(crate) fn new_ignore() -> Self {
        Self::new(Arc::new(drop), 0, 0, 0)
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

    pub(crate) fn downloaded(&self, bytes: u64) {
        let msg = Message::DownloadProgress {
            total: self.progress.total_bytes.load(Relaxed),
            progress: self.progress.downloaded.fetch_add(bytes, Relaxed) + bytes,
        };
        (self.callback)(msg);
    }

    /// Mid-download error caused the download to be restarted, roll-back the unfinished download
    /// progress reporting
    pub(crate) fn download_rollback(&self, bytes: u64) {
        let msg = Message::DownloadProgress {
            total: self.progress.total_bytes.load(Relaxed),
            progress: self
                .progress
                .downloaded
                .fetch_sub(bytes, Relaxed)
                .saturating_sub(bytes),
        };
        (self.callback)(msg)
    }

    /// Set an absolute value for the download total
    pub(crate) fn set_download_total(&self, bytes: u64) {
        self.progress.total_bytes.store(bytes, Relaxed);
        let msg = Message::DownloadProgress {
            total: self.progress.total_bytes.load(Relaxed),
            progress: self.progress.downloaded.load(Relaxed),
        };
        (self.callback)(msg)
    }

    /// For when the download differs from the that was expected
    pub(crate) fn adjust_download_total(&self, adjustment: i64) {
        let abs = adjustment.unsigned_abs();
        let new_total = if adjustment.is_negative() {
            self.progress.total_bytes.fetch_sub(abs, Relaxed) - abs
        } else {
            self.progress.total_bytes.fetch_add(abs, Relaxed) + abs
        };
        let msg = Message::DownloadProgress {
            total: new_total,
            progress: self.progress.downloaded.load(Relaxed),
        };
        (self.callback)(msg)
    }
}
