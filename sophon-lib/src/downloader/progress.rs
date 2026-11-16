use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub enum Message {
    DownloadProgress { total: u64, progress: u64 },
    DownloadProgressFiles { total: u64, progress: u64 },
}

#[derive(Clone)]
pub(crate) struct ProgressCounter {
    callback: Arc<dyn Fn(Message) + Send + Sync>,
    progress: Arc<Progress>,
}

struct Progress {
    total_bytes: u64,
    total_files: u64,
    bytes_downloaded: AtomicU64,
    files_downloaded: AtomicU64,
}

impl ProgressCounter {
    pub(crate) fn new(
        callback: Arc<dyn Fn(Message) + Send + Sync>,
        total_bytes: u64,
        total_files: u64,
    ) -> Self {
        let progress = Arc::new(Progress {
            total_bytes,
            total_files,
            bytes_downloaded: AtomicU64::new(0),
            files_downloaded: AtomicU64::new(0),
        });
        Self { callback, progress }
    }

    /// A counter that just ignores any updates
    pub(crate) fn new_ignore() -> Self {
        Self::new(Arc::new(drop), 0, 0)
    }

    pub(crate) fn chunk_downloaded(&self, chunk_size: u64) {
        let msg = Message::DownloadProgress {
            total: self.progress.total_bytes,
            progress: self
                .progress
                .bytes_downloaded
                .fetch_add(chunk_size, Relaxed)
                + chunk_size,
        };
        (self.callback)(msg)
    }

    pub(crate) fn file_downloaded(&self) {
        let msg = Message::DownloadProgressFiles {
            total: self.progress.total_files,
            progress: self.progress.files_downloaded.fetch_add(1, Relaxed) + 1,
        };
        (self.callback)(msg)
    }

    pub(crate) fn chunk_revert(&self, chunk_size: u64) {
        let msg = Message::DownloadProgress {
            total: self.progress.total_bytes,
            progress: self
                .progress
                .bytes_downloaded
                .fetch_sub(chunk_size, Relaxed)
                .saturating_sub(chunk_size),
        };
        (self.callback)(msg)
    }
}
