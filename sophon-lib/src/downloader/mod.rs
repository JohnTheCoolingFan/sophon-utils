use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use futures::prelude::*;
use reqwest::Client;
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::{api::schemas::sophon_manifests::SophonDownloadInfo, protos::SophonManifestProto};

mod asset;
mod chunk;
mod error;
mod repair;
mod settings;

use asset::AssetDownload;
pub use error::DownloadError;
pub use repair::{CheckReport, RepairProgress};
pub use settings::{FilterFn, SophonDownloaderSettings, SortFn};

#[derive(Debug, Clone, Serialize)]
pub enum Message {
    DownloadProgress { total: u64, progress: u64 },
    DownloadProgressFiles { total: u64, progress: u64 },
}

#[derive(Debug, Clone)]
enum Signal {
    ChunkDownload(u64),
    FileDownload,
    // if during a file write there occurs an I/O error, subtract the already written and reported
    // amount from download total
    DownloadRevert(u64),
}

// I know technially all fields implement Clone, but this is not supposed to be cloned a lot, wrap
// in an Arc instead
#[derive(Debug)]
pub struct SophonDownloader {
    client: Client,
    download_info: SophonDownloadInfo,
    manifest: SophonManifestProto,
    settings: SophonDownloaderSettings,
    chunk_semaphore: Arc<Semaphore>,
    buffer_semaphore: Arc<Semaphore>,
}

impl SophonDownloader {
    pub async fn download(
        self: Arc<Self>,
        game_dir: PathBuf,
        message_sink: Box<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let chunk_download_base = self.chunk_download_base();

        let is_compressed = self.download_info.chunk_download.compression == 1;

        let signal_sink = self.signal_receiver(message_sink);

        let mut files_stream = futures::stream::iter(self.manifest.assets.iter().cloned())
            .map(|asset| {
                let target_path = game_dir.join(&asset.asset_name);
                let chunks = asset
                    .asset_chunks
                    .into_iter()
                    .map(|chunk| chunk.chunk_download(&self, &chunk_download_base, is_compressed))
                    .collect();
                let asset = AssetDownload {
                    target_path,
                    chunks,
                    size: asset.asset_size,
                    md5: asset.asset_hash_md5.clone(),
                    verification: self.settings.file_verification,
                };

                asset.download(self.settings.file_retries, signal_sink.clone())
            })
            .buffered(self.settings.concurrent_files);

        while let Some(res) = files_stream.next().await {
            res?;
        }

        Ok(())
    }

    fn signal_receiver(
        &self,
        message_sink: Box<dyn Fn(Message) + Send + Sync>,
    ) -> Arc<dyn Fn(Signal) + Send + Sync> {
        let total_bytes = self.download_info.stats.compressed_size;
        let total_files = self.download_info.stats.file_count;
        let total_bytes_downloaded = AtomicU64::new(0);
        let total_files_downloaded = AtomicU64::new(0);

        let signal_receiver: Arc<dyn Fn(Signal) + Send + Sync> = Arc::new(move |signal: Signal| {
            let msg = match signal {
                Signal::ChunkDownload(bytes) => Message::DownloadProgress {
                    total: total_bytes,
                    progress: total_bytes_downloaded.fetch_add(bytes, Relaxed) + bytes,
                },
                Signal::FileDownload => Message::DownloadProgressFiles {
                    total: total_files,
                    progress: total_files_downloaded.fetch_add(1, Relaxed) + 1,
                },
                Signal::DownloadRevert(bytes) => Message::DownloadProgress {
                    total: total_bytes,
                    progress: total_bytes_downloaded
                        .fetch_sub(bytes, Relaxed)
                        .saturating_sub(bytes),
                },
            };
            (message_sink)(msg)
        });

        signal_receiver
    }

    fn chunk_download_base(&self) -> String {
        format!(
            "{}{}",
            self.download_info.chunk_download.url_prefix,
            self.download_info.chunk_download.url_suffix
        )
    }
}

#[derive(Debug, Clone)]
pub struct SizeAndHash {
    pub size: u64,
    pub md5: String,
}
