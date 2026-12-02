use std::{path::PathBuf, sync::Arc};

use futures::prelude::*;
use reqwest::Client;
use tokio::sync::Semaphore;

use crate::{
    api::{protos::SophonManifestProto, schemas::download_info::ComponentDownloadInfo},
    utils::free_space::check_free_space,
};

mod asset;
mod chunk;
mod error;
mod progress;
mod repair;
mod settings;

pub use error::DownloadError;
pub use progress::Message;
use progress::ProgressCounter;
pub use repair::{CheckReport, RepairProgress};
pub use settings::SophonDownloaderSettings;

// I know technially all fields implement Clone, but this is not supposed to be cloned a lot, wrap
// in an Arc instead
#[derive(Debug)]
pub struct SophonDownloader {
    client: Client,
    manifests: Vec<(ComponentDownloadInfo, SophonManifestProto)>,
    settings: SophonDownloaderSettings,
    chunk_semaphore: Arc<Semaphore>,
    buffer_semaphore: Arc<Semaphore>,
}

impl SophonDownloader {
    pub async fn download(
        self: Arc<Self>,
        game_dir: PathBuf,
        message_sink: Arc<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let counter = self.progress_counter(message_sink);

        if self.settings.check_free_space {
            let paths = self.manifests.iter().flat_map(|(_, manifest)| {
                manifest
                    .assets
                    .iter()
                    .map(|asset| (game_dir.join(&asset.asset_name), asset.asset_size))
            });
            check_free_space(&game_dir, paths)?;
        }

        let mut files_stream =
            futures::stream::iter(self.manifests.iter().flat_map(|(dl_info, manifest)| {
                dl_info.asset_downloads(&self, manifest, &game_dir)
            }))
            .map(|asset_dl| asset_dl.download(self.settings.file_retries, counter.clone()))
            .buffered(self.settings.concurrent_files);

        while let Some(res) = files_stream.next().await {
            res?;
        }

        Ok(())
    }

    fn progress_counter(
        &self,
        message_sink: Arc<dyn Fn(Message) + Send + Sync>,
    ) -> ProgressCounter {
        let assets_iter = self.manifests.iter().flat_map(|(dl_info, manifest)| {
            manifest.assets.iter().zip(core::iter::repeat(dl_info))
        });

        let total_bytes = assets_iter
            .clone()
            .map(|(asset, dl_info)| {
                asset
                    .asset_chunks
                    .iter()
                    .map(|chunk| {
                        if dl_info.chunk_download.is_compressed() {
                            chunk.chunk_size
                        } else {
                            chunk.chunk_size_decompressed
                        }
                    })
                    .sum::<u64>()
            })
            .sum();

        let total_files = assets_iter.count() as u64;
        ProgressCounter::new(message_sink, total_bytes, total_files)
    }
}
