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
    download_info: ComponentDownloadInfo,
    manifest: SophonManifestProto,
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
        let counter = ProgressCounter::new(
            message_sink,
            self.download_info.stats.compressed_size,
            self.download_info.stats.file_count,
        );

        if self.settings.check_free_space {
            check_free_space(
                &game_dir,
                self.manifest
                    .assets
                    .iter()
                    .map(|asset| (game_dir.join(&asset.asset_name), asset.asset_size)),
            )?;
        }

        let mut files_stream = futures::stream::iter(self.manifest.assets.iter())
            .map(|asset| {
                let asset_dl = asset.asset_download(&self, &game_dir);

                asset_dl.download(self.settings.file_retries, counter.clone())
            })
            .buffered(self.settings.concurrent_files);

        while let Some(res) = files_stream.next().await {
            res?;
        }

        Ok(())
    }

    pub(crate) fn is_compressed(&self) -> bool {
        self.download_info.chunk_download.compression == 1
    }
}
