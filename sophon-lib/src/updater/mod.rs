mod asset;
mod error;
mod patch;
mod predownload;
mod progress;
mod settings;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

pub use error::UpdateError;
use futures::StreamExt;
pub use predownload::PredownloadRemaining;
pub use progress::Message;
use reqwest::Client;
pub use settings::{PatchFn, SophonUpdaterSettings};
use tokio::sync::Semaphore;

use crate::{
    api::{protos::SophonPatchProto, schemas::patch_info::DiffInfo},
    updater::progress::ProgressCounter,
    utils::{free_space::check_free_space, hashing::FailedCheck},
};

#[derive(Debug, Clone)]
pub struct PatchArgs {
    pub input: PathBuf,
    pub output: PathBuf,
    pub patch: PathBuf,
}

#[derive(Debug)]
pub struct SophonUpdater {
    settings: SophonUpdaterSettings,
    client: Client,
    diffs: Vec<(DiffInfo, SophonPatchProto)>,
    download_semaphore: Arc<Semaphore>,
    buffer_semaphore: Arc<Semaphore>,
}

impl SophonUpdater {
    pub async fn update(
        self: Arc<Self>,
        game_dir: PathBuf,
        message_sink: Arc<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), UpdateError> {
        let patcher = self
            .settings
            .patcher
            .clone()
            .ok_or(UpdateError::NoPatchFunction)?;

        let counter = self.counter(message_sink);

        self.remove_unused(&game_dir, &counter).await?;

        if self.settings.check_free_space {
            let paths = self.diffs.iter().flat_map(|(_, manifest)| {
                manifest
                    .patch_assets
                    .iter()
                    .map(|asset| (game_dir.join(&asset.asset_name), asset.asset_size))
            });
            check_free_space(&game_dir, paths)?;
        }

        let max_ver = self.max_ver();

        let assets = self
            .diffs
            .iter()
            .flat_map(|(diff_info, manifest)| {
                manifest.patch_assets.iter().filter_map(|asset| {
                    asset.asset_patch(&self, diff_info, &patcher, &game_dir, max_ver)
                })
            })
            .collect::<Vec<_>>();

        let total_dl = assets.iter().map(|asset| asset.dl_size).sum();
        counter.set_download_total(total_dl);

        let mut assets_stream = futures::stream::iter(assets)
            .map(|asset_patch| asset_patch.patch(self.settings.file_retries, counter.clone()))
            .buffered(self.settings.concurrent_files);

        while let Some(res) = assets_stream.next().await {
            res?;
        }

        Ok(())
    }

    async fn remove_unused(
        &self,
        game_dir: &Path,
        counter: &ProgressCounter,
    ) -> Result<(), UpdateError> {
        // removing files should be fast, no need for concurrency?
        for unused_asset in self
            .diffs
            .iter()
            .flat_map(|(_, manifest)| manifest.unused_assets.values())
            .flat_map(|unused| &unused.assets)
        {
            let unused_file_path = game_dir.join(&unused_asset.file_name);
            match self
                .settings
                .unused_verification
                .check_file(
                    &unused_file_path,
                    unused_asset.file_size,
                    &unused_asset.file_md5,
                )
                .await?
            {
                None => {
                    // missing file is handled with the check, other errors might indicate missing
                    // permissions for the game dir.
                    tokio::fs::remove_file(&unused_file_path).await?;
                    counter.file_removed();
                }
                Some(FailedCheck::Missing) => {
                    counter.file_removed();
                    continue;
                }
                // hash and size checks are off by default, but in case thsi is requested...
                Some(failed_check) => {
                    tracing::error!("Unused file did not pass the check: {failed_check}");
                    return Err(UpdateError::UnusedInvalid(failed_check));
                }
            }
        }

        Ok(())
    }

    fn counter(&self, message_sink: Arc<dyn Fn(Message) + Send + Sync>) -> ProgressCounter {
        let total_files = self
            .diffs
            .iter()
            .flat_map(|(_, manifest)| manifest.patch_assets.iter())
            .filter(|asset| !asset.asset_patch_chunks.is_empty())
            .count() as u64;
        let total_unused = self
            .diffs
            .iter()
            .map(|(_, manifest)| {
                manifest
                    .unused_assets
                    .values()
                    .map(|unused| unused.assets.len() as u64)
                    .sum::<u64>()
            })
            .sum();

        ProgressCounter::new(
            message_sink,
            total_files,
            total_unused,
            0, /* set during updater init */
        )
    }

    fn max_ver(&self) -> &str {
        self.diffs
            .iter()
            .flat_map(|(_, manifest)| {
                manifest
                    .patch_assets
                    .iter()
                    .flat_map(|asset| asset.asset_patch_chunks.keys())
            })
            .max()
            .expect("must be non-empty patch manifest")
    }
}
