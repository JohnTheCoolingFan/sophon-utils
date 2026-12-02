use std::{
    collections::HashSet,
    future::ready,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use futures::{FutureExt, StreamExt, TryStreamExt};
use tokio::{fs::File, io::AsyncWriteExt};
use tokio_util::compat::FuturesAsyncReadCompatExt;
use tracing::Level;

use crate::{
    api::{protos::SophonPatchAssetChunk, schemas::patch_info::DiffInfo},
    updater::{Message, SophonUpdater, UpdateError, progress::ProgressCounter},
    utils::{
        attempts::with_retries, free_space::check_free_space, hashing::FailedCheck,
        read_reporter::ReadReporter,
    },
};

impl SophonUpdater {
    /// Predownloads only the latest version from the manifest into the specified directory
    ///
    /// Simply downloads the patch files into the directory
    pub async fn predownload(
        self: Arc<Self>,
        message_sink: Arc<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), UpdateError> {
        let predownload_dir = self
            .settings
            .predownload_dir
            .as_ref()
            .ok_or(UpdateError::PredownloadDirUnset)?;
        let counter = self.counter(message_sink);
        let latest_version = self.max_ver();

        let mut patch_names = HashSet::new();

        let mut downloads = self
            .diffs
            .iter()
            .flat_map(|(diff_info, manifest)| {
                manifest
                    .patch_assets
                    .iter()
                    .filter_map(|asset| asset.asset_patch_chunks.get(latest_version))
                    .filter(|chunk| patch_names.insert(chunk.patch_name.clone()))
                    .map(|chunk| chunk.to_combo_download(&self, diff_info, predownload_dir))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        if self.settings.check_free_space {
            check_free_space(
                predownload_dir,
                downloads
                    .iter()
                    .map(|patch_dl| (&patch_dl.save_path, patch_dl.size)),
            )?
        }

        let total_download = downloads.iter().map(|chunk| chunk.size).sum();
        counter.set_download_total(total_download);

        // some deterministic sort to make resuming go through the already downloaded things faster
        // also means more files will be already downloaded
        downloads.sort_unstable_by_key(|chunk| chunk.size);

        let download_results =
            futures::stream::iter(downloads.iter().map(|chunk_dl| chunk_dl.download(&counter)))
                .buffered(self.settings.concurrent_download_streams);

        download_results.try_collect::<()>().await
    }

    /// Check predownloaded files (at verification level configured in
    /// [SophonUpdaterSettings::pre_patch_verification]) and return the amount of files that did not
    /// pass the check and the amount remaining to be downloaded
    pub async fn check_predownload(self: Arc<Self>) -> Result<PredownloadRemaining, UpdateError> {
        let predownload_dir = self
            .settings
            .predownload_dir
            .as_ref()
            .ok_or(UpdateError::PredownloadDirUnset)?;

        let latest_version = self.max_ver();
        let mut patch_names = HashSet::new();

        let downloads = self.diffs.iter().flat_map(|(diff_info, manifest)| {
            manifest
                .patch_assets
                .iter()
                .filter_map(|asset| asset.asset_patch_chunks.get(latest_version))
                .filter(|chunk| patch_names.insert(chunk.patch_name.clone()))
                .map(|chunk| chunk.to_combo_download(&self, diff_info, predownload_dir))
                .collect::<Vec<_>>()
        });

        let missing = futures::stream::iter(downloads)
            .map(|chunk| tokio::spawn(chunk.check_owned()).map(|res| res.expect("task panicked!")))
            .buffered(self.settings.concurrent_files)
            .try_filter_map(|(chunk, res)| {
                ready(if res.is_some() {
                    Ok(Some(chunk.size))
                } else {
                    Ok(None)
                })
            })
            .collect::<Vec<_>>()
            .await;

        let missing = missing.into_iter().collect::<Result<Vec<_>, _>>()?;

        let files = missing.len() as u64;
        let bytes = missing.into_iter().sum();

        Ok(PredownloadRemaining { files, bytes })
    }
}

#[derive(Debug, Clone)]
pub struct PredownloadRemaining {
    pub files: u64,
    pub bytes: u64,
}

impl PredownloadRemaining {
    pub fn is_complete(&self) -> bool {
        self.files == 0 && self.bytes == 0
    }
}

impl SophonPatchAssetChunk {
    fn to_combo_download(
        &self,
        updater: &Arc<SophonUpdater>,
        diff_info: &DiffInfo,
        save_dir: &Path,
    ) -> ComboPatchDownload {
        ComboPatchDownload {
            updater: updater.clone(),
            url: diff_info
                .diff_download
                .download_url(&self.patch_name)
                .into_boxed_str(),
            save_path: save_dir.join(&self.patch_name).into_boxed_path(),
            size: self.patch_size,
            md5: self.patch_md5.clone().into_boxed_str(),
        }
    }
}

#[derive(Debug, Clone)]
struct ComboPatchDownload {
    updater: Arc<SophonUpdater>,
    url: Box<str>,
    save_path: Box<Path>,
    size: u64,
    md5: Box<str>,
}

impl ComboPatchDownload {
    #[tracing::instrument(level = Level::ERROR, err, skip(self, counter), fields(url = self.url))]
    async fn download(&self, counter: &ProgressCounter) -> Result<(), UpdateError> {
        with_retries(
            || self.clone().try_download(counter.clone()),
            self.updater.settings.download_retries,
        )
        .await
    }

    async fn try_download(self, counter: ProgressCounter) -> Result<(), UpdateError> {
        let client = self.updater.client.clone();
        tokio::spawn(async move {
            let mut out_file = match File::create_new(&self.save_path).await {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    if self.check_downloaded().await?.is_none() {
                        tracing::debug!(path=?self.save_path, "File already downloaded");
                        return Ok(());
                    } else {
                        File::create(&*self.save_path).await?
                    }
                }
                Err(err) => return Err(err.into()),
            };

            let response = client.get(&*self.url).send().await?.error_for_status()?;
            if self.updater.settings.pre_patch_verification.verify_size() {
                if let Some(content_length) = response.content_length() {
                    if content_length != self.size {
                        return Err(UpdateError::ResponseLength {
                            expected: self.size,
                            got: content_length,
                        });
                    }
                } else {
                    tracing::warn!("No content length on the response!");
                }
            }

            let response_stream = response
                .bytes_stream()
                .map_err(std::io::Error::other)
                .into_async_read()
                .compat();

            let downloaded = AtomicU64::new(0);

            // the response is ~100MiB±50%, which can take several seconds to complete and makes the
            // download appear to "stutter". Reporting from buffered reads gives a slightly more
            // granular reporting.
            let mut response_with_progress = ReadReporter::new(response_stream, |amt| {
                downloaded.fetch_add(amt, Relaxed);
                counter.downloaded(amt);
            });

            // we have try-blocks at home
            async {
                tokio::io::copy_buf(&mut response_with_progress, &mut out_file).await?;

                out_file.flush().await?;
                drop(out_file);
                Ok::<_, std::io::Error>(())
            }
            .await
            .inspect_err(|_| counter.download_rollback(downloaded.load(Relaxed)))?;

            if let Some(check_fail) = self.check_downloaded().await? {
                let _ = tokio::fs::remove_file(&self.save_path).await;
                counter.download_rollback(self.size);
                Err(UpdateError::PatchCheckFailed(check_fail))
            } else {
                Ok(())
            }
        })
        .await
        .expect("task panicked!")
    }

    async fn check_downloaded(&self) -> Result<Option<FailedCheck>, UpdateError> {
        self.updater
            .settings
            .pre_patch_verification
            .check_file(&self.save_path, self.size, &self.md5)
            .await
            .map_err(Into::into)
    }

    async fn check_owned(self) -> Result<(Self, Option<FailedCheck>), UpdateError> {
        self.check_downloaded().await.map(|res| (self, res))
    }
}
