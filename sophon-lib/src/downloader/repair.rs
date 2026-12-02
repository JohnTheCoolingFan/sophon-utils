use std::{
    collections::HashMap,
    future::ready,
    io::SeekFrom,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
};

use futures::{FutureExt, StreamExt, TryStreamExt};
use serde::Serialize;
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
};
use tokio_util::either::Either;
use tracing::Level;

use crate::{
    downloader::{DownloadError, SophonDownloader, asset::AssetDownload},
    utils::{
        attempts::with_retries,
        hashing::{FailedCheck, check_file_region},
    },
};

#[derive(Debug, Clone, Copy, Serialize)]
pub struct RepairProgress {
    pub total: u32,
    pub checked: u32,
    pub passed: u32,
    pub repaired: u32,
}

impl SophonDownloader {
    pub async fn check(
        self: Arc<Self>,
        game_dir: PathBuf,
        reporter: Box<dyn Fn(RepairProgress) + Send + Sync>,
    ) -> Result<CheckReport, DownloadError> {
        let counter = self.repair_counter();
        let verification_level = self.settings.file_verification;
        let results = futures::stream::iter(
            self.manifests
                .iter()
                .flat_map(|(_, manifest)| manifest.assets.iter())
                .map(|asset| {
                    let asset_name = asset.asset_name.clone();
                    let file_path = game_dir.join(&asset.asset_name);
                    let expected_size = asset.asset_size;
                    let expected_hash = asset.asset_hash_md5.clone();

                    async move {
                        verification_level
                            .check_file(&file_path, expected_size, &expected_hash)
                            // Result<Option<FailedCheck>> -> Result<Option<(String, FailedCheck)>>
                            .map(|res| {
                                res.map(|check_status| check_status.map(|fail| (asset_name, fail)))
                            })
                            .await
                    }
                }),
        )
        // this is how the concurrent amount of checked files is limited
        .buffer_unordered(self.settings.concurrent_files)
        // progress reporting
        .inspect(|res| {
            let progress = match res {
                Ok(None) => counter.file_passed(),
                _ => counter.file_failed(),
            };
            (reporter)(progress);
        });

        let assets = results
            .try_filter_map(|report| ready(Ok(report)))
            .try_collect::<HashMap<_, _>>()
            .await?;

        let stats = counter.progress();

        Ok(CheckReport { assets, stats })
    }

    pub async fn repair(
        self: Arc<Self>,
        game_dir: PathBuf,
        reporter: Arc<dyn Fn(RepairProgress) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let counter = self.repair_counter();

        let mut results =
            futures::stream::iter(self.manifests.iter().flat_map(|(dl_info, manifest)| {
                dl_info.asset_downloads(&self, manifest, &game_dir)
            }))
            .map(|asset| asset.repair(self.settings.file_retries))
            .buffered(self.settings.concurrent_files);

        while let Some(repair_result) = results.next().await {
            let repair_result = repair_result?;
            if repair_result.is_some() {
                (reporter)(counter.file_repaired())
            } else {
                (reporter)(counter.file_passed())
            }
        }

        Ok(())
    }

    fn repair_counter(&self) -> ProgressCounter {
        ProgressCounter::new(
            self.manifests
                .iter()
                .map(|(dl_info, _)| dl_info.stats.file_count as u32)
                .sum(),
        )
    }
}

impl AssetDownload {
    #[tracing::instrument(level = Level::ERROR, err, skip(self, retries_count), fields(file = ?self.target_path))]
    async fn repair(self, retries_count: usize) -> Result<Option<FailedCheck>, DownloadError> {
        let parent_dir = self
            .target_path
            .parent()
            .expect("self.target_path cannot be a path that terminates in a root or prefix or be an empty string");
        tokio::fs::create_dir_all(&parent_dir).await?;

        with_retries(|| self.clone().try_repair(), retries_count).await
    }

    async fn try_repair(self) -> Result<Option<FailedCheck>, DownloadError> {
        let (mut file, brokenness) = match self
            .verification
            .check_file(&self.target_path, self.size, &self.md5)
            .await?
        {
            None => return Ok(None),
            Some(FailedCheck::Missing) => {
                return self
                    .try_download(super::progress::ProgressCounter::new_ignore())
                    .await
                    .map(|_| Some(FailedCheck::Missing));
            }
            Some(brokenness) => (
                File::options()
                    .read(true)
                    .write(true)
                    .open(&self.target_path)
                    .await?,
                brokenness,
            ),
        };

        for chunk in self.chunks {
            if check_file_region(
                &mut file,
                chunk.offset,
                chunk.decompressed.size,
                &chunk.decompressed.md5,
            )
            .await?
            .is_some()
            {
                let (chunk_data, buffer_permit) = chunk.download().await?;

                file.seek(SeekFrom::Start(chunk.offset)).await?;
                match chunk_data {
                    Either::Left(raw_bytes) => file.write_all(&raw_bytes).await?,
                    Either::Right(mut compressed_reader) => {
                        tokio::io::copy_buf(&mut compressed_reader, &mut file)
                            .await
                            .map(drop)?
                    }
                };

                drop(buffer_permit)
            }
        }

        Ok(Some(brokenness))
    }
}

#[derive(Debug, Clone)]
pub struct CheckReport {
    pub assets: HashMap<String, FailedCheck>,
    pub stats: RepairProgress,
}

impl CheckReport {
    pub fn passed(&self) -> bool {
        self.assets.is_empty()
    }
}

#[derive(Debug)]
struct ProgressCounter {
    total: u32,
    checked: AtomicU32,
    passed: AtomicU32,
    repaired: AtomicU32,
}

impl ProgressCounter {
    fn new(total: u32) -> Self {
        Self {
            total,
            checked: AtomicU32::new(0),
            passed: AtomicU32::new(0),
            repaired: AtomicU32::new(0),
        }
    }

    fn progress(&self) -> RepairProgress {
        RepairProgress {
            total: self.total,
            checked: self.checked.load(Relaxed),
            passed: self.passed.load(Relaxed),
            repaired: self.repaired.load(Relaxed),
        }
    }

    fn file_passed(&self) -> RepairProgress {
        RepairProgress {
            total: self.total,
            checked: self.checked.fetch_add(1, Relaxed) + 1,
            passed: self.passed.fetch_add(1, Relaxed) + 1,
            repaired: self.repaired.load(Relaxed),
        }
    }

    fn file_repaired(&self) -> RepairProgress {
        RepairProgress {
            total: self.total,
            checked: self.checked.fetch_add(1, Relaxed) + 1,
            passed: self.passed.load(Relaxed),
            repaired: self.repaired.fetch_add(1, Relaxed) + 1,
        }
    }

    fn file_failed(&self) -> RepairProgress {
        RepairProgress {
            total: self.total,
            checked: self.checked.fetch_add(1, Relaxed) + 1,
            passed: self.passed.load(Relaxed),
            repaired: self.repaired.load(Relaxed),
        }
    }
}
