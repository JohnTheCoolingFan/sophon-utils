use std::{
    collections::HashMap,
    future::ready,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
};

use futures::{FutureExt, StreamExt, TryStreamExt};
use serde::Serialize;

use crate::{
    VerificationLevel,
    downloader::{DownloadError, SophonDownloader},
    utils::hashing::{FileCheckReport, check_file_async_report},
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
        verification_level: VerificationLevel,
        reporter: Box<dyn Fn(RepairProgress) + Send + Sync>,
    ) -> Result<CheckReport, DownloadError> {
        let counter = ProgressCounter::new(self.manifest.assets.len() as u32);
        let results = futures::stream::iter(self.manifest.assets.iter().map(|asset| {
            let asset_name = asset.asset_name.clone();
            let file_path = game_dir.join(&asset.asset_name);
            let expected_size = verification_level.verify_size().then_some(asset.asset_size);
            let expected_hash = verification_level
                .verify_hash()
                .then(|| asset.asset_hash_md5.clone());

            async move {
                check_file_async_report(&file_path, expected_size, expected_hash.as_deref())
                    // Result<Option<FileCheckReport>> -> Result<Option<(String, FileCheckReport)>>
                    .map(|res| res.map(|report| report.map(|report| (asset_name, report))))
                    .await
            }
        }))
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
        verification_level: VerificationLevel,
        reporter: Box<dyn Fn(RepairProgress) + Send + Sync>,
    ) -> Result<CheckReport, DownloadError> {
        let counter = ProgressCounter::new(self.manifest.assets.len() as u32);

        // result of a file repair is:
        // Result<Option<Result<[what was wrong], [Error that caused the repair]>>, [Error during
        // check]>

        todo!()
    }
}

#[derive(Debug, Clone)]
pub struct CheckReport {
    pub assets: HashMap<String, FileCheckReport>,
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
