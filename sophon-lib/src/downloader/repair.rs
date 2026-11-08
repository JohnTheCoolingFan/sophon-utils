use std::{
    collections::HashMap,
    future::ready,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering::Relaxed},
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
    pub total: u16,
    pub checked: u16,
    pub passed: u16,
    pub repaired: u16,
}

impl SophonDownloader {
    pub async fn check(
        self: Arc<Self>,
        game_dir: PathBuf,
        verification_level: VerificationLevel,
        progress: Box<dyn Fn(RepairProgress) + Send + Sync>,
    ) -> Result<CheckReport, DownloadError> {
        // there is no way a manifest has over 65535 files
        // surely
        let total = self.manifest.assets.len() as u16;
        let checked_counter = AtomicU16::new(0);
        let passed_counter = AtomicU16::new(0);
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
            let checked = checked_counter.fetch_add(1, Relaxed) + 1;
            let passed = match res {
                Ok(None) => passed_counter.fetch_add(1, Relaxed) + 1,
                _ => passed_counter.load(Relaxed),
            };
            (progress)(RepairProgress {
                total,
                checked,
                passed,
                repaired: 0,
            });
        });

        let assets = results
            .try_filter_map(|report| ready(Ok(report)))
            .try_collect::<HashMap<_, _>>()
            .await?;

        Ok(CheckReport { assets })
    }
}

#[derive(Debug, Clone)]
pub struct CheckReport {
    pub assets: HashMap<String, FileCheckReport>,
}

impl CheckReport {
    pub fn passed(&self) -> bool {
        self.assets.is_empty()
    }
}
