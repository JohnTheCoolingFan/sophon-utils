use std::{collections::HashMap, future::ready, path::PathBuf, sync::Arc};

use futures::{FutureExt, StreamExt, TryStreamExt};

use crate::{
    VerificationLevel,
    downloader::{DownloadError, SophonDownloader},
    utils::hashing::{FileCheckReport, check_file_async_report},
};

impl SophonDownloader {
    pub async fn check(
        self: Arc<Self>,
        game_dir: PathBuf,
        verification_level: VerificationLevel,
        // todo: progress reporting
    ) -> Result<CheckReport, DownloadError> {
        let jobs = futures::stream::iter(self.manifest.assets.iter().map(|asset| {
            let asset_name = asset.asset_name.clone();
            let file_path = game_dir.join(&asset.asset_name);
            let expected_size = verification_level.verify_size().then_some(asset.asset_size);
            let expected_hash = verification_level
                .verify_hash()
                .then(|| asset.asset_hash_md5.clone());

            async move {
                check_file_async_report(&file_path, expected_size, expected_hash.as_deref())
                    // Result<Option<FileCheckReport>> -> Result<Option<(String,
                    // FileCheckReport)>>
                    .map(|res| res.map(|report| report.map(|report| (asset_name, report))))
                    .await
            }
        }))
        .buffer_unordered(self.settings.concurrent_files);

        let assets = jobs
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
