use std::sync::Arc;

use futures::{FutureExt, future::BoxFuture};
use reqwest::Client;
use tokio::sync::Semaphore;

use crate::{
    FilterFn, SortFn, VerificationLevel,
    api::{ApiContextWrapper, ApiError, schemas::sophon_manifests::SophonDownloadInfo},
    downloader::SophonDownloader,
    protos::SophonManifestProto,
    updater::PatchArgs,
};

pub type PatchFn = Arc<dyn Fn(PatchArgs) -> BoxFuture<'static, std::io::Result<()>> + Send + Sync>;

pub struct SophonUpdaterSettings {
    /// How many downloads are allowed to be done in parallel
    ///
    /// Default value: 64
    pub concurrent_download_streams: usize,

    /// How many files can be processed concurrently (writing, hashing)
    ///
    /// Default value: 8
    pub concurrent_files: usize,

    /// How many times a chunk can be retried if an error happens during download.
    /// If all retries return an error, the downloader returns with the last error.
    ///
    /// Defautl value: 5
    pub download_retries: usize,

    /// How many times a file can be retried if an error happens during writing.
    /// If all retries return an error, the downloader returns with the last error.
    ///
    /// Default value: 2
    pub file_retries: usize,

    /// Verification of files before the patching starts
    ///
    /// Default: [size](VerificationLevel::SizeOnly)
    pub pre_patch_verification: VerificationLevel,

    /// Downloaded file verification level
    ///
    /// Default: [size and hash](VerificationLevel::SizeAndHash)
    pub file_verification: VerificationLevel,

    /// Function to use to sort the assets, if a specific order is desired
    ///
    /// See also: [`Vec::sort_unstable_by`](slice::sort_unstable_by)
    ///
    /// Default: None
    pub asset_sort: Option<SortFn>,

    /// Function to determine which assets to patch
    ///
    /// See also: [`Vec::retain`]
    ///
    /// Default: None
    pub asset_filter: Option<FilterFn>,

    /// A custom function to apply the patch files
    ///
    /// If no provider is configured and this is unset, the updater build will fail.
    ///
    /// Default: whatever is available (features `paimon` or `vendored-hpatchz`)
    pub patcher: Option<PatchFn>,

    /// Total downloaded chunk buffer limit, in bytes. If it is less than the biggest chunk in the
    /// download (before being decompressed), the limit will be set to that chunk's downlaod size
    /// instead.
    ///
    /// Default value: 512 [MiB](https://en.wikipedia.org/wiki/Binary_prefix) (512 * 1024 * 1024)
    pub total_buffer_limit: usize,
}

impl std::fmt::Debug for SophonUpdaterSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SophonDownloaderSettings")
            .field(
                "concurrent_download_streams",
                &self.concurrent_download_streams,
            )
            .field("concurrent_files", &self.concurrent_files)
            .field("download_retries", &self.download_retries)
            .field("file_retries", &self.file_retries)
            .field("pre_patch_verification", &self.pre_patch_verification)
            .field("file_verification", &self.file_verification)
            .field("total_buffer_limit", &self.total_buffer_limit)
            .finish_non_exhaustive()
    }
}

impl Default for SophonUpdaterSettings {
    fn default() -> Self {
        cfg_select! {
            feature = "vendored-hpatchz" => {
                let patcher =
                    Some(Arc::new(|args| crate::utils::hpatchz::patch(args).boxed()) as PatchFn);
            }
            feature = "paimon" => {
                let patcher = todo!("paimon impl hasn't been updated yet");
            }
            _ => {
                let patcher = None;
            }
        }

        Self {
            concurrent_download_streams: 64,
            concurrent_files: 8,
            download_retries: 5,
            file_retries: 2,
            pre_patch_verification: VerificationLevel::SizeOnly,
            file_verification: VerificationLevel::SizeAndHash,
            asset_sort: None,
            asset_filter: None,
            patcher,
            total_buffer_limit: 512 * 1024 * 1024,
        }
    }
}
