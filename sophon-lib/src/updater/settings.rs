use std::{path::PathBuf, sync::Arc};

use futures::{FutureExt, StreamExt, future::BoxFuture};
use reqwest::Client;
use tokio::sync::Semaphore;

use crate::{
    FilterFn, SortFn, VerificationLevel,
    api::{ApiContextWrapper, ApiError, protos::SophonPatchProto, schemas::patch_info::DiffInfo},
    client_builder,
    updater::{PatchArgs, SophonUpdater},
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
    /// Default value: 5
    pub file_retries: usize,

    /// Verification of files before the patching starts, as well as patch files during predownload
    ///
    /// Default: [size](VerificationLevel::SizeOnly)
    pub pre_patch_verification: VerificationLevel,

    /// Verification of files after patching
    ///
    /// Default: [size and hash](VerificationLevel::SizeAndHash)
    pub file_verification: VerificationLevel,

    /// Whether to remove unused files before patching
    ///
    /// Default: true
    pub remove_unused: bool,

    /// Unused file verification level, to prevent removing wrong files accidentally
    ///
    /// Default: [none](VerificationLevel::None)
    pub unused_verification: VerificationLevel,

    /// Function to use to sort the patched and deleted assets, if a specific order is desired
    ///
    /// See also: [`Vec::sort_unstable_by`](slice::sort_unstable_by)
    ///
    /// Default: None
    pub asset_sort: Option<SortFn>,

    /// Function to determine which assets to patch and delete
    ///
    /// See also: [`Vec::retain`]
    ///
    /// Default: None
    pub asset_filter: Option<FilterFn>,

    /// A custom function to apply the patch files
    ///
    /// If no provider is configured and this is unset, the updater build will fail.
    ///
    /// Default: whatever is available (features `vendored-hpatchz` or `paimon`, tried in that
    /// order)
    pub patcher: Option<PatchFn>,

    /// Total downloaded chunk buffer limit, in bytes. If it is less than the biggest chunk in the
    /// download (before being decompressed), the limit will be set to that chunk's downlaod size
    /// instead.
    ///
    /// Default value: 512 [MiB](https://en.wikipedia.org/wiki/Binary_prefix) (512 * 1024 * 1024)
    pub total_buffer_limit: usize,

    /// Folder where predownload files should be stored and searched for
    ///
    /// Default: None
    pub predownload_dir: Option<PathBuf>,

    /// Whether to check for available space on the filesystem. Accounts for files already
    /// downloaded.
    ///
    /// Default: true
    pub check_free_space: bool,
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
            .field("remove_unused", &self.remove_unused)
            .field("unused_verification", &self.unused_verification)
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
            file_retries: 5,
            pre_patch_verification: VerificationLevel::SizeOnly,
            file_verification: VerificationLevel::SizeAndHash,
            asset_sort: None,
            asset_filter: None,
            patcher,
            remove_unused: true,
            unused_verification: VerificationLevel::None,
            total_buffer_limit: 512 * 1024 * 1024,
            predownload_dir: None,
            check_free_space: true,
        }
    }
}

impl SophonUpdaterSettings {
    /// Fetch the manifest and build the [`SophonUpdater`]
    pub async fn build(
        self,
        diff_info: ApiContextWrapper<'_, DiffInfo>,
    ) -> Result<Arc<SophonUpdater>, ApiError> {
        self.build_many(&[diff_info]).await
    }

    /// Fetch the manifest and build the [`SophonUpdater`] for multiple components
    pub async fn build_many(
        self,
        diffs: &[ApiContextWrapper<'_, DiffInfo>],
    ) -> Result<Arc<SophonUpdater>, ApiError> {
        let client = diffs
            .first()
            .map(|wrapper| wrapper.ctx.client.clone())
            .unwrap_or_else(|| client_builder().build().unwrap());
        let manifests = futures::stream::iter(diffs)
            .then(|diff_info| async {
                diff_info
                    .as_ref()
                    .patch_manifest()
                    .await
                    .map(|v| (diff_info.value.clone(), v.value))
            })
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;

        Ok(self.build_with_manifest_many(client, manifests))
    }

    /// A version of [`Self::build`] which requires you to fetch the things yourself
    pub fn build_with_manifest(
        self,
        client: Client,
        diff_info: DiffInfo,
        patch_manifest: SophonPatchProto,
    ) -> Arc<SophonUpdater> {
        self.build_with_manifest_many(client, vec![(diff_info, patch_manifest)])
    }

    /// A version of [`Self::build_many`] which requires you to fetch the things yourself
    pub fn build_with_manifest_many(
        self,
        client: Client,
        mut manifests: Vec<(DiffInfo, SophonPatchProto)>,
    ) -> Arc<SophonUpdater> {
        if let Some(filter_fn) = &self.asset_filter {
            manifests.iter_mut().for_each(|(_, manifest)| {
                manifest
                    .patch_assets
                    .retain(|asset| (filter_fn)(&asset.asset_name));
                manifest.unused_assets.values_mut().for_each(|unused| {
                    unused
                        .assets
                        .retain(|unused_asset| (filter_fn)(&unused_asset.file_name))
                });
            });
        }

        if let Some(sort_fn) = &self.asset_sort {
            manifests.iter_mut().for_each(|(_, manifest)| {
                manifest.patch_assets.sort_unstable_by(|asset_a, asset_b| {
                    (sort_fn)(&asset_a.asset_name, &asset_b.asset_name)
                });
                manifest.unused_assets.values_mut().for_each(|unused| {
                    unused.assets.sort_unstable_by(|unused_a, unused_b| {
                        (sort_fn)(&unused_a.file_name, &unused_b.file_name)
                    })
                });
            });
        }

        let download_semaphore = Arc::new(Semaphore::new(self.concurrent_download_streams));

        let minimum_buffer_limit = manifests
            .iter()
            .flat_map(|(_, manifest)| {
                manifest
                    .patch_assets
                    .iter()
                    .flat_map(|asset| asset.asset_patch_chunks.values())
                    .map(|chunk| chunk.patch_length)
            })
            .max()
            .expect("This patch is literally a nothingburger")
            as usize;

        let buffer_semaphore = Arc::new(Semaphore::new(
            Semaphore::MAX_PERMITS.min(minimum_buffer_limit.max(self.total_buffer_limit)),
        ));

        Arc::new(SophonUpdater {
            settings: self,
            client,
            diffs: manifests,
            download_semaphore,
            buffer_semaphore,
        })
    }
}
