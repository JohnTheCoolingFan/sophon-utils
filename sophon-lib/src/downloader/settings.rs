use std::sync::Arc;

use futures::StreamExt;
use reqwest::Client;
use tokio::sync::Semaphore;

use crate::{
    FilterFn, SortFn, VerificationLevel,
    api::{
        ApiContextWrapper, ApiError, protos::SophonManifestProto,
        schemas::download_info::ComponentDownloadInfo,
    },
    client_builder,
    downloader::SophonDownloader,
};

pub struct SophonDownloaderSettings {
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
    pub chunk_retries: usize,

    /// How many times a file can be retried if an error happens during writing.
    /// If all retries return an error, the downloader returns with the last error.
    ///
    /// Default value: 2
    pub file_retries: usize,

    /// Chunk verification level
    ///
    /// Opinion: chunk hash checks are redundant because:
    /// 1. The entire file is usually hash checked
    /// 2. The https request would produce an error if the chunk is invalid
    ///
    /// Default: [size only](VerificationLevel::SizeOnly)
    pub chunk_verification: VerificationLevel,

    /// Downloaded file verification level
    ///
    /// Opinion: size-only checks are about as good as not checking at all because the file has a
    /// length set right after being created
    ///
    /// Default: [size and hash](VerificationLevel::SizeAndHash)
    pub file_verification: VerificationLevel,

    /// Function to use to sort the assets, if a specific order is desired
    ///
    /// See also: [`Vec::sort_unstable_by`](slice::sort_unstable_by)
    ///
    /// Default: None
    pub asset_sort: Option<SortFn>,

    /// Function to determine which assets to download
    ///
    /// See also: [`Vec::retain`]
    ///
    /// Default: None
    pub asset_filter: Option<FilterFn>,

    /// Total downloaded chunk buffer limit, in bytes. If it is less than the biggest chunk in the
    /// download (before being decompressed), the limit will be set to that chunk's downlaod size
    /// instead.
    ///
    /// Default value: 512 [MiB](https://en.wikipedia.org/wiki/Binary_prefix) (512 * 1024 * 1024)
    pub total_buffer_limit: usize,

    /// Whether to check for available space on the filesystem. Accounts for files already
    /// downloaded.
    ///
    /// Default: true
    pub check_free_space: bool,
}

impl std::fmt::Debug for SophonDownloaderSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SophonDownloaderSettings")
            .field(
                "concurrent_download_streams",
                &self.concurrent_download_streams,
            )
            .field("concurrent_files", &self.concurrent_files)
            .field("chunk_retries", &self.chunk_retries)
            .field("file_retries", &self.file_retries)
            .field("chunk_verification", &self.chunk_verification)
            .field("file_verification", &self.file_verification)
            .field("total_buffer_limit", &self.total_buffer_limit)
            .field("check_free_space", &self.check_free_space)
            .finish_non_exhaustive()
    }
}

impl Default for SophonDownloaderSettings {
    fn default() -> Self {
        Self {
            concurrent_download_streams: 64,
            concurrent_files: 8,
            chunk_retries: 5,
            file_retries: 2,
            chunk_verification: VerificationLevel::SizeOnly,
            file_verification: VerificationLevel::SizeAndHash,
            asset_sort: None,
            asset_filter: None,
            total_buffer_limit: 512 * 1024 * 1024,
            check_free_space: true,
        }
    }
}

impl SophonDownloaderSettings {
    /// Fetch the manifest and build the [`SophonDownloader`]
    pub async fn build(
        self,
        download_info: ApiContextWrapper<'_, ComponentDownloadInfo>,
    ) -> Result<Arc<SophonDownloader>, ApiError> {
        let download_infos = [download_info.value];
        let download_info = download_info.ctx.wrap(download_infos.as_slice());
        self.build_many(download_info).await
    }

    /// Fetch the manifest and build the [`SophonDownloader`] with multiple components
    pub async fn build_many(
        self,
        components: ApiContextWrapper<'_, &[ComponentDownloadInfo]>,
    ) -> Result<Arc<SophonDownloader>, ApiError> {
        let client = components.ctx.client.clone();
        let manifests = futures::stream::iter(components.map(|dls| dls.iter()))
            .then(|dl_info| async move {
                dl_info
                    .download_manifest()
                    .await
                    .map(|v| (dl_info.value.clone(), v.value))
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
        download_info: ComponentDownloadInfo,
        manifest: SophonManifestProto,
    ) -> Arc<SophonDownloader> {
        self.build_with_manifest_many(client, vec![(download_info, manifest)])
    }

    /// A version of [`Self::build_many`] which requires you to fetch the things yourself
    pub fn build_with_manifest_many(
        self,
        client: Client,
        mut manifests: Vec<(ComponentDownloadInfo, SophonManifestProto)>,
    ) -> Arc<SophonDownloader> {
        if let Some(filter_fn) = &self.asset_filter {
            manifests.iter_mut().for_each(|(_, manifest)| {
                manifest
                    .assets
                    .retain(|asset| (filter_fn)(&asset.asset_name))
            });
        }

        if let Some(sort_fn) = &self.asset_sort {
            manifests.iter_mut().for_each(|(_, manifest)| {
                manifest.assets.sort_unstable_by(|asset_a, asset_b| {
                    (sort_fn)(&asset_a.asset_name, &asset_b.asset_name)
                });
            })
        } else {
            manifests.iter_mut().for_each(|(_, manifest)| {
                manifest
                    .assets
                    .sort_unstable_by_key(|asset| asset.asset_size)
            })
        }

        let chunk_semaphore = Arc::new(Semaphore::new(self.concurrent_download_streams));

        let minimum_buffer_limit = manifests
            .iter()
            .flat_map(|(dl_info, manifest)| {
                manifest
                    .assets
                    .iter()
                    .flat_map(|asset| &asset.asset_chunks)
                    .map(|chunk| {
                        if dl_info.chunk_download.is_compressed() {
                            chunk.chunk_size
                        } else {
                            chunk.chunk_size_decompressed
                        }
                    })
            })
            .max()
            .expect("Hey Jimmy, give me a manifest with nothing")
            as usize;

        let buffer_semaphore = Arc::new(Semaphore::new(
            Semaphore::MAX_PERMITS.min(minimum_buffer_limit.max(self.total_buffer_limit)),
        ));

        if !(self.chunk_verification.verify_hash() || self.file_verification.verify_hash()) {
            tracing::warn!(
                "Hash verification is disabled for both chunks and files. Don't complain about broken files!"
            );
        }

        Arc::new(SophonDownloader {
            client,
            manifests,
            settings: self,
            chunk_semaphore,
            buffer_semaphore,
        })
    }
}
