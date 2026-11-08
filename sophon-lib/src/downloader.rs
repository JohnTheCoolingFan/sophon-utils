use std::{
    io::{Cursor, SeekFrom},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use async_compression::tokio::bufread::ZstdDecoder;
use bytes::Bytes;
use futures::{future::Either, prelude::*, stream::FuturesOrdered};
use reqwest::Client;
use serde::Serialize;
use thiserror::Error;
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt, BufReader},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tracing::{Instrument, Level};

use crate::{
    VerificationLevel,
    api::{ApiContextWrapper, ApiError, schemas::sophon_manifests::SophonDownloadInfo},
    protos::{SophonManifestAssetChunk, SophonManifestProto},
    utils::{
        attempts::with_retries,
        hashing::{check_file_async, md5_hash_str},
    },
};

// temp note
// Error handling differences against the sycn version:
//  - Non-fatal errors are reported through `tracing` which would still be logged, potentially to
//    some sort of UI
//  - Fatal errors should result in the error being returned, aborting the download progress

#[derive(Debug, Clone, Serialize)]
pub enum Message {
    DownloadProgress { total: u64, progress: u64 },
    DownloadProgressFiles { total: u64, progress: u64 },
}

#[derive(Debug, Clone)]
enum Signal {
    ChunkDownload(u64),
    FileDownload,
    // if during a file write there occurs an I/O error, subtract the already written and reported
    // amount from download total
    DownloadRevert(u64),
}

pub type SortFn = Box<dyn Fn(&str, &str) -> std::cmp::Ordering + Send + Sync>;
pub type FilterFn = Box<dyn Fn(&str) -> bool + Send + Sync>;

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
            .field("asset_sort", &"<omitted>")
            .field("asset_filter", &"<omitted>")
            .field("total_buffer_limit", &self.total_buffer_limit)
            .finish()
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
        }
    }
}

impl SophonDownloaderSettings {
    /// Fetch the manifest and build the [`SophonDownloader`]
    pub async fn build(
        self,
        download_info: ApiContextWrapper<'_, SophonDownloadInfo>,
    ) -> Result<Arc<SophonDownloader>, ApiError> {
        let manifest = download_info.as_ref().download_manifest().await?.value;
        let client = download_info.ctx.client.clone();
        let download_info = download_info.value;

        Ok(self.build_with_manifest(client, download_info, manifest))
    }

    /// A version of [`Self::build`] which requires you to fetch the things yourself
    pub fn build_with_manifest(
        self,
        client: Client,
        download_info: SophonDownloadInfo,
        mut manifest: SophonManifestProto,
    ) -> Arc<SophonDownloader> {
        let is_compressed = download_info.chunk_download.compression == 1;

        if let Some(filter_fn) = &self.asset_filter {
            manifest
                .assets
                .retain(|asset| (filter_fn)(&asset.asset_name));
        }

        if let Some(sort_fn) = &self.asset_sort {
            manifest.assets.sort_unstable_by(|asset_a, asset_b| {
                (sort_fn)(&asset_a.asset_name, &asset_b.asset_name)
            });
        }

        let chunk_semaphore = Arc::new(Semaphore::new(self.concurrent_download_streams));

        let minimum_buffer_limit = manifest
            .assets
            .iter()
            .flat_map(|asset| &asset.asset_chunks)
            .map(|chunk| {
                if is_compressed {
                    chunk.chunk_size
                } else {
                    chunk.chunk_size_decompressed
                }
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
            download_info,
            manifest,
            settings: self,
            chunk_semaphore,
            buffer_semaphore,
        })
    }
}

// I know technially all fields implement Clone, but this is not supposed to be cloned a lot, wrap
// in an Arc instead
#[derive(Debug)]
pub struct SophonDownloader {
    client: Client,
    download_info: SophonDownloadInfo,
    manifest: SophonManifestProto,
    settings: SophonDownloaderSettings,
    chunk_semaphore: Arc<Semaphore>,
    buffer_semaphore: Arc<Semaphore>,
}

impl SophonManifestAssetChunk {
    fn chunk_download(
        &self,
        downloader: &Arc<SophonDownloader>,
        url_base: &str,
        is_compressed: bool,
    ) -> ChunkDownload {
        let chunk_url = format!("{url_base}/{}", self.chunk_name);
        ChunkDownload {
            downloader: downloader.clone(),
            url: chunk_url,
            offset: self.chunk_on_file_offset,
            decompressed: SizeAndHash {
                size: self.chunk_size_decompressed,
                md5: self.chunk_decompressed_hash_md5.clone(),
            },
            compressed: is_compressed.then(|| SizeAndHash {
                size: self.chunk_size,
                md5: self.chunk_compressed_hash_md5.clone(),
            }),
        }
    }
}

impl SophonDownloader {
    pub async fn download(
        self: Arc<Self>,
        game_dir: PathBuf,
        message_sink: Box<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let chunk_download_base = self.chunk_download_base();

        let is_compressed = self.download_info.chunk_download.compression == 1;

        let signal_sink = self.signal_receiver(message_sink);

        let mut files_stream = futures::stream::iter(self.manifest.assets.iter().cloned())
            .map(|asset| {
                let target_path = game_dir.join(&asset.asset_name);
                let chunks = asset
                    .asset_chunks
                    .into_iter()
                    .map(|chunk| chunk.chunk_download(&self, &chunk_download_base, is_compressed))
                    .collect();
                let asset = AssetDownload {
                    target_path,
                    chunks,
                    size: asset.asset_size,
                    md5: asset.asset_hash_md5.clone(),
                    verification: self.settings.file_verification,
                };

                asset.download(self.settings.file_retries, signal_sink.clone())
            })
            .buffered(self.settings.concurrent_files);

        while let Some(res) = files_stream.next().await {
            res?;
        }

        Ok(())
    }

    fn signal_receiver(
        &self,
        message_sink: Box<dyn Fn(Message) + Send + Sync>,
    ) -> Arc<dyn Fn(Signal) + Send + Sync> {
        let total_bytes = self.download_info.stats.compressed_size;
        let total_files = self.download_info.stats.file_count;
        let total_bytes_downloaded = AtomicU64::new(0);
        let total_files_downloaded = AtomicU64::new(0);

        let signal_receiver: Arc<dyn Fn(Signal) + Send + Sync> = Arc::new(move |signal: Signal| {
            let msg = match signal {
                Signal::ChunkDownload(bytes) => Message::DownloadProgress {
                    total: total_bytes,
                    progress: total_bytes_downloaded.fetch_add(bytes, Ordering::SeqCst) + bytes,
                },
                Signal::FileDownload => Message::DownloadProgressFiles {
                    total: total_files,
                    progress: total_files_downloaded.fetch_add(1, Ordering::SeqCst) + 1,
                },
                Signal::DownloadRevert(bytes) => Message::DownloadProgress {
                    total: total_bytes,
                    progress: total_bytes_downloaded
                        .fetch_sub(bytes, Ordering::SeqCst)
                        .saturating_sub(bytes),
                },
            };
            (message_sink)(msg)
        });

        signal_receiver
    }

    fn chunk_download_base(&self) -> String {
        format!(
            "{}{}",
            self.download_info.chunk_download.url_prefix,
            self.download_info.chunk_download.url_suffix
        )
    }
}

#[derive(Debug, Clone)]
struct AssetDownload {
    target_path: PathBuf,
    chunks: Vec<ChunkDownload>,
    size: u64,
    md5: String,
    verification: VerificationLevel,
}

impl AssetDownload {
    fn temp_path(&self) -> PathBuf {
        self.target_path.with_added_extension("tmp")
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self, retries_count, signal_sink), fields(file = ?self.target_path))]
    async fn download(
        self,
        retries_count: usize,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let parent_dir = self
            .target_path
            .parent()
            .expect("self.target_path cannot be a path that terminates in a root or prefix or be an empty string");
        tokio::fs::create_dir_all(&parent_dir).await?;

        let res = with_retries(
            || self.clone().try_download(signal_sink.clone()),
            retries_count,
        )
        .await;

        if res.is_ok() {
            (signal_sink)(Signal::FileDownload)
        }

        res
    }

    async fn try_download(
        self,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let tmp_path = self.temp_path();

        match self.target_path.try_exists() {
            Ok(true) => {
                // check if file is ok and then remove tmp file if it exists too
                //
                // verification level is ignored since this is an unexpected case
                if check_file_async(&self.target_path, self.size, Some(&self.md5)).await? {
                    tracing::info!("File is already downloaded, skipping");

                    match std::fs::remove_file(&tmp_path) {
                        Err(ioerr) if ioerr.kind() != std::io::ErrorKind::NotFound => {
                            tracing::error!(%ioerr, "Failed to remove tmp file");
                            return Err(ioerr.into());
                        }
                        _ => {}
                    }

                    let total_size = self.chunks.iter().map(|chunk| chunk.download_size()).sum();
                    (signal_sink)(Signal::ChunkDownload(total_size));
                    (signal_sink)(Signal::FileDownload);

                    return Ok(());
                } else {
                    tokio::fs::remove_file(&self.target_path).await?;
                }
            }
            Err(err) => return Err(err.into()),
            Ok(false) => {}
        };

        let tmp_file = match File::create_new(&tmp_path).await {
            Ok(tmp_file) => tmp_file,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                // check if tmp file is ok
                //
                // verification level is ignored since this is an unexpected case
                if check_file_async(&tmp_path, self.size, Some(&self.md5)).await? {
                    tracing::info!(
                        "Temporary file is already downloaded and passes checks, skipping download"
                    );
                    tokio::fs::rename(&tmp_path, &self.target_path).await?;

                    return Ok(());
                } else {
                    File::create(&tmp_path).await?
                }
            }
            Err(err) => return Err(err.into()),
        };

        self.download_into(tmp_file, signal_sink).await?;

        let is_valid = if self.verification.verify_size() {
            self.check_tmp(self.verification.verify_hash()).await?
        } else {
            // Skip all checks entirely if no verification is requested
            true
        };

        if is_valid {
            tokio::fs::rename(&tmp_path, self.target_path).await?
        } else {
            return Err(DownloadError::FileCheckFailed);
        }

        Ok(())
    }

    async fn download_into(
        &self,
        mut file: File,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        file.set_len(self.size).await?;

        let mut chunks = self.chunks.clone();

        chunks.sort_unstable_by_key(|chunk| chunk.offset);

        let mut chunks_stream = chunks
            .into_iter()
            .map(move |chunk: ChunkDownload| async move {
                let res = chunk.download().await;
                (chunk, res)
            })
            .collect::<FuturesOrdered<_>>();

        let mut file = tokio::task::spawn(async move {
            let mut downloaded = 0_u64;
            let mut written = 0_u64;

            while let Some((chunk, chunk_stream)) = chunks_stream.next().await {
                if chunk.offset != written {
                    // a gap between chunks. unlikely, but seek forward if it is the case
                    tracing::warn!(
                        pos = downloaded,
                        chunk_offset = chunk.offset,
                        "Chunk gap detected!"
                    );
                    file.seek(SeekFrom::Start(chunk.offset)).await?;
                }

                let (chunk_body, permit) = chunk_stream?;

                // seeks cause the buffered content to get flushed as part of the seek
                //tmp_file.seek(SeekFrom::Start(chunk.offset)).await?;

                let write_result = match chunk_body {
                    Either::Left(raw_bytes) => file
                        .write_all(&raw_bytes)
                        .await
                        .map(|_| raw_bytes.len() as u64),
                    Either::Right(mut compressed_reader) => {
                        tokio::io::copy_buf(&mut compressed_reader, &mut file).await
                    }
                };

                drop(permit);

                match write_result {
                    Ok(amt) => {
                        written += amt;
                        let chunk_size = chunk.download_size();
                        downloaded += chunk_size;
                        (signal_sink)(Signal::ChunkDownload(chunk_size))
                    }
                    Err(err) => {
                        (signal_sink)(Signal::DownloadRevert(downloaded));
                        return Err(DownloadError::from(err));
                    }
                }
            }

            Ok(file)
        })
        .await
        .expect("file download panicked")?;

        file.flush().await?;
        drop(file);

        Ok(())
    }

    async fn check_tmp(&self, check_hash: bool) -> std::io::Result<bool> {
        let tmp_path = self.temp_path();

        check_file_async(&tmp_path, self.size, check_hash.then_some(&self.md5)).await
    }
}

#[derive(Debug, Clone)]
struct ChunkDownload {
    downloader: Arc<SophonDownloader>,
    url: String,
    offset: u64,
    decompressed: SizeAndHash,
    compressed: Option<SizeAndHash>,
}

type ChunkBody = Either<Bytes, BufReader<ZstdDecoder<Cursor<Bytes>>>>;

impl ChunkDownload {
    fn download_size(&self) -> u64 {
        self.compressed.as_ref().unwrap_or(&self.decompressed).size
    }

    fn download_hash(&self) -> &str {
        &self.compressed.as_ref().unwrap_or(&self.decompressed).md5
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self), fields(url = self.url))]
    async fn download(&self) -> Result<(ChunkBody, OwnedSemaphorePermit), DownloadError> {
        let download_permit = self.download_permit().await;
        let buffer_permit = self.buffer_permit().await;

        let res = with_retries(
            || self.clone().try_download(),
            self.downloader.settings.chunk_retries,
        )
        .await;
        drop(download_permit);

        res.map(|body| (body, buffer_permit))
    }

    async fn try_download(self) -> Result<ChunkBody, DownloadError> {
        let client = self.downloader.client.clone();
        let verification = self.downloader.settings.chunk_verification;
        let Self {
            url,
            decompressed,
            compressed,
            ..
        } = self;

        let download_span = tracing::error_span!("ChunkDownload::download", url);

        tokio::spawn(
            async move {
                let response = client.get(url).send().await?.error_for_status()?;
                let expected_size = compressed.as_ref().unwrap_or(&decompressed).size;

                if verification.verify_size() {
                    if let Some(content_length) = response.content_length() {
                        if content_length != expected_size {
                            return Err(DownloadError::ResponseSizeMismatch {
                                expected: expected_size,
                                got: content_length,
                            });
                        }
                    } else {
                        tracing::warn!("No content length on the request!");
                    }
                }

                let chunk_body = response.bytes().await?;

                if verification.verify_size() {
                    let content_length = chunk_body.len() as u64;
                    if content_length != expected_size {
                        return Err(DownloadError::ResponseSizeMismatch {
                            expected: expected_size,
                            got: content_length,
                        });
                    }
                }

                if verification.verify_hash() {
                    // from Bytes doc comment:
                    // > A cheaply cloneable
                    let body_clone = chunk_body.clone();
                    let chunk_hash = tokio::task::spawn_blocking(move || md5_hash_str(&body_clone))
                        .await
                        .expect("hashing panicked");
                    let expected_hash = &compressed.as_ref().unwrap_or(&decompressed).md5;
                    if expected_hash.eq_ignore_ascii_case(&chunk_hash) {
                        tracing::error!(
                            expected = expected_hash,
                            got = chunk_hash,
                            "Chunk hash mismatch"
                        );
                        return Err(DownloadError::ChunkHashMismatch);
                    }
                }

                if compressed.is_some() {
                    Ok(Either::Right(BufReader::new(ZstdDecoder::new(
                        Cursor::new(chunk_body),
                    ))))
                } else {
                    Ok(Either::Left(chunk_body))
                }
            }
            .instrument(download_span),
        )
        .await
        .expect("task panicked!")
    }

    async fn download_permit(&self) -> OwnedSemaphorePermit {
        self.downloader
            .chunk_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore has been closed")
    }

    async fn buffer_permit(&self) -> OwnedSemaphorePermit {
        self.downloader
            .buffer_semaphore
            .clone()
            // no chunk is ever going to be over 4GiB
            .acquire_many_owned(self.download_size() as u32)
            .await
            .expect("semaphore has been closed")
    }
}

#[derive(Debug, Clone)]
struct SizeAndHash {
    size: u64,
    md5: String,
}

#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("Request error: {0}")]
    Request(#[from] reqwest::Error),

    #[error("I/O error {0}")]
    Io(#[source] std::io::Error),

    #[error("Response Size mismatch, expected {expected}, got {got}")]
    ResponseSizeMismatch { expected: u64, got: u64 },

    #[error("Downloaded file was invalid")]
    FileCheckFailed,

    #[error("Chunk hash mismatch")]
    ChunkHashMismatch,
}

// Some parts wrap reqwest errors using [`std::io::Error::other`] so handle that here
impl From<std::io::Error> for DownloadError {
    fn from(err: std::io::Error) -> Self {
        match err.downcast::<reqwest::Error>() {
            Ok(err) => Self::Request(err),
            Err(err) => Self::Io(err),
        }
    }
}
