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
    api::{ApiContext, schemas::sophon_manifests::SophonDownloadInfo},
    protos::{SophonManifestAssetChunk, SophonManifestProto},
    utils::{attempts::with_retries, hashing::check_file_async},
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

#[derive(Debug, Clone)]
pub struct SophonDownloader {
    pub api: ApiContext,
    pub download_info: SophonDownloadInfo,
    pub manifest: SophonManifestProto,
    pub target_dir: PathBuf,
    pub concurrent_download_streams: usize,
    pub total_buffer_limit: usize,
    pub concurrent_files: usize,
    pub chunk_retries: usize,
    pub file_retries: usize,
}

impl SophonManifestAssetChunk {
    fn chunk_download(&self, url_base: &str, is_compressed: bool) -> ChunkDownload {
        let chunk_url = format!("{url_base}/{}", self.chunk_name);
        ChunkDownload {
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

    pub async fn download(
        self,
        message_sink: Box<dyn Fn(Message) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let download_semaphore = Arc::new(Semaphore::new(self.concurrent_download_streams));
        let chunk_download_base = self.chunk_download_base();

        let is_compressed = self.download_info.chunk_download.compression == 1;

        let signal_sink = self.signal_receiver(message_sink);

        let minimum_buffer_limit =
            self.manifest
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
                .expect("Hey jimmy, give me a manifest with nothing") as usize;

        let buffer_semaphore = Arc::new(Semaphore::new(
            Semaphore::MAX_PERMITS.min(minimum_buffer_limit.max(self.total_buffer_limit)),
        ));

        let ctx = DownloadContext {
            client: self.client().clone(),
            chunk_semaphore: download_semaphore,
            buffer_semaphore,
        };

        let mut files_stream = futures::stream::iter(self.manifest.assets.iter().cloned())
            .map(|asset| {
                let target_path = self.target_dir.join(&asset.asset_name);
                let chunks = asset
                    .asset_chunks
                    .into_iter()
                    .map(|chunk| chunk.chunk_download(&chunk_download_base, is_compressed))
                    .collect();
                let asset = AssetDownload {
                    target_path,
                    chunks,
                    size: asset.asset_size,
                    md5: asset.asset_hash_md5.clone(),
                };

                asset.download(&ctx, self.file_retries, signal_sink.clone())
            })
            .buffered(self.concurrent_files);

        while let Some(res) = files_stream.next().await {
            res?;
        }

        Ok(())
    }

    fn client(&self) -> &Client {
        &self.api.client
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
struct DownloadContext {
    client: Client,
    chunk_semaphore: Arc<Semaphore>,
    buffer_semaphore: Arc<Semaphore>,
}

#[derive(Debug, Clone)]
struct AssetDownload {
    target_path: PathBuf,
    chunks: Vec<ChunkDownload>,
    size: u64,
    md5: String,
}

impl AssetDownload {
    fn temp_path(&self) -> PathBuf {
        self.target_path.with_added_extension("tmp")
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self, ctx, signal_sink), fields(file = ?self.target_path))]
    async fn download(
        self,
        ctx: &DownloadContext,
        retries_count: usize,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let parent_dir = self
            .target_path
            .parent()
            .expect("self.target_path cannot be a path that terminates in a root or prefix or be an empty string");
        tokio::fs::create_dir_all(&parent_dir).await?;
        // done by using StreamExt::buffered
        /*
        let _permit = ctx
            .asset_semaphore
            .acquire()
            .await
            .expect("semaphore has been closed");
        */

        let res = with_retries(
            || self.clone().try_download(ctx, signal_sink.clone()),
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
        ctx: &DownloadContext,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        let tmp_path = self.temp_path();

        match self.target_path.try_exists() {
            Ok(true) => {
                // check if file is ok and then remove tmp file if it exists too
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
                // check if file is ok and try to resume?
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

        self.download_into(tmp_file, ctx, signal_sink).await?;

        if self.check_tmp(true).await? {
            tokio::fs::rename(&tmp_path, self.target_path).await?
        } else {
            return Err(DownloadError::FileCheckFailed);
        }

        Ok(())
    }

    async fn download_into(
        &self,
        mut file: File,
        ctx: &DownloadContext,
        signal_sink: Arc<dyn Fn(Signal) + Send + Sync>,
    ) -> Result<(), DownloadError> {
        file.set_len(self.size).await?;

        // these 2 assertions should not make it to release.

        /* eliminated by sorting the chunks
        assert!(
            self.chunks
                .array_windows::<2>()
                .all(|[a, b]| { a.offset < b.offset }),
            "chunk offsets are not sorted!"
        );
        */

        /* eliminated by a check during writing
        assert!(
            self.chunks
                .array_windows::<2>()
                .all(|[a, b]| { (a.offset + a.decompressed.size) == b.offset }),
            "chunks are not back-to-back!"
        );
        */

        let mut chunks = self.chunks.clone();

        chunks.sort_unstable_by_key(|chunk| chunk.offset);

        let ctx_clone = ctx.clone();

        let mut chunks_stream = chunks
            .into_iter()
            .map(move |chunk: ChunkDownload| {
                let ctx = ctx_clone.clone();
                async move {
                    let res = chunk.download(&ctx, 5).await;
                    (chunk, res)
                }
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

    #[tracing::instrument(level = Level::ERROR, err, skip(self, ctx), fields(url = self.url))]
    async fn download(
        &self,
        ctx: &DownloadContext,
        retries_count: usize,
    ) -> Result<(ChunkBody, OwnedSemaphorePermit), DownloadError> {
        let download_permit = ctx
            .chunk_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore has been closed");

        let buffer_permit = ctx
            .buffer_semaphore
            .clone()
            .acquire_many_owned(self.download_size() as u32)
            .await
            .expect("semaphore has been closed");

        let res = with_retries(|| self.clone().try_download(ctx), retries_count).await;
        drop(download_permit);

        res.map(|body| (body, buffer_permit))
    }

    async fn try_download(self, ctx: &DownloadContext) -> Result<ChunkBody, DownloadError> {
        let ctx = ctx.clone();
        let Self {
            url,
            decompressed,
            compressed,
            ..
        } = self;

        let download_span = tracing::error_span!("ChunkDownload::download", url);

        tokio::spawn(
            async move {
                let response = ctx.client.get(url).send().await?.error_for_status()?;
                let expected_size = compressed.as_ref().unwrap_or(&decompressed).size;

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

                let chunk_body = response.bytes().await?;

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
