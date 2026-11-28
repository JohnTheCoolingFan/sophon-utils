use std::{io::Cursor, sync::Arc};

use async_compression::tokio::bufread::ZstdDecoder;
use bytes::Bytes;
use tokio::{io::BufReader, sync::OwnedSemaphorePermit};
use tokio_util::either::Either;
use tracing::{Instrument, Level};

use crate::{
    SizeAndHash,
    api::protos::SophonManifestAssetChunk,
    downloader::{DownloadError, SophonDownloader},
    utils::{attempts::with_retries, hashing::FailedCheck},
};

impl SophonManifestAssetChunk {
    pub(crate) fn chunk_download(&self, downloader: &Arc<SophonDownloader>) -> ChunkDownload {
        let chunk_url = downloader
            .download_info
            .chunk_download
            .download_url(&self.chunk_name);
        ChunkDownload {
            downloader: downloader.clone(),
            url: chunk_url,
            offset: self.chunk_on_file_offset,
            decompressed: SizeAndHash {
                size: self.chunk_size_decompressed,
                md5: self.chunk_decompressed_hash_md5.clone(),
            },
            compressed: downloader.is_compressed().then(|| SizeAndHash {
                size: self.chunk_size,
                md5: self.chunk_compressed_hash_md5.clone(),
            }),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ChunkDownload {
    pub(crate) downloader: Arc<SophonDownloader>,
    pub(crate) url: String,
    pub(crate) offset: u64,
    pub(crate) decompressed: SizeAndHash,
    pub(crate) compressed: Option<SizeAndHash>,
}

impl std::fmt::Debug for ChunkDownload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkDownload")
            .field("url", &self.url)
            .field("offset", &self.offset)
            .field("decompressed", &self.decompressed)
            .field("compressed", &self.compressed)
            .finish_non_exhaustive()
    }
}

type ChunkBody = Either<Bytes, BufReader<ZstdDecoder<Cursor<Bytes>>>>;

impl ChunkDownload {
    pub(crate) fn download_size(&self) -> u64 {
        self.compressed.as_ref().unwrap_or(&self.decompressed).size
    }

    pub(crate) fn download_hash(&self) -> &str {
        &self.compressed.as_ref().unwrap_or(&self.decompressed).md5
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self), fields(url = self.url))]
    pub(crate) async fn download(
        &self,
    ) -> Result<(ChunkBody, OwnedSemaphorePermit), DownloadError> {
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

        let download_span = tracing::error_span!("ChunkDownload::try_download", url = self.url);

        tokio::spawn(
            async move {
                let response = client.get(&self.url).send().await?.error_for_status()?;
                let expected_size = self.download_size();

                if verification.verify_size() {
                    if let Some(content_length) = response.content_length() {
                        if content_length != expected_size {
                            return Err(DownloadError::ChunkCheckFailed(FailedCheck::WrongSize {
                                expected: expected_size,
                                got: content_length,
                            }));
                        }
                    } else {
                        tracing::warn!("No content length on the response!");
                    }
                }

                let chunk_body = response.bytes().await?;

                if let Some(check_fail) = verification
                    .check_bytes(chunk_body.clone(), expected_size, self.download_hash())
                    .await
                {
                    return Err(DownloadError::ChunkCheckFailed(check_fail));
                }

                if self.compressed.is_some() {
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
            .expect("semaphore is not closed anywhere in the code")
    }

    async fn buffer_permit(&self) -> OwnedSemaphorePermit {
        self.downloader
            .buffer_semaphore
            .clone()
            // no chunk is ever going to be over 4GiB
            .acquire_many_owned(self.download_size() as u32)
            .await
            .expect("semaphore is not closed anywhere in the code")
    }
}
