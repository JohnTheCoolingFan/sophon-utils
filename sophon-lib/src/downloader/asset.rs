use std::{
    io::SeekFrom,
    path::{Path, PathBuf},
    sync::Arc,
};

use futures::{FutureExt, StreamExt, stream::FuturesOrdered};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
};
use tokio_util::either::Either;
use tracing::Level;

use super::DownloadError;
use crate::{
    VerificationLevel,
    api::{
        protos::{SophonManifestAssetProperty, SophonManifestProto},
        schemas::download_info::ComponentDownloadInfo,
    },
    downloader::{SophonDownloader, chunk::ChunkDownload, progress::ProgressCounter},
    utils::{attempts::with_retries, hashing::check_file},
};

impl ComponentDownloadInfo {
    pub(crate) fn asset_downloads(
        &self,
        downloader: &Arc<SophonDownloader>,
        manifest: &SophonManifestProto,
        game_dir: &Path,
    ) -> impl Iterator<Item = AssetDownload> {
        manifest
            .assets
            .iter()
            .map(|asset| asset.asset_download(downloader, self, game_dir))
    }
}

impl SophonManifestAssetProperty {
    pub(crate) fn asset_download(
        &self,
        downloader: &Arc<SophonDownloader>,
        download_info: &ComponentDownloadInfo,
        game_dir: &Path,
    ) -> AssetDownload {
        let target_path = game_dir.join(&self.asset_name);
        let chunks = self
            .asset_chunks
            .iter()
            .map(|chunk| chunk.chunk_download(download_info, downloader))
            .collect();

        AssetDownload {
            target_path,
            chunks,
            size: self.asset_size,
            md5: self.asset_hash_md5.clone(),
            verification: downloader.settings.file_verification,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AssetDownload {
    pub(crate) target_path: PathBuf,
    pub(crate) chunks: Vec<ChunkDownload>,
    pub(crate) size: u64,
    pub(crate) md5: String,
    pub(crate) verification: VerificationLevel,
}

impl AssetDownload {
    fn temp_path(&self) -> PathBuf {
        self.target_path.with_added_extension("tmp")
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self, retries_count, counter), fields(file = ?self.target_path))]
    pub(crate) async fn download(
        self,
        retries_count: usize,
        counter: ProgressCounter,
    ) -> Result<(), DownloadError> {
        let parent_dir = self
            .target_path
            .parent()
            .expect("self.target_path cannot be a path that terminates in a root or prefix or be an empty string");
        tokio::fs::create_dir_all(&parent_dir).await?;

        let res = with_retries(
            || {
                tokio::spawn(self.clone().try_download(counter.clone()))
                    .map(|res| res.expect("task panicked!"))
            },
            retries_count,
        )
        .await;

        res.inspect(|_| counter.file_downloaded())
    }

    pub(crate) async fn try_download(self, counter: ProgressCounter) -> Result<(), DownloadError> {
        let tmp_path = self.temp_path();

        match self.target_path.try_exists() {
            Ok(true) => {
                // check if file is ok and then remove tmp file if it exists too
                //
                // verification level is ignored since this is an unexpected case
                if check_file(&self.target_path, self.size, Some(&self.md5)).await? {
                    tracing::info!("File is already downloaded, skipping");

                    match std::fs::remove_file(&tmp_path) {
                        Err(ioerr) if ioerr.kind() != std::io::ErrorKind::NotFound => {
                            tracing::error!(%ioerr, "Failed to remove tmp file");
                            return Err(ioerr.into());
                        }
                        _ => {}
                    }

                    let total_size = self.chunks.iter().map(|chunk| chunk.download_size()).sum();

                    counter.chunk_downloaded(total_size);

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
                if check_file(&tmp_path, self.size, Some(&self.md5)).await? {
                    tracing::info!(
                        "Temporary file is already downloaded and passed the check, skipping download"
                    );
                    tokio::fs::rename(&tmp_path, &self.target_path).await?;

                    return Ok(());
                } else {
                    File::create(&tmp_path).await?
                }
            }
            Err(err) => return Err(err.into()),
        };

        self.download_into(tmp_file, counter).await?;

        if let Some(verify_fail) = self
            .verification
            .check_file(&tmp_path, self.size, &self.md5)
            .await?
        {
            return Err(DownloadError::FileCheckFailed(verify_fail));
        } else {
            tokio::fs::rename(&tmp_path, self.target_path).await?
        }

        Ok(())
    }

    async fn download_into(
        &self,
        mut file: File,
        counter: ProgressCounter,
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
                        counter.chunk_downloaded(chunk_size);
                    }
                    Err(err) => {
                        counter.chunk_revert(downloaded);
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
}
