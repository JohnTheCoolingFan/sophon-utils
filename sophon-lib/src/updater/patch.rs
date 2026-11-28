use std::{range::RangeInclusive, sync::Arc};

use bytes::Bytes;
use reqwest::header::RANGE;
use tokio::sync::OwnedSemaphorePermit;
use tracing::{Instrument, Level};

use crate::{
    api::protos::SophonPatchAssetChunk,
    updater::{SophonUpdater, UpdateError},
    utils::attempts::with_retries,
};

impl SophonPatchAssetChunk {
    pub(crate) fn patch_download(&self, updater: &Arc<SophonUpdater>) -> PatchDownload {
        let url = format!(
            "{}{}/{}",
            updater.diff.diff_download.url_prefix,
            updater.diff.diff_download.url_suffix,
            self.patch_name
        );
        let range = self.patch_offset..=(self.patch_offset + self.patch_length - 1);

        PatchDownload {
            url,
            range: range.into(),
            updater: updater.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct PatchDownload {
    updater: Arc<SophonUpdater>,
    url: String,
    pub(crate) range: RangeInclusive<u64>,
}

impl std::fmt::Debug for PatchDownload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PatchDownload")
            .field("url", &self.url)
            .field("range", &self.range)
            .finish_non_exhaustive()
    }
}

impl PatchDownload {
    pub(crate) fn download_size(&self) -> u64 {
        self.range.last - self.range.start + 1
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self), fields(url = self.url))]
    pub(crate) async fn download(&self) -> Result<(Bytes, OwnedSemaphorePermit), UpdateError> {
        let download_permit = self.download_permit().await;
        let buffer_permit = self.buffer_permit().await;

        let res = with_retries(
            || self.clone().try_download(),
            self.updater.settings.download_retries,
        )
        .await;
        drop(download_permit);

        res.map(|body| (body, buffer_permit))
    }

    async fn try_download(self) -> Result<Bytes, UpdateError> {
        let client = self.updater.client.clone();

        let download_span = tracing::error_span!("PatchDownload::try_download", url = self.url);

        tokio::spawn(
            async move {
                let response = client
                    .get(&self.url)
                    .header(
                        RANGE,
                        format!("bytes={}-{}", self.range.start, self.range.last),
                    )
                    .send()
                    .await?
                    .error_for_status()?;
                let expected_size = self.download_size();

                if let Some(content_length) = response.content_length() {
                    if content_length != expected_size {
                        return Err(UpdateError::ResponseLength {
                            expected: expected_size,
                            got: content_length,
                        });
                    }
                } else {
                    tracing::warn!("No content length on the response!")
                }

                let patch_body = response.bytes().await?;

                if patch_body.len() as u64 != expected_size {
                    return Err(UpdateError::ResponseLength {
                        expected: expected_size,
                        got: patch_body.len() as u64,
                    });
                }

                Ok(patch_body)
            }
            .instrument(download_span),
        )
        .await
        .expect("task panicked!")
    }

    async fn download_permit(&self) -> OwnedSemaphorePermit {
        self.updater
            .download_semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore has been closed")
    }

    async fn buffer_permit(&self) -> OwnedSemaphorePermit {
        self.updater
            .buffer_semaphore
            .clone()
            // no patch is ever going to be over 4GiB
            .acquire_many_owned(self.download_size() as u32)
            .await
            .expect("semaphore has been closed")
    }
}
