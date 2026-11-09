use thiserror::Error;

use crate::utils::hashing::FailedCheck;

#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("Request error: {0}")]
    Request(#[from] reqwest::Error),

    #[error("I/O error {0}")]
    Io(#[source] std::io::Error),

    #[error("Chunk verification failed: {0}")]
    ChunkCheckFailed(FailedCheck),

    #[error("Downloaded file was invalid: {0}")]
    FileCheckFailed(FailedCheck),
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
