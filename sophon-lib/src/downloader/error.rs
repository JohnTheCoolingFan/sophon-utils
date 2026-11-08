use thiserror::Error;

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
