use thiserror::Error;

use crate::{
    prettify_bytes,
    utils::{free_space::FreeSpaceError, hashing::FailedCheck},
};

#[derive(Debug, Error)]
pub enum UpdateError {
    #[error("Request error: {0}")]
    Request(#[from] reqwest::Error),

    #[error("I/O error {0}")]
    Io(#[source] std::io::Error),

    #[error("Invalid response size: expected {expected}, got {got}")]
    ResponseLength { expected: u64, got: u64 },

    #[error("Patched file was invalid: {0}")]
    FileCheckFailed(FailedCheck),

    #[error("Downloaded patch file was invalid: {0}")]
    PatchCheckFailed(FailedCheck),

    #[error("Unused file is invalid: {0}")]
    UnusedInvalid(FailedCheck),

    #[error("No viable patch opton for an asset")]
    NoPatchOption,

    #[error("No patch function set")]
    NoPatchFunction,

    #[error("Predownload dir is not set")]
    PredownloadDirUnset,

    #[error("Not enough free space, {req_human} is required, {avl_human} is available", req_human = prettify_bytes(*required), avl_human = prettify_bytes(*required))]
    FreeSpaceUnavailable { required: u64, available: u64 },
}

// Some parts wrap reqwest errors using [`std::io::Error::other`] so handle that here
impl From<std::io::Error> for UpdateError {
    fn from(err: std::io::Error) -> Self {
        match err.downcast::<reqwest::Error>() {
            Ok(err) => Self::Request(err),
            Err(err) => Self::Io(err),
        }
    }
}

impl From<FreeSpaceError> for UpdateError {
    fn from(value: FreeSpaceError) -> Self {
        match value {
            FreeSpaceError::NotEnough {
                required,
                available,
            } => Self::FreeSpaceUnavailable {
                required,
                available,
            },
            FreeSpaceError::Io(err) => err.into(),
        }
    }
}
