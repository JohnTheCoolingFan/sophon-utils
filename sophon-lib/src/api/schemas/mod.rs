use serde::{Deserialize, Serialize};
use sophon_diff::SophonDiff;
use sophon_manifests::SophonDownloadInfo;

use crate::api::ApiError;

pub mod game_branches;
pub mod game_configs;
pub mod game_scan_info;
pub mod package;
pub mod sophon_diff;
pub mod sophon_manifests;

/// Deserialization helper for handling the additional error reporting layer in the API
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    retcode: i16,
    message: String,
    data: Option<T>,
}

impl<T> ApiResponse<T> {
    pub fn get(self) -> Result<T, ApiError> {
        match self.data {
            Some(val) => Ok(val),
            None => Err(ApiError::ApiError {
                retcode: self.retcode,
                message: self.message,
            }),
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadOrDiff {
    Download(SophonDownloadInfo),
    Patch(SophonDiff),
}
