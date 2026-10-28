use std::error::Error;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ApiError {
    /// Error reported via [`retcode`](crate::api::schemas::ApiResponse) and not an HTTP status code
    /// (despite success being indicated via the number "200")
    #[error("API responded with an error: \"{message}\" ({retcode})")]
    ApiError { retcode: i16, message: String },

    // reference for the expect message: https://github.com/seanmonstar/reqwest/blob/8e1c8061e5dd936762dcef08a64ef2cff584b295/src/async_impl/response.rs#L272
    /// A request error where [`source`](std::error::Error::source) is guaranteed to be
    /// [`serde_json::Error`]
    #[error("Request JSON parsing error: {error} for url {url}", error = self.json_error().expect("Self is RequestJson"), url = self.url().expect("Self is RequestJson"))]
    RequestJson(#[source] reqwest::Error),

    /// Generic request error
    #[error("Request error: {0}")]
    Request(#[source] reqwest::Error),

    #[error("Error decoding the protobuf payload: {0}")]
    Protobuf(#[from] prost::DecodeError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<reqwest::Error> for ApiError {
    fn from(error: reqwest::Error) -> Self {
        if error.is_decode() {
            if Self::reqwest_json(&error).is_some() {
                return Self::RequestJson(error);
            }
        }

        Self::Request(error)
    }
}

impl ApiError {
    fn reqwest_json(rqw_error: &reqwest::Error) -> Option<&serde_json::Error> {
        rqw_error
            .source()
            .map(|soruce| soruce.downcast_ref::<serde_json::Error>())
            .flatten()
    }

    fn json_error(&self) -> Option<&serde_json::Error> {
        match self {
            Self::RequestJson(error) => Self::reqwest_json(error),
            _ => None,
        }
    }

    fn url(&self) -> Option<&reqwest::Url> {
        match self {
            Self::RequestJson(error) | Self::Request(error) => error.url(),
            _ => None,
        }
    }
}
