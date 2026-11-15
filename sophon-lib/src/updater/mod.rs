mod patch;
mod progress;
mod settings;

use std::path::PathBuf;

pub use progress::Message;
pub use settings::{PatchFn, SophonUpdaterSettings};

#[derive(Debug, Clone)]
pub struct PatchArgs {
    pub input: PathBuf,
    pub output: PathBuf,
    pub patch: PathBuf,
}
