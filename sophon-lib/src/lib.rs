use std::{num::NonZeroUsize, os::unix::fs::PermissionsExt, path::Path, time::Duration};

pub use error::SophonError;
pub use game_edition::GameEdition;
pub use reqwest;
use reqwest::{Client, ClientBuilder};

pub mod api;
pub mod error;
pub mod game_edition;
pub mod protos;
pub mod utils;

pub mod downloader;
pub mod updater;

pub mod version_detect;

pub type SortFn = Box<dyn Fn(&str, &str) -> std::cmp::Ordering + Send + Sync>;
pub type FilterFn = Box<dyn Fn(&str) -> bool + Send + Sync>;

pub fn client_builder() -> ClientBuilder {
    // Taken from sophon-tools 0.2 branch
    Client::builder()
        .user_agent(format!("sophon-tools/{}", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(20))
        .pool_idle_timeout(Duration::from_secs(180))
        .http2_keep_alive_interval(Some(Duration::from_secs(30)))
        .http2_keep_alive_timeout(Duration::from_secs(20))
}

pub fn prettify_bytes(bytes: u64) -> String {
    if bytes > 1024 * 1024 * 1024 {
        format!("{:.2} GiB", bytes as f64 / 1024.0 / 1024.0 / 1024.0)
    } else if bytes > 1024 * 1024 {
        format!("{:.2} MiB", bytes as f64 / 1024.0 / 1024.0)
    } else if bytes > 1024 {
        format!("{:.2} KiB", bytes as f64 / 1024.0)
    } else {
        format!("{:.2} B", bytes)
    }
}

fn add_user_write_permission_to_file(path: impl AsRef<Path>) -> std::io::Result<()> {
    if !path.as_ref().exists() {
        return Ok(());
    }

    let mut permissions = std::fs::metadata(&path)?.permissions();

    if permissions.readonly() {
        let perm_mode = permissions.mode();
        let user_write_mode = perm_mode | 0o200;

        permissions.set_mode(user_write_mode);

        std::fs::set_permissions(path, permissions)?;
    }

    Ok(())
}

fn ensure_parent(path: impl AsRef<Path>) -> std::io::Result<()> {
    #[allow(clippy::collapsible_if, reason = "only collapsible in Rust >= 1.88.0")]
    if let Some(parent) = path.as_ref().parent() {
        if !parent.exists() {
            std::fs::create_dir_all(parent)?;
        }
    }

    Ok(())
}

/// Divides thread count for the two pools. Element 0 is for downloading, element 1 is for
/// patching/assembling
fn divide_threads(thread_count: usize) -> Result<(NonZeroUsize, NonZeroUsize), SophonError> {
    if thread_count <= 1 {
        tracing::warn!(
            "Thread count set to 1 or less, but at least 2 are required, using 1 for each pool"
        );
        // SAFETY: 1 is not zero
        Ok(unsafe {
            (
                NonZeroUsize::new_unchecked(1),
                NonZeroUsize::new_unchecked(1),
            )
        })
    } else {
        // division rounds towards zero, leave less threads for patching/assembly
        let last = thread_count / 2;
        let first = thread_count - last;
        Ok((
            NonZeroUsize::new(first).ok_or(SophonError::InvalidThreadAmount(first))?,
            NonZeroUsize::new(last).ok_or(SophonError::InvalidThreadAmount(last))?,
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VerificationLevel {
    /// Do not perform any verification
    None,
    /// Only check the size
    SizeOnly,
    /// Check both size and hash
    SizeAndHash,
}

impl VerificationLevel {
    pub(crate) fn verify_size(self) -> bool {
        match self {
            Self::None => false,
            Self::SizeOnly | Self::SizeAndHash => true,
        }
    }

    pub(crate) fn verify_hash(self) -> bool {
        match self {
            Self::None | Self::SizeOnly => false,
            Self::SizeAndHash => true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SizeAndHash {
    pub size: u64,
    pub md5: String,
}
