use std::path::Path;

use thiserror::Error;

use crate::prettify_bytes;

#[derive(Error, Debug)]
pub(crate) enum FreeSpaceError {
    #[error("Not enough free space, {req_human} is required, {avl_human} is available", req_human = prettify_bytes(*required), avl_human = prettify_bytes(*required))]
    NotEnough { required: u64, available: u64 },

    #[error("IO Error {0}")]
    Io(#[from] std::io::Error),
}

/// The second tuple field is the size of a completed file (downloaded or patched).
pub(crate) fn check_free_space<I, P>(path: &Path, paths_iter: I) -> Result<(), FreeSpaceError>
where
    I: Iterator<Item = (P, u64)>,
    P: AsRef<Path>,
{
    // Look through the files that would be created/changed, and add up the difference from the
    // final state (no matter if the file is correct or not, it's already allocated so doesn't
    // matter)
    let required = paths_iter
        .map(|(asset_path, asset_size)| {
            let asset_path = asset_path.as_ref();
            match asset_path.metadata() {
                Ok(meta) => Ok(asset_size.saturating_sub(meta.len())),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(asset_size),
                Err(err) => Err(err),
            }
        })
        .try_fold(0, |acc, size| Ok::<_, std::io::Error>(acc + size?))?;

    let available = fs2::available_space(path)?;

    if required > available {
        Err(FreeSpaceError::NotEnough {
            required,
            available,
        })
    } else {
        Ok(())
    }
}
