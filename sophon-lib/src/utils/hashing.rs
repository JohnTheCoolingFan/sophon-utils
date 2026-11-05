use std::{
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::Path,
};

use base16ct::HexDisplay;
use digest_io::IoWrapper;
use md5::{Digest, Md5};
use tracing::Level;

pub fn md5_hash_str(data: &[u8]) -> String {
    let digest = Md5::digest(data);
    format!("{:x}", HexDisplay(&digest))
}

#[allow(dead_code)]
pub fn bytes_check_md5(data: &[u8], expected_hash: &str) -> bool {
    let computed_hash = md5_hash_str(data);

    expected_hash == computed_hash
}

// MD5 hash calculation without reading the whole file contents into RAM
pub fn file_md5_hash_str(file_path: impl AsRef<Path>) -> std::io::Result<String> {
    let mut file = BufReader::new(File::open(&file_path)?);
    let mut md5 = IoWrapper(Md5::new());

    std::io::copy(&mut file, &mut md5)?;

    let hash = md5.0.finalize();
    Ok(format!("{:x}", HexDisplay(&hash)))
}

pub fn check_file(
    file_path: impl AsRef<Path>,
    expected_size: u64,
    expected_md5: &str,
) -> std::io::Result<bool> {
    let Ok(fs_metadata) = std::fs::metadata(&file_path) else {
        return Ok(false);
    };

    let file_size = fs_metadata.len();

    if file_size != expected_size {
        return Ok(false);
    }

    let file_md5 = file_md5_hash_str(&file_path)?;

    Ok(file_md5 == expected_md5)
}

#[tracing::instrument(level = Level::ERROR, err)]
pub async fn check_file_async(
    file_path: &Path,
    expected_size: u64,
    expected_md5: Option<&str>,
) -> std::io::Result<bool> {
    let Ok(fs_metadata) = tokio::fs::metadata(file_path).await else {
        return Ok(false);
    };

    let file_size = fs_metadata.len();

    if file_size != expected_size {
        tracing::warn!(got = file_size, "File size mismatch");
        return Ok(false);
    }

    if let Some(expected_md5) = expected_md5 {
        let file_path_owned = file_path.to_owned();
        let hash = tokio::task::spawn_blocking(move || crate::file_md5_hash_str(file_path_owned))
            .await??;

        if hash != expected_md5 {
            tracing::warn!(got = hash, "File hash mismatch");
            return Ok(false);
        }
    }

    Ok(true)
}

pub fn file_region_hash_md5(file: &mut File, offset: u64, length: u64) -> std::io::Result<String> {
    file.seek(SeekFrom::Start(offset))?;

    let mut region_reader = BufReader::new(file.take(length));
    let mut hasher = IoWrapper(Md5::new());

    std::io::copy(&mut region_reader, &mut hasher)?;

    let digest = hasher.0.finalize();
    Ok(format!("{:x}", HexDisplay(&digest)))
}
