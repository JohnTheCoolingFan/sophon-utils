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

pub async fn check_file_async(
    file_path: &Path,
    expected_size: u64,
    expected_md5: Option<&str>,
) -> std::io::Result<bool> {
    let report = check_file_async_report(file_path, Some(expected_size), expected_md5).await?;

    Ok(report
        .inspect(|report| {
            tracing::warn!(?report, "File was not valid");
        })
        .is_none())
}

#[tracing::instrument(level = Level::ERROR, err)]
pub async fn check_file_async_report(
    path: &Path,
    expected_size: Option<u64>,
    expected_hash: Option<&str>,
) -> std::io::Result<Option<FileCheckReport>> {
    let metadata = match tokio::fs::metadata(path).await {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Some(FileCheckReport::Missing));
        }
        Err(err) => return Err(err),
        Ok(meta) => meta,
    };

    if let Some(expected_size) = expected_size {
        let file_size = metadata.len();
        if file_size != expected_size {
            return Ok(Some(FileCheckReport::WrongSize {
                expected: expected_size,
                got: file_size,
            }));
        }
    }

    if let Some(expected_hash) = expected_hash {
        let file_path_owned = path.to_owned();
        let file_hash =
            tokio::task::spawn_blocking(move || crate::file_md5_hash_str(file_path_owned))
                .await
                .expect("hashing panicked")?;

        if expected_hash != file_hash.as_str() {
            return Ok(Some(FileCheckReport::WrongHash {
                expected: expected_hash.to_owned().into_boxed_str(),
                got: file_hash.into_boxed_str(),
            }));
        }
    }

    Ok(None)
}

#[derive(Debug, Clone)]
pub enum FileCheckReport {
    /// Asset is missing
    Missing,
    /// Asset has the wrong size
    WrongSize { expected: u64, got: u64 },
    /// Asset has the right size, but wrong hash
    WrongHash { expected: Box<str>, got: Box<str> },
}

pub fn file_region_hash_md5(file: &mut File, offset: u64, length: u64) -> std::io::Result<String> {
    file.seek(SeekFrom::Start(offset))?;

    let mut region_reader = BufReader::new(file.take(length));
    let mut hasher = IoWrapper(Md5::new());

    std::io::copy(&mut region_reader, &mut hasher)?;

    let digest = hasher.0.finalize();
    Ok(format!("{:x}", HexDisplay(&digest)))
}
