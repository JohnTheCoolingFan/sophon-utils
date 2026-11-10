use std::{
    borrow::Borrow,
    fmt::Display,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use base16ct::HexDisplay;
use digest_io::IoWrapper;
use md5::{Digest, Md5};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tracing::Level;

use crate::VerificationLevel;

pub fn md5_hash_str(data: &[u8]) -> String {
    let digest = Md5::digest(data);
    format!("{:x}", HexDisplay(&digest))
}

pub async fn bytes_md5<B>(data: B) -> String
where
    B: Borrow<[u8]> + Send + Sync + 'static,
{
    tokio::task::spawn_blocking(move || md5_hash_str(data.borrow()))
        .await
        .expect("hashing panicked")
}

pub async fn check_bytes<B>(
    data: B,
    expected_size: Option<u64>,
    expected_hash: Option<&str>,
) -> Option<FailedCheck>
where
    B: Borrow<[u8]> + Send + Sync + 'static,
{
    if let Some(expected_size) = expected_size {
        if data.borrow().len() as u64 != expected_size {
            return Some(FailedCheck::WrongSize {
                expected: expected_size,
                got: data.borrow().len() as u64,
            });
        }
    }

    if let Some(expected_hash) = expected_hash {
        let data_md5 = bytes_md5(data).await;
        if !data_md5.eq_ignore_ascii_case(expected_hash) {
            return Some(FailedCheck::WrongHash {
                expected: expected_hash.to_owned().into_boxed_str(),
                got: data_md5.into_boxed_str(),
            });
        }
    }

    None
}

// MD5 hash calculation without reading the whole file contents into RAM
pub fn file_md5_hash_str(file_path: impl AsRef<Path>) -> std::io::Result<String> {
    let mut file = BufReader::new(File::open(&file_path)?);
    let mut md5 = IoWrapper(Md5::new());

    std::io::copy(&mut file, &mut md5)?;

    let hash = md5.0.finalize();
    Ok(format!("{:x}", HexDisplay(&hash)))
}

pub async fn file_md5(file_path: PathBuf) -> std::io::Result<String> {
    tokio::task::spawn_blocking(|| file_md5_hash_str(file_path))
        .await
        .expect("hashing panicked")
}

pub fn check_file_sync(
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

pub async fn check_file(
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
) -> std::io::Result<Option<FailedCheck>> {
    let metadata = match tokio::fs::metadata(path).await {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Some(FailedCheck::Missing));
        }
        Err(err) => return Err(err),
        Ok(meta) => meta,
    };

    if let Some(expected_size) = expected_size {
        let file_size = metadata.len();
        if file_size != expected_size {
            return Ok(Some(FailedCheck::WrongSize {
                expected: expected_size,
                got: file_size,
            }));
        }
    }

    if let Some(expected_hash) = expected_hash {
        let file_hash = file_md5(path.to_owned()).await?;

        if !expected_hash.eq_ignore_ascii_case(&file_hash) {
            return Ok(Some(FailedCheck::WrongHash {
                expected: expected_hash.to_owned().into_boxed_str(),
                got: file_hash.into_boxed_str(),
            }));
        }
    }

    Ok(None)
}

pub async fn check_file_region(
    file: &mut tokio::fs::File,
    offset: u64,
    size: u64,
    expected_md5: &str,
) -> std::io::Result<Option<FailedCheck>> {
    let mut buf = vec![0u8; size as usize];
    file.seek(SeekFrom::Start(offset)).await?;
    file.read_exact(&mut buf).await?;
    let region_md5 = bytes_md5(buf).await;

    if !region_md5.eq_ignore_ascii_case(expected_md5) {
        Ok(Some(FailedCheck::WrongHash {
            expected: expected_md5.to_owned().into_boxed_str(),
            got: region_md5.into_boxed_str(),
        }))
    } else {
        Ok(None)
    }
}

impl VerificationLevel {
    /// Performs the check using [`check_file_async_report`] while only doing the checks requested
    pub async fn check_file(
        self,
        path: &Path,
        expected_size: u64,
        expected_hash: &str,
    ) -> std::io::Result<Option<FailedCheck>> {
        check_file_async_report(
            path,
            self.verify_size().then_some(expected_size),
            self.verify_hash().then_some(expected_hash),
        )
        .await
    }

    pub async fn check_bytes<B>(
        self,
        data: B,
        expected_size: u64,
        expected_hash: &str,
    ) -> Option<FailedCheck>
    where
        B: Borrow<[u8]> + Send + Sync + 'static,
    {
        check_bytes(
            data,
            self.verify_size().then_some(expected_size),
            self.verify_hash().then_some(expected_hash),
        )
        .await
    }
}

#[derive(Debug, Clone)]
pub enum FailedCheck {
    Missing,
    WrongSize { expected: u64, got: u64 },
    WrongHash { expected: Box<str>, got: Box<str> },
}

impl Display for FailedCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => f.write_str("file is missing"),
            Self::WrongSize { expected, got } => {
                write!(f, "size mismatch, expected {expected}, got {got}")
            }
            Self::WrongHash { expected, got } => {
                write!(f, "hash mismatch, expected {expected}, got {got}")
            }
        }
    }
}

pub fn file_region_hash_md5(file: &mut File, offset: u64, length: u64) -> std::io::Result<String> {
    file.seek(SeekFrom::Start(offset))?;

    let mut region_reader = BufReader::new(file.take(length));
    let mut hasher = IoWrapper(Md5::new());

    std::io::copy(&mut region_reader, &mut hasher)?;

    let digest = hasher.0.finalize();
    Ok(format!("{:x}", HexDisplay(&digest)))
}
