//! Utilities for independently handling newfiles that are just HDIFFs but don't actually need much
//! parsing

use std::path::Path;

use async_compression::tokio::bufread::ZstdDecoder;
use futures::future::OptionFuture;
use tokio::{
    fs::File,
    io::{AsyncBufRead, AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt},
};

/// Attempt to extract newfile from the hdiff, returning:
/// - `Ok(Some(()))` if the file is an hdiff
/// - `Ok(None)` if the file is not an hdiff
/// - `Err` if any other errors occur in the process
pub async fn try_new_file_hdiff<R>(
    file_length: u64,
    hdiff_file: &mut R,
    tmp_path: &Path,
) -> std::io::Result<Option<()>>
where
    R: AsyncBufRead,
    R: AsyncSeek,
    R: Unpin,
{
    OptionFuture::from(
        parse_hdiff(hdiff_file)
            .await
            .ok()
            .map(|(is_compressed, inner_size)| {
                new_file_hdiff(
                    is_compressed,
                    file_length - inner_size,
                    inner_size,
                    hdiff_file,
                    tmp_path,
                )
            }),
    )
    .await
    .transpose()
}

/// Extract the newfile from an hdiff (which was previously parsed via [`parse_hdiff`])
pub async fn new_file_hdiff<R>(
    is_compressed: bool,
    offset: u64,
    inner_size: u64,
    hdiff_file: &mut R,
    tmp_path: &Path,
) -> std::io::Result<()>
where
    R: AsyncBufRead,
    R: AsyncSeek,
    R: Unpin,
{
    tracing::debug!("Using weird hdiff workaround");
    hdiff_file.seek(std::io::SeekFrom::Start(offset)).await?;
    let mut out_tmp_file = File::create(tmp_path).await?;
    out_tmp_file.set_len(inner_size).await?;
    if is_compressed {
        let mut decoder = ZstdDecoder::new(hdiff_file);
        tokio::io::copy(&mut decoder, &mut out_tmp_file).await?;
    } else {
        tokio::io::copy(hdiff_file, &mut out_tmp_file).await?;
    }
    Ok(())
}

/// Returns whether the file is compressed and how many last bytes the file takes, or an error if
/// the file is not an hdiff or there's an issue reading the file
pub async fn parse_hdiff<R: AsyncRead + Unpin>(reader: &mut R) -> std::io::Result<(bool, u64)> {
    let mut buf = [0_u8; 128];
    reader.read_exact(&mut buf).await?;
    let buf = buf;
    if !buf.starts_with(b"HDIFF13") {
        return Err(std::io::Error::other(
            "Invalid HDIFF, file does not start with HDIFF13",
        ));
    }
    let header_start = buf
        .iter()
        .enumerate()
        .find(|(_, b)| **b == 0)
        .ok_or(std::io::Error::other(
            "Invalid HDIFF, 0x0 not found within first 128 bytes",
        ))?
        .0;
    let varints = buf[header_start..].split_inclusive(|byte| (byte & 0b10000000) == 0);
    let mut varints = varints.skip(10);
    let new_data_diff_size =
        varints
            .next()
            .map(parse_varint_single)
            .ok_or(std::io::Error::other(
                "Invalid HDIFF: new_data_diff_size field missing",
            ))?;
    let compressed_new_data_diff_size =
        varints
            .next()
            .map(parse_varint_single)
            .ok_or(std::io::Error::other(
                "Invalid HDIFF: compressed_new_data_diff_size field missing",
            ))?;
    if compressed_new_data_diff_size == 0 {
        Ok((false, new_data_diff_size))
    } else {
        Ok((true, compressed_new_data_diff_size))
    }
}

fn parse_varint_single(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .map(|byte| byte & 0b01111111)
        .fold(0, |acc, byte| (acc << 7) | (byte as u64))
}
