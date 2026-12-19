use std::borrow::Cow;

use crate::config::{extension, CompressionCodec};
use crate::{PoolError, Result};

pub(crate) const CONSECUTIVE_FAILURE_LIMIT: u8 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum StoredCodec {
    Raw = 0,
    Lz4 = 1,
    Zstd = 2,
    Zero = 3,
}

impl TryFrom<u8> for StoredCodec {
    type Error = PoolError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Zstd),
            3 => Ok(Self::Zero),
            _ => Err(invalid_stripe()),
        }
    }
}

pub(crate) fn compressed_extension(name: &str) -> bool {
    extension(name).is_some_and(|ext| {
        matches!(
            ext.to_ascii_lowercase().as_str(),
            "mp4"
                | "mkv"
                | "avi"
                | "mov"
                | "webm"
                | "wmv"
                | "flv"
                | "m4v"
                | "mp3"
                | "aac"
                | "flac"
                | "ogg"
                | "opus"
                | "m4a"
                | "jpg"
                | "jpeg"
                | "png"
                | "webp"
                | "heic"
                | "avif"
                | "gif"
                | "zip"
                | "7z"
                | "rar"
                | "gz"
                | "tgz"
                | "xz"
                | "zst"
                | "bz2"
                | "lz4"
                | "cab"
                | "iso"
                | "docx"
                | "xlsx"
                | "pptx"
                | "apk"
                | "jar"
                | "pdf"
        )
    })
}

pub(crate) fn v5_compressed_extension(name: &str) -> bool {
    compressed_extension(name)
        || extension(name).is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "casc" | "pak" | "bnk" | "bik" | "bk2" | "upk" | "uasset"
            )
        })
}

pub(crate) fn encode_nonzero<'a>(
    data: &'a [u8],
    codec: CompressionCodec,
    level: i32,
    skip: bool,
    failures: &mut u8,
) -> Result<(StoredCodec, Cow<'a, [u8]>)> {
    let (codec, compressed) = match codec {
        _ if skip || *failures >= CONSECUTIVE_FAILURE_LIMIT => {
            return Ok((StoredCodec::Raw, Cow::Borrowed(data)))
        }
        CompressionCodec::None => return Ok((StoredCodec::Raw, Cow::Borrowed(data))),
        CompressionCodec::Lz4 => (StoredCodec::Lz4, lz4_flex::block::compress(data)),
        CompressionCodec::Zstd => (StoredCodec::Zstd, zstd::bulk::compress(data, level)?),
    };
    if compressed.len() as u128 >= data.len() as u128 * 92 / 100 {
        *failures += 1;
        Ok((StoredCodec::Raw, Cow::Borrowed(data)))
    } else {
        *failures = 0;
        Ok((codec, Cow::Owned(compressed)))
    }
}

pub fn decompress_stripe(
    codec: StoredCodec,
    compressed: &[u8],
    stripe_size: usize,
    out_buf: &mut [u8],
) -> Result<()> {
    if out_buf.len() != stripe_size {
        return Err(invalid_stripe());
    }
    let decoded =
        match codec {
            StoredCodec::Zero if compressed.is_empty() => {
                out_buf.fill(0);
                stripe_size
            }
            StoredCodec::Raw if compressed.len() == stripe_size => {
                out_buf.copy_from_slice(compressed);
                stripe_size
            }
            StoredCodec::Lz4 => lz4_flex::block::decompress_into(compressed, out_buf)
                .map_err(|_| invalid_stripe())?,
            StoredCodec::Zstd => zstd::bulk::decompress_to_buffer(compressed, out_buf)
                .map_err(|_| invalid_stripe())?,
            _ => return Err(invalid_stripe()),
        };
    if decoded != stripe_size {
        return Err(invalid_stripe());
    }
    Ok(())
}

fn invalid_stripe() -> PoolError {
    PoolError::InvalidPoolState("invalid stored stripe".into())
}
