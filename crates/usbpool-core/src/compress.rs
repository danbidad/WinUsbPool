use std::borrow::Cow;

use crate::config::{extension, CompressionCodec};
use crate::{PoolError, Result};

pub(crate) const INITIAL_REPROBE_INTERVAL: u32 = 4;
pub(crate) const MAX_REPROBE_INTERVAL: u32 = 64;
pub(crate) const CONSECUTIVE_FAILURE_LIMIT: u8 = 4;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CompressAdaptiveState {
    pub consecutive_failures: u8,
    pub skipped_since_probe: u32,
    pub probe_interval: u32,
}

impl CompressAdaptiveState {
    pub(crate) fn from_persisted_skip(persisted_skip: bool) -> Self {
        if persisted_skip {
            Self {
                consecutive_failures: CONSECUTIVE_FAILURE_LIMIT,
                skipped_since_probe: 0,
                probe_interval: INITIAL_REPROBE_INTERVAL,
            }
        } else {
            Self::default()
        }
    }

    pub(crate) fn in_backoff(&self) -> bool {
        self.probe_interval > 0
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct AdaptiveEncodeOutcome {
    pub entered_backoff: bool,
    pub recovered_from_backoff: bool,
    pub attempted_compression: bool,
    pub skipped_by_policy: bool,
}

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

pub(crate) fn encode<'a>(
    data: &'a [u8],
    codec: CompressionCodec,
    level: i32,
    skip: bool,
    failures: &mut u8,
) -> Result<(StoredCodec, std::borrow::Cow<'a, [u8]>)> {
    if data.iter().all(|&byte| byte == 0) {
        // This stripe never attempted compression, so keep the current streak.
        return Ok((StoredCodec::Zero, Cow::Borrowed(&[])));
    }
    encode_nonzero(data, codec, level, skip, failures)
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

pub(crate) fn encode_adaptive<'a>(
    data: &'a [u8],
    codec: CompressionCodec,
    level: i32,
    extension_skip: bool,
    state: &mut CompressAdaptiveState,
) -> Result<(StoredCodec, Cow<'a, [u8]>, AdaptiveEncodeOutcome)> {
    let mut outcome = AdaptiveEncodeOutcome::default();
    if data.iter().all(|&byte| byte == 0) {
        return Ok((StoredCodec::Zero, Cow::Borrowed(&[]), outcome));
    }

    let raw = Cow::Borrowed(data);
    let in_backoff = state.in_backoff();
    let (codec, compressed) = match codec {
        _ if extension_skip => {
            outcome.skipped_by_policy = true;
            return Ok((StoredCodec::Raw, raw, outcome));
        }
        CompressionCodec::None => return Ok((StoredCodec::Raw, raw, outcome)),
        _ if in_backoff && state.skipped_since_probe + 1 < state.probe_interval => {
            state.skipped_since_probe += 1;
            outcome.skipped_by_policy = true;
            return Ok((StoredCodec::Raw, raw, outcome));
        }
        CompressionCodec::Lz4 => (StoredCodec::Lz4, lz4_flex::block::compress(data)),
        CompressionCodec::Zstd => (StoredCodec::Zstd, zstd::bulk::compress(data, level)?),
    };
    outcome.attempted_compression = true;

    if compressed.len() as u128 * 100 < data.len() as u128 * 92 {
        if in_backoff {
            *state = CompressAdaptiveState::default();
            outcome.recovered_from_backoff = true;
        } else {
            state.consecutive_failures = 0;
        }
        return Ok((codec, Cow::Owned(compressed), outcome));
    }

    if in_backoff {
        state.skipped_since_probe = 0;
        state.probe_interval = (state.probe_interval * 2).min(MAX_REPROBE_INTERVAL);
    } else {
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        if state.consecutive_failures >= CONSECUTIVE_FAILURE_LIMIT {
            state.probe_interval = INITIAL_REPROBE_INTERVAL;
            state.skipped_since_probe = 0;
            outcome.entered_backoff = true;
        }
    }
    Ok((StoredCodec::Raw, raw, outcome))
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

#[cfg(test)]
mod tests {
    use super::*;

    const TOO_SHORT_TO_COMPRESS: &[u8] = &[1];
    const ATTEMPTED: AdaptiveEncodeOutcome = AdaptiveEncodeOutcome {
        attempted_compression: true,
        entered_backoff: false,
        recovered_from_backoff: false,
        skipped_by_policy: false,
    };
    const SKIPPED: AdaptiveEncodeOutcome = AdaptiveEncodeOutcome {
        attempted_compression: false,
        entered_backoff: false,
        recovered_from_backoff: false,
        skipped_by_policy: true,
    };

    #[test]
    fn four_consecutive_failures_enter_backoff() {
        let mut state = CompressAdaptiveState::default();
        for expected_failures in 1..=4 {
            let (codec, stored, outcome) = encode_adaptive(
                TOO_SHORT_TO_COMPRESS,
                CompressionCodec::Lz4,
                0,
                false,
                &mut state,
            )
            .unwrap();
            assert_eq!(codec, StoredCodec::Raw);
            assert!(matches!(stored, Cow::Borrowed(bytes) if bytes == TOO_SHORT_TO_COMPRESS));
            assert_eq!(state.consecutive_failures, expected_failures);
            assert_eq!(state.skipped_since_probe, 0);
            assert_eq!(state.in_backoff(), expected_failures == 4);
            assert_eq!(
                outcome,
                AdaptiveEncodeOutcome {
                    entered_backoff: expected_failures == 4,
                    ..ATTEMPTED
                }
            );
        }
        assert_eq!(state.probe_interval, INITIAL_REPROBE_INTERVAL);
    }

    #[test]
    fn failed_probes_double_interval_up_to_cap() {
        let mut state = CompressAdaptiveState::from_persisted_skip(true);
        for (interval, next_interval) in [(4, 8), (8, 16), (16, 32), (32, 64), (64, 64)] {
            assert_eq!(state.probe_interval, interval);
            for stripe in 1..=interval {
                let (codec, stored, outcome) = encode_adaptive(
                    TOO_SHORT_TO_COMPRESS,
                    CompressionCodec::Lz4,
                    0,
                    false,
                    &mut state,
                )
                .unwrap();
                assert_eq!(codec, StoredCodec::Raw);
                assert!(matches!(stored, Cow::Borrowed(bytes) if bytes == TOO_SHORT_TO_COMPRESS));
                assert_eq!(state.consecutive_failures, 4);
                if stripe == interval {
                    assert_eq!(outcome, ATTEMPTED);
                    assert_eq!(state.skipped_since_probe, 0);
                    assert_eq!(state.probe_interval, next_interval);
                } else {
                    assert_eq!(outcome, SKIPPED);
                    assert_eq!(state.skipped_since_probe, stripe);
                    assert_eq!(state.probe_interval, interval);
                }
            }
        }
    }

    #[test]
    fn compressible_probe_recovers_normal_mode() {
        let mut state = CompressAdaptiveState::from_persisted_skip(true);
        let repeated = [9; 4096];
        for _ in 1..INITIAL_REPROBE_INTERVAL {
            let (codec, stored, outcome) =
                encode_adaptive(&repeated, CompressionCodec::Zstd, 1, false, &mut state).unwrap();
            assert_eq!(codec, StoredCodec::Raw);
            assert!(matches!(stored, Cow::Borrowed(bytes) if bytes == repeated));
            assert_eq!(outcome, SKIPPED);
        }

        let (codec, stored, outcome) =
            encode_adaptive(&repeated, CompressionCodec::Zstd, 1, false, &mut state).unwrap();
        assert_eq!(codec, StoredCodec::Zstd);
        assert!(matches!(stored, Cow::Owned(_)));
        assert_eq!(
            outcome,
            AdaptiveEncodeOutcome {
                recovered_from_backoff: true,
                ..ATTEMPTED
            }
        );
        assert_eq!(state, CompressAdaptiveState::default());

        let mut decoded = [0; 4096];
        decompress_stripe(codec, &stored, repeated.len(), &mut decoded).unwrap();
        assert_eq!(decoded, repeated);

        let (codec, _, outcome) =
            encode_adaptive(&repeated, CompressionCodec::Zstd, 1, false, &mut state).unwrap();
        assert_eq!(codec, StoredCodec::Zstd);
        assert_eq!(outcome, ATTEMPTED);
        assert_eq!(state, CompressAdaptiveState::default());
    }

    #[test]
    fn normal_mode_success_resets_failure_streak() {
        let mut state = CompressAdaptiveState {
            consecutive_failures: 3,
            ..CompressAdaptiveState::default()
        };
        let repeated = [9; 4096];
        let (codec, stored, outcome) =
            encode_adaptive(&repeated, CompressionCodec::Lz4, 0, false, &mut state).unwrap();
        assert_eq!(codec, StoredCodec::Lz4);
        assert_eq!(outcome, ATTEMPTED);
        assert_eq!(state, CompressAdaptiveState::default());

        let mut decoded = [0; 4096];
        decompress_stripe(codec, &stored, repeated.len(), &mut decoded).unwrap();
        assert_eq!(decoded, repeated);
    }

    #[test]
    fn zero_stripes_preserve_state() {
        let zero = [0; 4096];
        for initial_state in [
            CompressAdaptiveState {
                consecutive_failures: 3,
                ..CompressAdaptiveState::default()
            },
            CompressAdaptiveState {
                skipped_since_probe: INITIAL_REPROBE_INTERVAL - 1,
                ..CompressAdaptiveState::from_persisted_skip(true)
            },
        ] {
            let mut state = initial_state;
            for data in [&zero[..], &[]] {
                for (codec, extension_skip) in [
                    (CompressionCodec::Lz4, false),
                    (CompressionCodec::None, true),
                ] {
                    let (codec, stored, outcome) =
                        encode_adaptive(data, codec, 0, extension_skip, &mut state).unwrap();
                    assert_eq!(codec, StoredCodec::Zero);
                    assert!(matches!(stored, Cow::Borrowed([])));
                    assert_eq!(outcome, AdaptiveEncodeOutcome::default());
                    assert_eq!(state, initial_state);
                }
            }
        }
    }

    #[test]
    fn compressed_extension_always_skips_compression() {
        let extension_skip = compressed_extension("archive.ZIP");
        assert!(extension_skip);
        assert!(!compressed_extension("notes.txt"));

        let repeated = [9; 4096];
        for initial_state in [
            CompressAdaptiveState::default(),
            CompressAdaptiveState {
                consecutive_failures: 4,
                skipped_since_probe: MAX_REPROBE_INTERVAL - 1,
                probe_interval: MAX_REPROBE_INTERVAL,
            },
        ] {
            let mut state = initial_state;
            for _ in 0..=MAX_REPROBE_INTERVAL {
                let (codec, stored, outcome) = encode_adaptive(
                    &repeated,
                    CompressionCodec::Lz4,
                    0,
                    extension_skip,
                    &mut state,
                )
                .unwrap();
                assert_eq!(codec, StoredCodec::Raw);
                assert!(matches!(stored, Cow::Borrowed(bytes) if bytes == repeated));
                assert_eq!(outcome, SKIPPED);
                assert_eq!(state, initial_state);
            }
        }
    }

    #[test]
    fn disabled_codec_preserves_state_and_reports_extension_policy() {
        let initial_state = CompressAdaptiveState {
            skipped_since_probe: INITIAL_REPROBE_INTERVAL - 1,
            ..CompressAdaptiveState::from_persisted_skip(true)
        };
        let mut state = initial_state;
        let repeated = [9; 4096];
        for (extension_skip, expected) in
            [(false, AdaptiveEncodeOutcome::default()), (true, SKIPPED)]
        {
            let (codec, stored, outcome) = encode_adaptive(
                &repeated,
                CompressionCodec::None,
                0,
                extension_skip,
                &mut state,
            )
            .unwrap();
            assert_eq!(codec, StoredCodec::Raw);
            assert!(matches!(stored, Cow::Borrowed(bytes) if bytes == repeated));
            assert_eq!(outcome, expected);
            assert_eq!(state, initial_state);
        }
    }

    #[test]
    fn persisted_skip_restores_initial_backoff() {
        assert_eq!(
            CompressAdaptiveState::from_persisted_skip(false),
            CompressAdaptiveState::default()
        );
        assert_eq!(
            CompressAdaptiveState::from_persisted_skip(true),
            CompressAdaptiveState {
                consecutive_failures: 4,
                skipped_since_probe: 0,
                probe_interval: 4,
            }
        );
    }
}
