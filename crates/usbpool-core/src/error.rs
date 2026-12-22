use crate::config::RaidMode;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberOp {
    Open,
    Probe,
    Space,
    Read,
    Write,
    Sync,
    Directory,
    Manifest,
    Other,
}

#[derive(Debug, thiserror::Error)]
pub enum PoolError {
    #[error("write to a read-only or closed pool")]
    NotWritable,
    #[error("operation cancelled")]
    Cancelled,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid pool state: {0}")]
    InvalidPoolState(String),
    #[error("member mismatch: {0}")]
    MemberMismatch(String),
    #[error("member {member_id} {}: {source}", if *disconnected { "disconnected" } else { "I/O error" })]
    MemberIo {
        member_id: u32,
        op: MemberOp,
        disconnected: bool,
        #[source]
        source: std::io::Error,
    },
    #[error("missing member IDs {member_ids:?}")]
    MissingMembers { member_ids: Vec<u32> },
    #[error("multiple roots for member ID {member_id}")]
    DuplicateMember { member_id: u32, paths: Vec<PathBuf> },
    #[error("members {member_ids:?} failed: {detail}")]
    MemberFailures {
        member_ids: Vec<u32>,
        detail: String,
    },
    #[error("out of space: {0}")]
    OutOfSpace(String),
    #[error("entry not found")]
    NotFound,
    #[error("entry already exists")]
    AlreadyExists,
    #[error("directory is not empty")]
    NotEmpty,
    #[error("entry is not a directory")]
    NotADirectory,
    #[error("entry is a directory")]
    IsADirectory,
    #[error("invalid path")]
    InvalidPath,
    #[error("unsupported RAID mode: {0:?}")]
    UnsupportedRaidMode(RaidMode),
    #[error("unsupported format: {0}")]
    UnsupportedFormat(String),
    #[error("metadata generation {local_gen} conflicts with USB generation {usb_gen}")]
    FencingMismatch { local_gen: u64, usb_gen: u64 },
    #[error("corrupt data (member {member_id:?}): {detail}")]
    CorruptData {
        member_id: Option<u32>,
        detail: String,
    },
    #[error("entry is busy")]
    Busy,
    #[error("pool faulted: {0}")]
    PoolFaulted(String),
}

pub type Result<T> = std::result::Result<T, PoolError>;

pub fn is_device_disconnect(error: &std::io::Error) -> bool {
    cfg!(windows)
        && matches!(
            error.raw_os_error(),
            Some(15 | 20 | 21 | 31 | 55 | 433 | 1005 | 1006 | 1167)
        )
}

impl PoolError {
    pub fn member_ids(&self) -> Vec<u32> {
        match self {
            Self::CorruptData { member_id, .. } => member_id.iter().copied().collect(),
            Self::MemberIo { member_id, .. } | Self::DuplicateMember { member_id, .. } => {
                vec![*member_id]
            }
            Self::MissingMembers { member_ids } | Self::MemberFailures { member_ids, .. } => {
                let mut ids = member_ids.clone();
                ids.sort_unstable();
                ids.dedup();
                ids
            }
            _ => Vec::new(),
        }
    }

    pub fn io_error(&self) -> Option<&std::io::Error> {
        match self {
            Self::Io(source) | Self::MemberIo { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::flight::member_io_with_context;
    #[cfg(windows)]
    use std::io::Error;
    use std::io::ErrorKind;

    #[test]
    fn member_ids_are_preserved() {
        let cases = [
            (
                PoolError::MissingMembers {
                    member_ids: vec![7, 2, 7],
                },
                vec![2, 7],
            ),
            (
                PoolError::DuplicateMember {
                    member_id: 4,
                    paths: vec![],
                },
                vec![4],
            ),
            (
                member_io_with_context(3, MemberOp::Read, ErrorKind::PermissionDenied.into()),
                vec![3],
            ),
            (
                PoolError::CorruptData {
                    member_id: Some(6),
                    detail: "CRC".into(),
                },
                vec![6],
            ),
            (PoolError::Io(ErrorKind::NotFound.into()), vec![]),
            (PoolError::NotFound, vec![]),
        ];
        for (error, ids) in cases {
            assert_eq!(error.member_ids(), ids);
        }
    }

    #[cfg(windows)]
    #[test]
    fn maps_win32_disconnect_errors_with_member_id() {
        for code in [15, 20, 21, 31, 55, 433, 1005, 1006, 1167] {
            let raw = Error::from_raw_os_error(code);
            assert!(matches!(
                member_io_with_context(2, MemberOp::Probe, raw),
                PoolError::MemberIo { member_id: 2, disconnected: true, source, .. }
                    if source.raw_os_error() == Some(code)
            ));
        }
        assert!(!is_device_disconnect(&Error::from_raw_os_error(5)));
    }
}
