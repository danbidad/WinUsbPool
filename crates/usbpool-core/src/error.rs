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
    #[error("format v5 completion log is invalid: {0}")]
    InvalidCommit(String),
    #[error("format v5 completion logs fork at sequence {0}")]
    ForkDetected(u64),
    #[error("local format v5 state is stale or forked")]
    StaleOrForked,
    #[error("format v5 batch is too large")]
    BatchTooLarge,
    #[error("format v5 batch did not commit: {0}")]
    NotCommitted(#[source] Box<PoolError>),
    #[error("USB completion outcome is unknown for transaction {tx_id}: {source}")]
    OutcomeUnknown {
        tx_id: uuid::Uuid,
        #[source]
        source: Box<PoolError>,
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
            Self::NotCommitted(source) | Self::OutcomeUnknown { source, .. } => source.member_ids(),
            Self::MemberIo { member_id, .. } | Self::DuplicateMember { member_id, .. } => {
                vec![*member_id]
            }
            Self::MissingMembers { member_ids } => {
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
            Self::NotCommitted(source) | Self::OutcomeUnknown { source, .. } => source.io_error(),
            Self::Io(source) | Self::MemberIo { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::flight::member_io_with_context;
    use std::io::{Error, ErrorKind};

    #[test]
    fn member_ids_survive_nested_commit_errors() {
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
            (PoolError::Io(ErrorKind::NotFound.into()), vec![]),
            (PoolError::NotFound, vec![]),
        ];
        for (error, ids) in cases {
            let kind = error.io_error().map(Error::kind);
            assert_eq!(error.member_ids(), ids);
            let error = PoolError::NotCommitted(Box::new(error));
            assert_eq!(error.member_ids(), ids);
            let error = PoolError::OutcomeUnknown {
                tx_id: uuid::Uuid::nil(),
                source: Box::new(error),
            };
            assert_eq!(error.member_ids(), ids);
            assert_eq!(error.io_error().map(Error::kind), kind);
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
