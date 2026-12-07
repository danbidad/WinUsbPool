use crate::config::RaidMode;

#[derive(Debug, thiserror::Error)]
pub enum PoolError {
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
    #[error("member {member_index} disconnected: {source}")]
    MemberDisconnected {
        member_index: usize,
        #[source]
        source: std::io::Error,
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

pub(crate) fn member_io(member_index: usize, source: std::io::Error) -> PoolError {
    if is_device_disconnect(&source) || source.kind() == std::io::ErrorKind::NotConnected {
        PoolError::MemberDisconnected {
            member_index,
            source,
        }
    } else {
        PoolError::Io(source)
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn maps_win32_disconnect_errors_with_member_index() {
        for code in [15, 20, 21, 31, 55, 433, 1005, 1006, 1167] {
            let raw = std::io::Error::from_raw_os_error(code);
            assert!(
                matches!(member_io(2, raw), PoolError::MemberDisconnected { member_index: 2, source } if source.raw_os_error() == Some(code))
            );
        }
        assert!(!is_device_disconnect(&std::io::Error::from_raw_os_error(5)));
    }
}
