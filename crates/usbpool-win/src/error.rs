use std::{io, path::PathBuf};

#[derive(Debug, thiserror::Error)]
pub enum WinError {
    #[error("UAC elevation was cancelled")]
    ElevationCancelled,
    #[error("protected volume: {0}")]
    ProtectedVolume(String),
    #[error("insufficient backup space: need {needed} bytes, have {available}")]
    InsufficientSpace { needed: u64, available: u64 },
    #[error("mount root is not on NTFS: {0}")]
    NotNtfs(PathBuf),
    #[error("operation cancelled")]
    Cancelled,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("Windows operation failed: {0}")]
    CommandFailed(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("no volume matches {0:?}")]
    VolumeNotFound(String),
    #[error("multiple volumes match {0:?}; use an access path or GUID")]
    AmbiguousVolume(String),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Core(#[from] usbpool_core::PoolError),
}

pub type Result<T> = std::result::Result<T, WinError>;
