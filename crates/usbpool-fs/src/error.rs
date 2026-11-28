use usbpool_core::PoolError;
use windows_sys::Win32::Foundation::{
    STATUS_DEVICE_DOES_NOT_EXIST, STATUS_DIRECTORY_NOT_EMPTY, STATUS_DISK_FULL,
    STATUS_FILE_IS_A_DIRECTORY, STATUS_INVALID_PARAMETER, STATUS_IO_DEVICE_ERROR,
    STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_INVALID,
    STATUS_OBJECT_NAME_NOT_FOUND,
};
use winfsp::FspError;

pub(crate) fn pool_error(error: PoolError) -> FspError {
    FspError::NTSTATUS(match error {
        PoolError::NotFound => STATUS_OBJECT_NAME_NOT_FOUND,
        PoolError::AlreadyExists => STATUS_OBJECT_NAME_COLLISION,
        PoolError::NotEmpty => STATUS_DIRECTORY_NOT_EMPTY,
        PoolError::NotADirectory => STATUS_NOT_A_DIRECTORY,
        PoolError::IsADirectory => STATUS_FILE_IS_A_DIRECTORY,
        PoolError::InvalidPath => STATUS_OBJECT_NAME_INVALID,
        PoolError::MemberDisconnected { .. } => STATUS_DEVICE_DOES_NOT_EXIST,
        PoolError::OutOfSpace(_) => STATUS_DISK_FULL,
        PoolError::InvalidConfig(_) => STATUS_INVALID_PARAMETER,
        PoolError::Io(error) => return error.into(),
        _ => STATUS_IO_DEVICE_ERROR,
    })
}
