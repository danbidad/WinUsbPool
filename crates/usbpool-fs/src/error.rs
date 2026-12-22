use usbpool_core::PoolError;
use windows_sys::Win32::Foundation::{
    STATUS_DATA_ERROR, STATUS_DEVICE_NOT_CONNECTED, STATUS_DIRECTORY_NOT_EMPTY, STATUS_DISK_FULL,
    STATUS_FILE_IS_A_DIRECTORY, STATUS_INVALID_DEVICE_STATE, STATUS_INVALID_PARAMETER,
    STATUS_IO_DEVICE_ERROR, STATUS_MEDIA_WRITE_PROTECTED, STATUS_NOT_A_DIRECTORY,
    STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_INVALID, STATUS_OBJECT_NAME_NOT_FOUND,
    STATUS_SHARING_VIOLATION,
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
        PoolError::MemberIo {
            disconnected: true, ..
        } => STATUS_DEVICE_NOT_CONNECTED,
        PoolError::OutOfSpace(_) => STATUS_DISK_FULL,
        PoolError::Busy => STATUS_SHARING_VIOLATION,
        PoolError::CorruptData { .. } => STATUS_DATA_ERROR,
        PoolError::FencingMismatch { .. } => STATUS_INVALID_DEVICE_STATE,
        PoolError::NotWritable => STATUS_MEDIA_WRITE_PROTECTED,
        PoolError::InvalidConfig(_) => STATUS_INVALID_PARAMETER,
        PoolError::Io(error) | PoolError::MemberIo { source: error, .. } => return error.into(),
        _ => STATUS_IO_DEVICE_ERROR,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_write_protection_fencing_and_data_corruption() {
        assert!(matches!(
            pool_error(PoolError::NotWritable),
            FspError::NTSTATUS(STATUS_MEDIA_WRITE_PROTECTED)
        ));
        assert!(matches!(
            pool_error(PoolError::FencingMismatch {
                local_gen: 1,
                usb_gen: 2
            }),
            FspError::NTSTATUS(STATUS_INVALID_DEVICE_STATE)
        ));
        assert!(matches!(
            pool_error(PoolError::CorruptData {
                member_id: Some(1),
                detail: "CRC mismatch".into()
            }),
            FspError::NTSTATUS(STATUS_DATA_ERROR)
        ));
        assert!(matches!(
            pool_error(PoolError::InvalidPoolState("another invalid state".into())),
            FspError::NTSTATUS(STATUS_IO_DEVICE_ERROR)
        ));
    }
}
