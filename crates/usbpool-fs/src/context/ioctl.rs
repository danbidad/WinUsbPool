use usbpool_core::FsBackend;
use windows_sys::Win32::Foundation::{
    STATUS_ACCESS_DENIED, STATUS_FILE_IS_A_DIRECTORY, STATUS_INVALID_DEVICE_REQUEST,
    STATUS_INVALID_PARAMETER,
};
use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_SPARSE_FILE, FILE_WRITE_DATA};
use winfsp::{FspError, Result};

use super::{attributes_for, pool_error, FileContext, UsbPoolFs};

const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;
const FSCTL_SET_ZERO_DATA: u32 = 0x0009_80C8;
// WinFsp forwards buffered IOCTLs with a vendor device type. Both aliases require write access.
pub(super) const IOCTL_USBPOOL_SET_SPARSE: u32 = 0x8000_A000;
pub(super) const IOCTL_USBPOOL_SET_ZERO_DATA: u32 = 0x8000_A004;

impl<B: FsBackend> UsbPoolFs<B> {
    fn zero_range(&self, ctx: &FileContext, start: u64, end: u64) -> Result<()> {
        if start >= end {
            return Ok(());
        }
        self.mark_dirty(ctx);
        self.pool
            .zero_range(ctx.file_id, start, end)
            .map_err(pool_error)
    }

    pub(super) fn control_file(&self, ctx: &FileContext, code: u32, input: &[u8]) -> Result<u32> {
        if !matches!(
            code,
            FSCTL_SET_SPARSE
                | IOCTL_USBPOOL_SET_SPARSE
                | FSCTL_SET_ZERO_DATA
                | IOCTL_USBPOOL_SET_ZERO_DATA
        ) {
            return Err(FspError::NTSTATUS(STATUS_INVALID_DEVICE_REQUEST));
        }
        if ctx.is_dir {
            return Err(FspError::NTSTATUS(STATUS_FILE_IS_A_DIRECTORY));
        }
        if ctx.access & FILE_WRITE_DATA == 0 {
            return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED));
        }
        let entry = self.pool.stat_id(ctx.file_id).map_err(pool_error)?;
        if matches!(code, FSCTL_SET_SPARSE | IOCTL_USBPOOL_SET_SPARSE) {
            let sparse = match input {
                [] => true,
                [set_sparse] => *set_sparse != 0,
                _ => return Err(FspError::NTSTATUS(STATUS_INVALID_PARAMETER)),
            };
            let attrs = preserve_sparse_attribute(
                entry.attributes,
                if sparse {
                    FILE_ATTRIBUTE_SPARSE_FILE
                } else {
                    0
                },
            );
            self.pool
                .set_file_times_and_attrs(
                    ctx.file_id,
                    Some(attributes_for(entry.kind, attrs)),
                    None,
                    None,
                    None,
                )
                .map_err(pool_error)?;
            self.mark_dirty(ctx);
        } else {
            // FILE_ZERO_DATA_INFORMATION contains two signed, little-endian LARGE_INTEGERs.
            let ([start, end], []) = input.as_chunks::<8>() else {
                return Err(FspError::NTSTATUS(STATUS_INVALID_PARAMETER));
            };
            let start = i64::from_le_bytes(*start);
            let end = i64::from_le_bytes(*end);
            if start < 0 || end < start {
                return Err(FspError::NTSTATUS(STATUS_INVALID_PARAMETER));
            }
            self.zero_range(ctx, start as u64, end as u64)?;
        }
        Ok(0)
    }
}

pub(super) fn preserve_sparse_attribute(requested: u32, existing: u32) -> u32 {
    (requested & !FILE_ATTRIBUTE_SPARSE_FILE) | (existing & FILE_ATTRIBUTE_SPARSE_FILE)
}
