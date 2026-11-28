use std::ffi::c_void;
use std::io;
use std::ptr;

use windows_sys::Win32::Foundation::{LocalFree, STATUS_BUFFER_OVERFLOW};
use windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW;
use winfsp::{FspError, Result};

pub(crate) struct SecurityDescriptor(Vec<u8>);

impl SecurityDescriptor {
    pub(crate) fn new() -> Result<Self> {
        let sddl: Vec<_> = "O:BAG:BAD:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;WD)"
            .encode_utf16()
            .chain([0])
            .collect();
        let mut descriptor = ptr::null_mut();
        let mut size = 0;
        // Windows allocates a self-relative descriptor with LocalAlloc on success.
        unsafe {
            if ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                1,
                &mut descriptor,
                &mut size,
            ) == 0
            {
                return Err(io::Error::last_os_error().into());
            }
            let bytes = std::slice::from_raw_parts(descriptor.cast::<u8>(), size as usize).to_vec();
            LocalFree(descriptor);
            Ok(Self(bytes))
        }
    }

    pub(crate) fn copy_to(&self, destination: Option<&mut [c_void]>) -> Result<u64> {
        if let Some(destination) = destination {
            if destination.len() < self.0.len() {
                return Err(FspError::NTSTATUS(STATUS_BUFFER_OVERFLOW));
            }
            // The callback supplies a writable byte buffer, even though its element type is c_void.
            unsafe {
                ptr::copy_nonoverlapping(
                    self.0.as_ptr(),
                    destination.as_mut_ptr().cast::<u8>(),
                    self.0.len(),
                );
            }
        }
        Ok(self.0.len() as u64)
    }
}
