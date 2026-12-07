use std::ffi::c_void;
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr;

use windows_sys::Win32::Foundation::{
    LocalFree, ERROR_INSUFFICIENT_BUFFER, HANDLE, STATUS_BUFFER_OVERFLOW,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
};
use windows_sys::Win32::Security::{GetTokenInformation, TokenUser, TOKEN_QUERY, TOKEN_USER};
use winfsp::{FspError, Result, U16CStr};

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> HANDLE;
}

#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenProcessToken(process: HANDLE, access: u32, token: *mut HANDLE) -> i32;
}

pub(crate) struct SecurityDescriptor(Vec<u8>);

impl SecurityDescriptor {
    pub(crate) fn new() -> Result<Self> {
        let sddl: Vec<_> = default_sddl().encode_utf16().chain([0]).collect();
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

fn default_sddl() -> String {
    let sid = current_user_sid().unwrap_or_else(|_| "OW".into());
    format!("O:BAG:BAD:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;{sid})")
}

fn current_user_sid() -> io::Result<String> {
    let mut token = ptr::null_mut();
    // GetCurrentProcess returns a borrowed pseudo-handle. Only the token is owned.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut length = 0;
    let token_handle = token.as_raw_handle();
    let mut required = 0;
    if unsafe { GetTokenInformation(token_handle, TokenUser, ptr::null_mut(), 0, &mut required) }
        == 0
    {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(error);
        }
    }
    if (required as usize) < std::mem::size_of::<TOKEN_USER>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing token user",
        ));
    }
    // The returned TOKEN_USER contains an aligned pointer to a SID in this buffer.
    let mut buffer = vec![0_usize; (required as usize).div_ceil(std::mem::size_of::<usize>())];
    if unsafe {
        GetTokenInformation(
            token_handle,
            TokenUser,
            buffer.as_mut_ptr().cast(),
            required,
            &mut length,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
    let mut sid_text = ptr::null_mut();
    unsafe {
        if ConvertSidToStringSidW(user.User.Sid, &mut sid_text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let result = U16CStr::from_ptr_str(sid_text)
            .to_string()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error));
        LocalFree(sid_text.cast());
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_descriptor_allows_system_admins_and_current_user_only() {
        let user_sid = current_user_sid().expect("current process token should have a user SID");
        assert!(
            user_sid.starts_with("S-1-5-"),
            "unexpected current user SID: {user_sid}"
        );
        let sddl = default_sddl();

        assert!(sddl.contains("O:BA"));
        assert!(sddl.contains("G:BA"));
        assert!(sddl.contains("(A;;FA;;;SY)"));
        assert!(sddl.contains("(A;;FA;;;BA)"));
        assert!(sddl.contains(&format!("(A;;FA;;;{user_sid})")));
        assert!(!sddl.contains(";;;WD)"));

        let descriptor = SecurityDescriptor::new().expect("default SDDL should parse");
        assert!(!descriptor.0.is_empty());
    }
}
