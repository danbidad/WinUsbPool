use std::{
    ffi::c_void,
    path::Path,
    ptr::{null, null_mut},
};

use windows_sys::{
    core::{BOOL, GUID, HRESULT, PCWSTR},
    Win32::{
        Foundation::{ERROR_SERVICE_DOES_NOT_EXIST, RPC_E_CHANGED_MODE},
        System::{
            Com::{
                CoCreateInstance, CoInitializeEx, CoUninitialize, CLSCTX_LOCAL_SERVER,
                COINIT_APARTMENTTHREADED,
            },
            Services::{
                CloseServiceHandle, OpenSCManagerW, OpenServiceW, QueryServiceStatus, SC_HANDLE,
                SC_MANAGER_CONNECT, SERVICE_QUERY_STATUS, SERVICE_RUNNING, SERVICE_STATUS,
            },
        },
    },
};

use crate::{
    win::{ok, wide},
    Result, WinError,
};

const SEARCH_MANAGER_CLASS: GUID = GUID::from_u128(0x7d096c5f_ac08_4f1f_beb7_5c22c517ce39);
const SEARCH_MANAGER_IID: GUID = GUID::from_u128(0xab310581_ac80_11d1_8df3_00c04fb6ef69);

// Windows SDK SearchAPI.h defines these COM interfaces. Reserved slots preserve
// the positions of the methods we call.
type Object = *mut c_void;
#[repr(C)]
struct UnknownVtable {
    query_interface: usize,
    add_ref: usize,
    release: unsafe extern "system" fn(Object) -> u32,
}
#[repr(C)]
struct ManagerVtable {
    unknown: UnknownVtable,
    reserved: [usize; 7],
    get_catalog: unsafe extern "system" fn(Object, PCWSTR, *mut Object) -> HRESULT,
}
#[repr(C)]
struct CatalogVtable {
    unknown: UnknownVtable,
    reserved: [usize; 25],
    get_crawl_scope_manager: unsafe extern "system" fn(Object, *mut Object) -> HRESULT,
}
#[repr(C)]
struct ScopeVtable {
    unknown: UnknownVtable,
    before_add: [usize; 5],
    add_user_scope_rule: unsafe extern "system" fn(Object, PCWSTR, BOOL, BOOL, u32) -> HRESULT,
    before_included: [usize; 4],
    included_in_crawl_scope: unsafe extern "system" fn(Object, PCWSTR, *mut BOOL) -> HRESULT,
    before_save: [usize; 2],
    save_all: unsafe extern "system" fn(Object) -> HRESULT,
}

struct Apartment(bool);
impl Apartment {
    fn enter() -> Result<Self> {
        let hr = unsafe { CoInitializeEx(null(), COINIT_APARTMENTTHREADED as u32) };
        if hr == RPC_E_CHANGED_MODE {
            // The caller already initialized the thread in the other apartment model.
            return Ok(Self(false));
        }
        check(hr, "initializing COM")?;
        Ok(Self(true))
    }
}
impl Drop for Apartment {
    fn drop(&mut self) {
        if self.0 {
            unsafe { CoUninitialize() };
        }
    }
}

struct ComPtr(Object);
impl ComPtr {
    fn acquire(action: &str, call: impl FnOnce(*mut Object) -> HRESULT) -> Result<Self> {
        let mut object = null_mut();
        check(call(&mut object), action)?;
        if object.is_null() {
            return Err(WinError::CommandFailed(format!(
                "Windows Search returned no object while {action}"
            )));
        }
        Ok(Self(object))
    }

    // The caller supplies the vtable type corresponding to the acquired COM interface.
    unsafe fn vtable<T>(&self) -> &T {
        unsafe { &**self.0.cast::<*const T>() }
    }
}
impl Drop for ComPtr {
    fn drop(&mut self) {
        unsafe { (self.vtable::<UnknownVtable>().release)(self.0) };
    }
}

fn check(hr: HRESULT, action: &str) -> Result<()> {
    if hr < 0 {
        return Err(WinError::CommandFailed(format!(
            "Windows Search {action} (HRESULT 0x{:08X})",
            hr as u32
        )));
    }
    Ok(())
}

pub(crate) struct CrawlScope {
    scope: ComPtr,
    _apartment: Apartment,
}

impl CrawlScope {
    pub fn open() -> Result<Self> {
        ensure_search_running()?;
        let apartment = Apartment::enter()?;
        let manager = ComPtr::acquire("opening Search Manager", |out| unsafe {
            CoCreateInstance(
                &SEARCH_MANAGER_CLASS,
                null_mut(),
                CLSCTX_LOCAL_SERVER,
                &SEARCH_MANAGER_IID,
                out,
            )
        })?;
        let catalog = ComPtr::acquire("opening SystemIndex", |out| unsafe {
            (manager.vtable::<ManagerVtable>().get_catalog)(
                manager.0,
                wide("SystemIndex").as_ptr(),
                out,
            )
        })?;
        let scope = ComPtr::acquire("opening the crawl scope", |out| unsafe {
            (catalog.vtable::<CatalogVtable>().get_crawl_scope_manager)(catalog.0, out)
        })?;
        Ok(Self {
            scope,
            _apartment: apartment,
        })
    }

    pub fn excluded(&self, path: &Path) -> Result<bool> {
        let mut included = 0;
        let url = wide(format!("file:///{}\\", path.display()));
        check(
            unsafe {
                (self.scope.vtable::<ScopeVtable>().included_in_crawl_scope)(
                    self.scope.0,
                    url.as_ptr(),
                    &mut included,
                )
            },
            "checking crawl scope",
        )?;
        Ok(included == 0)
    }

    pub fn exclude(&self, paths: &[std::path::PathBuf]) -> Result<()> {
        for path in paths {
            let url = wide(format!("file:///{}\\*", path.display()));
            check(
                unsafe {
                    (self.scope.vtable::<ScopeVtable>().add_user_scope_rule)(
                        self.scope.0,
                        url.as_ptr(),
                        0,
                        1,
                        0,
                    )
                },
                "adding an exclusion",
            )?;
        }
        check(
            unsafe { (self.scope.vtable::<ScopeVtable>().save_all)(self.scope.0) },
            "saving exclusions",
        )
    }
}

pub(crate) fn is_search_running() -> Result<bool> {
    struct ServiceHandle(SC_HANDLE);
    impl ServiceHandle {
        fn new(handle: SC_HANDLE) -> std::io::Result<Self> {
            if handle.is_null() {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(Self(handle))
            }
        }
    }
    impl Drop for ServiceHandle {
        fn drop(&mut self) {
            unsafe { CloseServiceHandle(self.0) };
        }
    }
    let manager =
        ServiceHandle::new(unsafe { OpenSCManagerW(null(), null(), SC_MANAGER_CONNECT) })?;
    let service = match ServiceHandle::new(unsafe {
        OpenServiceW(manager.0, wide("WSearch").as_ptr(), SERVICE_QUERY_STATUS)
    }) {
        Ok(service) => service,
        Err(error) if error.raw_os_error() == Some(ERROR_SERVICE_DOES_NOT_EXIST as i32) => {
            return Ok(false);
        }
        Err(error) => return Err(error.into()),
    };
    let mut status = SERVICE_STATUS::default();
    ok(unsafe { QueryServiceStatus(service.0, &mut status) })?;
    Ok(status.dwCurrentState == SERVICE_RUNNING)
}

fn ensure_search_running() -> Result<()> {
    if !is_search_running()? {
        return Err(WinError::CommandFailed(
            "Windows Search (WSearch) is not running".into(),
        ));
    }
    Ok(())
}
