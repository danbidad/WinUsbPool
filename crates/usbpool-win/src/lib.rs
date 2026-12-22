//! Windows volume management for usbpool.
#![cfg(windows)]

pub mod admin;
pub mod autoplay;
pub mod backup;
pub mod chkdsk;
pub mod error;
pub mod hotplug;
pub mod ipc;
pub mod mount_ops;
pub mod protection;
mod search;
pub mod startup;
pub mod usb_topology;
pub mod volumes;
pub mod win;

pub use error::{Result, WinError};
pub use volumes::inspect_local_storage;
