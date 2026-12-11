#![cfg(windows)]

//! WinFsp adapter for a USB pool.

mod context;
mod error;
mod mount;
mod security;
mod time;

pub use mount::{check_winfsp, network_volume_prefix, MountOptions, MountedPool};
