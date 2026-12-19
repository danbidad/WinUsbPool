//! Public API contract binary: format rejection, contents, space
//! reservation, device identity, scan diagnostics, names/dirs, speed limit,
//! write-through compression, and file-size (F-06) contracts.
#[path = "../v5/support.rs"]
mod support;
pub use crate::support::{bytes, hash, image, open, read, Fixture, S};

mod device_identity;
mod dir_search;
mod file_size;
mod format_contents;
mod format_reject;
mod names_and_dirs;
mod scan_diagnostics;
mod space_reservation;
mod speed_limit;
mod write_through;
