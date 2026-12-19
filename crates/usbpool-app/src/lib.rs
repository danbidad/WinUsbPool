pub mod drain;
pub mod error;
#[cfg(windows)]
pub mod open;
pub mod settings;

pub use error::{AppError, Result};
