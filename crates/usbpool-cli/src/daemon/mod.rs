use std::time::Duration;

mod client;
mod jobs;
mod server;

const SHUTDOWN_POLL: Duration = Duration::from_millis(20);

pub(crate) use client::client;
pub(crate) use server::{run, run_degraded};
