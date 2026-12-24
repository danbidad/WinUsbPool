use std::sync::Mutex;
use std::time::Instant;

use usbpool_core::v6::pool::diagnostics::{self, Histogram, TimingRow};
use usbpool_core::FsBackend;

use super::UsbPoolFs;

const TIMED_CALLBACKS: [&str; 18] = [
    "fs.GetSecurityByName",
    "fs.Create",
    "fs.Open",
    "fs.Overwrite",
    "fs.Write",
    "fs.Flush",
    "fs.FlushVolume",
    "fs.FlushDirectory",
    "fs.SetFileSize",
    "fs.SetBasicInfo",
    "fs.Cleanup",
    "fs.Close",
    "fs.Rename",
    "fs.ReadDirectory",
    "fs.GetFileInfo",
    "fs.GetDirInfoByName",
    "fs.SetDelete",
    "fs.CleanupDelete",
];

#[derive(Clone, Copy)]
pub(super) enum TimedCallback {
    GetSecurityByName,
    Create,
    Open,
    Overwrite,
    Write,
    Flush,
    FlushVolume,
    FlushDirectory,
    SetFileSize,
    SetBasicInfo,
    Cleanup,
    Close,
    Rename,
    ReadDirectory,
    GetFileInfo,
    GetDirInfoByName,
    SetDelete,
    CleanupDelete,
}

#[derive(Default)]
pub(crate) struct FsTiming {
    samples: [Mutex<Histogram>; TIMED_CALLBACKS.len()],
}

impl FsTiming {
    pub(crate) fn snapshot(&self) -> Vec<TimingRow> {
        TIMED_CALLBACKS
            .iter()
            .zip(&self.samples)
            .map(|(&name, histogram)| histogram.lock().unwrap().snapshot(name))
            .collect()
    }

    pub(crate) fn report(&self) {
        use std::io::Write;

        let mut stderr = std::io::stderr().lock();
        let _ = writeln!(stderr, "WinUsbPool callback timings");
        let _ = writeln!(
            stderr,
            "{:<22} {:>10} {:>12} {:>12} {:>12} {:>12} {:>12}",
            "callback", "count", "total_ms", "mean_us", "p50_us", "p99_us", "max_us",
        );
        for row in self.snapshot() {
            let TimingRow {
                operation,
                count,
                total_us,
                p50_us,
                p99_us,
                max_us,
                ..
            } = row;
            let total_ms = total_us / 1_000.0;
            let mean_us = total_us / count.max(1) as f64;
            let _ = writeln!(
                stderr,
                "{operation:<22} {count:>10} {total_ms:>12.3} {mean_us:>12.3} {p50_us:>12} {p99_us:>12} {max_us:>12.3}",
            );
        }
    }
}

pub(super) struct CallbackTimer<'a> {
    samples: &'a Mutex<Histogram>,
    start: Instant,
}

impl Drop for CallbackTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        self.samples.lock().unwrap().record(elapsed);
    }
}

impl<B: FsBackend> UsbPoolFs<B> {
    #[inline]
    pub(super) fn time(&self, callback: TimedCallback) -> Option<CallbackTimer<'_>> {
        self.timing.as_ref().filter(|_| diagnostics::enabled()).map(|timing| CallbackTimer {
            samples: &timing.samples[callback as usize],
            start: Instant::now(),
        })
    }
}
