use std::{
    collections::VecDeque,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};
use windows::Win32::{
    Foundation::{FILETIME, SYSTEMTIME},
    System::Time::FileTimeToSystemTime,
};

use crate::{
    config::GuiConfig,
    state::{AppState, RecoverLock},
};

const BUFFER_LIMIT: usize = 500;
const FILE_LIMIT: u64 = 1024 * 1024;
static FILE_WRITE: Mutex<()> = Mutex::new(());

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Info,
    Warn,
    Canceled,
    Error,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Canceled => "canceled",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Serialize)]
pub struct LogEntry {
    pub ts_ms: u64,
    pub level: Level,
    pub message: String,
}

pub fn log(app: &AppHandle, level: Level, message: impl Into<String>) {
    let state = app.state::<AppState>();
    let message = message.into();
    let entry = {
        let mut buffer = state.logs.lock_recover();
        let entry = LogEntry {
            ts_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            level,
            message,
        };
        push(&mut buffer, entry.clone());
        entry
    };
    let _ = app.emit("app://log", &entry);
    if let Ok(path) = GuiConfig::path() {
        let _ = append(&path.with_file_name("gui-events.log"), &entry);
    }
}

fn push(buffer: &mut VecDeque<LogEntry>, entry: LogEntry) {
    if buffer.len() == BUFFER_LIMIT {
        buffer.pop_front();
    }
    buffer.push_back(entry);
}

fn iso8601(ts_ms: u64) -> io::Result<String> {
    const WINDOWS_TO_UNIX_EPOCH_MS: u64 = 11_644_473_600_000;
    let ticks = (ts_ms + WINDOWS_TO_UNIX_EPOCH_MS) * 10_000;
    let filetime = FILETIME {
        dwLowDateTime: ticks as u32,
        dwHighDateTime: (ticks >> 32) as u32,
    };
    let mut utc = SYSTEMTIME::default();
    // Both pointers refer to initialized values of the types expected by Win32.
    unsafe { FileTimeToSystemTime(&filetime, &mut utc) }
        .map_err(|error| io::Error::other(error.to_string()))?;
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.wYear, utc.wMonth, utc.wDay, utc.wHour, utc.wMinute, utc.wSecond, utc.wMilliseconds
    ))
}

fn append(path: &Path, entry: &LogEntry) -> io::Result<()> {
    let time = iso8601(entry.ts_ms)?;
    let message = entry.message.replace(['\r', '\n'], " ");
    let line = format!("{time} [{}] {message}\n", entry.level.as_str());
    let _guard = FILE_WRITE.lock_recover();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if fs::metadata(path)
        .is_ok_and(|meta| meta.len().saturating_add(line.len() as u64) > FILE_LIMIT)
    {
        fs::rename(path, path.with_extension("log.1"))?;
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(line.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_retains_latest_500_in_order() {
        let mut buffer = VecDeque::new();
        for ts_ms in 0..510 {
            push(
                &mut buffer,
                LogEntry {
                    ts_ms,
                    level: Level::Info,
                    message: ts_ms.to_string(),
                },
            );
        }
        assert_eq!(buffer.len(), 500);
        assert!(buffer.iter().map(|entry| entry.ts_ms).eq(10..510));
    }

    #[test]
    fn rotates_to_one_backup_and_writes_single_timestamped_line() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("gui-events.log");
        let backup = file.with_extension("log.1");
        let previous = vec![b'x'; FILE_LIMIT as usize];
        fs::write(&file, &previous).unwrap();
        fs::write(&backup, "old backup").unwrap();
        append(
            &file,
            &LogEntry {
                ts_ms: 1234,
                level: Level::Warn,
                message: "first\nsecond".into(),
            },
        )
        .unwrap();
        assert_eq!(fs::read(backup).unwrap(), previous);
        assert_eq!(
            fs::read_to_string(file).unwrap(),
            "1970-01-01T00:00:01.234Z [warn] first second\n"
        );
    }
}
