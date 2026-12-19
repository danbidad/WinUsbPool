use std::{
    any::Any,
    backtrace::Backtrace,
    borrow::Cow,
    fmt,
    fs::{self, OpenOptions},
    io::{self, Write},
    panic,
    path::Path,
    sync::{Mutex, PoisonError},
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{config::GuiConfig, fallible, i18n::t, Result};

const LOG_LIMIT: u64 = 1024 * 1024;
static LOG_WRITE: Mutex<()> = Mutex::new(());

fn append(path: &Path, event: &str, message: fmt::Arguments<'_>) -> io::Result<()> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let entry = format!(
        "[unix {}.{:03}] {event}: {message}\n",
        elapsed.as_secs(),
        elapsed.subsec_millis()
    );
    let _guard = LOG_WRITE.lock().unwrap_or_else(PoisonError::into_inner);
    fs::create_dir_all(path.parent().unwrap_or_else(|| Path::new(".")))?;
    match fs::metadata(path) {
        Ok(meta) if meta.len().saturating_add(entry.len() as u64) > LOG_LIMIT => {
            fs::rename(path, path.with_extension("log.1"))?;
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(entry.as_bytes())
}

pub fn log(event: &str, message: fmt::Arguments<'_>) {
    let result = fallible(GuiConfig::path()).and_then(|path| {
        append(&path.with_file_name("gui.log"), event, message).map_err(|error| error.to_string())
    });
    if let Err(error) = result {
        let _ = writeln!(io::stderr().lock(), "gui.log: {error}\n{event}: {message}");
    }
}

pub fn command<T>(name: &str, result: Result<T>) -> Result<T> {
    result.inspect_err(|error| log(name, format_args!("{error}")))
}

pub fn panic_message(payload: &(dyn Any + Send)) -> Cow<'_, str> {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .map(Cow::Borrowed)
        .unwrap_or_else(|| {
            t(
                "패닉 메시지를 읽을 수 없어요.",
                "Unable to read the panic message.",
            )
        })
}

pub fn install_panic_hook() {
    let previous = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        let thread = thread::current();
        let name = thread.name().unwrap_or("<unnamed>");
        let location = info
            .location()
            .map_or_else(|| "<unknown>".into(), |loc| loc.to_string());
        let message = panic_message(info.payload());
        let backtrace = Backtrace::force_capture();
        log(
            "panic",
            format_args!("thread={name} at {location}: {message}\n{backtrace}"),
        );
        previous(info);
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn appends_timestamped_events_and_replaces_rotated_log() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("winusbpool/gui.log");
        append(&path, "mount_pool", format_args!("first failure")).unwrap();
        append(&path, "mount", format_args!("second attempt")).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        let mut lines = text.lines();
        let first = lines.next().unwrap().strip_prefix("[unix ").unwrap();
        let (time, event) = first.split_once("] ").unwrap();
        assert!(time.parse::<f64>().unwrap() > 0.0);
        assert_eq!(event, "mount_pool: first failure");
        assert!(lines.next().unwrap().ends_with("mount: second attempt"));

        let rotated = path.with_extension("log.1");
        fs::write(&rotated, "previous backup").unwrap();
        let oversized = vec![b'x'; LOG_LIMIT as usize + 1];
        fs::write(&path, &oversized).unwrap();
        append(&path, "panic", format_args!("test panic")).unwrap();
        assert_eq!(fs::read(rotated).unwrap(), oversized);
        assert!(fs::read_to_string(path)
            .unwrap()
            .ends_with("panic: test panic\n"));
    }
}
