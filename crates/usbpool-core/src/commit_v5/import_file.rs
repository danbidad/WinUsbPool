use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::{FileEntry, PoolEngine, PoolError, PoolFormat, Result};

impl PoolEngine {
    /// Keep other writers and deleters out of the source until publication.
    pub fn import_verified_file(
        &self,
        source: &Path,
        target: &str,
        replace: bool,
        mut progress: impl FnMut(u64, u64) -> Result<()>,
    ) -> Result<(FileEntry, [u8; 32])> {
        if self.manifest().format_version != PoolFormat::V5 as u32 {
            return Err(PoolError::UnsupportedFormat(
                "verified import requires v5".into(),
            ));
        }
        let mut source = stable_source(source)?;
        let metadata = source.metadata()?;
        if !metadata.is_file() {
            return Err(PoolError::IsADirectory);
        }
        let length = metadata.len();
        let mut buffer = vec![0; 4 * 1024 * 1024];
        let mut hash = Sha256::new();
        loop {
            progress(0, length)?;
            let count = source.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
        }
        let expected = hash.finalize().into();
        source.seek(SeekFrom::Start(0))?;
        let handle = self.begin_import(target, length, expected, replace)?;
        let result = (|| {
            let mut written = 0;
            loop {
                progress(written, length)?;
                let count = source.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                self.append_import(handle, &buffer[..count])?;
                written += count as u64;
            }
            self.finish_import(handle)
        })();
        match result {
            Ok(entry) => Ok((entry, expected)),
            Err(error @ PoolError::OutcomeUnknown { .. }) => Err(error),
            Err(error) => {
                if let Err(cleanup) = self.abort_import(handle) {
                    return Err(
                        io::Error::other(format!("{error}; import cleanup: {cleanup}")).into(),
                    );
                }
                Err(error)
            }
        }
    }
}

#[cfg(windows)]
fn stable_source(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 1;
    std::fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(path)
        .map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot acquire source handle excluding writers and deletion: {err}"),
            )
        })
}

#[cfg(not(windows))]
fn stable_source(_path: &Path) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "this platform cannot exclude other writers to the source file",
    ))
}
