use super::*;
use std::io::{Read, Seek, SeekFrom};
use tempfile::tempdir;
use windows_sys::Win32::{
    Foundation::ERROR_WRITE_FAULT, Storage::FileSystem::FILE_ATTRIBUTE_SPARSE_FILE,
};

#[test]
fn sparse_temp_file_can_be_extended_and_reads_as_zeroes() {
    let temp = tempdir().unwrap();
    if volume_filesystem_name(temp.path()).unwrap() != "NTFS" {
        eprintln!("sparse test requires an NTFS temporary directory");
        return;
    }
    let path = temp.path().join("slab.bin");
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    set_file_sparse(&file).unwrap();
    let size = 32 * 1024 * 1024;
    file.set_len(size).unwrap();
    assert_ne!(attributes(&path).unwrap() & FILE_ATTRIBUTE_SPARSE_FILE, 0);
    assert_eq!(file.metadata().unwrap().len(), size);
    file.seek(SeekFrom::End(-4096)).unwrap();
    let mut data = [0xff; 4096];
    file.read_exact(&mut data).unwrap();
    assert_eq!(data, [0; 4096]);
}

#[test]
fn filesystem_name_matches_for_directory_file_and_volume_guid() {
    let temp = tempdir().unwrap();
    let file = temp.path().join("file");
    fs::File::create(&file).unwrap();
    let expected = volume_filesystem_name(temp.path()).unwrap();
    assert!(!expected.is_empty());
    assert_eq!(volume_filesystem_name(&file).unwrap(), expected);
    let guid = crate::volumes::containing_volume_guid(temp.path()).unwrap();
    assert_eq!(volume_filesystem_name(Path::new(&guid)).unwrap(), expected);
}

#[test]
fn volume_flush_falls_back_on_expected_errors_and_reports_write_failures() {
    assert!(volume_flush_result(Ok(())).unwrap());
    let io_error = |code| io::Error::from_raw_os_error(code as i32);
    assert!(!volume_flush_result(Err(io_error(ERROR_ACCESS_DENIED))).unwrap());
    assert!(!unavailable_volume_flush(io_error(ERROR_PATH_NOT_FOUND).into()).unwrap());
    assert!(!unavailable_volume_flush(io_error(ERROR_NOT_SUPPORTED).into()).unwrap());
    assert!(matches!(
        volume_flush_result(Err(io_error(ERROR_WRITE_FAULT))),
        Err(WinError::Io(error)) if error.raw_os_error() == Some(ERROR_WRITE_FAULT as i32)
    ));
    if !is_elevated() {
        let temp = tempdir().unwrap();
        assert!(!flush_volume_buffers(temp.path()).unwrap());
    }
}
