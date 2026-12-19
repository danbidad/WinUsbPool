use super::*;
use std::time::Duration;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolManifest, RaidMode, Result as CoreResult, ShutdownOptions,
    ShutdownReport, VolumeSpace,
};
use windows_sys::Win32::Foundation::STATUS_MEDIA_WRITE_PROTECTED;
use winfsp::U16CString;

struct MockFile {
    entry: FileEntry,
    data: Vec<u8>,
}

struct MockState {
    next_id: u64,
    files: HashMap<u64, MockFile>,
}

impl MockState {
    fn child(&self, parent: u64, name: &str) -> CoreResult<&MockFile> {
        self.files
            .values()
            .find(|file| {
                file.entry.parent_id == parent && file.entry.name.eq_ignore_ascii_case(name)
            })
            .ok_or(PoolError::NotFound)
    }

    fn lookup(&self, path: &str) -> CoreResult<u64> {
        path.split(['\\', '/'])
            .filter(|component| !component.is_empty())
            .try_fold(1, |parent, name| Ok(self.child(parent, name)?.entry.id))
    }

    fn destination(&self, path: &str) -> CoreResult<(u64, String)> {
        let path = path.trim_matches(['\\', '/']);
        let (parent, name) = path.rsplit_once(['\\', '/']).unwrap_or(("", path));
        Ok((self.lookup(parent)?, name.into()))
    }

    fn file_mut(&mut self, id: u64) -> CoreResult<&mut MockFile> {
        self.files.get_mut(&id).ok_or(PoolError::NotFound)
    }
}

struct MockFsBackend {
    manifest: PoolManifest,
    read_only: bool,
    state: Mutex<MockState>,
}

impl MockFsBackend {
    fn new(read_only: bool) -> Self {
        let root = MockFile {
            entry: FileEntry::new(1, 1, String::new(), NodeKind::Directory, 0),
            data: Vec::new(),
        };
        Self {
            manifest: PoolManifest {
                format_version: 5,
                pool_id: "mock".into(),
                pool_name: "Mock pool".into(),
                member_id: 0,
                stripe_size: 4096,
                raid_mode: RaidMode::Raid0,
                created_at_unix_ms: 0,
                meta_dir: Default::default(),
                cache_mode: CacheMode::WriteThrough,
                ram_cache_bytes: 0,
                max_cache_bytes: 0,
                compression: CompressionCodec::None,
                compression_level: 0,
                destage_grace_secs: 0,
                reserve_percent: 0,
                destage_limit_mbps: 0,
                usb_speed_limit_percent: 100,
                destage_cooldown_ms: 0,
                auto_tier: Default::default(),
                payload_mask_key: None,
                commit_schema: 0,
                member_ids: Vec::new(),
                genesis_sha256: String::new(),
            },
            read_only,
            state: Mutex::new(MockState {
                next_id: 2,
                files: HashMap::from([(1, root)]),
            }),
        }
    }

    fn writable(&self) -> CoreResult<()> {
        if self.read_only {
            return Err(PoolError::NotWritable);
        }
        Ok(())
    }

    fn insert(&self, path: &str, kind: NodeKind, attrs: u32) -> CoreResult<FileEntry> {
        let mut state = self.state.lock().unwrap();
        let (parent, name) = state.destination(path)?;
        if state.child(parent, &name).is_ok() {
            return Err(PoolError::AlreadyExists);
        }
        let id = state.next_id;
        state.next_id += 1;
        let entry = FileEntry::new(id, parent, name, kind, attrs);
        state.files.insert(
            id,
            MockFile {
                entry: entry.clone(),
                data: Vec::new(),
            },
        );
        Ok(entry)
    }
}

impl FsBackend for MockFsBackend {
    fn manifest(&self) -> &PoolManifest {
        &self.manifest
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn stat_path(&self, path: &str) -> CoreResult<FileEntry> {
        let state = self.state.lock().unwrap();
        Ok(state.files[&state.lookup(path)?].entry.clone())
    }

    fn stat_path_opened(&self, path: &str) -> CoreResult<FileEntry> {
        self.stat_path(path)
    }

    fn stat_security_path(&self, path: &str) -> CoreResult<(NodeKind, u32)> {
        let entry = self.stat_path(path)?;
        Ok((entry.kind, entry.attributes))
    }

    fn stat_child(&self, parent_id: u64, name: &str) -> CoreResult<FileEntry> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .child(parent_id, name)?
            .entry
            .clone())
    }

    fn stat_id(&self, file_id: u64) -> CoreResult<FileEntry> {
        Ok(self.state.lock().unwrap().file_mut(file_id)?.entry.clone())
    }

    fn create_file_opened(&self, path: &str, attrs: u32) -> CoreResult<FileEntry> {
        self.writable()?;
        self.insert(path, NodeKind::File, attrs)
    }

    fn create_dir(&self, path: &str, attrs: u32) -> CoreResult<FileEntry> {
        self.writable()?;
        self.insert(path, NodeKind::Directory, attrs)
    }

    fn read_at(&self, file_id: u64, offset: u64, buf: &mut [u8]) -> CoreResult<usize> {
        let mut state = self.state.lock().unwrap();
        let data = &state.file_mut(file_id)?.data;
        let start = (offset as usize).min(data.len());
        let count = buf.len().min(data.len() - start);
        buf[..count].copy_from_slice(&data[start..start + count]);
        Ok(count)
    }

    fn write_at_info(
        &self,
        file_id: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> CoreResult<(usize, FileEntry)> {
        self.writable()?;
        assert!(!constrained_io);
        let mut state = self.state.lock().unwrap();
        let file = state.file_mut(file_id)?;
        let start = if write_to_eof {
            file.data.len()
        } else {
            offset as usize
        };
        let end = start + data.len();
        file.data.resize(file.data.len().max(end), 0);
        file.data[start..end].copy_from_slice(data);
        file.entry.size = file.data.len() as u64;
        Ok((data.len(), file.entry.clone()))
    }

    fn set_file_size(&self, file_id: u64, new_size: u64) -> CoreResult<FileEntry> {
        self.writable()?;
        let mut state = self.state.lock().unwrap();
        let file = state.file_mut(file_id)?;
        file.data.resize(new_size as usize, 0);
        file.entry.size = new_size;
        Ok(file.entry.clone())
    }

    fn delete_path(&self, path: &str) -> CoreResult<()> {
        self.writable()?;
        let mut state = self.state.lock().unwrap();
        let id = state.lookup(path)?;
        state.files.remove(&id);
        Ok(())
    }

    fn rename(&self, old: &str, new: &str, replace: bool) -> CoreResult<()> {
        self.writable()?;
        assert!(!replace);
        let mut state = self.state.lock().unwrap();
        let id = state.lookup(old)?;
        let (parent_id, name) = state.destination(new)?;
        let entry = &mut state.file_mut(id)?.entry;
        entry.parent_id = parent_id;
        entry.name = name;
        Ok(())
    }

    fn note_file_opened(&self, _file_id: u64) {}
    fn note_file_closed(&self, _file_id: u64) {}

    fn is_writeback_cached(&self) -> bool {
        unimplemented!("is_writeback_cached is outside this mock's callback coverage")
    }

    fn list_dir_by_id(&self, _dir_id: u64) -> CoreResult<Vec<FileEntry>> {
        unimplemented!("list_dir_by_id is outside this mock's callback coverage")
    }

    fn list_dir_shared_by_id(&self, _dir_id: u64) -> CoreResult<Arc<[FileEntry]>> {
        unimplemented!("list_dir_shared_by_id is outside this mock's callback coverage")
    }

    fn zero_range(&self, _file_id: u64, _start: u64, _end: u64) -> CoreResult<()> {
        unimplemented!("zero_range is outside this mock's callback coverage")
    }

    fn set_file_times_and_attrs(
        &self,
        _file_id: u64,
        _attrs: Option<u32>,
        _created: Option<i64>,
        _modified: Option<i64>,
        _accessed: Option<i64>,
    ) -> CoreResult<FileEntry> {
        unimplemented!("set_file_times_and_attrs is outside this mock's callback coverage")
    }

    fn can_delete_path(&self, _path: &str) -> CoreResult<()> {
        unimplemented!("can_delete_path is outside this mock's callback coverage")
    }

    fn flush_file(&self, _file_id: u64) -> CoreResult<()> {
        unimplemented!("flush_file is outside this mock's callback coverage")
    }

    fn flush_all(&self) -> CoreResult<()> {
        unimplemented!("flush_all is outside this mock's callback coverage")
    }

    fn volume_space_snapshot(&self, _refresh: Duration) -> CoreResult<VolumeSpace> {
        unimplemented!("volume_space_snapshot is outside this mock's callback coverage")
    }

    fn try_reserve_space(
        &self,
        _file: Option<u64>,
        _additional: u64,
    ) -> CoreResult<SpaceReservationGuard> {
        unimplemented!("try_reserve_space is outside this mock's callback coverage")
    }

    fn replace_space_reservation(
        &self,
        _previous: &mut SpaceReservationGuard,
        _additional: u64,
    ) -> CoreResult<()> {
        unimplemented!("replace_space_reservation is outside this mock's callback coverage")
    }

    fn shutdown_with_options(&self, _options: ShutdownOptions) -> CoreResult<ShutdownReport> {
        unimplemented!("shutdown_with_options is outside this mock's callback coverage")
    }
}

fn wide(path: &str) -> U16CString {
    U16CString::from_str(path).unwrap()
}

fn open_info() -> OpenFileInfo {
    // Zero capacity makes the optional normalized-name pointer unused.
    unsafe { std::mem::zeroed() }
}

fn assert_normalized_open(fs: &UsbPoolFs<MockFsBackend>, path: &str, expected: &str) {
    #[repr(C)]
    struct RawOpenInfo {
        file_info: FileInfo,
        name: *mut u16,
        name_bytes: u16,
    }

    let mut name = [0u16; 64];
    let raw = RawOpenInfo {
        file_info: FileInfo::default(),
        name: name.as_mut_ptr(),
        name_bytes: std::mem::size_of_val(&name) as u16,
    };
    // OpenFileInfo uses this C layout and the name buffer stays alive until close.
    let mut info = unsafe { std::mem::transmute::<RawOpenInfo, OpenFileInfo>(raw) };
    let ctx = fs.open(&wide(path), 0, 0, &mut info).unwrap();
    let units = usize::from(info.normalized_name_size()) / 2;
    assert_eq!(String::from_utf16(&name[..units]).unwrap(), expected);
    fs.close(ctx);
}

fn create(fs: &UsbPoolFs<MockFsBackend>, name: &str, options: u32) -> Result<FileContext> {
    fs.create(
        &wide(name),
        options,
        FILE_WRITE_DATA,
        0,
        None,
        0,
        None,
        false,
        &mut open_info(),
    )
}

#[test]
fn creates_opens_reads_writes_and_resizes_in_memory() {
    let fs = UsbPoolFs::new(Arc::new(MockFsBackend::new(false)), None).unwrap();
    let created = create(&fs, r"\data.bin", 0).unwrap();
    let mut info = FileInfo::default();
    assert_eq!(
        fs.write(&created, b"abc", 0, false, false, &mut info)
            .unwrap(),
        3
    );
    assert_eq!(
        fs.write(&created, b"d", 0, true, false, &mut info).unwrap(),
        1
    );
    assert_eq!(info.file_size, 4);
    fs.close(created);

    let opened = fs
        .open(&wide(r"\DATA.BIN"), 0, FILE_WRITE_DATA, &mut open_info())
        .unwrap();
    let mut bytes = [0; 4];
    assert_eq!(fs.read(&opened, &mut bytes, 0).unwrap(), 4);
    assert_eq!(&bytes, b"abcd");
    fs.set_file_size(&opened, 2, false, &mut info).unwrap();
    assert_eq!(info.file_size, 2);
    assert_eq!(fs.read(&opened, &mut bytes, 0).unwrap(), 2);
    assert_eq!(&bytes[..2], b"ab");
    assert!(matches!(
        fs.read(&opened, &mut bytes, 2),
        Err(FspError::NTSTATUS(STATUS_END_OF_FILE))
    ));
    fs.close(opened);
}

#[test]
fn resolves_security_and_directory_metadata_after_rename_and_cleanup() {
    let fs = UsbPoolFs::new(Arc::new(MockFsBackend::new(false)), None).unwrap();
    let dir = create(&fs, r"\Parent", FILE_DIRECTORY_FILE).unwrap();
    let old_name = wide(r"\parent\MiXeD.txt");
    let new_name = wide(r"\PARENT\Renamed.txt");
    let file = create(&fs, &old_name.to_string().unwrap(), 0).unwrap();

    assert_normalized_open(&fs, r"\parent\mixed.TXT", r"\Parent\MiXeD.txt");
    let security = fs
        .get_security_by_name(&old_name, None, |_| panic!("unexpected reparse lookup"))
        .unwrap();
    assert!(!security.reparse);
    assert!(security.sz_security_descriptor > 0);
    assert_ne!(security.attributes & FILE_ATTRIBUTE_ARCHIVE, 0);

    fs.rename(&file, &old_name, &new_name, false).unwrap();
    let mut info = DirInfo::default();
    assert!(matches!(
        fs.get_dir_info_by_name(&dir, &wide("mixed.txt"), &mut info),
        Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND))
    ));
    fs.get_dir_info_by_name(&dir, &wide("renamed.TXT"), &mut info)
        .unwrap();
    assert_eq!(info.file_info_mut().index_number, file.file_id);
    assert_normalized_open(&fs, r"\parent\renamed.txt", r"\Parent\Renamed.txt");

    fs.cleanup(
        &file,
        Some(&new_name),
        FspCleanupFlags::FspCleanupDelete as u32,
    );
    assert!(matches!(
        fs.get_security_by_name(&new_name, None, |_| None),
        Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND))
    ));
    fs.close(file);
    fs.close(dir);
}

#[test]
fn maps_read_only_mutations_to_media_write_protected() {
    let backend = Arc::new(MockFsBackend::new(true));
    backend.insert(r"\existing", NodeKind::File, 0).unwrap();
    let fs = UsbPoolFs::new(backend, None).unwrap();
    assert!(matches!(
        create(&fs, r"\new", 0),
        Err(FspError::NTSTATUS(STATUS_MEDIA_WRITE_PROTECTED))
    ));
    let file = fs
        .open(&wide(r"\existing"), 0, 0, &mut open_info())
        .unwrap();
    assert!(matches!(
        fs.write(&file, b"x", 0, false, false, &mut FileInfo::default()),
        Err(FspError::NTSTATUS(STATUS_MEDIA_WRITE_PROTECTED))
    ));
    fs.close(file);
}
