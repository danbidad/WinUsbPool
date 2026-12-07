use std::collections::HashMap;
use std::path::Path;

use crate::compress::StoredCodec;
use crate::meta::{FileEntry, MetaStore, NodeKind, SmallPackEntry, SmallPackRecord};
use crate::{PoolEngine, PoolInitOptions};

fn open_store(root: &Path) -> (crate::PoolManifest, MetaStore) {
    let roots = [root.join("member")];
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            stripe_size: 4096,
            reserve_percent: 0,
            meta_dir: Some(root.join("ssd")),
            ..Default::default()
        },
    )
    .unwrap();
    let store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
    (manifest, store)
}

fn assert_live_indexes_match_sqlite(store: &MetaStore) {
    let mut statement = store
        .conn
        .prepare(
            "SELECT file_id, pack_id, offset_in_pack, len, write_gen, file_offset
             FROM small_pack_entries ORDER BY file_id",
        )
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            let entry = SmallPackEntry {
                file_id: row.get(0)?,
                pack_id: row.get(1)?,
                offset_in_pack: row.get(2)?,
                len: row.get(3)?,
                write_gen: row.get(4)?,
                file_offset: row.get(5)?,
            };
            Ok((entry.file_id, entry))
        })
        .unwrap();
    let sql_packs: HashMap<_, _> = rows
        .map(|row| {
            let (file_id, entry) = row.unwrap();
            (
                file_id,
                (
                    entry.pack_id,
                    entry.offset_in_pack,
                    entry.len,
                    entry.write_gen,
                    entry.file_offset,
                ),
            )
        })
        .collect();
    let memory_packs: HashMap<_, _> = store
        .pack_entries
        .iter()
        .map(|(&file_id, entry)| {
            (
                file_id,
                (
                    entry.pack_id,
                    entry.offset_in_pack,
                    entry.len,
                    entry.write_gen,
                    entry.file_offset,
                ),
            )
        })
        .collect();
    assert_eq!(memory_packs, sql_packs, "pack index differs from SQLite");
}

fn set_size(store: &mut MetaStore, file_id: u64, size: u64) {
    let mut entry = store.stat_id(file_id).unwrap();
    entry.size = size;
    store.publish_batch(&[entry.clone()], &[], &[], &[]).unwrap();
    store.update_live(entry);
}

fn pack_record(pack_id: u64, files: &[FileEntry]) -> SmallPackRecord {
    let total_bytes = files.iter().map(|file| file.size).sum();
    SmallPackRecord {
        pack_id,
        disk_idx: 0,
        replica_disk_idx: None,
        stored_len: total_bytes as usize,
        raw_len: total_bytes as usize + 256,
        codec: StoredCodec::Raw,
        live_bytes: total_bytes,
        live_count: files.len() as u64,
        total_count: files.len() as u64,
        total_bytes,
        created_ns: 1,
    }
}

fn pack_entries(pack_id: u64, first_write_gen: u64, files: &[FileEntry], shift: usize) -> Vec<SmallPackEntry> {
    files
        .iter()
        .enumerate()
        .map(|(index, file)| SmallPackEntry {
            file_id: file.id,
            pack_id,
            offset_in_pack: shift + index * 512,
            len: file.size as usize,
            write_gen: first_write_gen + index as u64,
            file_offset: file.size / 4096 * 4096,
        })
        .collect()
}

#[test]
fn pack_and_namespace_commits_keep_memory_indexes_equal_to_sqlite() {
    // User-requested contract: after each pack, shrink, delete, or replacement-rename commit,
    // MetaStore's live node/child/pack indexes must match committed SQLite rows. Readers use
    // those indexes without querying SQLite, so stale entries can expose removed or old packs.
    let temp = tempfile::tempdir().unwrap();
    let (manifest, mut store) = open_store(temp.path());
    let paths = [
        "shrink.bin",
        "delete.bin",
        "unpack.bin",
        "publish.bin",
        "replace-source.bin",
        "replace-target.bin",
    ];
    let mut files: Vec<_> = paths
        .iter()
        .map(|path| store.create(path, NodeKind::File, 0).unwrap())
        .collect();
    for file in &files {
        set_size(&mut store, file.id, 128);
    }
    store
        .set_times_and_attrs(files[0].id, Some(0x21), Some(101), Some(202), Some(303))
        .unwrap();
    files = files
        .iter()
        .map(|file| store.stat_id(file.id).unwrap())
        .collect();
    assert_live_indexes_match_sqlite(&store);

    let (pack_id, first_gen) = store.allocate_pack_id_and_gens(files.len()).unwrap();
    let entries = pack_entries(pack_id, first_gen, &files, 256);
    let record = pack_record(pack_id, &files);
    assert_eq!(
        store
            .commit_small_pack(
                &record,
                &entries
                    .iter()
                    .zip(files.iter())
                    .map(|(entry, file)| (*entry, file.clone(), true))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        files.iter().map(|file| file.id).collect::<Vec<_>>()
    );
    assert_live_indexes_match_sqlite(&store);

    // Reopening must rebuild the same in-memory lookup index from SQLite before GC mutates it.
    drop(store);
    let mut store = MetaStore::open(&manifest.meta_dir, &manifest.pool_id).unwrap();
    assert_live_indexes_match_sqlite(&store);

    let (gc_pack_id, _) = store.allocate_pack_id_and_gens(0).unwrap();
    let gc_entries = pack_entries(gc_pack_id, first_gen, &files, 1024);
    let gc_record = pack_record(gc_pack_id, &files);
    store
        .commit_gc_repack(&gc_record, &gc_entries, &[pack_id])
        .unwrap();
    assert_live_indexes_match_sqlite(&store);

    let mut shrunk = store.stat_id(files[0].id).unwrap();
    shrunk.size = 64;
    store.publish_shrink(shrunk, Some((0, 0))).unwrap();
    assert_live_indexes_match_sqlite(&store);

    store.delete("delete.bin").unwrap();
    assert_live_indexes_match_sqlite(&store);

    assert_eq!(store.unpack_small_file(files[2].id).unwrap(), Some(gc_pack_id));
    assert_live_indexes_match_sqlite(&store);

    store
        .publish_cache(&[], &[], &[], &[], &[], &[files[3].id], &[])
        .unwrap();
    assert_live_indexes_match_sqlite(&store);

    let replaced = store
        .rename_with_tier("replace-source.bin", "replace-target.bin", true, None)
        .unwrap()
        .unwrap();
    assert_eq!(replaced.0.id, files[5].id, "rename returns the removed target");
    assert_live_indexes_match_sqlite(&store);
    assert_eq!(store.stat_path("replace-target.bin").unwrap().id, files[4].id);
    assert!(store.stat_id(files[5].id).is_err());
}
