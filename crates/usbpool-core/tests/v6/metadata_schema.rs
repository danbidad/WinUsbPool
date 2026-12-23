use super::support::Fixture;
use rusqlite::Connection;
use usbpool_core::v6::meta_db::META_DB_FILE;

fn assert_revision_8_extensions(db: &Connection) {
    let version: u32 = db
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 8);

    for (table, expected) in [
        ("v6_member_labels", &["member_id", "label"][..]),
        ("v6_member_perf", &["member_id", "ewma_kib_s"]),
        ("v6_stage_size_cleanup", &["file_id"]),
        ("v6_pending_row", &["tx_seq", "body"]),
        (
            "v6_pending_batch",
            &[
                "batch_id",
                "state",
                "tx_seqs_json",
                "publish_json",
                "created_tx_seq",
            ],
        ),
        ("v6_restore_identity", &["id", "token"]),
        (
            "file_extents",
            &[
                "file_id",
                "logical_cluster",
                "cluster_len",
                "slab_id",
                "slab_slot_start",
                "flags",
                "physical_len",
                "codec",
                "compressed_bytes",
            ],
        ),
        ("v6_replacement_identity", &["member_id", "token"]),
        (
            "v6_stage_cleanup",
            &["file_id", "start", "end", "max_dirty_seq"],
        ),
    ] {
        let mut stmt = db
            .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")
            .unwrap();
        let columns = stmt
            .query_map([table], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(columns, expected, "{table}");
    }

    let mut stmt = db
        .prepare("SELECT name FROM pragma_index_info('v6_free_rows_fifo') ORDER BY seqno")
        .unwrap();
    let columns = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(columns, ["freed_tx", "slab_id", "stripe_idx"]);
    let (required, default): (bool, String) = db
        .query_row(
            "SELECT \"notnull\", dflt_value FROM pragma_table_info('v6_stage_cleanup')
             WHERE name='max_dirty_seq'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(required);
    assert_eq!(default, "9223372036854775807");
}

#[test]
fn new_pool_has_revision_8_extensions_before_and_after_reopen() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let path = fx.meta.join(META_DB_FILE);
    assert_revision_8_extensions(&Connection::open(&path).unwrap());
    drop(fx.open());
    assert_revision_8_extensions(&Connection::open(&path).unwrap());
}

#[test]
fn existing_pool_completes_partial_extensions_and_preserves_rows() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let path = fx.meta.join(META_DB_FILE);
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA user_version=7;
         ALTER TABLE file_extents DROP COLUMN physical_len;
         ALTER TABLE file_extents DROP COLUMN codec;
         ALTER TABLE file_extents DROP COLUMN compressed_bytes;
         DROP TABLE v6_pending_batch;
         DROP TABLE v6_restore_identity;
         DROP TABLE v6_pending_row;
         DROP INDEX v6_free_rows_fifo;
         ALTER TABLE v6_stage_cleanup DROP COLUMN max_dirty_seq;",
    )
    .unwrap();
    assert_eq!(
        db.execute(
            "UPDATE v6_member_labels SET label='legacy' WHERE member_id=1",
            []
        )
        .unwrap(),
        1
    );
    drop(db);

    let pool = fx.open();
    let db = Connection::open(&path).unwrap();
    assert_revision_8_extensions(&db);
    let label: String = db
        .query_row(
            "SELECT label FROM v6_member_labels WHERE member_id=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(label, "legacy");
    drop(db);
    drop(pool);
}
