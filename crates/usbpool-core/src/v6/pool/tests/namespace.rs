use super::*;
use crate::v6::pool::namespace::new_node;
use std::num::NonZeroUsize;

#[test]
fn directory_listing_matches_stat_through_writes_and_namespace_changes() {
    let fx = Fixture::new();
    let pool = fx.init();
    stop_cleanup_workers(&pool);
    pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
        .unwrap();
    let dir = pool.create_dir("Docs", 0).unwrap().id;
    let file = make(&pool, "Docs/zeta");
    let beta = make(&pool, "Docs/beta");
    let alpha = make(&pool, "Docs/Alpha");
    pool.with(|s| {
        *s.nodes.get_mut() = NodeCache::with_capacity(NonZeroUsize::new(2).unwrap());
        Ok(())
    })
    .unwrap();

    let check = |ids: &[u64]| {
        let listed = pool.list_dir_by_id(dir).unwrap();
        let expected: Vec<_> = ids.iter().map(|&id| pool.stat_id(id).unwrap()).collect();
        assert_eq!(listed, expected);
    };

    pool.write_at(file, 0, b"stage").unwrap();
    pool.with(|s| {
        assert!(s.stage.staged_size(file).is_some());
        assert_eq!(meta_db::get_node(s.db.connection(), file)?.unwrap().size, 0);
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);

    pool.override_cache(Some(CacheMode::WriteBack), Some(16 * 1024 * 1024), None)
        .unwrap();
    pool.write_at(beta, 0, b"writeback").unwrap();
    pool.with(|s| {
        assert!(s.streams.get(beta).is_some());
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);
    pool.with(|s| {
        s.admit_wb_file_for_flush(beta)?;
        assert!(s.wb_extents.contains_key(&beta));
        assert!(s.streams.get(beta).is_none());
        assert_eq!(meta_db::get_node(s.db.connection(), beta)?.unwrap().size, 0);
        Ok(())
    })
    .unwrap();
    check(&[alpha, beta, file]);

    pool.set_file_size(beta, 3).unwrap();
    check(&[alpha, beta, file]);
    pool.rename("Docs/zeta", "Docs/aardvark", false).unwrap();
    check(&[file, alpha, beta]);
    pool.rename("Docs/Alpha", "Docs/ALPHA", false).unwrap();
    check(&[file, alpha, beta]);
    pool.delete_path("Docs/beta").unwrap();
    check(&[file, alpha]);
    assert!(matches!(pool.stat_id(beta), Err(PoolError::NotFound)));
    let recreated = make(&pool, "Docs/BETA");
    assert_ne!(recreated, beta);
    check(&[file, alpha, recreated]);

    assert!(matches!(
        pool.list_dir_by_id(file),
        Err(PoolError::NotADirectory)
    ));
    assert!(matches!(
        pool.list_dir_by_id(beta),
        Err(PoolError::NotFound)
    ));
}

#[test]
fn lru_cleanup_preserves_recreated_dentries() {
    let mut cache = NodeCache::with_capacity(NonZeroUsize::new(2).unwrap());
    let insert = |cache: &mut NodeCache, id, name| {
        cache.insert(new_node(id, ROOT, name, NodeKind::File, 0));
    };
    let key = (ROOT, name_key("reused"));
    insert(&mut cache, 2, "reused");
    insert(&mut cache, 3, "other");
    assert_eq!(cache.get(2).unwrap().file_id, 2);
    insert(&mut cache, 4, "new");
    assert!(!cache.by_id.contains_key(&3));
    assert!(!cache.dentries.contains_key(&(ROOT, name_key("other"))));

    // The old ID is still cached when the recreated path takes over the key.
    assert_eq!(cache.get(2).unwrap().file_id, 2);
    insert(&mut cache, 5, "REUSED");
    assert!(cache.by_id.contains_key(&2));
    assert_eq!(cache.dentries.get(&key), Some(&5));
    insert(&mut cache, 6, "another");
    assert!(!cache.by_id.contains_key(&2));
    assert_eq!(cache.dentries.get(&key), Some(&5));

    insert(&mut cache, 5, "renamed");
    let renamed = (ROOT, name_key("renamed"));
    assert!(!cache.dentries.contains_key(&key));
    assert_eq!(cache.dentries.get(&renamed), Some(&5));
    insert(&mut cache, 7, "RENAMED");
    cache.remove(5);
    assert_eq!(cache.dentries.get(&renamed), Some(&7));
    cache.remove(7);
    assert!(!cache.dentries.contains_key(&renamed));
}

// A warmed lookup must track the committed namespace, including folded keys and attrs.
// Replacing a name must retire the destination ID as well as the source name.
#[test]
fn dentry_cache_follows_namespace_mutations() {
    let fx = Fixture::new();
    let pool = fx.init();
    let dir = pool.create_dir("Docs", 0).unwrap().id;
    let source = pool.create_file("Docs/Élan", 0x20).unwrap().id;
    let target = pool.create_file("Target", 0x04).unwrap().id;

    assert_eq!(pool.stat_child(dir, "éLAN").unwrap().id, source);
    assert_eq!(
        pool.stat_security_path("docs/éLAN").unwrap(),
        (NodeKind::File, 0x20)
    );
    pool.set_file_times_and_attrs(source, Some(0x02), None, None, None)
        .unwrap();
    assert_eq!(
        pool.stat_security_path("DOCS/ÉLAN").unwrap(),
        (NodeKind::File, 0x02)
    );

    pool.rename("docs/élan", "DOCS/éLAN", false).unwrap();
    assert_eq!(pool.stat_path("docs/Élan").unwrap().name, "éLAN");
    pool.rename("docs/élan", "target", true).unwrap();
    assert_eq!(pool.stat_path("TARGET").unwrap().id, source);
    assert!(matches!(pool.stat_id(target), Err(PoolError::NotFound)));
    assert!(matches!(
        pool.stat_path("Docs/Élan"),
        Err(PoolError::NotFound)
    ));
    pool.delete_path("DoCs").unwrap();
    pool.delete_path("TARGET").unwrap();
    assert!(matches!(pool.stat_path("docs"), Err(PoolError::NotFound)));
    assert!(matches!(pool.stat_path("target"), Err(PoolError::NotFound)));

    let replacement = pool.create_file("TARGET", 0x20).unwrap().id;
    assert_ne!(replacement, source);
    assert_eq!(pool.stat_path_opened("target").unwrap().id, replacement);
    pool.note_file_closed(replacement);
}

// On a transaction error, rebuild lookup facts from the committed database.
#[test]
fn metadata_rollback_clears_lookup_caches() {
    let fx = Fixture::new();
    let pool = fx.init();
    let file = make(&pool, "original");
    pool.with(|s| {
        assert!(s.nodes.borrow().by_id.contains_key(&file));
        assert!(s.extent_free_files.contains(&file));
        let failed = s.commit::<()>(|tx| {
            tx.execute("UPDATE nodes SET name='other' WHERE file_id=?1", [file])?;
            Err(PoolError::InvalidPath)
        });
        assert!(matches!(failed, Err(PoolError::InvalidPath)));
        assert!(s.nodes.borrow().by_id.is_empty());
        assert!(s.nodes.borrow().dentries.is_empty());
        assert!(s.extent_free_files.is_empty());
        Ok(())
    })
    .unwrap();
    assert_eq!(pool.stat_path("original").unwrap().name, "original");
}

// A partial WT write preserves bytes from stage before publication and from
// the member extent afterward. The first published mapping retires the hint.
#[test]
fn extent_free_hint_preserves_staged_and_published_bytes() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.override_cache(Some(CacheMode::WriteThrough), Some(0), None)
        .unwrap();
    let file = pool.create_file_opened("file", 0).unwrap().id;
    let extent_free = || {
        pool.with(|s| Ok(s.extent_free_files.contains(&file)))
            .unwrap()
    };

    pool.write_at(file, 0, b"abcd").unwrap();
    assert!(extent_free());
    pool.write_at(file, 1, b"X").unwrap();
    assert!(extent_free());
    assert_eq!(read(&pool, file), b"aXcd");

    pool.flush_file(file).unwrap();
    assert!(!extent_free());
    assert!(pool.with(|s| Ok(s.locate(file, 0)?.is_some())).unwrap());
    pool.write_at(file, 2, b"Y").unwrap();
    assert_eq!(read(&pool, file), b"aXYd");
    pool.note_file_closed(file);
}
