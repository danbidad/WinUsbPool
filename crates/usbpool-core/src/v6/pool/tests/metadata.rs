use super::*;

#[test]
fn explicit_modified_time_survives_shutdown_and_reopen() {
    let explicit_ns = 1_612_325_106_000_000_000;
    for drain in [false, true] {
        let fx = Fixture::new();
        let pool = fx.init();
        let mut files = Vec::new();
        for (path, size) in [("small.bin", 64 * 1024), ("large.bin", 320 * 1024)] {
            let file = make(&pool, path);
            let data = vec![0x5a; size];
            assert_eq!(pool.write_at(file, 0, &data).unwrap(), size);
            pool.set_file_times_and_attrs(file, None, None, Some(explicit_ns), None)
                .unwrap();
            files.push((path, file, data));
        }

        pool.shutdown(drain).unwrap();
        let reopened = fx.open("local", None);
        for (path, file, data) in files {
            assert_eq!(
                reopened.stat_id(file).unwrap().modified_ns,
                explicit_ns,
                "{path}, drain={drain}"
            );
            assert_eq!(read(&reopened, file), data, "{path}, drain={drain}");
        }
    }
}

#[test]
fn legacy_quota_applies_to_members_without_an_override() {
    let mut config: V6PoolConfig = serde_json::from_str(r#"{"member_quota_bytes":1024}"#).unwrap();
    assert!(config.member_quotas_bytes.is_empty());
    assert_eq!(config.member_quota(0), Some(1024));
    config.member_quotas_bytes.insert(0, 0);
    assert_eq!(config.member_quota(0), Some(0));
    assert_eq!(config.member_quota(1), Some(1024));
}

#[test]
fn heterogeneous_member_quotas_survive_reopen_and_snapshot_restore() {
    let fx = Fixture::with_member_count(8);
    let quotas: BTreeMap<_, _> = [15, 15, 15, 30, 57, 57, 57, 57]
        .into_iter()
        .enumerate()
        .map(|(id, slabs)| (id as u32, slabs * SLAB_DISK_BYTES))
        .collect();
    let pool = V6Pool::init(
        fx.members.clone(),
        &fx.dir.path().join("local"),
        V6PoolConfig {
            member_quota_bytes: Some(4 * SLAB_DISK_BYTES),
            member_quotas_bytes: quotas.clone(),
            ..V6PoolConfig::default()
        },
    )
    .unwrap();

    attach_test_identities(&pool, &fx.members);
    let initial = pool.volume_space().unwrap();
    assert_eq!(initial.members.len(), quotas.len());
    for member in &initial.members {
        let quota = quotas[&member.member_id];
        assert_eq!(member.total_bytes, quota);
        assert_eq!(member.free_bytes, quota);
        assert_eq!(member.usable_total_bytes, quota);
        assert_eq!(member.usable_free_bytes, quota);
    }
    assert_eq!(
        initial.physical_usable_total_bytes,
        quotas.values().sum::<u64>()
    );
    assert_eq!(initial.effective_total_bytes, initial.effective_free_bytes);
    assert!(initial.effective_total_bytes > 0);
    assert!(initial.effective_total_bytes < initial.physical_usable_total_bytes);

    let file = make(&pool, "quota.bin");
    pool.write_at(file, 0, b"quota").unwrap();
    pool.drain_all().unwrap();
    let addr = address(&pool, file, 0);
    let slab = pool.with(|s| s.slab(addr.slab)).unwrap();
    assert_eq!(slab.kind, SlabKind::Small);
    assert_eq!(slab.members.len(), 2);
    let allocated = pool.volume_space().unwrap();
    for member in &allocated.members {
        let committed = u64::from(slab.members.contains(&member.member_id));
        let free = quotas[&member.member_id] - committed * SLAB_DISK_BYTES;
        assert_eq!(member.free_bytes, free);
        assert_eq!(member.usable_free_bytes, free);
    }
    pool.shutdown_report(true, true).unwrap();

    for member in &fx.members {
        let block = SuperblockV6::read_member_root(&member.location.root).unwrap();
        let config: V6PoolConfig = serde_json::from_str(&block.config_json).unwrap();
        assert_eq!(config.member_quotas_bytes, quotas);
    }
    for meta in ["local", "restored"] {
        let reopened = fx.open(meta, None);
        reopened.with(super::space_cache::assert_oracles).unwrap();
        assert_eq!(reopened.volume_space().unwrap(), allocated);
        reopened.shutdown(true).unwrap();
    }
}

#[test]
fn rebuild_snapshot_reports_loss_beyond_raid5_tolerance() {
    let fx = Fixture::with_member_count(4);
    let pool = fx.init();
    // Keep two snapshot carriers with no data quota so losing both
    // members of the single eligible mirror pair can be replayed.
    pool.with(|s| {
        s.config.member_quotas_bytes.extend([(2, 0), (3, 0)]);
        s.invalidate_capacity();
        Ok(())
    })
    .unwrap();
    pool.create_dir("Docs", 0).unwrap();
    let full = make(&pool, "Docs/full");
    let partial = make(&pool, "partial");
    make(&pool, "empty");
    pool.write_at(full, 0, b"full loss").unwrap();
    pool.write_at(partial, CLUSTER, b"tail").unwrap();
    pool.shutdown_report(true, true).unwrap();

    let rebuild = |missing: &[u32]| {
        let roots = fx
            .members
            .iter()
            .filter(|m| !missing.contains(&m.location.member_id))
            .map(|m| m.location.root.clone())
            .collect::<Vec<_>>();
        crate::rebuild_meta_with_options(
            &roots,
            &fx.dir.path().join("rebuild"),
            crate::RebuildOptions {
                force: false,
                dry_run: true,
            },
        )
        .unwrap()
    };
    let degraded = rebuild(&[1]);
    assert_eq!(degraded.missing_members, [1]);
    assert_eq!(degraded.recovered_files, 3);
    assert_eq!(degraded.lost_bytes, 0);
    assert_eq!(degraded.unrecoverable_files, 0);
    assert!(degraded.unprotected_stripes > 0);
    assert_eq!(degraded.unprotected_stripes, degraded.recovered_stripes);

    let damaged = rebuild(&[0, 1]);
    assert_eq!(damaged.missing_members, [0, 1]);
    assert_eq!(damaged.recovered_files, 1);
    assert_eq!(damaged.partial_files, 1);
    assert_eq!(damaged.unrecoverable_files, 1);
    assert_eq!(damaged.unprotected_stripes, 0);
    assert_eq!(damaged.lost_bytes, 13);
    assert_eq!(
        damaged.lost_ranges,
        [
            crate::LostRange {
                file_id: full,
                path: "Docs/full".into(),
                offset: 0,
                len: 9,
                kind: crate::LostRangeKind::Missing,
            },
            crate::LostRange {
                file_id: partial,
                path: "partial".into(),
                offset: CLUSTER,
                len: 4,
                kind: crate::LostRangeKind::Missing,
            },
        ]
    );
    assert!(damaged
        .warnings
        .iter()
        .any(|warning| { warning == "missing member count exceeds RAID fault tolerance" }));
}

#[test]
fn idle_snapshot_follows_the_runtime_setting() {
    let fx = Fixture::new();
    let pool = fx.init();
    let snapshot_generation = |s: &State| s.blocks[&0].meta_snapshot_gen;
    let initial = pool.with(|s| Ok(snapshot_generation(s))).unwrap();
    let idle_maintenance = || {
        pool.with(|s| {
            let now = Instant::now();
            s.last_activity = now - DRAIN_IDLE;
            s.backup_at = now - BACKUP_INTERVAL;
            assert!(!s.background_maintenance()?);
            Ok(snapshot_generation(s))
        })
        .unwrap()
    };

    pool.create_file("first", 0).unwrap();
    assert_eq!(idle_maintenance(), initial);

    pool.set_auto_backup_snapshot(true).unwrap();
    let backed_up = idle_maintenance();
    assert!(backed_up > initial);
    assert_eq!(idle_maintenance(), backed_up);

    pool.set_auto_backup_snapshot(false).unwrap();
    pool.create_file("second", 0).unwrap();
    assert_eq!(idle_maintenance(), backed_up);
}

// Contract: each idle pass reclaims one empty Small slab and requests an immediate retry.
// After all the empty Small slabs are gone, maintenance returns to its regular cadence.
#[test]
fn idle_maintenance_requests_an_immediate_retry_after_each_empty_small_slab() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.with(|state| {
        let mut allocator = state.allocator()?;
        let mut ids = Vec::new();
        for _ in 0..3 {
            let slab = state.create_slab(&mut allocator, SlabKind::Small)?;
            assert!(fx.bin(slab.members[0], slab.slab_id).exists());
            ids.push(slab.slab_id);
        }
        state.last_activity = Instant::now() - DRAIN_IDLE;

        while let Some(id) = ids.pop() {
            assert!(state.background_maintenance()?);
            assert!(!state.slab_cache.contains_key(&id));
            fx.assert_removed(id);
            assert!(ids.iter().all(|id| state.slab_cache.contains_key(id)));
        }
        assert!(!state.background_maintenance()?);
        Ok(())
    })
    .unwrap();
}

#[test]
fn safe_removal_metadata_snapshot_restores_all_file_hashes() {
    let fx = Fixture::new();
    let pool = fx.init();
    pool.create_dir("Docs", 0).unwrap();
    let a = make(&pool, "Docs/alpha");
    let b = make(&pool, "beta");
    let c = make(&pool, "Docs/sparse");
    pool.write_at(a, 0, b"small").unwrap();
    pool.write_at(b, 0, &vec![204; ROW + 19]).unwrap();
    pool.set_file_size(c, 12345).unwrap();
    let wanted: Vec<_> = [a, b, c]
        .iter()
        .map(|&id| Sha256::digest(read(&pool, id)))
        .collect();
    pool.shutdown_report(true, true).unwrap();
    let clean = fx.open("empty", None);
    assert_eq!(clean.stat_path("docs/ALPHA").unwrap().id, a);
    for (id, hash) in [a, b, c].into_iter().zip(wanted) {
        assert_eq!(Sha256::digest(read(&clean, id)), hash);
    }
}
