use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::path::Path;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use uuid::Uuid;

use super::codec::{self, Hash};
use super::engine::BufferedStripe;
use super::index;
use super::replay::Scan;
use super::writer::Stripes;
use crate::mask::DOMAIN_STAGE;
use crate::{FileEntry, PayloadMask, PoolError, Result};

pub(super) const DB_NAME: &str = "commit-v5-stage.db";

const SCHEMA: &str = "
CREATE TABLE v5_base (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 pool_id BLOB NOT NULL CHECK(length(pool_id)=16),
 head_hash BLOB NOT NULL CHECK(length(head_hash)=32),
 counter INTEGER NOT NULL CHECK(counter>=0)
);
CREATE TABLE v5_pending (
 tx_id BLOB PRIMARY KEY CHECK(length(tx_id)=16),
 parent_hash BLOB NOT NULL CHECK(length(parent_hash)=32),
 file_id INTEGER NOT NULL, dirty_versions BLOB NOT NULL
);
CREATE TABLE dirty (
 file_id INTEGER NOT NULL, idx INTEGER NOT NULL, version INTEGER NOT NULL,
 logical_end INTEGER NOT NULL, modified INTEGER NOT NULL, data BLOB NOT NULL,
 data_hash BLOB NOT NULL CHECK(length(data_hash)=32),
 PRIMARY KEY(file_id, idx)
);";

pub(super) struct Stage {
    conn: Connection,
    stripe: usize,
    mask: Option<PayloadMask>,
}

pub(super) struct Batch {
    pub file_id: u64,
    pub size: u64,
    pub modified: i64,
    pub stripes: Stripes,
    pub versions: Vec<(u64, u64)>,
}

struct Pending {
    tx: Uuid,
    file: u64,
    versions: Vec<(u64, u64)>,
}

impl Stage {
    pub fn open(
        dir: &Path,
        committed: &Connection,
        scan: &Scan,
        pool: Uuid,
        stripe: usize,
        mask: Option<PayloadMask>,
    ) -> Result<Self> {
        let path = dir.join(DB_NAME);
        let existed = path.try_exists()?;
        if !existed {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
        }
        let mut conn = index::writable(&path)?;
        if !existed {
            let tx = conn.transaction()?;
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO v5_base VALUES (1,?1,?2,0)",
                params![pool.as_bytes().as_slice(), scan.head().hash.as_slice()],
            )?;
            tx.commit()?;
        }
        let mut stage = Self { conn, stripe, mask };
        if let Some(pending) = stage.validate(scan, pool)? {
            if index::commit_seq(committed, pending.tx)?.is_some() {
                stage.complete(
                    pending.tx,
                    scan.head().hash,
                    pending.file,
                    &pending.versions,
                )?;
            } else {
                stage.discard_pending(pending.tx)?;
            }
        }
        Ok(stage)
    }

    pub fn check_existing(dir: &Path, scan: &Scan, pool: Uuid, stripe: usize) -> Result<()> {
        let path = dir.join(DB_NAME);
        match std::fs::symlink_metadata(&path) {
            Ok(info) if info.is_file() => {}
            Ok(_) => return Err(PoolError::StaleOrForked),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Self {
            conn,
            stripe,
            mask: None,
        }
        .validate(scan, pool)?;
        Ok(())
    }

    fn validate(&self, scan: &Scan, pool: Uuid) -> Result<Option<Pending>> {
        let (base_pool, base, counter) = self
            .conn
            .query_row(
                "SELECT pool_id,head_hash,counter FROM v5_base WHERE singleton=1",
                [],
                |row| {
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, u64>(2)?,
                    ))
                },
            )
            .map_err(|_| PoolError::StaleOrForked)?;
        if base_pool != pool.as_bytes() {
            return Err(PoolError::StaleOrForked);
        }
        let mut stmt = self
            .conn
            .prepare("SELECT tx_id,parent_hash,file_id,dirty_versions FROM v5_pending")?;
        let mut rows = stmt.query([])?;
        let mut pending = None;
        if let Some(row) = rows.next()? {
            let tx: Vec<u8> = row.get(0)?;
            let tx = Uuid::from_slice(&tx).map_err(|_| PoolError::StaleOrForked)?;
            let parent: Vec<u8> = row.get(1)?;
            let parent: Hash = parent.try_into().map_err(|_| PoolError::StaleOrForked)?;
            let file = row.get(2)?;
            let versions = decode_versions(&row.get::<_, Vec<u8>>(3)?)?;
            if rows.next()?.is_some() || parent != base.as_slice() || file < 2 {
                return Err(PoolError::StaleOrForked);
            }
            match scan.records().iter().position(|index| index.tx_id == tx) {
                Some(seq)
                    if seq > 0
                        && seq as u64 == scan.head().seq
                        && scan.records()[seq - 1].hash == parent => {}
                None if scan.head().hash == parent => {}
                _ => return Err(PoolError::StaleOrForked),
            }
            for &(idx, version) in &versions {
                let current = self
                    .conn
                    .query_row(
                        "SELECT version FROM dirty WHERE file_id=?1 AND idx=?2",
                        params![file, idx],
                        |row| row.get::<_, u64>(0),
                    )
                    .optional()?;
                if current.is_none_or(|v| v < version) {
                    return Err(PoolError::StaleOrForked);
                }
            }
            pending = Some(Pending { tx, file, versions });
        } else if base != scan.head().hash {
            return Err(PoolError::StaleOrForked);
        }
        let mut dirty = self
            .conn
            .prepare("SELECT file_id,idx,version,logical_end,length(data) FROM dirty")?;
        let mut rows = dirty.query([])?;
        while let Some(row) = rows.next()? {
            let file = row.get::<_, u64>(0)?;
            let idx = row.get::<_, u64>(1)?;
            let version = row.get::<_, u64>(2)?;
            let end = row.get::<_, u64>(3)?;
            let len = row.get::<_, usize>(4)?;
            let stripe = self.stripe as u64;
            if version == 0
                || version > counter
                || len != self.stripe
                || end == 0
                || (end - 1) / stripe != idx
                || scan
                    .view
                    .nodes
                    .get(&file)
                    .is_none_or(|node| node.kind != crate::NodeKind::File)
            {
                return Err(PoolError::StaleOrForked);
            }
        }
        Ok(pending)
    }

    pub fn save(
        &mut self,
        ram: &BTreeMap<u64, BTreeMap<u64, BufferedStripe>>,
        only_file: Option<u64>,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        let mut counter =
            tx.query_row("SELECT counter FROM v5_base WHERE singleton=1", [], |row| {
                row.get::<_, u64>(0)
            })?;
        for (&file, stripes) in ram
            .iter()
            .filter(|(file, _)| only_file.is_none_or(|id| id == **file))
        {
            for (&idx, stripe) in stripes {
                counter = codec::end(counter, 1)?;
                let mut data = stripe.data.clone();
                if let Some(mask) = self.mask {
                    mask.apply(DOMAIN_STAGE, file, idx, 0, &mut data);
                }
                let hash = codec::digest(&data);
                tx.execute(
                    "INSERT OR REPLACE INTO dirty VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        file,
                        idx,
                        counter,
                        stripe.end,
                        stripe.modified,
                        data,
                        hash.as_slice(),
                    ],
                )?;
            }
        }
        tx.execute("UPDATE v5_base SET counter=?1 WHERE singleton=1", [counter])?;
        tx.commit()?;
        Ok(())
    }

    pub fn overlay_node(&self, node: &mut FileEntry) -> Result<()> {
        let latest = self.conn.query_row(
            "SELECT MAX(logical_end), MAX(modified) FROM dirty WHERE file_id=?1",
            [node.id],
            |row| Ok((row.get::<_, Option<u64>>(0)?, row.get::<_, Option<i64>>(1)?)),
        )?;
        if let (Some(size), Some(modified)) = latest {
            node.size = node.size.max(size);
            node.modified_ns = node.modified_ns.max(modified);
            node.last_write_ns = node.modified_ns;
        }
        Ok(())
    }

    pub fn stripe(&self, file: u64, idx: u64) -> Result<Option<Vec<u8>>> {
        let bytes = self
            .conn
            .query_row(
                "SELECT data,data_hash FROM dirty WHERE file_id=?1 AND idx=?2",
                params![file, idx],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?;
        bytes
            .map(|(bytes, hash)| self.decode_stripe(file, idx, bytes, &hash))
            .transpose()
    }

    fn decode_stripe(
        &self,
        file: u64,
        idx: u64,
        mut bytes: Vec<u8>,
        hash: &[u8],
    ) -> Result<Vec<u8>> {
        if bytes.len() != self.stripe || codec::digest(&bytes) != hash {
            return Err(PoolError::StaleOrForked);
        }
        if let Some(mask) = self.mask {
            mask.apply(DOMAIN_STAGE, file, idx, 0, &mut bytes);
        }
        Ok(bytes)
    }

    pub fn freeze(&self, file: Option<u64>, max: usize) -> Result<Option<Batch>> {
        let chosen = match file {
            Some(file) => Some(file),
            None => self
                .conn
                .query_row(
                    "SELECT file_id FROM dirty ORDER BY version LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()?,
        };
        let Some(file_id) = chosen else {
            return Ok(None);
        };
        let mut stmt = self.conn.prepare(
            "SELECT idx,version,logical_end,modified,data,data_hash FROM dirty WHERE file_id=?1 ORDER BY idx LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![file_id, max])?;
        let mut batch = Batch {
            file_id,
            size: 0,
            modified: i64::MIN,
            stripes: Stripes::new(),
            versions: Vec::new(),
        };
        while let Some(row) = rows.next()? {
            let idx = row.get(0)?;
            batch.versions.push((idx, row.get(1)?));
            batch.size = batch.size.max(row.get(2)?);
            batch.modified = batch.modified.max(row.get(3)?);
            let data = self.decode_stripe(file_id, idx, row.get(4)?, &row.get::<_, Vec<u8>>(5)?)?;
            batch.stripes.insert(idx, data);
        }
        Ok((!batch.versions.is_empty()).then_some(batch))
    }

    pub fn pending(
        &mut self,
        tx: Uuid,
        parent: Hash,
        file: u64,
        versions: &[(u64, u64)],
    ) -> Result<()> {
        let txn = self.conn.transaction()?;
        let base = txn.query_row(
            "SELECT head_hash FROM v5_base WHERE singleton=1",
            [],
            |row| row.get::<_, Vec<u8>>(0),
        )?;
        let pending: u64 = txn.query_row("SELECT COUNT(*) FROM v5_pending", [], |r| r.get(0))?;
        if base != parent || pending != 0 {
            return Err(PoolError::StaleOrForked);
        }
        let mut encoded = (versions.len() as u32).to_le_bytes().to_vec();
        for &(idx, version) in versions {
            encoded.extend(idx.to_le_bytes());
            encoded.extend(version.to_le_bytes());
        }
        txn.execute(
            "INSERT INTO v5_pending VALUES (?1,?2,?3,?4)",
            params![tx.as_bytes().as_slice(), parent.as_slice(), file, encoded],
        )?;
        txn.commit()?;
        Ok(())
    }

    pub fn discard_pending(&mut self, tx: Uuid) -> Result<()> {
        if self.conn.execute(
            "DELETE FROM v5_pending WHERE tx_id=?1",
            [tx.as_bytes().as_slice()],
        )? != 1
        {
            return Err(PoolError::StaleOrForked);
        }
        Ok(())
    }

    pub fn complete(
        &mut self,
        tx: Uuid,
        head: Hash,
        file: u64,
        versions: &[(u64, u64)],
    ) -> Result<()> {
        let txn = self.conn.transaction()?;
        if txn.execute(
            "DELETE FROM v5_pending WHERE tx_id=?1",
            [tx.as_bytes().as_slice()],
        )? != 1
        {
            return Err(PoolError::StaleOrForked);
        }
        for &(idx, version) in versions {
            txn.execute(
                "DELETE FROM dirty WHERE file_id=?1 AND idx=?2 AND version=?3",
                params![file, idx, version],
            )?;
        }
        txn.execute(
            "UPDATE v5_base SET head_hash=?1 WHERE singleton=1",
            [head.as_slice()],
        )?;
        txn.commit()?;
        Ok(())
    }

    pub fn count(&self) -> Result<u64> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM dirty", [], |row| row.get(0))?)
    }

    pub fn contains(&self, file: u64, idx: u64) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM dirty WHERE file_id=?1 AND idx=?2)",
            params![file, idx],
            |row| row.get(0),
        )?)
    }

    pub fn dirty_bytes(&self) -> Result<u64> {
        self.count()?
            .checked_mul(self.stripe as u64)
            .ok_or(PoolError::StaleOrForked)
    }
}

fn decode_versions(bytes: &[u8]) -> Result<Vec<(u64, u64)>> {
    let Some((head, entries)) = bytes.split_at_checked(4) else {
        return Err(PoolError::StaleOrForked);
    };
    let count = u32::from_le_bytes(head.try_into().unwrap()) as usize;
    if count > 1024 || entries.len() != count * 16 {
        return Err(PoolError::StaleOrForked);
    }
    let versions = entries
        .chunks_exact(16)
        .map(|entry| {
            (
                u64::from_le_bytes(entry[..8].try_into().unwrap()),
                u64::from_le_bytes(entry[8..].try_into().unwrap()),
            )
        })
        .collect::<Vec<_>>();
    if !versions.windows(2).all(|v| v[0].0 < v[1].0)
        || versions
            .iter()
            .any(|&(idx, v)| idx > codec::MAX_SQL || !(1..=codec::MAX_SQL).contains(&v))
    {
        return Err(PoolError::StaleOrForked);
    }
    Ok(versions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_preserves_newer_dirty_versions() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let base = [1; 32];
        let pool = Uuid::new_v4();
        conn.execute(
            "INSERT INTO v5_base VALUES (1,?1,?2,0)",
            params![pool.as_bytes().as_slice(), base.as_slice(),],
        )
        .unwrap();
        let mut stage = Stage {
            conn,
            stripe: 4096,
            mask: Some(PayloadMask::from_key([3; 32])),
        };
        let make_ram = |value| {
            BTreeMap::from([(
                2,
                BTreeMap::from([(
                    0,
                    BufferedStripe {
                        data: vec![value; 4096],
                        end: 4096,
                        modified: i64::from(value),
                    },
                )]),
            )])
        };
        stage.save(&make_ram(0x41), Some(2)).unwrap();
        let frozen = stage.freeze(Some(2), 1).unwrap().unwrap();
        let tx = Uuid::new_v4();
        stage.pending(tx, base, 2, &frozen.versions).unwrap();
        stage.save(&make_ram(0x42), Some(2)).unwrap();
        stage.complete(tx, [2; 32], 2, &frozen.versions).unwrap();
        assert_eq!(stage.count().unwrap(), 1);
        assert_eq!(stage.stripe(2, 0).unwrap().unwrap(), vec![0x42; 4096]);
        assert_eq!(
            stage.freeze(Some(2), 1).unwrap().unwrap().versions,
            [(0, 2)]
        );
    }
}
