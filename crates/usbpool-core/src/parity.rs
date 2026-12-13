use std::collections::BTreeMap;
use std::path::PathBuf;

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::mask::PayloadMask;
use crate::meta::StripeExtent;
use crate::pack::{crc32, field};
use crate::stage::StripeKey;
use crate::{PoolError, Result, StoredCodec};

const MAGIC: &[u8; 8] = b"USBPAR1\0";
const DOMAIN_PARITY: u32 = 6;
pub(crate) const HEADER_LEN: usize = 32;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Group {
    pub id: u64,
    pub disk: u32,
    pub offset: u64,
    pub size: usize,
    pub crc: u32,
    pub stripes: Vec<(StripeKey, StripeExtent)>,
}

impl Group {
    pub fn file_id(&self) -> u64 {
        let ((file, _), _) = self.stripes[0];
        file
    }

    pub fn frame(&mut self, mut data: Vec<u8>, mask: Option<PayloadMask>) -> Vec<u8> {
        if let Some(mask) = mask {
            mask.apply(DOMAIN_PARITY, self.id, self.id, 0, &mut data);
        }
        self.crc = crc32(&data);
        let mut frame = Vec::with_capacity(HEADER_LEN + data.len());
        frame.extend_from_slice(MAGIC);
        frame.extend_from_slice(&self.id.to_le_bytes());
        frame.extend_from_slice(&self.id.to_le_bytes());
        frame.extend_from_slice(&(self.size as u32).to_le_bytes());
        frame.extend_from_slice(&self.crc.to_le_bytes());
        frame.extend_from_slice(&data);
        frame
    }

    pub fn decode(&self, frame: Vec<u8>, mask: Option<PayloadMask>) -> Result<Vec<u8>> {
        self.verify(&frame)?;
        let mut data = frame;
        data.drain(..HEADER_LEN);
        if let Some(mask) = mask {
            mask.apply(DOMAIN_PARITY, self.id, self.id, 0, &mut data);
        }
        Ok(data)
    }

    pub fn verify(&self, frame: &[u8]) -> Result<()> {
        if frame.len() != HEADER_LEN + self.size
            || &frame[..8] != MAGIC
            || u64::from_le_bytes(field(frame, 8)) != self.id
            || u64::from_le_bytes(field(frame, 16)) != self.id
            || u32::from_le_bytes(field(frame, 24)) as usize != self.size
            || u32::from_le_bytes(field(frame, 28)) != self.crc
            || crc32(&frame[HEADER_LEN..]) != self.crc
        {
            return Err(PoolError::InvalidPoolState(format!(
                "invalid parity frame for group {}",
                self.id
            )));
        }
        Ok(())
    }
}

pub(crate) fn xor_into(output: &mut [u8], data: &[u8]) {
    debug_assert_eq!(output.len(), data.len());
    for (output, data) in output.iter_mut().zip(data) {
        *output ^= data;
    }
}

pub(crate) fn ensure_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS parity_groups (
            group_id INTEGER PRIMARY KEY, parity_disk INTEGER NOT NULL,
            parity_offset INTEGER NOT NULL, parity_len INTEGER NOT NULL,
            stripe_size INTEGER NOT NULL, write_gen INTEGER NOT NULL, crc32 INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_parity_groups_disk_offset ON parity_groups(parity_disk, parity_offset);
        CREATE TABLE IF NOT EXISTS pending_parity_compaction (
            disk_idx INTEGER PRIMARY KEY, ready INTEGER NOT NULL CHECK(ready IN (0, 1))
        );
        CREATE TABLE IF NOT EXISTS parity_group_stripes (
            group_id INTEGER NOT NULL REFERENCES parity_groups(group_id) ON DELETE CASCADE,
            seq INTEGER NOT NULL, file_id INTEGER NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
            stripe_idx INTEGER NOT NULL, disk_idx INTEGER NOT NULL,
            disk_offset INTEGER NOT NULL, stored_len INTEGER NOT NULL, codec INTEGER NOT NULL,
            write_gen INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (group_id, seq)
        );
        CREATE INDEX IF NOT EXISTS idx_parity_stripes_key ON parity_group_stripes(file_id, stripe_idx);
        CREATE TRIGGER IF NOT EXISTS parity_group_remove_empty AFTER DELETE ON parity_group_stripes
        WHEN NOT EXISTS (SELECT 1 FROM parity_group_stripes WHERE group_id = OLD.group_id)
        BEGIN
            DELETE FROM parity_groups WHERE group_id = OLD.group_id;
        END;",
    )?;
    crate::meta::ensure_integer_column(conn, "parity_group_stripes", "write_gen")
}

pub(crate) fn insert(tx: &Transaction<'_>, group: &Group) -> Result<()> {
    tx.execute(
        "INSERT INTO parity_groups VALUES (?1, ?2, ?3, ?4, ?4, ?1, ?5)",
        params![group.id, group.disk, group.offset, group.size, group.crc],
    )?;
    let mut insert =
        tx.prepare("INSERT INTO parity_group_stripes (group_id, seq, file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)")?;
    for (seq, &((file, stripe), extent)) in group.stripes.iter().enumerate() {
        insert.execute(params![
            group.id,
            seq,
            file,
            stripe,
            extent.disk_idx,
            extent.disk_offset,
            extent.stored_len,
            extent.codec as u8,
            extent.write_gen,
        ])?;
    }
    Ok(())
}

// Old frames remain part of the XOR until the last live stripe in their group
// is replaced or removed. Groups are confined to one logical file.
pub(crate) fn prune(tx: &Transaction<'_>, file: u64) -> Result<()> {
    tx.execute(
        "DELETE FROM parity_groups WHERE group_id IN (
            SELECT p.group_id FROM parity_group_stripes p WHERE p.file_id = ?1
            EXCEPT SELECT p.group_id FROM parity_group_stripes p JOIN stripe_map s
              USING (file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec)
              WHERE p.file_id = ?1
        )",
        [file],
    )?;
    Ok(())
}

pub(crate) fn protected_ends(conn: &Connection, file: u64) -> Result<Vec<(usize, u64)>> {
    let mut query = conn.prepare_cached(
        "SELECT disk_idx, MAX(disk_offset + stored_len) FROM parity_group_stripes
         WHERE file_id = ?1 GROUP BY disk_idx",
    )?;
    let rows = query.query_map([file], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn protected_extents(
    conn: &Connection,
    file: u64,
    disk: usize,
) -> Result<Vec<(StripeKey, StripeExtent)>> {
    let mut query = conn.prepare_cached(
        "SELECT DISTINCT stripe_idx, disk_offset, stored_len, codec, write_gen FROM parity_group_stripes
         WHERE file_id = ?1 AND disk_idx = ?2 ORDER BY disk_offset, stripe_idx",
    )?;
    let rows = query.query_map(params![file, disk], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(3)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (file, row.get(0)?),
            StripeExtent {
                write_gen: row.get(4)?,
                disk_idx: disk,
                disk_offset: row.get(1)?,
                stored_len: row.get(2)?,
                codec,
            },
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn relocate(
    tx: &Transaction<'_>,
    file: u64,
    disk: usize,
    moves: &[(u64, u64, u64, u64)],
) -> Result<()> {
    if moves.is_empty() {
        return Ok(());
    }
    let mut select = tx.prepare(
        "SELECT group_id, seq FROM parity_group_stripes
         WHERE file_id = ?1 AND stripe_idx = ?2 AND disk_idx = ?3 AND disk_offset = ?4",
    )?;
    let mut updates = Vec::new();
    for &(stripe, from, to, write_gen) in moves {
        let rows = select.query_map(params![file, stripe, disk, from], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
        })?;
        for row in rows {
            let (group, seq) = row?;
            updates.push((group, seq, to, write_gen));
        }
    }
    let mut update = tx.prepare(
        "UPDATE parity_group_stripes SET disk_offset = ?3, write_gen = ?4 WHERE group_id = ?1 AND seq = ?2",
    )?;
    for (group, seq, to, write_gen) in updates {
        update.execute(params![group, seq, to, write_gen])?;
    }
    Ok(())
}

pub(crate) fn relocate_parity_disk(
    tx: &Transaction<'_>,
    group_id: u64,
    old_disk: u32,
    new_disk: u32,
    new_offset: u64,
) -> Result<()> {
    let updated = tx.execute(
        "UPDATE parity_groups SET parity_disk = ?1, parity_offset = ?2
         WHERE group_id = ?3 AND parity_disk = ?4 AND NOT EXISTS (
             SELECT 1 FROM parity_group_stripes WHERE group_id = ?3 AND disk_idx = ?1
         )",
        params![new_disk, new_offset, group_id, old_disk],
    )?;
    if updated != 1 {
        return Err(PoolError::InvalidPoolState(format!(
            "cannot relocate parity group {group_id} from member {old_disk} to member {new_disk}"
        )));
    }
    Ok(())
}

pub(crate) fn relocate_stripe_in_tx(
    tx: &Transaction<'_>,
    group_id: u64,
    file_id: u64,
    stripe_idx: u64,
    old_disk: usize,
    new_disk: usize,
    new_offset: u64,
) -> Result<()> {
    let updated = tx.execute(
        "UPDATE parity_group_stripes AS stripe SET disk_idx = ?1, disk_offset = ?2
         WHERE stripe.group_id = ?3 AND stripe.seq = (
             SELECT min(seq) FROM parity_group_stripes
             WHERE group_id = ?3 AND file_id = ?4 AND stripe_idx = ?5 AND disk_idx = ?6
             HAVING count(*) = 1
         ) AND NOT EXISTS (
             SELECT 1 FROM parity_groups WHERE group_id = ?3 AND parity_disk = ?1
         ) AND NOT EXISTS (
             SELECT 1 FROM parity_group_stripes AS sibling
             WHERE sibling.group_id = ?3 AND sibling.seq <> stripe.seq AND sibling.disk_idx = ?1
         )",
        params![new_disk, new_offset, group_id, file_id, stripe_idx, old_disk],
    )?;
    if updated != 1 {
        return Err(PoolError::InvalidPoolState(format!(
            "cannot relocate file {file_id} stripe {stripe_idx} in parity group {group_id} \
             from member {old_disk} to member {new_disk}"
        )));
    }
    Ok(())
}

pub(crate) fn find(
    conn: &Connection,
    key: StripeKey,
    extent: StripeExtent,
) -> Result<Option<Group>> {
    let group = conn
        .prepare_cached(
            "SELECT g.group_id, g.parity_disk, g.parity_offset, g.stripe_size, g.crc32
         FROM parity_group_stripes s JOIN parity_groups g USING (group_id)
         WHERE s.file_id = ?1 AND s.stripe_idx = ?2 AND s.disk_idx = ?3
           AND s.disk_offset = ?4 AND s.stored_len = ?5 AND s.codec = ?6
           AND s.write_gen = ?7
           AND g.parity_len = g.stripe_size AND g.write_gen = g.group_id",
        )?
        .query_row(
            params![
                key.0,
                key.1,
                extent.disk_idx,
                extent.disk_offset,
                extent.stored_len,
                extent.codec as u8,
                extent.write_gen,
            ],
            group_row,
        )
        .optional()?;
    group.map(|group| load_stripes(conn, group)).transpose()
}

fn group_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Group> {
    Ok(Group {
        id: row.get(0)?,
        disk: row.get(1)?,
        offset: row.get(2)?,
        size: row.get(3)?,
        crc: row.get(4)?,
        stripes: Vec::new(),
    })
}

pub(crate) fn all_groups(conn: &Connection) -> Result<Vec<Group>> {
    query_groups(conn, "", [])
}

pub(crate) fn next_scrub_parity_page(
    conn: &Connection,
    after: u64,
    last: u64,
    limit: usize,
) -> Result<Vec<Group>> {
    query_groups(
        conn,
        "WHERE g.group_id IN (
            SELECT group_id FROM parity_groups WHERE group_id > ?1 AND group_id <= ?2
            ORDER BY group_id LIMIT ?3
        )",
        params![after, last, i64::try_from(limit).unwrap_or(i64::MAX)],
    )
}

pub(crate) fn load_groups_by_ids(conn: &Connection, ids: &[u64]) -> Result<BTreeMap<u64, Group>> {
    let mut result = BTreeMap::new();
    for chunk in ids.chunks(900) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let groups = query_groups(
            conn,
            &format!("WHERE g.group_id IN ({placeholders})"),
            rusqlite::params_from_iter(chunk),
        )?;
        result.extend(groups.into_iter().map(|group| (group.id, group)));
    }
    Ok(result)
}

fn query_groups(
    conn: &Connection,
    filter: &str,
    bindings: impl rusqlite::Params,
) -> Result<Vec<Group>> {
    let sql = format!(
        "SELECT g.group_id, g.parity_disk, g.parity_offset, g.stripe_size, g.crc32,
                s.file_id, s.stripe_idx, s.disk_idx, s.disk_offset, s.stored_len, s.codec, s.write_gen
         FROM parity_groups g LEFT JOIN parity_group_stripes s USING (group_id)
         {filter} ORDER BY g.group_id, s.seq"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let mut rows = statement.query(bindings)?;
    let mut groups: Vec<Group> = Vec::new();
    while let Some(row) = rows.next()? {
        let id: u64 = row.get(0)?;
        if groups.last().is_none_or(|group| group.id != id) {
            groups.push(group_row(row)?);
        }
        // Keep empty groups visible so callers retain their existing error handling.
        if let Some(file) = row.get::<_, Option<u64>>(5)? {
            let codec = StoredCodec::try_from(row.get::<_, u8>(10)?)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            groups.last_mut().unwrap().stripes.push((
                (file, row.get(6)?),
                StripeExtent {
                    disk_idx: row.get(7)?,
                    disk_offset: row.get(8)?,
                    stored_len: row.get(9)?,
                    codec,
                    write_gen: row.get(11)?,
                },
            ));
        }
    }
    Ok(groups)
}

pub(crate) fn live_bytes(conn: &Connection, disk: u32) -> Result<u64> {
    Ok(conn.query_row(
        "SELECT coalesce(sum(parity_len + ?2), 0) FROM parity_groups WHERE parity_disk = ?1",
        params![disk, HEADER_LEN],
        |row| row.get(0),
    )?)
}

pub(crate) fn committed_end(conn: &Connection, disk: u32) -> Result<u64> {
    Ok(conn.query_row(
        "SELECT coalesce(max(parity_offset + parity_len + ?2), 0)
         FROM parity_groups WHERE parity_disk = ?1",
        params![disk, HEADER_LEN],
        |row| row.get(0),
    )?)
}

pub(crate) fn total_live_bytes(conn: &Connection) -> Result<u64> {
    Ok(conn.query_row(
        "SELECT coalesce(sum(parity_len + ?1), 0) FROM parity_groups",
        [HEADER_LEN],
        |row| row.get(0),
    )?)
}

pub(crate) fn pending_reclaim_bytes(
    conn: &Connection,
    roots: &BTreeMap<usize, PathBuf>,
) -> Result<u64> {
    if !roots.is_empty() {
        let mut pending = 0u64;
        for (&disk, root) in roots {
            let path = root.join("data").join("parity.par");
            let len = crate::meta::usage_file_len(&path)?
                .saturating_add(crate::meta::usage_file_len(&path.with_extension("par.compact"))?);
            pending = pending.saturating_add(len.saturating_sub(live_bytes(conn, disk as u32)?));
        }
        return Ok(pending);
    }
    // Offsets show dead gaps before live frames even without the member paths.
    Ok(conn.query_row(
        "SELECT coalesce(sum(tail_end - live), 0) FROM (
            SELECT max(parity_offset + parity_len + ?1) AS tail_end, sum(parity_len + ?1) AS live
            FROM parity_groups GROUP BY parity_disk
        )",
        [HEADER_LEN],
        |row| row.get(0),
    )?)
}

pub(crate) fn all_groups_for_disk(conn: &Connection, disk: u32) -> Result<Vec<Group>> {
    let mut groups = query_groups(conn, "WHERE g.parity_disk = ?1", [disk])?;
    groups.sort_by_key(|group| group.offset);
    Ok(groups)
}

pub(crate) fn groups_with_data_on_disk(conn: &Connection, disk: u32) -> Result<Vec<Group>> {
    query_groups(
        conn,
        "WHERE g.group_id IN (SELECT group_id FROM parity_group_stripes WHERE disk_idx = ?1)",
        [disk],
    )
}

fn load_stripes(conn: &Connection, mut group: Group) -> Result<Group> {
    let mut query = conn.prepare_cached(
        "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec, write_gen
         FROM parity_group_stripes WHERE group_id = ?1 ORDER BY seq",
    )?;
    let rows = query.query_map([group.id], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(5)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (row.get(0)?, row.get(1)?),
            StripeExtent {
                write_gen: row.get(6)?,
                disk_idx: row.get(2)?,
                disk_offset: row.get(3)?,
                stored_len: row.get(4)?,
                codec,
            },
        ))
    })?;
    group.stripes = rows.collect::<rusqlite::Result<_>>()?;
    Ok(group)
}

pub(crate) fn allocate_group_id(tx: &Transaction<'_>) -> Result<u64> {
    let id: i64 = tx.query_row(
        "SELECT max(next_write_gen, (SELECT coalesce(max(group_id), 0) + 1 FROM parity_groups))
         FROM pack_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    let next = id
        .checked_add(1)
        .ok_or_else(|| PoolError::InvalidPoolState("write generation exhausted".into()))?;
    tx.execute(
        "UPDATE pack_state SET next_write_gen = ?1 WHERE id = 1",
        [next],
    )?;
    Ok(id as u64)
}

pub(crate) fn begin_compaction(conn: &Connection, disk: u32) -> Result<()> {
    conn.execute(
        "INSERT INTO pending_parity_compaction VALUES (?1, 0)",
        [disk],
    )?;
    Ok(())
}

pub(crate) fn commit_compaction(
    tx: &Transaction<'_>,
    disk: u32,
    offsets: &[(u64, u64)],
) -> Result<()> {
    let mut update =
        tx.prepare("UPDATE parity_groups SET parity_offset = ?2 WHERE group_id = ?1")?;
    for &(id, offset) in offsets {
        update.execute(params![id, offset])?;
    }
    tx.execute(
        "UPDATE pending_parity_compaction SET ready = 1 WHERE disk_idx = ?1",
        [disk],
    )?;
    Ok(())
}

pub(crate) fn pending_compactions(conn: &Connection) -> Result<Vec<(u32, bool)>> {
    let mut query =
        conn.prepare("SELECT disk_idx, ready FROM pending_parity_compaction ORDER BY disk_idx")?;
    let rows = query.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn clear_compaction(conn: &Connection, disk: u32) -> Result<()> {
    conn.execute(
        "DELETE FROM pending_parity_compaction WHERE disk_idx = ?1",
        [disk],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_relocation_updates_group_locations_transactionally() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE nodes (id INTEGER PRIMARY KEY); INSERT INTO nodes VALUES (1);")
            .unwrap();
        ensure_schema(&conn).unwrap();
        let first = StripeExtent {
            write_gen: 0,
            disk_idx: 1,
            disk_offset: 256,
            stored_len: 100,
            codec: StoredCodec::Lz4,
        };
        let second = StripeExtent { disk_idx: 2, ..first };
        let original = Group {
            id: 10,
            disk: 0,
            offset: 128,
            size: 4096,
            crc: 123,
            stripes: vec![((1, 0), first), ((1, 1), second)],
        };
        let tx = conn.transaction().unwrap();
        insert(&tx, &original).unwrap();
        tx.commit().unwrap();

        let tx = conn.transaction().unwrap();
        for result in [
            relocate_parity_disk(&tx, 10, 0, 1, 512),
            relocate_parity_disk(&tx, 10, 2, 3, 512),
            relocate_stripe_in_tx(&tx, 10, 1, 0, 1, 0, 1024),
            relocate_stripe_in_tx(&tx, 10, 1, 0, 1, 2, 1024),
            relocate_stripe_in_tx(&tx, 10, 1, 0, 2, 4, 1024),
        ] {
            assert!(matches!(result, Err(PoolError::InvalidPoolState(_))));
        }
        assert!(all_groups_for_disk(&tx, 0).unwrap()[0] == original);

        relocate_parity_disk(&tx, 10, 0, 3, 512).unwrap();
        relocate_stripe_in_tx(&tx, 10, 1, 0, 1, 4, 1024).unwrap();
        assert!(all_groups_for_disk(&tx, 0).unwrap().is_empty());
        let moved_stripe = StripeExtent { disk_idx: 4, disk_offset: 1024, ..first };
        let expected = Group {
            disk: 3,
            offset: 512,
            stripes: vec![((1, 0), moved_stripe), ((1, 1), second)],
            ..original.clone()
        };
        assert!(all_groups_for_disk(&tx, 3).unwrap()[0] == expected);
        tx.rollback().unwrap();
        assert!(all_groups_for_disk(&conn, 0).unwrap()[0] == original);
        assert!(all_groups_for_disk(&conn, 3).unwrap().is_empty());

        let tx = conn.transaction().unwrap();
        relocate_parity_disk(&tx, 10, 0, 3, 512).unwrap();
        relocate_stripe_in_tx(&tx, 10, 1, 0, 1, 4, 1024).unwrap();
        tx.commit().unwrap();
        assert!(all_groups_for_disk(&conn, 0).unwrap().is_empty());
        assert!(all_groups_for_disk(&conn, 3).unwrap()[0] == expected);
        assert!(find(&conn, (1, 0), first).unwrap().is_none());
        assert!(find(&conn, (1, 0), moved_stripe).unwrap().unwrap() == expected);
    }

    #[test]
    fn parity_live_bytes_sum_frames_across_members() {
        let conn = Connection::open_in_memory().unwrap();
        ensure_schema(&conn).unwrap();
        assert_eq!(total_live_bytes(&conn).unwrap(), 0);
        conn.execute_batch(
            "INSERT INTO parity_groups VALUES (1, 0, 100, 4096, 4096, 1, 0);
             INSERT INTO parity_groups VALUES (2, 1, 0, 8192, 8192, 2, 0);",
        ).unwrap();
        assert_eq!(live_bytes(&conn, 0).unwrap(), 4128);
        assert_eq!(live_bytes(&conn, 1).unwrap(), 8224);
        assert_eq!(total_live_bytes(&conn).unwrap(), 12352);
        assert_eq!(pending_reclaim_bytes(&conn, &BTreeMap::new()).unwrap(), 100);
    }
}
