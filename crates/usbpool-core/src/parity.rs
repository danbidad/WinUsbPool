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
            PRIMARY KEY (group_id, seq)
        );
        CREATE INDEX IF NOT EXISTS idx_parity_stripes_key ON parity_group_stripes(file_id, stripe_idx);
        CREATE TRIGGER IF NOT EXISTS parity_group_remove_empty AFTER DELETE ON parity_group_stripes
        WHEN NOT EXISTS (SELECT 1 FROM parity_group_stripes WHERE group_id = OLD.group_id)
        BEGIN
            DELETE FROM parity_groups WHERE group_id = OLD.group_id;
        END;",
    )?;
    Ok(())
}

pub(crate) fn insert(tx: &Transaction<'_>, group: &Group) -> Result<()> {
    tx.execute(
        "INSERT INTO parity_groups VALUES (?1, ?2, ?3, ?4, ?4, ?1, ?5)",
        params![group.id, group.disk, group.offset, group.size, group.crc],
    )?;
    let mut insert =
        tx.prepare("INSERT INTO parity_group_stripes VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)")?;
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
        "SELECT DISTINCT stripe_idx, disk_offset, stored_len, codec FROM parity_group_stripes
         WHERE file_id = ?1 AND disk_idx = ?2 ORDER BY disk_offset, stripe_idx",
    )?;
    let rows = query.query_map(params![file, disk], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(3)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (file, row.get(0)?),
            StripeExtent {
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
    moves: &[(u64, u64, u64)],
) -> Result<()> {
    if moves.is_empty() {
        return Ok(());
    }
    let mut select = tx.prepare(
        "SELECT group_id, seq FROM parity_group_stripes
         WHERE file_id = ?1 AND stripe_idx = ?2 AND disk_idx = ?3 AND disk_offset = ?4",
    )?;
    let mut updates = Vec::new();
    for &(stripe, from, to) in moves {
        if from != to {
            let rows = select.query_map(params![file, stripe, disk, from], |row| {
                Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
            })?;
            for row in rows {
                let (group, seq) = row?;
                updates.push((group, seq, to));
            }
        }
    }
    let mut update = tx.prepare(
        "UPDATE parity_group_stripes SET disk_offset = ?3 WHERE group_id = ?1 AND seq = ?2",
    )?;
    for (group, seq, to) in updates {
        update.execute(params![group, seq, to])?;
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
           AND g.parity_len = g.stripe_size AND g.write_gen = g.group_id",
        )?
        .query_row(
            params![
                key.0,
                key.1,
                extent.disk_idx,
                extent.disk_offset,
                extent.stored_len,
                extent.codec as u8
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
    let mut query = conn.prepare(
        "SELECT group_id, parity_disk, parity_offset, stripe_size, crc32 FROM parity_groups ORDER BY group_id"
    )?;
    let rows = query.query_map([], group_row)?;
    rows.map(|row| load_stripes(conn, row?)).collect()
}

pub(crate) fn live_bytes(conn: &Connection, disk: u32) -> Result<u64> {
    Ok(conn.query_row(
        "SELECT coalesce(sum(stripe_size + ?2), 0) FROM parity_groups WHERE parity_disk = ?1",
        params![disk, HEADER_LEN],
        |row| row.get(0),
    )?)
}

pub(crate) fn all_groups_for_disk(conn: &Connection, disk: u32) -> Result<Vec<Group>> {
    let mut query = conn.prepare(
        "SELECT group_id, parity_disk, parity_offset, stripe_size, crc32 FROM parity_groups
         WHERE parity_disk = ?1 ORDER BY parity_offset",
    )?;
    let rows = query.query_map([disk], group_row)?;
    rows.map(|row| load_stripes(conn, row?)).collect()
}

fn load_stripes(conn: &Connection, mut group: Group) -> Result<Group> {
    let mut query = conn.prepare_cached(
        "SELECT file_id, stripe_idx, disk_idx, disk_offset, stored_len, codec
         FROM parity_group_stripes WHERE group_id = ?1 ORDER BY seq",
    )?;
    let rows = query.query_map([group.id], |row| {
        let codec = StoredCodec::try_from(row.get::<_, u8>(5)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok((
            (row.get(0)?, row.get(1)?),
            StripeExtent {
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
