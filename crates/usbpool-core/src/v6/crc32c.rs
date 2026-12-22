use super::{CLUSTER_SIZE, SLAB_CRC_ROW_BYTES, STRIPE_CLUSTERS};

const fn tables() -> [[u32; 256]; 8] {
    let mut tables = [[0; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut row = 1;
    while row < 8 {
        i = 0;
        while i < 256 {
            let crc = tables[row - 1][i];
            tables[row][i] = (crc >> 8) ^ tables[0][(crc & 255) as usize];
            i += 1;
        }
        row += 1;
    }
    tables
}

static TABLES: [[u32; 256]; 8] = tables();

fn software(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    let chunks = data.chunks_exact(8);
    for chunk in chunks.clone() {
        let word = u64::from_le_bytes(chunk.try_into().unwrap()) ^ u64::from(crc);
        crc = 0;
        for (i, byte) in word.to_le_bytes().into_iter().enumerate() {
            crc ^= TABLES[7 - i][byte as usize];
        }
    }
    for &byte in chunks.remainder() {
        crc = (crc >> 8) ^ TABLES[0][((crc as u8) ^ byte) as usize];
    }
    !crc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn hardware(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};
    let mut crc = u64::from(!0u32);
    let chunks = data.chunks_exact(8);
    for chunk in chunks.clone() {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(chunk.try_into().unwrap()));
    }
    let mut crc = crc as u32;
    for &byte in chunks.remainder() {
        crc = _mm_crc32_u8(crc, byte);
    }
    !crc
}

pub fn crc32c(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // The runtime feature check guards the target-feature call.
        return unsafe { hardware(data) };
    }
    software(data)
}

pub fn nonzero_crc32c(data: &[u8]) -> u32 {
    crc32c(data).max(1)
}

pub fn verify_cluster_crc(buf: &[u8], stored_crc: u32) -> bool {
    if stored_crc == 0 {
        buf.iter().all(|&byte| byte == 0)
    } else {
        nonzero_crc32c(buf) == stored_crc
    }
}

pub type CrcRow = [u32; STRIPE_CLUSTERS];

/// A mirror patch packs selected clusters in ascending slot order.
pub(crate) fn verify_mirror_patch(mask: u16, data: &[u8], crcs: &CrcRow) -> bool {
    mask != 0
        && data.len() == mask.count_ones() as usize * CLUSTER_SIZE
        && crcs
            .iter()
            .enumerate()
            .filter(|(slot, _)| mask & (1 << slot) != 0)
            .zip(data.chunks_exact(CLUSTER_SIZE))
            .all(|((_, &crc), cluster)| verify_cluster_crc(cluster, crc))
}

pub fn encode_crc_row(row: &CrcRow) -> [u8; SLAB_CRC_ROW_BYTES] {
    let mut bytes = [0; SLAB_CRC_ROW_BYTES];
    for (slot, value) in bytes.chunks_exact_mut(4).zip(row) {
        slot.copy_from_slice(&value.to_le_bytes());
    }
    bytes
}

pub fn decode_crc_row(bytes: &[u8; SLAB_CRC_ROW_BYTES]) -> CrcRow {
    std::array::from_fn(|i| u32::from_le_bytes(super::le(bytes, i * 4)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_and_sentinel() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(software(b"123456789"), 0xe306_9283);
        assert_eq!(nonzero_crc32c(b""), 1);
        assert!(verify_cluster_crc(&[0; 17], 0));
        assert!(!verify_cluster_crc(&[1], 0));
        let row = std::array::from_fn(|i| i as u32 * 0x10101);
        assert_eq!(decode_crc_row(&encode_crc_row(&row)), row);
    }
}
