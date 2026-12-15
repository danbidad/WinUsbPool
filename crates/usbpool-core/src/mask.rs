use crate::{PoolError, Result};

pub const DOMAIN_STRIPE: u32 = 1;
pub const DOMAIN_TAIL: u32 = 2;
pub const DOMAIN_STAGE: u32 = 3;
pub const DOMAIN_PACK: u32 = 4;
pub const DOMAIN_META_BACKUP: u32 = 5;
pub const DOMAIN_RECOVERY_LOG: u32 = 7;
pub const DOMAIN_COMMIT_V5: u32 = 8;

impl PayloadMask {
    pub(crate) fn key_hash(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::digest(self.key).into()
    }
}

/// Reversible on-disk payload masking with a key stored in the pool manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadMask {
    key: [u8; 32],
}

impl PayloadMask {
    pub const fn from_key(key: [u8; 32]) -> Self {
        Self { key }
    }

    pub fn random() -> Self {
        let mut key = [0; 32];
        for chunk in key.as_chunks_mut::<16>().0 {
            chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        }
        Self { key }
    }

    pub fn from_hex(hex: &str) -> Result<Self> {
        fn invalid_key() -> PoolError {
            PoolError::InvalidConfig("payload mask key must contain 64 hex digits".into())
        }

        let mut key = [0; 32];
        if hex.len() != key.len() * 2 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(invalid_key());
        }
        for (index, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[index * 2..][..2], 16).map_err(|_| invalid_key())?;
        }
        Ok(Self { key })
    }

    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut hex = String::with_capacity(64);
        for byte in self.key {
            hex.push(char::from(HEX[(byte >> 4) as usize]));
            hex.push(char::from(HEX[(byte & 0xf) as usize]));
        }
        hex
    }

    pub fn apply(
        &self,
        domain: u32,
        file_id: u64,
        secondary: u64,
        byte_offset: u64,
        mut buf: &mut [u8],
    ) {
        let mut counter = byte_offset / 64;
        let mut within = (byte_offset % 64) as usize;
        let mut state = [
            0x6170_7865 ^ domain,
            0x3320_646e ^ secondary as u32,
            0x7962_2d32 ^ (secondary >> 32) as u32,
            0x6b20_6574,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            file_id as u32,
            (file_id >> 32) as u32,
        ];
        for (word, bytes) in state[4..12].iter_mut().zip(self.key.as_chunks::<4>().0) {
            *word = u32::from_le_bytes(*bytes);
        }
        while !buf.is_empty() {
            state[12] = counter as u32;
            state[13] = (counter >> 32) as u32;
            let stream = chacha_block(&state, 4);
            let count = buf.len().min(stream.len() - within);
            for (byte, mask) in buf[..count].iter_mut().zip(&stream[within..]) {
                *byte ^= mask;
            }
            buf = &mut buf[count..];
            counter += 1;
            within = 0;
        }
    }
}

pub(crate) fn chacha_block(state: &[u32; 16], double_rounds: usize) -> [u8; 64] {
    let mut words = *state;
    for _ in 0..double_rounds {
        quarter_round(&mut words, 0, 4, 8, 12);
        quarter_round(&mut words, 1, 5, 9, 13);
        quarter_round(&mut words, 2, 6, 10, 14);
        quarter_round(&mut words, 3, 7, 11, 15);
        quarter_round(&mut words, 0, 5, 10, 15);
        quarter_round(&mut words, 1, 6, 11, 12);
        quarter_round(&mut words, 2, 7, 8, 13);
        quarter_round(&mut words, 3, 4, 9, 14);
    }
    let mut stream = [0; 64];
    for ((word, initial), out) in words
        .into_iter()
        .zip(state)
        .zip(stream.as_chunks_mut::<4>().0)
    {
        out.copy_from_slice(&word.wrapping_add(*initial).to_le_bytes());
    }
    stream
}

fn quarter_round(words: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(16);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(12);
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(8);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(7);
}
