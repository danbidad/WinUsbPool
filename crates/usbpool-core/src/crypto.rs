//! Authentication and key wrapping for new formats. The legacy payload mask is separate.

use std::io::{Error, ErrorKind};

use serde::{Deserialize, Serialize};

use crate::mask::chacha_block;
use crate::Result;

const TAG_LEN: usize = 16;
const MAX_CHACHA_BYTES: u64 = u32::MAX as u64 * 64;
const PASSWORD_ROUNDS: u32 = 100_000;
const PASSWORD_AAD: &[u8] = b"WinUsbPool password wrapped key v1";

/// ChaCha20 with an independent HMAC-SHA256 key and a 128-bit authentication tag.
/// Use each nonce at most once with a given key.
pub struct AeadCipher {
    encryption_key: [u8; 32],
    mac: HmacSha256,
}

impl AeadCipher {
    pub fn new(key: [u8; 32]) -> Self {
        let root = HmacSha256::new(&key);
        Self {
            encryption_key: root.sign(&[b"WinUsbPool AEAD v1 encryption"]),
            mac: HmacSha256::new(&root.sign(&[b"WinUsbPool AEAD v1 authentication"])),
        }
    }

    /// Returns the ciphertext followed by the tag. Panics above the ChaCha20 counter limit.
    pub fn seal(&self, nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
        assert!(plaintext.len() as u64 <= MAX_CHACHA_BYTES);
        let mut sealed = plaintext.to_vec();
        self.apply(nonce, &mut sealed);
        sealed.extend_from_slice(&self.tag(nonce, aad, &sealed));
        sealed
    }

    pub fn open(&self, nonce: &[u8; 12], aad: &[u8], ciphertext_and_tag: &[u8]) -> Result<Vec<u8>> {
        let invalid = || Error::new(ErrorKind::InvalidData, "AEAD authentication failed");
        let length = ciphertext_and_tag
            .len()
            .checked_sub(TAG_LEN)
            .ok_or_else(invalid)?;
        let (ciphertext, actual_tag) = ciphertext_and_tag.split_at(length);
        if length as u64 > MAX_CHACHA_BYTES {
            return Err(invalid().into());
        }
        let mut difference = 0;
        for (expected, actual) in self.tag(nonce, aad, ciphertext).into_iter().zip(actual_tag) {
            difference |= std::hint::black_box(expected ^ actual);
        }
        if difference != 0 {
            return Err(invalid().into());
        }
        let mut plaintext = ciphertext.to_vec();
        self.apply(nonce, &mut plaintext);
        Ok(plaintext)
    }

    fn tag(&self, nonce: &[u8; 12], aad: &[u8], ciphertext: &[u8]) -> [u8; TAG_LEN] {
        let tag = self
            .mac
            .sign(&[nonce, &(aad.len() as u64).to_le_bytes(), aad, ciphertext]);
        *tag.first_chunk().unwrap()
    }

    fn apply(&self, nonce: &[u8; 12], bytes: &mut [u8]) {
        let mut state = [0; 16];
        state[..4].copy_from_slice(&[0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574]);
        for (word, bytes) in state[4..12]
            .iter_mut()
            .zip(self.encryption_key.as_chunks().0)
        {
            *word = u32::from_le_bytes(*bytes);
        }
        for (word, bytes) in state[13..].iter_mut().zip(nonce.as_chunks().0) {
            *word = u32::from_le_bytes(*bytes);
        }
        for (index, chunk) in bytes.chunks_mut(64).enumerate() {
            state[12] = (index + 1) as u32;
            for (byte, mask) in chunk.iter_mut().zip(chacha_block(&state, 10)) {
                *byte ^= mask;
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PasswordWrappedKey {
    pub salt: [u8; 16],
    pub nonce: [u8; 12],
    pub ciphertext_and_tag: Vec<u8>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyEnvelope {
    pub dpapi_wrapped_b64: Option<String>,
    pub password_wrapped: Option<PasswordWrappedKey>,
}

impl KeyEnvelope {
    /// Wraps for the current Windows user, with an optional portable password copy.
    /// On other platforms a password is required.
    pub fn wrap(key: &[u8; 32], password: Option<&[u8]>) -> Result<Self> {
        #[cfg(windows)]
        let dpapi_wrapped_b64 = Some(dpapi::encode_base64(&wrap_key_dpapi(key)?)?);
        #[cfg(not(windows))]
        let dpapi_wrapped_b64 = {
            if password.is_none() {
                return Err(dpapi_unavailable());
            }
            None
        };
        Ok(Self {
            dpapi_wrapped_b64,
            password_wrapped: password.map(|password| wrap_key_with_password(key, password)),
        })
    }

    pub fn unwrap_dpapi(&self) -> Result<[u8; 32]> {
        #[cfg(windows)]
        {
            let encoded = self
                .dpapi_wrapped_b64
                .as_deref()
                .ok_or(crate::PoolError::NotFound)?;
            unwrap_key_dpapi(&dpapi::decode_base64(encoded)?)
        }
        #[cfg(not(windows))]
        Err(dpapi_unavailable())
    }

    pub fn unwrap_with_password(&self, password: &[u8]) -> Result<[u8; 32]> {
        let wrapped = self
            .password_wrapped
            .as_ref()
            .ok_or(crate::PoolError::NotFound)?;
        unwrap_key_with_password(wrapped, password)
    }
}

pub fn wrap_key_with_password(key: &[u8; 32], password: &[u8]) -> PasswordWrappedKey {
    let salt = random_bytes();
    let nonce = random_bytes();
    let cipher = AeadCipher::new(pbkdf2(password, &salt, PASSWORD_ROUNDS));
    PasswordWrappedKey {
        salt,
        nonce,
        ciphertext_and_tag: cipher.seal(&nonce, PASSWORD_AAD, key),
    }
}

pub fn unwrap_key_with_password(wrapped: &PasswordWrappedKey, password: &[u8]) -> Result<[u8; 32]> {
    if wrapped.ciphertext_and_tag.len() != 32 + TAG_LEN {
        return Err(invalid_key_length());
    }
    let cipher = AeadCipher::new(pbkdf2(password, &wrapped.salt, PASSWORD_ROUNDS));
    cipher
        .open(&wrapped.nonce, PASSWORD_AAD, &wrapped.ciphertext_and_tag)?
        .try_into()
        .map_err(|_| invalid_key_length())
}

fn invalid_key_length() -> crate::PoolError {
    Error::new(ErrorKind::InvalidData, "invalid wrapped key length").into()
}

fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    // UUID v4 uses OS randomness. Skip the bytes containing the version and variant bits.
    for chunk in bytes.chunks_mut(14) {
        let uuid = uuid::Uuid::new_v4();
        let random = uuid
            .as_bytes()
            .iter()
            .enumerate()
            .filter(|(i, _)| !matches!(i, 6 | 8));
        for (dest, (_, source)) in chunk.iter_mut().zip(random) {
            *dest = *source;
        }
    }
    bytes
}

fn pbkdf2(password: &[u8], salt: &[u8], rounds: u32) -> [u8; 32] {
    let mac = HmacSha256::new(password);
    // One SHA-256 output block supplies the whole 32-byte key.
    let mut current = mac.sign(&[salt, &1_u32.to_be_bytes()]);
    let mut derived = current;
    for _ in 1..rounds {
        current = mac.sign(&[&current]);
        for (byte, next) in derived.iter_mut().zip(current) {
            *byte ^= next;
        }
    }
    derived
}

#[cfg(windows)]
pub use dpapi::{unwrap_key_dpapi, wrap_key_dpapi};

#[cfg(not(windows))]
pub fn wrap_key_dpapi(_key: &[u8; 32]) -> Result<Vec<u8>> {
    Err(dpapi_unavailable())
}

#[cfg(not(windows))]
pub fn unwrap_key_dpapi(_wrapped: &[u8]) -> Result<[u8; 32]> {
    Err(dpapi_unavailable())
}

#[cfg(not(windows))]
fn dpapi_unavailable() -> crate::PoolError {
    Error::new(ErrorKind::Unsupported, "DPAPI is only available on Windows").into()
}

#[cfg(windows)]
mod dpapi {
    use std::ffi::c_void;
    use std::ptr::{null, null_mut};

    use windows_sys::Win32::Foundation::LocalFree;

    use super::*;

    const CRYPTPROTECT_UI_FORBIDDEN: u32 = 1;
    const CRYPTPROTECT_LOCAL_MACHINE: u32 = 4;
    const CRYPT_STRING_BASE64: u32 = 1;
    const CRYPT_STRING_NOCRLF: u32 = 0x4000_0000;
    const CRYPT_STRING_STRICT: u32 = 0x2000_0000;

    #[repr(C)]
    struct Blob {
        size: u32,
        data: *mut u8,
    }

    #[link(name = "crypt32")]
    unsafe extern "system" {
        fn CryptProtectData(
            input: *const Blob,
            description: *const u16,
            entropy: *const Blob,
            reserved: *mut c_void,
            prompt: *mut c_void,
            flags: u32,
            output: *mut Blob,
        ) -> i32;
        fn CryptUnprotectData(
            input: *const Blob,
            description: *mut *mut u16,
            entropy: *const Blob,
            reserved: *mut c_void,
            prompt: *mut c_void,
            flags: u32,
            output: *mut Blob,
        ) -> i32;
        fn CryptBinaryToStringA(
            data: *const u8,
            size: u32,
            flags: u32,
            text: *mut u8,
            text_size: *mut u32,
        ) -> i32;
        fn CryptStringToBinaryA(
            text: *const u8,
            text_size: u32,
            flags: u32,
            data: *mut u8,
            size: *mut u32,
            skipped: *mut u32,
            actual_flags: *mut u32,
        ) -> i32;
    }

    struct LocalBlob(Blob);

    impl LocalBlob {
        fn new() -> Self {
            Self(Blob {
                size: 0,
                data: null_mut(),
            })
        }

        fn bytes(&self) -> &[u8] {
            if self.0.size == 0 {
                &[]
            } else {
                // DPAPI allocates this buffer and reports its size.
                unsafe { std::slice::from_raw_parts(self.0.data, self.0.size as usize) }
            }
        }
    }

    impl Drop for LocalBlob {
        fn drop(&mut self) {
            if !self.0.data.is_null() {
                unsafe {
                    for index in 0..self.0.size as usize {
                        self.0.data.add(index).write_volatile(0);
                    }
                    LocalFree(self.0.data.cast());
                }
            }
        }
    }

    /// Protects the key with Windows user-scope and machine-scope DPAPI layers.
    pub fn wrap_key_dpapi(key: &[u8; 32]) -> Result<Vec<u8>> {
        // A user-scope blob can travel with a roaming profile. Nest it inside a machine-scope blob.
        let user_blob = protect(key, 0)?;
        Ok(protect(user_blob.bytes(), CRYPTPROTECT_LOCAL_MACHINE)?
            .bytes()
            .to_vec())
    }

    pub fn unwrap_key_dpapi(wrapped: &[u8]) -> Result<[u8; 32]> {
        let user_blob = unprotect(wrapped)?;
        unprotect(user_blob.bytes())?
            .bytes()
            .try_into()
            .map_err(|_| invalid_key_length())
    }

    fn protect(data: &[u8], scope: u32) -> Result<LocalBlob> {
        let input = Blob {
            size: checked_size(data.len())?,
            data: data.as_ptr().cast_mut(),
        };
        let mut output = LocalBlob::new();
        // DPAPI reads the input and allocates the output with LocalAlloc.
        if unsafe {
            CryptProtectData(
                &input,
                null(),
                null(),
                null_mut(),
                null_mut(),
                CRYPTPROTECT_UI_FORBIDDEN | scope,
                &mut output.0,
            )
        } == 0
        {
            return Err(Error::last_os_error().into());
        }
        Ok(output)
    }

    fn unprotect(wrapped: &[u8]) -> Result<LocalBlob> {
        let input = Blob {
            size: checked_size(wrapped.len())?,
            data: wrapped.as_ptr().cast_mut(),
        };
        let mut output = LocalBlob::new();
        if unsafe {
            CryptUnprotectData(
                &input,
                null_mut(),
                null(),
                null_mut(),
                null_mut(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output.0,
            )
        } == 0
        {
            return Err(Error::last_os_error().into());
        }
        Ok(output)
    }

    fn checked_size(size: usize) -> Result<u32> {
        u32::try_from(size).map_err(|_| invalid_key_length())
    }

    pub(super) fn encode_base64(data: &[u8]) -> Result<String> {
        let size = checked_size(data.len())?;
        let flags = CRYPT_STRING_BASE64 | CRYPT_STRING_NOCRLF;
        let mut text_size = 0;
        if unsafe { CryptBinaryToStringA(data.as_ptr(), size, flags, null_mut(), &mut text_size) }
            == 0
        {
            return Err(Error::last_os_error().into());
        }
        let mut text = vec![0; text_size as usize];
        if unsafe {
            CryptBinaryToStringA(
                data.as_ptr(),
                size,
                flags,
                text.as_mut_ptr(),
                &mut text_size,
            )
        } == 0
        {
            return Err(Error::last_os_error().into());
        }
        // The second call reports the length excluding the terminator.
        text.truncate(text_size as usize);
        String::from_utf8(text).map_err(|error| Error::new(ErrorKind::InvalidData, error).into())
    }

    pub(super) fn decode_base64(text: &str) -> Result<Vec<u8>> {
        if text.is_empty() {
            return Err(invalid_key_length());
        }
        let text_size = checked_size(text.len())?;
        let flags = CRYPT_STRING_BASE64 | CRYPT_STRING_STRICT;
        let mut size = 0;
        let decode = |data, size| unsafe {
            CryptStringToBinaryA(
                text.as_ptr(),
                text_size,
                flags,
                data,
                size,
                null_mut(),
                null_mut(),
            )
        };
        if decode(null_mut(), &mut size) == 0 {
            return Err(Error::last_os_error().into());
        }
        let mut data = vec![0; size as usize];
        if decode(data.as_mut_ptr(), &mut size) == 0 {
            return Err(Error::last_os_error().into());
        }
        data.truncate(size as usize);
        Ok(data)
    }
}

struct HmacSha256 {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256 {
    fn new(key: &[u8]) -> Self {
        let hashed;
        let key = if key.len() > 64 {
            let mut hash = Sha256::new();
            hash.update(key);
            hashed = hash.finish();
            &hashed
        } else {
            key
        };
        let mut inner = Sha256::new();
        let mut outer = Sha256::new();
        let mut ipad = [0x36; 64];
        let mut opad = [0x5c; 64];
        for ((inner_byte, outer_byte), key_byte) in ipad.iter_mut().zip(&mut opad).zip(key) {
            *inner_byte ^= key_byte;
            *outer_byte ^= key_byte;
        }
        inner.update(&ipad);
        outer.update(&opad);
        Self { inner, outer }
    }

    fn sign(&self, parts: &[&[u8]]) -> [u8; 32] {
        let mut inner = self.inner.clone();
        let mut outer = self.outer.clone();
        for part in parts {
            inner.update(part);
        }
        outer.update(&inner.finish());
        outer.finish()
    }
}

#[derive(Clone)]
struct Sha256 {
    state: [u32; 8],
    pending: [u8; 64],
    len: u64,
}

impl Sha256 {
    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            pending: [0; 64],
            len: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        let used = (self.len % 64) as usize;
        self.len = self.len.wrapping_add(data.len() as u64);
        if used != 0 {
            let count = data.len().min(64 - used);
            self.pending[used..used + count].copy_from_slice(&data[..count]);
            if used + count < 64 {
                return;
            }
            Self::compress(&mut self.state, &self.pending);
            data = &data[count..];
        }
        let (blocks, remainder) = data.as_chunks();
        for block in blocks {
            Self::compress(&mut self.state, block);
        }
        self.pending[..remainder.len()].copy_from_slice(remainder);
    }

    fn finish(mut self) -> [u8; 32] {
        let bit_len = self.len.wrapping_mul(8);
        let used = (self.len % 64) as usize;
        let mut padding = [0; 64];
        padding[0] = 0x80;
        let count = if used < 56 { 56 - used } else { 120 - used };
        self.update(&padding[..count]);
        self.update(&bit_len.to_be_bytes());
        let mut output = [0; 32];
        for (word, bytes) in self.state.into_iter().zip(output.as_chunks_mut::<4>().0) {
            *bytes = word.to_be_bytes();
        }
        output
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        const K: [u32; 64] = [
            0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
            0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
            0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
            0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
            0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
            0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
            0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
            0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
            0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
            0xc67178f2,
        ];
        let mut schedule = [0_u32; 64];
        for (word, bytes) in schedule.iter_mut().zip(block.as_chunks().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for i in 16..64 {
            let x = schedule[i - 15];
            let y = schedule[i - 2];
            let sigma0 = x.rotate_right(7) ^ x.rotate_right(18) ^ (x >> 3);
            let sigma1 = y.rotate_right(17) ^ y.rotate_right(19) ^ (y >> 10);
            schedule[i] = schedule[i - 16]
                .wrapping_add(sigma0)
                .wrapping_add(schedule[i - 7])
                .wrapping_add(sigma1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for (constant, word) in K.into_iter().zip(schedule) {
            let choose = (e & f) ^ (!e & g);
            let sum_e = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let first = h
                .wrapping_add(sum_e)
                .wrapping_add(choose)
                .wrapping_add(constant)
                .wrapping_add(word);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            let sum_a = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(first);
            d = c;
            c = b;
            b = a;
            a = first.wrapping_add(sum_a.wrapping_add(majority));
        }
        for (word, value) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *word = word.wrapping_add(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_hex(hex: &str) -> Vec<u8> {
        fn nibble(byte: u8) -> u8 {
            match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => panic!("invalid hexadecimal digit"),
            }
        }

        let mut bytes = hex.as_bytes().iter().copied();
        let mut decoded = Vec::with_capacity(hex.len() / 2);
        loop {
            match (bytes.next(), bytes.next()) {
                (None, None) => return decoded,
                (Some(high), Some(low)) => decoded.push((nibble(high) << 4) | nibble(low)),
                _ => panic!("hexadecimal string has an odd number of digits"),
            }
        }
    }

    #[test]
    fn sha256_matches_known_answer() {
        let mut hash = Sha256::new();
        hash.update(b"abc");
        assert_eq!(
            hash.finish().as_slice(),
            decode_hex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        );
    }

    #[test]
    fn hmac_sha256_matches_rfc4231_vectors() {
        let mac = HmacSha256::new(&[0x0b; 20]);
        assert_eq!(
            mac.sign(&[b"Hi There"]).as_slice(),
            decode_hex("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7")
        );

        let mac = HmacSha256::new(&[0xaa; 131]);
        let data = b"Test Using Larger Than Block-Size Key - Hash Key First";
        assert_eq!(
            mac.sign(&[data]).as_slice(),
            decode_hex("60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54")
        );
    }

    #[test]
    fn pbkdf2_sha256_matches_known_answers() {
        assert_eq!(
            pbkdf2(b"password", b"salt", 1).as_slice(),
            decode_hex("120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b")
        );
        assert_eq!(
            pbkdf2(b"password", b"salt", 2).as_slice(),
            decode_hex("ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43")
        );
    }

    #[test]
    fn chacha20_block_matches_rfc8439_vector() {
        let mut state = [0; 16];
        state[..4].copy_from_slice(&[0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574]);
        let key: Vec<_> = (0_u8..32).collect();
        for (word, bytes) in state[4..12].iter_mut().zip(key.as_chunks::<4>().0) {
            *word = u32::from_le_bytes(*bytes);
        }
        state[12] = 1;
        state[13] = 0x0900_0000;
        state[14] = 0x4a00_0000;

        assert_eq!(
            chacha_block(&state, 10).as_slice(),
            decode_hex(concat!(
                "10f1e7e4d13b5915500fdd1fa32071c4",
                "c7d1f4c733c068030422aa9ac3d46c4e",
                "d2826446079faa0914c2d705d98b02a2",
                "b5129cd1de164eb9cbd083e8a2503c4e"
            ))
        );
    }

    #[test]
    fn aead_round_trips_and_rejects_single_bit_changes() {
        let cipher = AeadCipher::new([0x42; 32]);
        let nonce = [0x24; 12];
        let aad = b"authenticated header";
        let plaintext: Vec<_> = (0_u8..200).collect();
        let sealed = cipher.seal(&nonce, aad, &plaintext);
        assert_eq!(sealed.len(), plaintext.len() + TAG_LEN);
        assert_eq!(cipher.open(&nonce, aad, &sealed).unwrap(), plaintext);

        let mut changed_ciphertext = sealed.clone();
        changed_ciphertext[17] ^= 1;
        assert!(cipher.open(&nonce, aad, &changed_ciphertext).is_err());

        let mut changed_tag = sealed.clone();
        *changed_tag.last_mut().unwrap() ^= 1;
        assert!(cipher.open(&nonce, aad, &changed_tag).is_err());

        let mut changed_aad = aad.to_vec();
        changed_aad[0] ^= 1;
        assert!(cipher.open(&nonce, &changed_aad, &sealed).is_err());
    }

    #[test]
    fn password_wrapping_round_trips_and_rejects_wrong_password() {
        let key = [0x6d; 32];
        let wrapped = wrap_key_with_password(&key, b"correct horse battery staple");
        assert_eq!(
            unwrap_key_with_password(&wrapped, b"correct horse battery staple").unwrap(),
            key
        );
        assert!(unwrap_key_with_password(&wrapped, b"wrong password").is_err());
    }

    #[test]
    fn key_envelope_round_trips_through_json() {
        let key = [0x3c; 32];
        let envelope = KeyEnvelope::wrap(&key, Some(b"portable password")).unwrap();
        let json = serde_json::to_string(&envelope).unwrap();
        let restored: KeyEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(restored, envelope);
        assert_eq!(
            restored.unwrap_with_password(b"portable password").unwrap(),
            key
        );
    }

    #[cfg(windows)]
    #[test]
    fn dpapi_wrapping_round_trips() {
        let key = [0xa5; 32];
        let wrapped = wrap_key_dpapi(&key).unwrap();
        assert_eq!(unwrap_key_dpapi(&wrapped).unwrap(), key);

        let envelope = KeyEnvelope::wrap(&key, None).unwrap();
        assert!(envelope.dpapi_wrapped_b64.is_some());
        assert_eq!(envelope.unwrap_dpapi().unwrap(), key);
    }
}
