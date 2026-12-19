use super::frame::{crc32, field};
use crate::{PayloadMask, PoolError, Result};

const MAGIC: &[u8; 8] = b"USBPAR1\0";
const DOMAIN_PARITY: u32 = 6;
pub(crate) const HEADER_LEN: usize = 32;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Group {
    pub id: u64,
    pub size: usize,
    pub crc: u32,
}

impl Group {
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
