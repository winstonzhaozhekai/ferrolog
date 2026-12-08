//! Turns a record into one 256-byte slot and back (ADR 001, "Record").

use crate::LogError;

pub(crate) const SLOT_SIZE: usize = 256;
const HEADER_SIZE: usize = 32;

/// The largest report that fits in a slot, in bytes.
pub const MAX_REPORT: usize = SLOT_SIZE - HEADER_SIZE;

/// A record read back from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    /// When the trade happened, from the producer. Nanoseconds since 1970 UTC.
    pub exchange_ts: u64,
    /// When ferrolog stored it. Nanoseconds since 1970 UTC.
    pub broker_ts: u64,
    pub report: Vec<u8>,
}

pub(crate) fn encode(
    offset: u64,
    exchange_ts: u64,
    broker_ts: u64,
    report: &[u8],
) -> Result<[u8; SLOT_SIZE], LogError> {
    if report.len() > MAX_REPORT {
        return Err(LogError::ReportTooLarge { len: report.len() });
    }
    let end = HEADER_SIZE + report.len();

    // All zeros, so the reserved bytes and padding are already done.
    let mut slot = [0u8; SLOT_SIZE];
    slot[4..6].copy_from_slice(&(report.len() as u16).to_le_bytes());
    slot[8..16].copy_from_slice(&offset.to_le_bytes());
    slot[16..24].copy_from_slice(&exchange_ts.to_le_bytes());
    slot[24..32].copy_from_slice(&broker_ts.to_le_bytes());
    slot[HEADER_SIZE..end].copy_from_slice(report);

    // The CRC goes in last because it covers everything after itself.
    let crc = crc32fast::hash(&slot[4..end]);
    slot[0..4].copy_from_slice(&crc.to_le_bytes());
    Ok(slot)
}

pub(crate) fn decode(slot: &[u8; SLOT_SIZE], expected_offset: u64) -> Result<Record, LogError> {
    let corrupt = LogError::Corrupt {
        offset: expected_offset,
    };

    // Check the length first: a damaged one could point past the slot.
    let len = u16::from_le_bytes([slot[4], slot[5]]) as usize;
    if len > MAX_REPORT {
        return Err(corrupt);
    }
    let end = HEADER_SIZE + len;

    let stored_crc = u32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]);
    let offset = read_u64(slot, 8);
    if crc32fast::hash(&slot[4..end]) != stored_crc || offset != expected_offset {
        return Err(corrupt);
    }

    Ok(Record {
        offset,
        exchange_ts: read_u64(slot, 16),
        broker_ts: read_u64(slot, 24),
        report: slot[HEADER_SIZE..end].to_vec(),
    })
}

fn read_u64(slot: &[u8; SLOT_SIZE], at: usize) -> u64 {
    u64::from_le_bytes(slot[at..at + 8].try_into().unwrap())
}
