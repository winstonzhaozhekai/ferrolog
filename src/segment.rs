//! One segment file: a 4096-byte header, then one slot per record (ADR 001).

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::record::{self, SLOT_SIZE};
use crate::{LogError, Record};

const HEADER_SIZE: usize = 4096;
const MAGIC: &[u8; 4] = b"FLOG";
const VERSION: u16 = 1;
/// Part of the header format; the time index (milestone 5) will use it.
const ALLOWANCE_NS: u64 = 1_000_000_000;

// shortcut: one file that grows without limit, add rolling in milestone 3
pub struct Segment {
    file: File,
    base_offset: u64,
    next_offset: u64,
    last_broker_ts: u64,
}

impl Segment {
    /// Fails if the segment already exists, so it can't overwrite old data.
    pub fn create(dir: &Path, base_offset: u64) -> Result<Segment, LogError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.join(format!("{base_offset:020}.log")))?;
        file.write_all_at(&encode_header(), 0)?;
        Ok(Segment {
            file,
            base_offset,
            next_offset: base_offset,
            last_broker_ts: 0,
        })
    }

    /// Stores a report and returns its offset.
    // shortcut: no fsync, so a power cut can lose reports, add in milestone 4 and Phase 3
    pub fn append(&mut self, exchange_ts: u64, report: &[u8]) -> Result<u64, LogError> {
        let offset = self.next_offset;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        // The clock can jump backward; broker timestamps must not.
        let broker_ts = now.max(self.last_broker_ts);
        let slot = record::encode(offset, exchange_ts, broker_ts, report)?;
        self.file.write_all_at(&slot, self.position(offset))?;

        // Only after the write works, so a failed one gets overwritten.
        self.next_offset += 1;
        self.last_broker_ts = broker_ts;
        Ok(offset)
    }

    /// `None` means the caller is caught up: `offset` is the next to be written.
    pub fn read(&self, offset: u64) -> Result<Option<Record>, LogError> {
        if offset == self.next_offset {
            return Ok(None);
        }
        if offset < self.base_offset || offset > self.next_offset {
            return Err(LogError::OffsetOutOfRange {
                requested: offset,
                next: self.next_offset,
            });
        }
        let mut slot = [0u8; SLOT_SIZE];
        self.file.read_exact_at(&mut slot, self.position(offset))?;
        record::decode(&slot, offset).map(Some)
    }

    fn position(&self, offset: u64) -> u64 {
        HEADER_SIZE as u64 + (offset - self.base_offset) * SLOT_SIZE as u64
    }
}

fn encode_header() -> [u8; HEADER_SIZE] {
    let mut header = [0u8; HEADER_SIZE];
    header[0..4].copy_from_slice(MAGIC);
    header[4..6].copy_from_slice(&VERSION.to_le_bytes());
    header[6..10].copy_from_slice(&(SLOT_SIZE as u32).to_le_bytes());
    header[10..18].copy_from_slice(&ALLOWANCE_NS.to_le_bytes());
    let crc = crc32fast::hash(&header[0..18]);
    header[18..22].copy_from_slice(&crc.to_le_bytes());
    header
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_REPORT;
    use std::path::PathBuf;

    /// A fresh directory for one test, deleted when the test ends.
    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> TestDir {
            let path = std::env::temp_dir().join(format!("ferrolog-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            TestDir(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn reports_come_back_exactly_as_stored() {
        let dir = TestDir::new("round-trip");
        // A non-zero base checks that positions subtract it.
        let mut segment = Segment::create(&dir.0, 1000).unwrap();
        let reports: [&[u8]; 3] = [b"fill", b"", &[7; MAX_REPORT]];

        for (i, report) in reports.iter().enumerate() {
            assert_eq!(
                segment.append(50 + i as u64, report).unwrap(),
                1000 + i as u64
            );
        }
        for (i, report) in reports.iter().enumerate() {
            let record = segment.read(1000 + i as u64).unwrap().unwrap();
            assert_eq!(record.offset, 1000 + i as u64);
            assert_eq!(record.exchange_ts, 50 + i as u64);
            assert_eq!(record.report, *report);
        }
    }

    #[test]
    fn too_large_report_is_rejected_and_nothing_is_written() {
        let dir = TestDir::new("too-large");
        let mut segment = Segment::create(&dir.0, 0).unwrap();
        segment.append(1, b"first").unwrap();
        let path = dir.0.join("00000000000000000000.log");
        let before = std::fs::read(&path).unwrap();

        let result = segment.append(2, &[0; MAX_REPORT + 1]);

        assert!(matches!(result, Err(LogError::ReportTooLarge { len: 225 })));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(segment.append(3, b"second").unwrap(), 1);
    }

    #[test]
    fn next_offset_is_empty_and_others_outside_the_log_are_errors() {
        let dir = TestDir::new("range");
        let mut segment = Segment::create(&dir.0, 10).unwrap();
        assert!(segment.read(10).unwrap().is_none());
        segment.append(1, b"only").unwrap();

        assert!(segment.read(11).unwrap().is_none());
        for requested in [9, 12] {
            assert!(matches!(
                segment.read(requested),
                Err(LogError::OffsetOutOfRange { requested: r, next: 11 }) if r == requested
            ));
        }
    }

    #[test]
    fn one_flipped_byte_only_affects_its_own_record() {
        let dir = TestDir::new("corrupt");
        let mut segment = Segment::create(&dir.0, 0).unwrap();
        for report in [b"aaa", b"bbb", b"ccc"] {
            segment.append(1, report).unwrap();
        }

        // Try a byte from every field of record 1: CRC, length, reserved,
        // offset, both timestamps and the report.
        for byte in [0, 4, 5, 6, 8, 16, 24, 32] {
            let at = segment.position(1) + byte;
            let mut original = [0u8; 1];
            segment.file.read_exact_at(&mut original, at).unwrap();
            segment
                .file
                .write_all_at(&[original[0] ^ 0xFF], at)
                .unwrap();

            assert!(matches!(
                segment.read(1),
                Err(LogError::Corrupt { offset: 1 })
            ));
            assert_eq!(segment.read(0).unwrap().unwrap().report, b"aaa");
            assert_eq!(segment.read(2).unwrap().unwrap().report, b"ccc");

            segment.file.write_all_at(&original, at).unwrap();
        }
        assert_eq!(segment.read(1).unwrap().unwrap().report, b"bbb");
    }

    #[test]
    fn bytes_on_disk_match_adr_001() {
        let dir = TestDir::new("layout");
        let mut segment = Segment::create(&dir.0, 5).unwrap();
        segment.append(1, b"x").unwrap();
        segment.append(0x0102, b"hello").unwrap();
        let broker_ts = segment.read(6).unwrap().unwrap().broker_ts;
        let bytes = std::fs::read(dir.0.join("00000000000000000005.log")).unwrap();

        assert_eq!(bytes.len(), 4096 + 2 * 256);
        assert_eq!(&bytes[0..4], b"FLOG");
        assert_eq!(bytes[4..6], [1, 0]); // version 1
        assert_eq!(bytes[6..10], [0, 1, 0, 0]); // slot size 256
        assert_eq!(bytes[10..18], 1_000_000_000u64.to_le_bytes());
        assert_eq!(bytes[18..22], crc32fast::hash(&bytes[0..18]).to_le_bytes());
        assert!(bytes[22..4096].iter().all(|b| *b == 0));

        let slot = &bytes[4096 + 256..];
        assert_eq!(slot[0..4], crc32fast::hash(&slot[4..37]).to_le_bytes());
        assert_eq!(slot[4..6], [5, 0]); // length
        assert_eq!(slot[6..8], [0, 0]); // reserved
        assert_eq!(slot[8..16], [6, 0, 0, 0, 0, 0, 0, 0]); // offset
        assert_eq!(slot[16..24], [2, 1, 0, 0, 0, 0, 0, 0]); // exchange_ts
        assert_eq!(slot[24..32], broker_ts.to_le_bytes());
        assert_eq!(&slot[32..37], b"hello");
        assert!(slot[37..].iter().all(|b| *b == 0));
    }

    #[test]
    fn half_written_slot_is_overwritten_by_the_next_append() {
        let dir = TestDir::new("half-written");
        let mut segment = Segment::create(&dir.0, 0).unwrap();
        segment.append(1, b"first").unwrap();
        // What a write that failed partway would leave behind.
        segment
            .file
            .write_all_at(&[0xAB; 100], segment.position(1))
            .unwrap();

        assert!(segment.read(1).unwrap().is_none());
        assert_eq!(segment.append(2, b"second").unwrap(), 1);
        assert_eq!(segment.read(1).unwrap().unwrap().report, b"second");
    }

    #[test]
    fn broker_timestamps_never_go_backward() {
        // Pretend the previous record was stored far in the future.
        let dir = TestDir::new("clock");
        let mut segment = Segment::create(&dir.0, 0).unwrap();
        segment.last_broker_ts = u64::MAX - 1;
        segment.append(1, b"late clock").unwrap();
        assert_eq!(segment.read(0).unwrap().unwrap().broker_ts, u64::MAX - 1);
    }

    #[test]
    fn create_refuses_to_overwrite_an_existing_segment() {
        let dir = TestDir::new("exists");
        Segment::create(&dir.0, 0).unwrap();
        assert!(matches!(Segment::create(&dir.0, 0), Err(LogError::Io(_))));
    }
}
