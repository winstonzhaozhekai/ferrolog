//! One segment file: a 4096-byte header, then one slot per record (ADR 001).

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use crate::record::{self, SLOT_SIZE};
use crate::{LogError, Record};

pub(crate) const HEADER_SIZE: usize = 4096;
const MAGIC: &[u8; 4] = b"FLOG";
const VERSION: u16 = 1;
/// Part of the header format; the time index (milestone 5) will use it.
const ALLOWANCE_NS: u64 = 1_000_000_000;

pub struct Segment {
    file: File,
    pub(crate) base_offset: u64,
    pub(crate) next_offset: u64,
    pub(crate) last_broker_ts: u64,
}

/// What `open` found and fixed. The caller decides what to do about it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Bad records with good ones after them. Left in place; reading one returns `Corrupt`.
    pub corrupt_offsets: Vec<u64>,
    /// Bytes cut from the end: bad records with nothing good after them, and any half slot.
    pub truncated_bytes: u64,
}

impl Segment {
    /// Fails if the segment already exists, so it can't overwrite old data.
    pub fn create(dir: &Path, base_offset: u64) -> Result<Segment, LogError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.join(file_name(base_offset)))?;
        file.write_all_at(&encode_header(), 0)?;
        Ok(Segment {
            file,
            base_offset,
            next_offset: base_offset,
            last_broker_ts: 0,
        })
    }

    /// Reopens a segment after a restart: keeps every good record and reports
    /// the bad ones before the last good one (ADR 001, "Restart"). `end` is the
    /// next segment's base offset, or `None` for the newest segment, which is
    /// the only one whose bad tail gets cut.
    pub fn open(
        dir: &Path,
        base_offset: u64,
        end: Option<u64>,
    ) -> Result<(Segment, RecoveryReport), LogError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join(file_name(base_offset)))?;
        let header = HEADER_SIZE as u64;
        let mut len = file.metadata()?.len();

        // shortcut: the header must match this build's exactly, relax when the allowance becomes configurable (milestone 5)
        let mut found = [0u8; HEADER_SIZE];
        let header_ok = len >= header && {
            file.read_exact_at(&mut found, 0)?;
            found == encode_header()
        };
        if !header_ok {
            if len > header {
                // Records may sit behind a damaged header: change nothing, let a person look.
                return Err(LogError::Corrupt {
                    offset: base_offset,
                });
            }
            // A crash soon after `create`; no record can exist yet.
            file.write_all_at(&encode_header(), 0)?;
            len = header;
        }

        let mut segment = Segment {
            file,
            base_offset,
            next_offset: end.unwrap_or(base_offset + (len - header) / SLOT_SIZE as u64),
            last_broker_ts: 0,
        };
        let mut report = RecoveryReport::default();
        let mut good_end = base_offset;
        // shortcut: one read per slot (~1M for a full segment), read big chunks if restart measures slow
        for offset in base_offset..segment.next_offset {
            match segment.read(offset) {
                Ok(Some(record)) => {
                    good_end = offset + 1;
                    segment.last_broker_ts = record.broker_ts;
                }
                Err(LogError::Corrupt { .. }) => report.corrupt_offsets.push(offset),
                Err(e) => return Err(e),
                Ok(None) => unreachable!("every offset before next_offset has a slot"),
            }
        }

        // A later segment holds good records, so nothing here is tail.
        if end.is_some() {
            return Ok((segment, report));
        }
        // Bad slots after the last good record are the tail, not holes.
        report.corrupt_offsets.retain(|&offset| offset < good_end);
        segment.next_offset = good_end;
        let keep = segment.position(good_end);
        report.truncated_bytes = len - keep;
        if report.truncated_bytes > 0 {
            segment.file.set_len(keep)?;
        }
        Ok((segment, report))
    }

    /// Stores a report and returns its offset.
    // shortcut: no fsync, so a power cut can lose reports, add in milestone 4 and Phase 3
    pub fn append(
        &mut self,
        exchange_ts: u64,
        broker_ts: u64,
        report: &[u8],
    ) -> Result<u64, LogError> {
        let offset = self.next_offset;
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
        if let Err(e) = self.file.read_exact_at(&mut slot, self.position(offset)) {
            // An older segment's file can come back short after a power cut: those slots are holes.
            return Err(match e.kind() {
                io::ErrorKind::UnexpectedEof => LogError::Corrupt { offset },
                _ => e.into(),
            });
        }
        record::decode(&slot, offset).map(Some)
    }

    fn position(&self, offset: u64) -> u64 {
        HEADER_SIZE as u64 + (offset - self.base_offset) * SLOT_SIZE as u64
    }
}

pub(crate) fn file_name(base_offset: u64) -> String {
    format!("{base_offset:020}.log")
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
pub(crate) mod tests {
    use super::*;
    use crate::MAX_REPORT;
    use std::path::PathBuf;

    /// A fresh directory for one test, deleted when the test ends.
    pub(crate) struct TestDir(pub(crate) PathBuf);

    impl TestDir {
        pub(crate) fn new(name: &str) -> TestDir {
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
                segment.append(50 + i as u64, 7, report).unwrap(),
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
        segment.append(1, 7, b"first").unwrap();
        let path = dir.0.join("00000000000000000000.log");
        let before = std::fs::read(&path).unwrap();

        let result = segment.append(2, 7, &[0; MAX_REPORT + 1]);

        assert!(matches!(result, Err(LogError::ReportTooLarge { len: 225 })));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(segment.append(3, 7, b"second").unwrap(), 1);
    }

    #[test]
    fn next_offset_is_empty_and_others_outside_the_log_are_errors() {
        let dir = TestDir::new("range");
        let mut segment = Segment::create(&dir.0, 10).unwrap();
        assert!(segment.read(10).unwrap().is_none());
        segment.append(1, 7, b"only").unwrap();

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
            segment.append(1, 7, report).unwrap();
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
        segment.append(1, 7, b"x").unwrap();
        segment.append(0x0102, 7, b"hello").unwrap();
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
        segment.append(1, 7, b"first").unwrap();
        // What a write that failed partway would leave behind.
        segment
            .file
            .write_all_at(&[0xAB; 100], segment.position(1))
            .unwrap();

        assert!(segment.read(1).unwrap().is_none());
        assert_eq!(segment.append(2, 7, b"second").unwrap(), 1);
        assert_eq!(segment.read(1).unwrap().unwrap().report, b"second");
    }

    #[test]
    fn create_refuses_to_overwrite_an_existing_segment() {
        let dir = TestDir::new("exists");
        Segment::create(&dir.0, 0).unwrap();
        assert!(matches!(Segment::create(&dir.0, 0), Err(LogError::Io(_))));
    }

    #[test]
    fn reopen_after_a_clean_stop_keeps_everything() {
        let dir = TestDir::new("reopen");
        let mut segment = Segment::create(&dir.0, 100).unwrap();
        segment.append(1, 5, b"a").unwrap();
        segment.append(2, u64::MAX - 1, b"b").unwrap();
        drop(segment);

        let (mut segment, report) = Segment::open(&dir.0, 100, None).unwrap();

        assert_eq!(report, RecoveryReport::default());
        assert_eq!(segment.read(100).unwrap().unwrap().report, b"a");
        assert_eq!(segment.read(101).unwrap().unwrap().report, b"b");
        assert_eq!(segment.last_broker_ts, u64::MAX - 1);
        assert_eq!(segment.append(3, u64::MAX, b"c").unwrap(), 102);
    }

    #[test]
    fn restart_keeps_holes_and_cuts_the_tail() {
        let dir = TestDir::new("recover");
        let mut segment = Segment::create(&dir.0, 0).unwrap();
        for report in [b"r0", b"r1", b"r2", b"r3", b"r4"] {
            segment.append(1, 7, report).unwrap();
        }
        // Record 1 damaged (a hole); 3 and 4 zeroed plus half a slot (the tail).
        let file = &segment.file;
        file.write_all_at(&[0xFF], segment.position(1) + 32)
            .unwrap();
        file.write_all_at(&[0; 2 * SLOT_SIZE], segment.position(3))
            .unwrap();
        file.write_all_at(&[0xAB; 100], segment.position(5))
            .unwrap();
        drop(segment);

        let (mut segment, report) = Segment::open(&dir.0, 0, None).unwrap();

        assert_eq!(report.corrupt_offsets, [1]);
        assert_eq!(report.truncated_bytes, 2 * 256 + 100);
        let path = dir.0.join("00000000000000000000.log");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 4096 + 3 * 256);
        assert!(matches!(
            segment.read(1),
            Err(LogError::Corrupt { offset: 1 })
        ));
        assert_eq!(segment.read(0).unwrap().unwrap().report, b"r0");
        assert_eq!(segment.read(2).unwrap().unwrap().report, b"r2");
        assert_eq!(segment.append(1, 7, b"new").unwrap(), 3);
    }

    #[test]
    fn short_file_opens_empty_and_damaged_header_is_refused() {
        let dir = TestDir::new("header");
        let path = dir.0.join("00000000000000000000.log");
        // A crash right after `create`, before the header reached the disk.
        std::fs::write(&path, b"").unwrap();
        let (mut segment, report) = Segment::open(&dir.0, 0, None).unwrap();
        assert_eq!(report, RecoveryReport::default());
        assert_eq!(segment.append(1, 7, b"first").unwrap(), 0);
        segment.file.write_all_at(b"X", 0).unwrap();
        drop(segment);
        let before = std::fs::read(&path).unwrap();

        assert!(matches!(
            Segment::open(&dir.0, 0, None),
            Err(LogError::Corrupt { offset: 0 })
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
