//! A log: segments in offset order, new ones started by size and by trading
//! day, old ones deleted by retention (ADR 001).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::record::{MAX_REPORT, SLOT_SIZE};
use crate::segment::{self, HEADER_SIZE, RecoveryReport, Segment};
use crate::{LogError, Record};

const NS_PER_DAY: u64 = 86_400 * 1_000_000_000;

pub struct LogConfig {
    /// A new segment starts once the current one reaches this size, header included.
    pub segment_bytes: u64,
    /// A segment is deleted once its last record is older than this.
    pub retention_ns: u64,
    /// When the trading day starts, in nanoseconds after midnight UTC.
    pub day_cutoff_ns: u64,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            segment_bytes: 256 * 1024 * 1024,
            retention_ns: 7 * NS_PER_DAY,
            day_cutoff_ns: 0,
        }
    }
}

// shortcut: every segment keeps its file open, close idle ones if the count nears the OS file limit
pub struct Log {
    dir: PathBuf,
    config: LogConfig,
    /// Never empty. Keyed by base offset; the last one is the newest.
    segments: BTreeMap<u64, Segment>,
    last_broker_ts: u64,
}

impl Log {
    /// Opens the log in `dir`, starting one if it has no segments, and
    /// reports what restart found and fixed (ADR 001, "Restart").
    // shortcut: checks every segment on each restart, start from the recovery point in milestone 4
    pub fn open(dir: &Path, config: LogConfig) -> Result<(Log, RecoveryReport), LogError> {
        let mut bases = segment_bases(dir)?;
        let mut segments = BTreeMap::new();
        let mut newest_report = RecoveryReport::default();

        // Only the newest segment can have a tail. One with no records is
        // deleted, and the one before it becomes the newest.
        while let Some(base) = bases.pop() {
            let (segment, report) = Segment::open(dir, base, None)?;
            if segment.next_offset == base && !bases.is_empty() {
                drop(segment);
                std::fs::remove_file(dir.join(segment::file_name(base)))?;
                continue;
            }
            segments.insert(base, segment);
            newest_report = report;
            break;
        }
        if segments.is_empty() {
            segments.insert(0, Segment::create(dir, 0)?);
        }

        // Each older segment ends where the next one starts; its bad slots are holes.
        let newest_base = segments.keys().next().copied();
        let mut report = RecoveryReport::default();
        for (i, &base) in bases.iter().enumerate() {
            let end = bases.get(i + 1).copied().or(newest_base);
            let (segment, found) = Segment::open(dir, base, end)?;
            report.corrupt_offsets.extend(found.corrupt_offsets);
            segments.insert(base, segment);
        }
        report.corrupt_offsets.extend(newest_report.corrupt_offsets);
        report.truncated_bytes = newest_report.truncated_bytes;

        let last_broker_ts = segments.values().next_back().unwrap().last_broker_ts;
        let mut log = Log {
            dir: dir.to_path_buf(),
            config,
            segments,
            last_broker_ts,
        };
        log.apply_retention(now())?;
        Ok((log, report))
    }

    /// Stores a report and returns its offset.
    pub fn append(&mut self, exchange_ts: u64, report: &[u8]) -> Result<u64, LogError> {
        self.append_at(now(), exchange_ts, report)
    }

    fn append_at(&mut self, now: u64, exchange_ts: u64, report: &[u8]) -> Result<u64, LogError> {
        // Checked here too, so a rejected report can't start a new segment.
        if report.len() > MAX_REPORT {
            return Err(LogError::ReportTooLarge { len: report.len() });
        }
        // The clock can jump backward; broker timestamps must not, even across segments.
        let broker_ts = now.max(self.last_broker_ts);

        let newest = self.segments.values().next_back().unwrap();
        let used = newest.next_offset - newest.base_offset;
        let max_slots =
            self.config.segment_bytes.saturating_sub(HEADER_SIZE as u64) / SLOT_SIZE as u64;
        let new_day = self.day(broker_ts) != self.day(newest.last_broker_ts);
        if used > 0 && (used >= max_slots || new_day) {
            let base = newest.next_offset;
            self.segments
                .insert(base, Segment::create(&self.dir, base)?);
            self.apply_retention(broker_ts)?;
        }

        let newest = self.segments.values_mut().next_back().unwrap();
        let offset = newest.append(exchange_ts, broker_ts, report)?;
        self.last_broker_ts = broker_ts;
        Ok(offset)
    }

    /// `None` means the caller is caught up: `offset` is the next to be written.
    pub fn read(&self, offset: u64) -> Result<Option<Record>, LogError> {
        match self.segments.range(..=offset).next_back() {
            Some((_, segment)) => segment.read(offset),
            None => Err(LogError::OffsetDeleted {
                requested: offset,
                oldest: *self.segments.keys().next().unwrap(),
            }),
        }
    }

    /// Deletes the oldest segments whose last record has expired, never the newest.
    // shortcut: deletes on the append that starts a segment, move to a background thread if it shows in p99
    fn apply_retention(&mut self, now: u64) -> Result<(), LogError> {
        while self.segments.len() > 1 {
            let (&base, oldest) = self.segments.first_key_value().unwrap();
            if oldest
                .last_broker_ts
                .saturating_add(self.config.retention_ns)
                >= now
            {
                break;
            }
            std::fs::remove_file(self.dir.join(segment::file_name(base)))?;
            self.segments.remove(&base);
        }
        Ok(())
    }

    fn day(&self, ts: u64) -> u64 {
        ts.saturating_sub(self.config.day_cutoff_ns) / NS_PER_DAY
    }
}

/// Base offsets of the segment files in `dir`, oldest first.
fn segment_bases(dir: &Path) -> Result<Vec<u64>, LogError> {
    let mut bases = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let base = name
            .to_str()
            .and_then(|n| n.strip_suffix(".log")?.parse::<u64>().ok());
        bases.extend(base);
    }
    bases.sort_unstable();
    Ok(bases)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::tests::TestDir;
    use std::fs::OpenOptions;
    use std::os::unix::fs::FileExt;

    const HEADER: u64 = HEADER_SIZE as u64;
    const SLOT: u64 = SLOT_SIZE as u64;

    /// Tiny segments, and retention long enough to keep everything.
    fn config(slots: u64) -> LogConfig {
        LogConfig {
            segment_bytes: HEADER + slots * SLOT,
            retention_ns: u64::MAX,
            day_cutoff_ns: 0,
        }
    }

    fn damage(path: &Path, bytes: &[u8], at: u64) {
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.write_all_at(bytes, at).unwrap();
    }

    #[test]
    fn new_segment_at_the_size_limit_and_timestamps_never_go_backward() {
        let dir = TestDir::new("log-size");
        let (mut log, _) = Log::open(&dir.0, config(2)).unwrap();

        // The clock jumps back after the first report and stays behind.
        for (i, now) in [100, 50, 60, 70, 80].into_iter().enumerate() {
            assert_eq!(log.append_at(now, 1, &[i as u8]).unwrap(), i as u64);
        }

        assert_eq!(segment_bases(&dir.0).unwrap(), [0, 2, 4]);
        for i in 0..5 {
            let record = log.read(i).unwrap().unwrap();
            assert_eq!(record.report, [i as u8]);
            assert_eq!(record.broker_ts, 100);
        }
        assert!(log.read(5).unwrap().is_none());
    }

    #[test]
    fn new_segment_at_the_day_cutoff_but_never_an_empty_one() {
        let dir = TestDir::new("log-day");
        let cutoff = 22 * 3600 * 1_000_000_000; // 22:00 UTC
        let config = LogConfig {
            day_cutoff_ns: cutoff,
            ..config(100)
        };
        let (mut log, _) = Log::open(&dir.0, config).unwrap();
        let day_10 = 10 * NS_PER_DAY + cutoff;

        log.append_at(day_10 - 1, 1, b"day 9").unwrap(); // first record: no new segment
        log.append_at(day_10, 1, b"day 10").unwrap();
        log.append_at(day_10 + 5, 1, b"day 10 again").unwrap();

        assert_eq!(segment_bases(&dir.0).unwrap(), [0, 1]);
    }

    #[test]
    fn retention_deletes_expired_segments_but_never_the_newest() {
        let dir = TestDir::new("log-retention");
        let config = || LogConfig {
            retention_ns: 1000,
            ..config(1)
        };
        let (mut log, _) = Log::open(&dir.0, config()).unwrap();
        log.append_at(1, 1, b"old").unwrap();
        log.append_at(500, 1, b"kept").unwrap();
        log.append_at(1002, 1, b"new").unwrap(); // 1 + 1000 < 1002: segment 0 expires

        assert_eq!(segment_bases(&dir.0).unwrap(), [1, 2]);
        assert!(matches!(
            log.read(0),
            Err(LogError::OffsetDeleted {
                requested: 0,
                oldest: 1
            })
        ));
        assert_eq!(log.read(1).unwrap().unwrap().report, b"kept");
        drop(log);

        // At startup the real clock is far past both, but the newest stays.
        let (log, _) = Log::open(&dir.0, config()).unwrap();
        assert_eq!(segment_bases(&dir.0).unwrap(), [2]);
        assert_eq!(log.read(2).unwrap().unwrap().report, b"new");
    }

    #[test]
    fn restart_keeps_holes_in_an_older_segment() {
        let dir = TestDir::new("log-holes");
        let (mut log, _) = Log::open(&dir.0, config(4)).unwrap();
        for i in 0..6 {
            log.append_at(1, 1, &[i]).unwrap(); // segment 0: 0-3, segment 4: 4-5
        }
        drop(log);
        // Segment 0 comes back one slot short, and record 2 is damaged.
        let path = dir.0.join(segment::file_name(0));
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(HEADER + 3 * SLOT)
            .unwrap();
        damage(&path, &[0xFF], HEADER + 2 * SLOT + 32);

        let (mut log, report) = Log::open(&dir.0, config(4)).unwrap();

        let expected = RecoveryReport {
            corrupt_offsets: vec![2, 3],
            truncated_bytes: 0,
        };
        assert_eq!(report, expected);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), HEADER + 3 * SLOT);
        for hole in [2, 3] {
            assert!(matches!(log.read(hole), Err(LogError::Corrupt { offset }) if offset == hole));
        }
        assert_eq!(log.read(1).unwrap().unwrap().report, [1]);
        assert_eq!(log.read(4).unwrap().unwrap().report, [4]);
        assert_eq!(log.append_at(1, 1, b"next").unwrap(), 6);
    }

    #[test]
    fn restart_deletes_an_empty_newest_segment_and_cuts_the_tail_before_it() {
        let dir = TestDir::new("log-empty-newest");
        let (mut log, _) = Log::open(&dir.0, config(4)).unwrap();
        for i in 0..5 {
            log.append_at(1, 1, &[i]).unwrap(); // segment 0: 0-3, segment 4: 4
        }
        drop(log);
        // Segment 4's record and segment 0's last two never reached the disk.
        let newest = dir.0.join(segment::file_name(4));
        OpenOptions::new()
            .write(true)
            .open(&newest)
            .unwrap()
            .set_len(HEADER)
            .unwrap();
        damage(
            &dir.0.join(segment::file_name(0)),
            &[0; 2 * SLOT_SIZE],
            HEADER + 2 * SLOT,
        );

        let (mut log, report) = Log::open(&dir.0, config(4)).unwrap();

        let expected = RecoveryReport {
            corrupt_offsets: vec![],
            truncated_bytes: 2 * SLOT,
        };
        assert_eq!(report, expected);
        assert_eq!(segment_bases(&dir.0).unwrap(), [0]);
        assert_eq!(log.read(1).unwrap().unwrap().report, [1]);
        assert_eq!(log.append_at(1, 1, b"resumed").unwrap(), 2);
    }
}
