# ADR 001: On-disk log format

Status: Accepted, 2026-12-06. Updated 2026-12-07: 4096-byte segment header,
time-index format, rolling and retention rules. Updated 2026-12-08: choosing
a segment by time, impossible exchange timestamps, closing segments and
restart. Updated 2026-12-11: restart keeps good records after a bad one.
Updated 2026-12-20: restart across segments, when retention runs, deleted
offsets. Implemented so far: the segment header and records (milestone 1),
restart (milestone 2), and many segments with rolling and retention
(milestone 3).

## Context

ferrolog stores trade reports from an HFT / prop-trading setting in an
append-only log. A log holds several kinds of report (fill, partial fill,
cancel, correction, ...), each under a known maximum size, in arrival order.
Priorities: predictable read and write latency first, disk space second.

The format has to support:

- appending a report and getting back its offset;
- reading from any offset N quickly, and from the first report at or after
  a given exchange time;
- telling complete records from a half-written tail after a crash;
- retention that drops the oldest data without rewriting the rest;
- old data staying readable if the report format changes.

Files can only be cheaply appended to, truncated at the end, created, or
deleted whole. Removing bytes from the front means rewriting the rest.

## Options

**Record size**
1. Variable-length records with a length prefix (Kafka). Any size, but
   finding offset N needs an index plus a short scan.
2. Exactly fixed-size records. Arithmetic lookup, but only works if every
   report is the same size.
3. Fixed-size slots padded to a maximum. Arithmetic lookup with reports of
   varying size, at the cost of padding.

**Finding the segment that holds offset N**
1. Binary search, opening each probed segment to read its first record:
   about log2(segments) file opens per read.
2. Name each segment by its base offset and keep base offsets in an
   in-memory sorted map, so no file opens (Kafka).

**Finding offset N inside a segment**
1. Dense index: one fixed-size entry per record.
2. Sparse index plus a forward scan (Kafka).
3. No index: arithmetic on fixed-size slots.

**Finding exchange time T**
1. Binary search over the records: about 24 scattered reads in a
   16M-record segment, fast only if those pages are cached, and needs
   timestamps sorted by offset.
2. Sparse time index per segment whose entries hold the highest timestamp
   seen so far (Kafka's `.timeindex`).
3. Index kept only in memory, rebuilt at startup by scanning.

**Checksums**
1. One CRC per record batch (Kafka).
2. One CRC per record.

**Time-index entries**
1. 12 bytes (timestamp + relative offset), at most one per ~4 KB of log
   data, skipped when the highest timestamp hasn't risen (Kafka). Saves
   space, but a scan can cross several pages where entries were skipped.
2. 8 bytes (timestamp only), one for every 4 KB page of records. The
   entry's position says which page it covers.
3. 8 bytes for every record. No scan, but 16 times the size of option 2.

**Highest timestamp when a new segment starts**
1. Carry it over. Maximums stay sorted across segments, so binary search
   works, but an index can't be rebuilt from its own segment alone and one
   bad timestamp never clears.
2. Start fresh in each segment (Kafka).

**Impossible exchange timestamps** (for example, the year 2099)
1. Trust them. One bad report misdirects every later lookup until retention
   deletes its segment.
2. Reject the record (Kafka's `message.timestamp.after.max.ms`). The trade
   is lost unless the producer fixes and resends it.
3. Store the record unchanged and cap the timestamp the index uses.

**Lining records up with pages**
1. A 256-byte header, with only 15 records in the first page. Every lookup
   and rebuild needs a special case for that page.
2. A header padded to 4096 bytes, so records start on a page boundary.

**Flushing a closed segment**
1. Don't. The OS writes it out eventually, so a power cut can leave holes in
   segments that look finished.
2. `fsync` on the write thread. Only the newest segment ever needs checking,
   but the next report waits for the flush.
3. `fsync` on a background thread (Kafka). Reports don't wait for it, but a
   power cut during the flush leaves two segments to check.

**A bad record with good ones after it**
1. Cut the log there (Kafka). Offsets stay consecutive, but good records
   after it are lost. Kafka usually fetches them back from a replica;
   ferrolog has none, so here the loss is permanent.
2. Refuse to start and let a person decide (PostgreSQL does this when its
   checkpoint record is damaged). Nothing is cut, but nothing is stored
   until someone looks.
3. Keep the later records and cut only bad records at the end. Nothing good
   is lost, but the log can have holes that readers must skip.

**Format versioning**
1. A version byte in every batch (Kafka), so the format can change between
   any two batches.
2. A version in a header at the start of each segment.

## Decision

Record size option 3, segment lookup option 2, in-segment lookup option 3,
time lookup option 2, checksum option 2, time-index entries option 2, new
segment maximum option 2, impossible timestamps option 3, page alignment
option 2, flushing option 3, bad record option 3, versioning option 2.

**Layout.** A log is a set of segment files. Each segment is named by its
base offset (its first record's offset). Only the newest segment is
appended to; older segments are never modified. Segment files are the
source of truth. Each segment has its own sparse time index, which is
derived data and is rebuilt from the segment when needed.

All integers are little-endian.

```text
Segment file ({base_offset:020}.log)
┌──────────────────────────────────────────────────────────────────────┐
│ Segment Header (4096 B, 1 Linux page)                                │
│ ┌────────┬─────────┬───────────┬──────────────┬────────────┬───────┐ │
│ │ "FLOG" │ version │ slot_size │ allowance_ns │ header_crc │ 0 pad │ │
│ │  4 B   │   2 B   │    4 B    │     8 B      │    4 B     │ 4074B │ │
│ └────────┴─────────┴───────────┴──────────────┴────────────┴───────┘ │
├──────────────────────────────────────────────────────────────────────┤
│ Slot 0 (256 B) ── position = 4096 + 0 × 256                          │
│ ┌───────┬─────┬─────┬────────┬─────────┬───────────┬─────────┬─────┐ │
│ │  crc  │ len │  0  │ offset │ exch_ts │ broker_ts │ report  │ pad │ │
│ │  4 B  │ 2 B │ 2 B │  8 B   │   8 B   │    8 B    │ ≤ 224 B │  0  │ │
│ └───────┴─────┴─────┴────────┴─────────┴───────────┴─────────┴─────┘ │
│          ◄────────── CRC-32 covers bytes 4..(32 + len) ──────►       │
├──────────────────────────────────────────────────────────────────────┤
│ Slot 1 (256 B) ── position = 4096 + 1 × 256                          │
├──────────────────────────────────────────────────────────────────────┤
│ ... (16 slots = 4096 B = 1 page → 1 sparse time-index entry)         │
└──────────────────────────────────────────────────────────────────────┘
```

**Segment header** (bytes 0..4096 of every segment file):

| Bytes   | Field        | Type     | Notes                              |
|---------|--------------|----------|------------------------------------|
| 0..4    | magic        | `b"FLOG"`| identifies a ferrolog segment      |
| 4..6    | version      | `u16`    | format version                     |
| 6..10   | slot_size    | `u32`    | 256 in version 1                   |
| 10..18  | allowance    | `u64`    | nanoseconds; see Index timestamp   |
| 18..22  | header_crc   | `u32`    | CRC-32 of bytes 0..18              |
| 22..4096| (zero)       |          | pads the header to 4096 bytes      |

The 4096 is part of the format. It doesn't follow the machine's page size,
so a segment written on macOS (16 KB pages) reads the same on Linux.

**Record** (one 256-byte slot):

| Bytes        | Field         | Type  | Notes                                       |
|--------------|---------------|-------|---------------------------------------------|
| 0..4         | crc           | `u32` | CRC-32 (IEEE, `crc32fast`) of bytes 4..(32 + length) |
| 4..6         | length        | `u16` | report length in bytes, at most 224         |
| 6..8         | reserved      |       | zero                                        |
| 8..16        | offset        | `u64` |                                             |
| 16..24       | exchange_ts   | `u64` | nanoseconds since 1970-01-01 UTC, from the producer |
| 24..32       | broker_ts     | `u64` | nanoseconds since 1970-01-01 UTC, set by the engine |
| 32..32+length| report        | bytes | opaque to the engine; the report kind lives inside |
| rest of slot | padding       |       | zero, not covered by the CRC                |

Every 8-byte field starts at a multiple of 8, and every slot starts at a
multiple of 256, so no slot crosses a 4 KB (Linux) or 16 KB (macOS) page.

**Finding offset N** in a segment with base offset B:
`position = 4096 + (N - B) * 256`.

**Index timestamp.** The time index never uses a record's exchange timestamp
directly. It uses `min(exchange_ts, broker_ts + allowance)`, so a timestamp
too far ahead of the broker clock is capped. The record keeps the original.
The allowance defaults to 1 second, is configurable, and is stored in the
segment header so a rebuilt index matches. The cap leans late on purpose: a
value that is too early makes lookups skip the report, while one that is too
late only starts some readers early.

**Time index.** One `u64` entry per 4096-byte page of records (16 records at
256-byte slots), holding the highest index timestamp seen in the segment up
to the end of that page. Entry k covers slots 16k to 16k + 15. A page gets
its entry once it is full.

The newest segment's index lives only in RAM. When the segment closes, its
index file is written once: the entries, then the segment's highest index
timestamp (`u64`), then a CRC-32 (`u32`) of everything before it.

**Finding exchange time T**: pick the first segment, oldest first, whose
highest index timestamp is >= T. Those maximums are kept in memory next to
the base offsets and include the partly filled last page. Late reports mean
they aren't always sorted, so they are checked one by one.

Inside the segment, binary-search the time index for the first entry >= T,
then scan that page for the first record whose index timestamp is >= T.
Every earlier page's entry is below T, so no earlier record qualifies. The
highest timestamp reached T during this page, so a record in it must
qualify. If no entry is >= T, check the partly filled last page, which has
no entry.

The result is a starting point, not a filter. Reports arrive out of
exchange-time order, so later records may carry earlier timestamps.

**A record is valid** when its slot is complete, the CRC matches,
length <= 224, and its offset equals B + its slot number.

**Starting a new segment.** A new segment starts when the current one
reaches the size limit (256 MB by default, configurable), at the trading-day
boundary, or when the slot size, format or allowance changes. The boundary
is a configurable UTC time (default 00:00) on the broker clock, checked on
each append. A late report goes into the current segment.

**Closing a segment.** A background thread flushes the closed segment, its
index file and the directory entries with `fsync`, while new reports go into
the next segment. It then updates the recovery point, a small file that says
"everything before offset X is on disk." Segments are flushed in order, so
the recovery point never passes an unflushed one.

**Restart.** Check every record from the recovery point onward: normally the
newest segment, or two if the power cut out during a flush. Read each checked
segment to the end of the file instead of stopping at the first invalid
record. Invalid records with no valid one after them, plus any partial slot,
are the torn tail: truncate the file right after the last valid record.
Invalid records with a valid one after them are holes: leave them in place,
and reading one returns a corruption error. Restart returns a report of the
holes and the bytes cut; the caller decides whether to log it, alert someone
or refuse to start. A segment too short to hold a record gets its header
written again; one with a damaged header and records after it is refused
and left untouched. Only the newest segment can have a tail: an older
segment ends where the next one starts (the next base offset), so its bad or
missing slots are holes and nothing in it is cut. If the newest segment has
no valid record and an older one exists, it is deleted and the one before
it becomes the newest, so that one's tail is cut instead. Rebuild the time
index of each segment checked. Earlier segments are skipped and their
index files loaded; a missing or damaged index file is rebuilt from its
segment. If the recovery point is missing or damaged, check everything.

**Broker timestamps never go backward**: each is the later of the clock's
current time and the previous record's broker timestamp.

**Retention** deletes a segment and its time index once the broker timestamp
of its last record has expired (retention means "keep at least"; 7 days by
default, configurable). The newest segment is never deleted. Retention runs
whenever a new segment starts and at startup, so nothing is deleted while
no reports arrive. Reading a deleted offset returns its own error, which
names the oldest offset still kept.

## Consequences

- Reading by offset is one computed position with no index lookup, so its
  latency is predictable.
- Every append writes 256 bytes whatever the report size. With ~100-byte
  reports that is ~2.5x the disk space and write bandwidth of a packed
  format (256 MB/s at 1M reports/s).
- A report can't exceed 224 bytes.
- A time lookup within a segment scans at most one page of records. The
  index takes about 512 KB per 256 MB segment.
- The padded header costs 3,840 bytes more per segment than a 256-byte one.
- One impossible far-future timestamp makes some lookups start up to one
  allowance early, then the index recovers on its own.
- Time lookups rely on the broker clock. If it runs more than the allowance
  behind, good timestamps are capped too early and lookups can miss reports.
  The records themselves stay correct.
- Restart reads one or two segments (roughly 0.1 s each at 2 GB/s) however
  much history is kept.
- Until the Phase 3 `fsync` policy, a power cut can lose recent reports from
  the newest segment. If only ferrolog crashes, the OS still has them.
- The log can have permanent holes. Readers going in order get a corruption
  error at a hole and must skip it; offsets after it still read.
- Restart reads the whole of each checked segment, even after it finds a bad
  record.
- Retention deletes files on the append that starts a new segment, so that
  append may be slower.
- A background flush shares the disk with appends, so it can still affect
  write latency.
- The format can only change at a segment boundary.
- Per-record CRC costs 4 bytes per record and confines corruption to one
  record.
- Two timestamps per record (16 bytes). Only exchange time is indexed.
- The engine never parses reports. The producer must supply the exchange
  timestamp.
- Compression would make stored sizes vary and break arithmetic lookup.

## Revisit if

- Reports need more than 224 bytes.
- The format has to change partway through a segment.
- Phase 3 compression is adopted.
- Lookups by arrival (broker) time become common.
- The broker's clock can't be kept within the allowance.
- Holes show up more than rarely, which usually means a failing disk.
- Linux benchmarks show background flushes in p99 write latency.
- Linux benchmarks show starting a segment (file creation or retention
  deletes) in p99 write latency.
- The time indexes of all retained segments stop fitting comfortably in RAM.
- Benchmarks show the one-page scan in p99 latency (then consider one entry
  per record).
- Linux benchmarks show padding bandwidth limiting throughput.
