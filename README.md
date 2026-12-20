# ferrolog

A single-node, Kafka-inspired append-only log broker in Rust for bounded-size trade reports (fills, cancels, corrections). Designed around predictable read and write latency first, disk space second.

## Design

Instead of Kafka's variable-length record batches and offset index, `ferrolog` stores each report in a fixed 256-byte page-aligned slot:

![Segment file byte layout](docs/segment-layout.svg)

<details>
<summary>Plain-text byte layout</summary>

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

</details>

- **Segment layout ([ADR 001](docs/adr/001-on-disk-log-format.md)):** 4096-byte header (`FLOG` magic, version, slot size, clock-skew allowance, header CRC-32) followed by 256-byte record slots (CRC-32, length, offset, exchange timestamp, broker timestamp, and up to 224 bytes of opaque report payload).
- **O(1) offset reads:** Finding offset `N` in a segment with base offset `B` is pure arithmetic (`4096 + (N - B) * 256`) with no offset index lookup.
- **Rolling and retention:** Segments are named by base offset (`00000000000000000000.log`), roll on size limit or UTC trading-day cutoff, and expire whole once their last record passes retention.
- **Crash recovery:** Reopening scans segments, truncates torn or corrupt records at the tail of the newest segment, and preserves valid records past mid-segment corruption holes (`RecoveryReport`).

## Status

Work in progress — currently an in-process storage library (`ferrolog::Log`). See [docs/ROADMAP.md](docs/ROADMAP.md) for milestone progress:

- [x] Single-segment append and offset read
- [x] Crash recovery and tail truncation
- [x] Multi-segment rolling and retention
- [ ] Background `fsync` on segment close and recovery point
- [ ] Sparse per-page time index (`exchange_ts` lookups)
- [ ] TCP produce / fetch server
- [ ] Linux throughput and p50/p99 latency benchmarks ([docs/benchmarks.md](docs/benchmarks.md))

## Usage

Requires Rust (edition 2024) on Unix (Linux or macOS; uses `std::os::unix::fs::FileExt` for positioned I/O).

```rust
use ferrolog::{Log, LogConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("ferrolog-demo");
    std::fs::create_dir_all(&dir)?;

    let (mut log, _recovery) = Log::open(&dir, LogConfig::default())?;
    let offset = log.append(1_700_000_000_000_000_000, b"fill:BTC-USD:100@95000")?;
    let record = log.read(offset)?.expect("just written");
    assert_eq!(record.report, b"fill:BTC-USD:100@95000");

    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
```

Run the test suite:

```sh
cargo test
```

## License

[MIT](LICENSE)
