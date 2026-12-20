# ferrolog roadmap

## Phase 1: storage engine, then TCP

The disk format is in [ADR 001](adr/001-on-disk-log-format.md). Each
milestone leaves something that works, simplest version first.

- [x] **1. Append and read by offset**, one segment. Done when reports can
  be stored and any of them read back by offset.
- [x] **2. Restart.** Done when ferrolog reopens the segment, cuts off a
  torn tail, keeps good records after a bad one, and carries on.
- [x] **3. Many segments.** Done when new segments start when they should,
  reads find the right one, and retention deletes old ones.
- [ ] **4. Flush on close.** `fsync` on the write thread first, and measure
  the latency spike. Then move it to a background thread with the recovery
  point. Needs a real Linux machine.
- [ ] **5. Time lookups.** A plain scan first, and measure it. Then the time
  index and the timestamp cap.
- [ ] **6. TCP produce/fetch.** Starts with its own design round. Done when a
  client can send and read reports over the network.
- [ ] **7. Phase 1 benchmarks.** Done when throughput and p50/p99 latency on
  Linux are in [benchmarks.md](benchmarks.md).

**Next:** milestone 4, flush on close.
