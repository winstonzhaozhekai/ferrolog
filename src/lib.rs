//! ferrolog's storage engine: an append-only log of trade reports on disk.
//! The file format is described in docs/adr/001-on-disk-log-format.md.

mod error;
mod log;
mod record;
mod segment;

pub use error::LogError;
pub use log::{Log, LogConfig};
pub use record::{MAX_REPORT, Record};
pub use segment::RecoveryReport;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
