use std::{error::Error, fmt, io};

use crate::MAX_REPORT;

/// One kind per different reaction the caller should have.
#[derive(Debug)]
pub enum LogError {
    /// Nothing was written. Retrying won't help; send a smaller report.
    ReportTooLarge { len: usize },
    /// The caller's bookmark is wrong. Reading `next` itself isn't an error.
    OffsetOutOfRange { requested: u64, next: u64 },
    /// Retention deleted it. Carry on from `oldest`, the first offset still kept.
    OffsetDeleted { requested: u64, oldest: u64 },
    /// The bytes can't be trusted, so none are returned. From `read`, other
    /// records are fine; from `open`, the segment header is bad.
    Corrupt { offset: u64 },
    /// The disk or OS reported a problem.
    Io(io::Error),
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogError::ReportTooLarge { len } => {
                write!(f, "report is {len} bytes, max is {MAX_REPORT}")
            }
            LogError::OffsetOutOfRange { requested, next } => {
                write!(f, "offset {requested} is out of range (next is {next})")
            }
            LogError::OffsetDeleted { requested, oldest } => {
                write!(
                    f,
                    "offset {requested} was deleted (oldest kept is {oldest})"
                )
            }
            LogError::Corrupt { offset } => write!(f, "corrupt data at offset {offset}"),
            LogError::Io(e) => write!(f, "I/O error: {e}"),
        }
    }
}

impl Error for LogError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            LogError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for LogError {
    fn from(e: io::Error) -> Self {
        LogError::Io(e)
    }
}
