use std::io;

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

impl From<io::Error> for LogError {
    fn from(e: io::Error) -> Self {
        LogError::Io(e)
    }
}
