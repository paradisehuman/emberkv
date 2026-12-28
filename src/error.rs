use std::io;
use std::path::PathBuf;

pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong when using a store.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("key must not be empty")]
    EmptyKey,

    #[error("key is {len} bytes, the limit is {max}")]
    KeyTooLarge { len: usize, max: usize },

    #[error("value is {len} bytes, the limit is {max}")]
    ValueTooLarge { len: usize, max: usize },

    #[error("{} is already open in another process", dir.display())]
    Locked { dir: PathBuf },

    /// Data that was once written correctly can no longer be read back.
    #[error("{} is corrupt at byte {offset}: {reason}", path.display())]
    Corrupt {
        path: PathBuf,
        offset: u64,
        reason: String,
    },

    /// A write or fsync failed earlier, so the state of the file is unknown.
    #[error("store is read-only after an earlier disk failure; reopen it to recover")]
    Poisoned,
}
