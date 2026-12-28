use std::fmt;
use std::io;

/// A specialised `Result` type for Bitcask operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by a [`Bitcask`](crate::Bitcask) store.
#[derive(Debug)]
pub enum Error {
    /// An underlying I/O error.
    Io(io::Error),
    /// Another handle or process already has this store open for writing.
    Locked,
    /// A write operation was attempted on a store opened read-only.
    ReadOnly,
    /// The store has been closed.
    Closed,
    /// The key or the value exceeds the size the file format can represent.
    TooLarge,
    /// The key is empty.
    EmptyKey,
    /// Data on disk failed validation.
    Corrupt {
        /// Id of the data file holding the bad entry.
        file_id: u64,
        /// Byte offset of the bad entry within that file.
        offset: u64,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Locked => f.write_str("store is already open for writing"),
            Error::ReadOnly => f.write_str("store is open read-only"),
            Error::Closed => f.write_str("store is closed"),
            Error::TooLarge => f.write_str("key or value too large"),
            Error::EmptyKey => f.write_str("key must not be empty"),
            Error::Corrupt { file_id, offset } => {
                write!(f, "corrupt entry in data file {file_id} at offset {offset}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
