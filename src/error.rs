//! Error type shared by every module.

use std::fmt;

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    /// On-disk data failed a checksum or structural check. Never silent.
    Corruption(String),
    /// The database directory is open by another handle (LOCK held).
    Locked,
    Closed,
    InvalidArgument(String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "io error: {e}"),
            Error::Corruption(s) => write!(f, "corruption: {s}"),
            Error::Locked => write!(f, "database is locked by another handle"),
            Error::Closed => write!(f, "database is closed"),
            Error::InvalidArgument(s) => write!(f, "invalid argument: {s}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

pub(crate) fn corrupt<T>(msg: impl Into<String>) -> Result<T> {
    Err(Error::Corruption(msg.into()))
}
