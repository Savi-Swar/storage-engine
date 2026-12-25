//! Sorted string tables: immutable, sorted, checksummed files.

pub mod block;
pub mod builder;
pub mod reader;

pub use builder::{TableBuilder, TableProps};
pub use reader::{Table, TableIter, TableKeyIter};

/// Location of a block inside a table file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub len: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum Compression {
    #[default]
    None = 0,
    Lz4 = 1,
}

pub const FOOTER_LEN: usize = 48;
pub const MAGIC: u64 = 0x4c53_4d5f_5442_4c31; // "LSM_TBL1"
pub const FORMAT_VERSION: u32 = 1;
/// Compression byte + crc32.
pub const BLOCK_TRAILER_LEN: usize = 5;
