//! On-disk formats and low-level file helpers.
//!
//! # Data file entry
//!
//! All integers are big-endian.
//!
//! ```text
//! +-------+----------+-------+----------+-----+-------+
//! | crc   | tstamp   | ksz   | value_sz | key | value |
//! | u32   | u64 (ms) | u32   | u32      |     |       |
//! +-------+----------+-------+----------+-----+-------+
//!         |<------------- CRC coverage -------------->|
//! ```
//!
//! A deletion is an entry whose `value_sz` is [`TOMBSTONE`] and which carries
//! no value bytes.
//!
//! # Hint file
//!
//! A sequence of records followed by a CRC-32 of everything before it:
//!
//! ```text
//! +----------+-------+----------+-----------+-----+
//! | tstamp   | ksz   | value_sz | value_pos | key |
//! | u64 (ms) | u32   | u32      | u64       |     |
//! +----------+-------+----------+-----------+-----+
//! ```

use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::{Path, PathBuf};

/// Size of the fixed header that precedes the key in a data file entry.
pub(crate) const HEADER_SIZE: usize = 4 + 8 + 4 + 4;
/// Size of the fixed part of a hint record.
pub(crate) const HINT_HEADER_SIZE: usize = 8 + 4 + 4 + 8;
/// `value_sz` marker for a deleted key.
pub(crate) const TOMBSTONE: u32 = u32::MAX;

pub(crate) const DATA_EXT: &str = "data";
pub(crate) const HINT_EXT: &str = "hint";
pub(crate) const LOCK_FILE: &str = "LOCK";

pub(crate) fn data_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.{DATA_EXT}"))
}

pub(crate) fn hint_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.{HINT_EXT}"))
}

/// Location of the newest value for a key: one slot of the keydir.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeydirEntry {
    pub file_id: u64,
    pub value_sz: u32,
    pub value_pos: u64,
    pub tstamp: u64,
}

/// Serialises a data file entry. `value == None` produces a tombstone.
pub(crate) fn encode_entry(tstamp: u64, key: &[u8], value: Option<&[u8]>) -> Vec<u8> {
    let value_bytes = value.unwrap_or(&[]);
    let value_sz = match value {
        Some(v) => v.len() as u32,
        None => TOMBSTONE,
    };
    let mut buf = Vec::with_capacity(HEADER_SIZE + key.len() + value_bytes.len());
    buf.extend_from_slice(&[0; 4]);
    buf.extend_from_slice(&tstamp.to_be_bytes());
    buf.extend_from_slice(&(key.len() as u32).to_be_bytes());
    buf.extend_from_slice(&value_sz.to_be_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value_bytes);
    let crc = crc32fast::hash(&buf[4..]);
    buf[..4].copy_from_slice(&crc.to_be_bytes());
    buf
}

/// Returns true if `entry` (a complete serialised entry) matches its CRC.
pub(crate) fn entry_crc_ok(entry: &[u8]) -> bool {
    entry.len() >= HEADER_SIZE
        && u32::from_be_bytes(entry[..4].try_into().unwrap()) == crc32fast::hash(&entry[4..])
}

pub(crate) fn encode_hint(buf: &mut Vec<u8>, key: &[u8], e: &KeydirEntry) {
    buf.extend_from_slice(&e.tstamp.to_be_bytes());
    buf.extend_from_slice(&(key.len() as u32).to_be_bytes());
    buf.extend_from_slice(&e.value_sz.to_be_bytes());
    buf.extend_from_slice(&e.value_pos.to_be_bytes());
    buf.extend_from_slice(key);
}

/// One entry recovered while scanning a data file.
pub(crate) struct Scanned {
    pub key: Vec<u8>,
    /// `None` for a tombstone.
    pub entry: Option<KeydirEntry>,
}

/// Reads every valid entry of a data file, in order.
///
/// Scanning stops silently at the first truncated or corrupt entry: with an
/// append-only log that is the signature of a write interrupted by a crash,
/// and everything before it is intact.
pub(crate) fn scan_data_file(path: &Path, file_id: u64) -> io::Result<Vec<Scanned>> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(1 << 16, file);
    let mut out = Vec::new();
    let mut pos = 0u64;
    let mut header = [0u8; HEADER_SIZE];
    let mut body = Vec::new();

    while len - pos >= HEADER_SIZE as u64 {
        reader.read_exact(&mut header)?;
        let crc = u32::from_be_bytes(header[0..4].try_into().unwrap());
        let tstamp = u64::from_be_bytes(header[4..12].try_into().unwrap());
        let ksz = u32::from_be_bytes(header[12..16].try_into().unwrap());
        let value_sz = u32::from_be_bytes(header[16..20].try_into().unwrap());
        let stored_value = if value_sz == TOMBSTONE { 0 } else { value_sz };
        let body_len = u64::from(ksz) + u64::from(stored_value);
        if ksz == 0 || body_len > len - pos - HEADER_SIZE as u64 {
            break;
        }

        body.resize(body_len as usize, 0);
        reader.read_exact(&mut body)?;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&header[4..]);
        hasher.update(&body);
        if hasher.finalize() != crc {
            break;
        }

        let value_pos = pos + HEADER_SIZE as u64 + u64::from(ksz);
        body.truncate(ksz as usize);
        out.push(Scanned {
            key: body.clone(),
            entry: (value_sz != TOMBSTONE).then_some(KeydirEntry {
                file_id,
                value_sz,
                value_pos,
                tstamp,
            }),
        });
        pos += HEADER_SIZE as u64 + body_len;
    }
    Ok(out)
}

/// The keys of one data file with the locations of their values.
pub(crate) type HintEntries = Vec<(Vec<u8>, KeydirEntry)>;

/// Parses a hint file. Returns `None` if it is damaged in any way, in which
/// case the caller falls back to scanning the data file.
pub(crate) fn read_hint_file(
    path: &Path,
    file_id: u64,
    data_len: u64,
) -> io::Result<Option<HintEntries>> {
    let buf = std::fs::read(path)?;
    if buf.len() < 4 {
        return Ok(None);
    }
    let (records, crc) = buf.split_at(buf.len() - 4);
    if crc32fast::hash(records) != u32::from_be_bytes(crc.try_into().unwrap()) {
        return Ok(None);
    }

    let mut out = Vec::new();
    let mut rest = records;
    while !rest.is_empty() {
        if rest.len() < HINT_HEADER_SIZE {
            return Ok(None);
        }
        let tstamp = u64::from_be_bytes(rest[0..8].try_into().unwrap());
        let ksz = u32::from_be_bytes(rest[8..12].try_into().unwrap()) as usize;
        let value_sz = u32::from_be_bytes(rest[12..16].try_into().unwrap());
        let value_pos = u64::from_be_bytes(rest[16..24].try_into().unwrap());
        rest = &rest[HINT_HEADER_SIZE..];
        let in_bounds = value_pos
            .checked_add(u64::from(value_sz))
            .is_some_and(|end| end <= data_len);
        if ksz == 0 || rest.len() < ksz || value_sz == TOMBSTONE || !in_bounds {
            return Ok(None);
        }
        let entry = KeydirEntry {
            file_id,
            value_sz,
            value_pos,
            tstamp,
        };
        out.push((rest[..ksz].to_vec(), entry));
        rest = &rest[ksz..];
    }
    Ok(Some(out))
}

/// Reads exactly `buf.len()` bytes at `offset` without touching the file
/// cursor, so that many readers can share one handle.
pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let (mut buf, mut offset) = (buf, offset);
        while !buf.is_empty() {
            match file.seek_read(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Makes directory-level changes (file creation, rename, removal) durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}
