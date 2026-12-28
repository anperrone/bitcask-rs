//! A log-structured hash table for fast key/value data.
//!
//! This crate is a Rust implementation of the storage engine described in
//! [*Bitcask: A Log-Structured Hash Table for Fast Key/Value Data*][paper]
//! (Sheehy and Smith, Basho Technologies, 2010).
//!
//! A store is a directory of append-only data files. Every write appends an
//! entry to the single *active* file; an in-memory hash table, the *keydir*,
//! maps each key to the position of its newest value. A read is therefore one
//! hash lookup plus one positioned disk read, and a write is one sequential
//! append. [`Bitcask::merge`] compacts the immutable files, dropping
//! overwritten and deleted entries, and writes *hint files* that let the next
//! [`Bitcask::open`] rebuild the keydir without reading any values.
//!
//! All keys must fit in memory; values do not.
//!
//! # Example
//!
//! ```
//! use bitcask::{Bitcask, Options};
//!
//! # fn main() -> bitcask::Result<()> {
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path();
//! let db = Bitcask::open(path, Options::new().read_write(true))?;
//!
//! db.put(b"language", b"rust")?;
//! assert_eq!(db.get(b"language")?, Some(b"rust".to_vec()));
//!
//! db.delete(b"language")?;
//! assert_eq!(db.get(b"language")?, None);
//!
//! db.close()?;
//! # Ok(())
//! # }
//! ```
//!
//! # Concurrency
//!
//! A [`Bitcask`] handle is cheap to clone and can be shared between threads.
//! Reads run in parallel; writes are serialised. Only one handle per directory
//! may be open for writing at a time, across all processes: this is enforced
//! with an advisory lock on a `LOCK` file. A read-only handle sees the store
//! as it was when it was opened.
//!
//! [paper]: https://riak.com/assets/bitcask-intro.pdf

#![warn(missing_docs)]

mod error;
mod format;

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{SystemTime, UNIX_EPOCH};

pub use error::{Error, Result};
use format::{KeydirEntry, HEADER_SIZE};

/// Options for [`Bitcask::open`].
///
/// The default is a read-only store.
#[derive(Debug, Clone)]
pub struct Options {
    read_write: bool,
    sync_on_put: bool,
    max_file_size: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            read_write: false,
            sync_on_put: false,
            max_file_size: 256 * 1024 * 1024,
        }
    }
}

impl Options {
    /// Returns the default options: read-only, no sync on put, 256 MiB files.
    pub fn new() -> Self {
        Self::default()
    }

    /// Opens the store for writing, creating the directory if needed.
    ///
    /// Only one writer may have a store open at any time.
    pub fn read_write(mut self, yes: bool) -> Self {
        self.read_write = yes;
        self
    }

    /// Flushes the active file to stable storage after every write.
    ///
    /// Without it, a write is durable only after [`Bitcask::sync`], a file
    /// rotation or [`Bitcask::close`]; it survives a crash of the process but
    /// not necessarily of the machine.
    pub fn sync_on_put(mut self, yes: bool) -> Self {
        self.sync_on_put = yes;
        self
    }

    /// Size in bytes at which the active file is closed and a new one started.
    ///
    /// An entry larger than the threshold gets a file of its own.
    pub fn max_file_size(mut self, bytes: u64) -> Self {
        self.max_file_size = bytes.max(1);
        self
    }
}

/// A handle to a Bitcask store.
///
/// See the [crate documentation](crate) for an overview.
#[derive(Clone)]
pub struct Bitcask {
    inner: Arc<Inner>,
}

struct Inner {
    dir: PathBuf,
    opts: Options,
    closed: AtomicBool,
    /// Lock order: `writer` before `state`.
    writer: Mutex<Option<Writer>>,
    state: RwLock<State>,
}

/// Everything a reader needs.
#[derive(Default)]
struct State {
    keydir: HashMap<Vec<u8>, KeydirEntry>,
    /// Read handles for every data file, the active one included.
    files: HashMap<u64, File>,
}

struct Writer {
    /// Holds the advisory lock on the directory for as long as it lives.
    _lock: File,
    active: Option<ActiveFile>,
    next_id: u64,
}

struct ActiveFile {
    id: u64,
    file: File,
    offset: u64,
}

impl Bitcask {
    /// Opens the store in `dir`.
    ///
    /// With [`Options::read_write`] the directory is created if missing and
    /// locked against other writers; otherwise it must already exist.
    ///
    /// The keydir is rebuilt from the hint files where present and by scanning
    /// the data files otherwise. A trailing entry left incomplete by a crash
    /// is ignored.
    ///
    /// # Errors
    ///
    /// [`Error::Locked`] if another writer has the store open.
    pub fn open(dir: impl AsRef<Path>, opts: Options) -> Result<Bitcask> {
        let dir = dir.as_ref().to_path_buf();

        let lock = if opts.read_write {
            fs::create_dir_all(&dir)?;
            let lock = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(dir.join(format::LOCK_FILE))?;
            match lock.try_lock() {
                Ok(()) => Some(lock),
                Err(TryLockError::WouldBlock) => return Err(Error::Locked),
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        } else {
            None
        };

        let mut ids = Vec::new();
        for dirent in fs::read_dir(&dir)? {
            let path = dirent?.path();
            let ext = path.extension().and_then(|e| e.to_str());
            if ext == Some("tmp") && lock.is_some() {
                // Left behind by a merge that was interrupted.
                let _ = fs::remove_file(&path);
            } else if ext == Some(format::DATA_EXT) {
                let stem = path.file_stem().and_then(|s| s.to_str());
                if let Some(id) = stem.and_then(|s| s.parse::<u64>().ok()) {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();

        // Files are replayed oldest first so that newer entries win.
        let mut state = State::default();
        for &id in &ids {
            let data_path = format::data_path(&dir, id);
            let file = File::open(&data_path)?;
            let data_len = file.metadata()?.len();

            let hint = match format::read_hint_file(&format::hint_path(&dir, id), id, data_len) {
                Ok(hint) => hint,
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => return Err(e.into()),
            };
            match hint {
                Some(entries) => state.keydir.extend(entries),
                None => {
                    for scanned in format::scan_data_file(&data_path, id)? {
                        match scanned.entry {
                            Some(entry) => state.keydir.insert(scanned.key, entry),
                            None => state.keydir.remove(&scanned.key),
                        };
                    }
                }
            }
            state.files.insert(id, file);
        }

        let writer = lock.map(|lock| Writer {
            _lock: lock,
            active: None,
            next_id: ids.last().map_or(0, |id| id + 1),
        });

        Ok(Bitcask {
            inner: Arc::new(Inner {
                dir,
                opts,
                closed: AtomicBool::new(false),
                writer: Mutex::new(writer),
                state: RwLock::new(state),
            }),
        })
    }

    /// Returns the value stored under `key`, or `None` if there is none.
    ///
    /// # Errors
    ///
    /// [`Error::Corrupt`] if the entry on disk fails its checksum.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let state = self.inner.read_state()?;
        match state.keydir.get(key) {
            Some(entry) => {
                let mut raw = state.read_entry(key.len(), entry)?;
                raw.drain(..HEADER_SIZE + key.len());
                Ok(Some(raw))
            }
            None => Ok(None),
        }
    }

    /// Stores `value` under `key`, replacing any previous value.
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`] for an empty key and [`Error::TooLarge`] if the key
    /// or the value is 4 GiB or more.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(Error::EmptyKey);
        }
        if key.len() > u32::MAX as usize || value.len() >= format::TOMBSTONE as usize {
            return Err(Error::TooLarge);
        }
        let mut guard = self.inner.lock_writer();
        let writer = self.inner.writer(&mut guard)?;
        let entry = self.inner.append(writer, key, Some(value))?;
        self.inner.write_state().keydir.insert(key.to_vec(), entry);
        Ok(())
    }

    /// Deletes `key`. Returns whether the key was present.
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        let mut guard = self.inner.lock_writer();
        let writer = self.inner.writer(&mut guard)?;
        if !self.inner.read_state()?.keydir.contains_key(key) {
            return Ok(false);
        }
        self.inner.append(writer, key, None)?;
        self.inner.write_state().keydir.remove(key);
        Ok(true)
    }

    /// Returns whether `key` is present, without touching the disk.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool> {
        Ok(self.inner.read_state()?.keydir.contains_key(key))
    }

    /// Returns the number of keys in the store.
    pub fn len(&self) -> Result<usize> {
        Ok(self.inner.read_state()?.keydir.len())
    }

    /// Returns whether the store holds no keys.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.inner.read_state()?.keydir.is_empty())
    }

    /// Returns all keys, in no particular order.
    pub fn list_keys(&self) -> Result<Vec<Vec<u8>>> {
        Ok(self.inner.read_state()?.keydir.keys().cloned().collect())
    }

    /// Folds over all key/value pairs, in no particular order.
    ///
    /// `f` receives the accumulator, the key and the value and returns the
    /// new accumulator. Writers are blocked for the duration of the fold, so
    /// `f` must not call back into the store.
    ///
    /// ```
    /// # use bitcask::{Bitcask, Options};
    /// # fn main() -> bitcask::Result<()> {
    /// # let dir = tempfile::tempdir()?;
    /// # let db = Bitcask::open(dir.path(), Options::new().read_write(true))?;
    /// db.put(b"a", b"12345")?;
    /// db.put(b"b", b"678")?;
    /// let total_bytes = db.fold(0, |acc, _key, value| acc + value.len())?;
    /// assert_eq!(total_bytes, 8);
    /// # Ok(())
    /// # }
    /// ```
    pub fn fold<A, F>(&self, init: A, mut f: F) -> Result<A>
    where
        F: FnMut(A, &[u8], &[u8]) -> A,
    {
        let state = self.inner.read_state()?;
        let mut acc = init;
        for (key, entry) in &state.keydir {
            let raw = state.read_entry(key.len(), entry)?;
            acc = f(acc, key, &raw[HEADER_SIZE + key.len()..]);
        }
        Ok(acc)
    }

    /// Compacts the store and writes hint files.
    ///
    /// The active file is closed, then the live entries of every data file
    /// are copied into a fresh set of files, each with a hint file next to
    /// it, and the old files are removed. Space taken by overwritten values
    /// and deleted keys is reclaimed.
    ///
    /// Reads proceed while a merge runs; writes wait for it to finish. The
    /// merge is crash-safe: the old files are removed only once the new ones
    /// are on stable storage.
    pub fn merge(&self) -> Result<()> {
        let mut guard = self.inner.lock_writer();
        let writer = self.inner.writer(&mut guard)?;
        self.inner.merge(writer)
    }

    /// Flushes all writes to stable storage. A no-op on a read-only store.
    pub fn sync(&self) -> Result<()> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if let Some(Writer {
            active: Some(active),
            ..
        }) = &*self.inner.lock_writer()
        {
            active.file.sync_all()?;
        }
        Ok(())
    }

    /// Flushes pending writes and closes the store, releasing the write lock.
    ///
    /// Clones of this handle return [`Error::Closed`] from then on. A store
    /// is also closed when its last handle is dropped, but errors are then
    /// silently discarded.
    pub fn close(self) -> Result<()> {
        self.inner.close()
    }
}

impl fmt::Debug for Bitcask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bitcask")
            .field("dir", &self.inner.dir)
            .field("options", &self.inner.opts)
            .finish_non_exhaustive()
    }
}

impl State {
    /// Reads and verifies the complete on-disk entry (header, key, value)
    /// that `entry` points into.
    fn read_entry(&self, key_len: usize, entry: &KeydirEntry) -> Result<Vec<u8>> {
        let prefix = (HEADER_SIZE + key_len) as u64;
        let corrupt = Error::Corrupt {
            file_id: entry.file_id,
            offset: entry.value_pos.saturating_sub(prefix),
        };
        let (Some(file), Some(start)) = (
            self.files.get(&entry.file_id),
            entry.value_pos.checked_sub(prefix),
        ) else {
            return Err(corrupt);
        };
        let mut raw = vec![0; prefix as usize + entry.value_sz as usize];
        match format::read_exact_at(file, &mut raw, start) {
            Ok(()) if format::entry_crc_ok(&raw) => Ok(raw),
            Ok(()) => Err(corrupt),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(corrupt),
            Err(e) => Err(e.into()),
        }
    }
}

impl Inner {
    fn lock_writer(&self) -> MutexGuard<'_, Option<Writer>> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn writer<'a>(&self, guard: &'a mut MutexGuard<'_, Option<Writer>>) -> Result<&'a mut Writer> {
        let closed = self.opts.read_write || self.closed.load(Ordering::Acquire);
        guard.as_mut().ok_or(if closed {
            Error::Closed
        } else {
            Error::ReadOnly
        })
    }

    fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        Ok(self.state.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn write_state(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Appends an entry (a tombstone if `value` is `None`) to the active
    /// file, rotating it first if it is full.
    fn append(&self, writer: &mut Writer, key: &[u8], value: Option<&[u8]>) -> Result<KeydirEntry> {
        let tstamp = now_ms();
        let buf = format::encode_entry(tstamp, key, value);

        let full = writer
            .active
            .as_ref()
            .is_some_and(|a| a.offset > 0 && a.offset + buf.len() as u64 > self.opts.max_file_size);
        if full {
            // Once sealed, a data file is never written to again.
            if let Some(active) = writer.active.take() {
                active.file.sync_all()?;
            }
        }

        let active = match &mut writer.active {
            Some(active) => active,
            none => {
                let id = writer.next_id;
                let path = format::data_path(&self.dir, id);
                let file = OpenOptions::new()
                    .append(true)
                    .create_new(true)
                    .open(&path)?;
                writer.next_id += 1;
                let reader = File::open(&path)?;
                format::sync_dir(&self.dir)?;
                self.write_state().files.insert(id, reader);
                none.insert(ActiveFile {
                    id,
                    file,
                    offset: 0,
                })
            }
        };

        let mut written = active.file.write_all(&buf);
        if written.is_ok() && self.opts.sync_on_put {
            written = active.file.sync_data();
        }
        if let Err(e) = written {
            // The file may now end in a partial entry. Recovery stops at the
            // first bad entry, so nothing may ever be appended after it.
            writer.active = None;
            return Err(e.into());
        }

        let entry = KeydirEntry {
            file_id: active.id,
            value_sz: value.map_or(0, |v| v.len() as u32),
            value_pos: active.offset + (HEADER_SIZE + key.len()) as u64,
            tstamp,
        };
        active.offset += buf.len() as u64;
        Ok(entry)
    }

    fn merge(&self, writer: &mut Writer) -> Result<()> {
        if let Some(active) = writer.active.take() {
            active.file.sync_all()?;
        }

        // Writers are locked out, so this snapshot of the keydir stays exact
        // for the whole merge.
        let (mut live, mut old_ids) = {
            let state = self.read_state()?;
            let live: Vec<(Vec<u8>, KeydirEntry)> =
                state.keydir.iter().map(|(k, e)| (k.clone(), *e)).collect();
            let ids: Vec<u64> = state.files.keys().copied().collect();
            (live, ids)
        };
        if old_ids.is_empty() {
            return Ok(());
        }
        old_ids.sort_unstable();
        // Read the old files sequentially.
        live.sort_unstable_by_key(|(_, e)| (e.file_id, e.value_pos));

        let first_new_id = writer.next_id;
        let merged = match self.write_merged(writer, &mut live) {
            Ok(merged) => merged,
            Err(e) => {
                for id in first_new_id..writer.next_id {
                    let _ = fs::remove_file(format::data_path(&self.dir, id));
                    let _ = fs::remove_file(format::hint_path(&self.dir, id));
                }
                return Err(e);
            }
        };
        format::sync_dir(&self.dir)?;

        {
            let mut state = self.write_state();
            state.keydir.extend(live);
            // Dropping the old read handles lets the files be removed on
            // every platform.
            state.files = merged;
        }

        // Oldest first: if this is interrupted, a surviving tombstone can
        // only be newer than every surviving entry it shadows.
        for id in old_ids {
            fs::remove_file(format::data_path(&self.dir, id))?;
            match fs::remove_file(format::hint_path(&self.dir, id)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        format::sync_dir(&self.dir)?;
        Ok(())
    }

    /// Copies every live entry into new data files, updating `live` in place
    /// with the new locations. Returns read handles for the new files.
    fn write_merged(
        &self,
        writer: &mut Writer,
        live: &mut [(Vec<u8>, KeydirEntry)],
    ) -> Result<HashMap<u64, File>> {
        struct Output {
            id: u64,
            data: BufWriter<File>,
            offset: u64,
            hint: Vec<u8>,
        }

        let finish = |out: Output, merged: &mut HashMap<u64, File>| -> Result<()> {
            let Output {
                id, data, mut hint, ..
            } = out;
            let file = data.into_inner().map_err(|e| e.into_error())?;
            file.sync_all()?;

            // The hint file appears atomically, complete or not at all.
            let crc = crc32fast::hash(&hint);
            hint.extend_from_slice(&crc.to_be_bytes());
            let hint_path = format::hint_path(&self.dir, id);
            let tmp_path = hint_path.with_extension("tmp");
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(&hint)?;
            tmp.sync_all()?;
            fs::rename(&tmp_path, &hint_path)?;

            merged.insert(id, File::open(format::data_path(&self.dir, id))?);
            Ok(())
        };

        let mut merged = HashMap::new();
        let mut current: Option<Output> = None;

        for (key, entry) in live.iter_mut() {
            // Entries are copied verbatim, timestamp and checksum included.
            let raw = self.read_state()?.read_entry(key.len(), entry)?;

            let full = current.as_ref().is_some_and(|out| {
                out.offset > 0 && out.offset + raw.len() as u64 > self.opts.max_file_size
            });
            if full {
                if let Some(out) = current.take() {
                    finish(out, &mut merged)?;
                }
            }
            let out = match &mut current {
                Some(out) => out,
                none => {
                    let id = writer.next_id;
                    let file = OpenOptions::new()
                        .append(true)
                        .create_new(true)
                        .open(format::data_path(&self.dir, id))?;
                    writer.next_id += 1;
                    none.insert(Output {
                        id,
                        data: BufWriter::with_capacity(1 << 16, file),
                        offset: 0,
                        hint: Vec::new(),
                    })
                }
            };

            out.data.write_all(&raw)?;
            entry.file_id = out.id;
            entry.value_pos = out.offset + (HEADER_SIZE + key.len()) as u64;
            format::encode_hint(&mut out.hint, key, entry);
            out.offset += raw.len() as u64;
        }
        if let Some(out) = current.take() {
            finish(out, &mut merged)?;
        }
        Ok(merged)
    }

    fn close(&self) -> Result<()> {
        let mut guard = self.lock_writer();
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let writer = guard.take();
        *self.write_state() = State::default();
        if let Some(Writer {
            active: Some(active),
            ..
        }) = writer
        {
            active.file.sync_all()?;
        }
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
