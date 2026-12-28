# bitcask-rs

A log-structured hash table for fast key/value data: a Rust implementation of
the storage engine described in
[*Bitcask: A Log-Structured Hash Table for Fast Key/Value Data*](https://riak.com/assets/bitcask-intro.pdf)
(Justin Sheehy and David Smith, Basho Technologies, 2010).

- **One disk read per `get`, one sequential append per `put`.**
- **Crash-safe.** The data files are the commit log; recovery needs no replay.
- **Checksummed.** Every entry carries a CRC-32, verified on every read.
- **Thread-safe.** Handles are cheap to clone; reads run in parallel.
- **Small.** Under 1,000 lines, one dependency (`crc32fast`), no `unsafe`.

## Usage

```toml
[dependencies]
bitcask-rs = { git = "https://github.com/anperrone/bitcask-rs" }
```

```rust
use bitcask::{Bitcask, Options};

fn main() -> bitcask::Result<()> {
    let db = Bitcask::open("my.db", Options::new().read_write(true))?;

    db.put(b"language", b"rust")?;
    assert_eq!(db.get(b"language")?, Some(b"rust".to_vec()));

    db.delete(b"language")?;
    assert_eq!(db.get(b"language")?, None);

    db.merge()?; // compact and write hint files
    db.close()
}
```

Run the bundled example with `cargo run --example basic`.

## API

The API follows the one in the paper.

| Paper                          | This crate                              |
| ------------------------------ | --------------------------------------- |
| `bitcask:open(Dir, Opts)`      | `Bitcask::open(dir, Options)`           |
| `bitcask:get(Handle, Key)`     | `db.get(key) -> Option<Vec<u8>>`        |
| `bitcask:put(Handle, K, V)`    | `db.put(key, value)`                    |
| `bitcask:delete(Handle, Key)`  | `db.delete(key) -> bool`                |
| `bitcask:list_keys(Handle)`    | `db.list_keys()`                        |
| `bitcask:fold(Handle, F, Acc)` | `db.fold(init, \|acc, key, value\| ..)` |
| `bitcask:merge(Dir)`           | `db.merge()`                            |
| `bitcask:sync(Handle)`         | `db.sync()`                             |
| `bitcask:close(Handle)`        | `db.close()`                            |

`Options` mirrors the paper's `read_write` and `sync_on_put`, plus
`max_file_size` (default 256 MiB), the threshold at which the active file is
closed and a new one started. Also available: `contains_key`, `len` and
`is_empty`, which are answered from memory.

## How it works

A store is a directory. Exactly one file in it is *active*: every `put` and
`delete` appends an entry to it. When it reaches the size threshold it is
closed, becomes immutable, and a new active file is started.

```
+-------+----------+-------+----------+-----+-------+
| crc   | tstamp   | ksz   | value_sz | key | value |
+-------+----------+-------+----------+-----+-------+
```

An in-memory hash table, the *keydir*, maps every key to the file, offset and
size of its newest value. A `get` is a keydir lookup followed by one
positioned read. Old values stay on disk until the next merge.

**Merge** copies the live entries of all files into a fresh set of files and
removes the old ones. Next to each merged file it writes a *hint file* holding
the keys and value positions but not the values, so that the next `open` can
rebuild the keydir without reading the data.

**Recovery** replays the files oldest to newest, from the hint file where
there is one and by scanning the data otherwise. A scan stops at the first
entry that is truncated or fails its checksum, which is what a crash in the
middle of an append leaves behind. Since a file is never reopened for writing,
nothing valid can follow such an entry.

**Locking.** A writer takes an advisory lock on a `LOCK` file in the
directory, so only one process at a time can open a store for writing.
Read-only handles take no lock and see the store as it was when they opened
it.

## Differences from the paper

- Timestamps are 64-bit milliseconds rather than 32-bit seconds.
- A deletion is marked by a reserved `value_sz` (`0xFFFFFFFF`) instead of a
  magic value, so any byte string, the empty one included, is a valid value.
- Hint files end with a CRC-32 of their contents; a damaged one is ignored
  and the data file scanned instead.
- `merge` is a method on a writer handle, not a function on a directory. It
  closes the active file first, so it compacts everything written so far.
  Reads continue during a merge; writes wait.
- Sharing a keydir between Erlang processes becomes sharing a handle between
  threads: clone the `Bitcask`.

## Limitations

- All keys live in memory, as in every Bitcask.
- Keys and values are limited to 4 GiB each, and keys cannot be empty.
- A read-only handle does not observe writes made after it was opened.
- `merge` briefly holds a copy of all keys in memory.
- There is no iteration in key order: the index is a hash table.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Requires Rust 1.89 or later.

## License

MIT. See [LICENSE](LICENSE).
