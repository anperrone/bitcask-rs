use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::thread;

use bitcask::{Bitcask, Error, Options};
use tempfile::tempdir;

fn rw() -> Options {
    Options::new().read_write(true)
}

fn files_with_ext(dir: &Path, ext: &str) -> Vec<std::path::PathBuf> {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .collect();
    files.sort();
    files
}

fn dir_size(dir: &Path, ext: &str) -> u64 {
    files_with_ext(dir, ext)
        .iter()
        .map(|p| fs::metadata(p).unwrap().len())
        .sum()
}

#[test]
fn put_get_delete() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();

    assert_eq!(db.get(b"k").unwrap(), None);
    db.put(b"k", b"v1").unwrap();
    assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v1"[..]));
    db.put(b"k", b"v2").unwrap();
    assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"v2"[..]));
    assert_eq!(db.len().unwrap(), 1);

    assert!(db.delete(b"k").unwrap());
    assert!(!db.delete(b"k").unwrap());
    assert_eq!(db.get(b"k").unwrap(), None);
    assert!(db.is_empty().unwrap());
}

#[test]
fn empty_value_is_not_a_tombstone() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"k", b"").unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(vec![]));
    db.close().unwrap();

    let db = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(vec![]));
}

#[test]
fn rejects_empty_key() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    assert!(matches!(db.put(b"", b"v"), Err(Error::EmptyKey)));
}

#[test]
fn data_survives_reopen() {
    let dir = tempdir().unwrap();
    {
        let db = Bitcask::open(dir.path(), rw()).unwrap();
        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.put(b"a", b"3").unwrap();
        db.delete(b"b").unwrap();
        db.close().unwrap();
    }
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"3".to_vec()));
    assert_eq!(db.get(b"b").unwrap(), None);
    assert_eq!(db.list_keys().unwrap(), vec![b"a".to_vec()]);
}

#[test]
fn rotates_files_at_threshold() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw().max_file_size(1024)).unwrap();
    for i in 0..200u32 {
        db.put(format!("key{i}").as_bytes(), &[i as u8; 100])
            .unwrap();
    }
    assert!(files_with_ext(dir.path(), "data").len() > 10);
    for path in files_with_ext(dir.path(), "data") {
        assert!(fs::metadata(path).unwrap().len() <= 1024);
    }
    for i in 0..200u32 {
        assert_eq!(
            db.get(format!("key{i}").as_bytes()).unwrap(),
            Some(vec![i as u8; 100])
        );
    }
}

#[test]
fn single_writer_is_enforced() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    assert!(matches!(
        Bitcask::open(dir.path(), rw()),
        Err(Error::Locked)
    ));

    // Readers are not affected by the write lock.
    Bitcask::open(dir.path(), Options::new()).unwrap();

    db.close().unwrap();
    Bitcask::open(dir.path(), rw()).unwrap();
}

#[test]
fn read_only_rejects_writes() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"k", b"v").unwrap();
    db.close().unwrap();

    let ro = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(ro.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert!(matches!(ro.put(b"k", b"x"), Err(Error::ReadOnly)));
    assert!(matches!(ro.delete(b"k"), Err(Error::ReadOnly)));
    assert!(matches!(ro.merge(), Err(Error::ReadOnly)));
    ro.sync().unwrap();
}

#[test]
fn read_only_open_of_missing_dir_fails() {
    let dir = tempdir().unwrap();
    assert!(Bitcask::open(dir.path().join("nope"), Options::new()).is_err());
}

#[test]
fn closed_handles_return_closed() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    let clone = db.clone();
    db.close().unwrap();
    assert!(matches!(clone.get(b"k"), Err(Error::Closed)));
    assert!(matches!(clone.put(b"k", b"v"), Err(Error::Closed)));
}

#[test]
fn list_keys_and_fold() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"22").unwrap();
    db.put(b"c", b"333").unwrap();
    db.delete(b"b").unwrap();

    let mut keys = db.list_keys().unwrap();
    keys.sort();
    assert_eq!(keys, vec![b"a".to_vec(), b"c".to_vec()]);

    let pairs = db
        .fold(HashMap::new(), |mut acc, k, v| {
            acc.insert(k.to_vec(), v.to_vec());
            acc
        })
        .unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[&b"a"[..]], b"1");
    assert_eq!(pairs[&b"c"[..]], b"333");
}

#[test]
fn merge_reclaims_space_and_keeps_data() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw().max_file_size(4096)).unwrap();
    for round in 0..10u8 {
        for i in 0..100u32 {
            db.put(format!("key{i}").as_bytes(), &[round; 64]).unwrap();
        }
    }
    for i in 0..50u32 {
        db.delete(format!("key{i}").as_bytes()).unwrap();
    }

    let before = dir_size(dir.path(), "data");
    db.merge().unwrap();
    let after = dir_size(dir.path(), "data");
    assert!(after * 10 < before, "before={before} after={after}");
    assert_eq!(
        files_with_ext(dir.path(), "hint").len(),
        files_with_ext(dir.path(), "data").len()
    );

    let check = |db: &Bitcask| {
        assert_eq!(db.len().unwrap(), 50);
        for i in 0..100u32 {
            let expected = (i >= 50).then(|| vec![9u8; 64]);
            assert_eq!(db.get(format!("key{i}").as_bytes()).unwrap(), expected);
        }
    };
    check(&db);

    // Writes after a merge land in a newer file and win on recovery.
    db.put(b"key99", b"newer").unwrap();
    db.delete(b"key98").unwrap();
    db.close().unwrap();

    let db = Bitcask::open(dir.path(), rw()).unwrap();
    assert_eq!(db.get(b"key99").unwrap(), Some(b"newer".to_vec()));
    assert_eq!(db.get(b"key98").unwrap(), None);
    assert_eq!(db.len().unwrap(), 49);
}

#[test]
fn merge_of_fully_deleted_store_leaves_no_data_files() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"k", b"v").unwrap();
    db.delete(b"k").unwrap();
    db.merge().unwrap();
    assert!(files_with_ext(dir.path(), "data").is_empty());
    db.put(b"k", b"again").unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"again".to_vec()));
}

#[test]
fn opens_from_hint_files_alone() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"a", b"alpha").unwrap();
    db.put(b"b", b"beta").unwrap();
    db.merge().unwrap();
    db.close().unwrap();

    // Garble the key of the first entry in the data file. A scan would stop
    // right there; with the hint file the keydir is still complete, and the
    // damage is caught by the checksum on read.
    let data = files_with_ext(dir.path(), "data").remove(0);
    let mut bytes = fs::read(&data).unwrap();
    bytes[20] ^= 0xff;
    fs::write(&data, bytes).unwrap();

    let db = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(db.len().unwrap(), 2);
    let results = [db.get(b"a"), db.get(b"b")];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results
        .iter()
        .any(|r| matches!(r, Err(Error::Corrupt { .. }))));
}

#[test]
fn damaged_hint_file_falls_back_to_scan() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"a", b"alpha").unwrap();
    db.merge().unwrap();
    db.close().unwrap();

    let hint = files_with_ext(dir.path(), "hint").remove(0);
    let mut bytes = fs::read(&hint).unwrap();
    bytes[3] ^= 0xff;
    fs::write(&hint, bytes).unwrap();

    let db = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"alpha".to_vec()));
}

#[test]
fn recovers_from_torn_write() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    db.close().unwrap();

    // Simulate a crash in the middle of an append.
    let data = files_with_ext(dir.path(), "data").remove(0);
    let mut file = OpenOptions::new().append(true).open(&data).unwrap();
    file.write_all(&[0xde, 0xad, 0xbe, 0xef, 0, 0, 0]).unwrap();
    drop(file);

    let db = Bitcask::open(dir.path(), rw()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));

    // New writes go to a new file and are not hidden by the torn tail.
    db.put(b"c", b"3").unwrap();
    db.close().unwrap();
    let db = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(db.len().unwrap(), 3);
}

#[test]
fn truncated_last_entry_is_dropped() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2222222222").unwrap();
    db.close().unwrap();

    let data = files_with_ext(dir.path(), "data").remove(0);
    let len = fs::metadata(&data).unwrap().len();
    OpenOptions::new()
        .write(true)
        .open(&data)
        .unwrap()
        .set_len(len - 4)
        .unwrap();

    let db = Bitcask::open(dir.path(), Options::new()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get(b"b").unwrap(), None);
}

#[test]
fn concurrent_readers_writers_and_merge() {
    let dir = tempdir().unwrap();
    let db = Bitcask::open(dir.path(), rw().max_file_size(8 * 1024)).unwrap();

    let writers: Vec<_> = (0..4u32)
        .map(|t| {
            let db = db.clone();
            thread::spawn(move || {
                for i in 0..500u32 {
                    let key = format!("t{t}-k{}", i % 50);
                    db.put(key.as_bytes(), &i.to_be_bytes()).unwrap();
                    // The last value written by this thread is still there.
                    assert_eq!(
                        db.get(key.as_bytes()).unwrap(),
                        Some(i.to_be_bytes().to_vec())
                    );
                }
            })
        })
        .collect();
    let merger = {
        let db = db.clone();
        thread::spawn(move || {
            for _ in 0..10 {
                db.merge().unwrap();
            }
        })
    };
    for handle in writers {
        handle.join().unwrap();
    }
    merger.join().unwrap();

    let expect = |db: &Bitcask| {
        assert_eq!(db.len().unwrap(), 200);
        for t in 0..4u32 {
            for k in 0..50u32 {
                let key = format!("t{t}-k{k}");
                let last = 450 + k;
                assert_eq!(
                    db.get(key.as_bytes()).unwrap(),
                    Some(last.to_be_bytes().to_vec())
                );
            }
        }
    };
    expect(&db);
    db.close().unwrap();
    expect(&Bitcask::open(dir.path(), Options::new()).unwrap());
}
