//! Run with `cargo run --example basic`.

use bitcask::{Bitcask, Options};

fn main() -> bitcask::Result<()> {
    let dir = std::env::temp_dir().join("bitcask-rs-example");
    let db = Bitcask::open(&dir, Options::new().read_write(true))?;

    db.put(b"rust", b"2015")?;
    db.put(b"erlang", b"1986")?;
    db.put(b"erlang", b"1987")?; // overwrites: the old entry stays on disk
    db.delete(b"rust")?;

    println!("erlang = {:?}", db.get(b"erlang")?.map(String::from_utf8));
    println!("rust   = {:?}", db.get(b"rust")?);
    println!("{} key(s) in {}", db.len()?, dir.display());

    // Reclaim the space of the overwritten and deleted entries.
    db.merge()?;
    db.close()
}
