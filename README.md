# corestore

[![crates.io](https://img.shields.io/crates/v/corestore.svg)](https://crates.io/crates/corestore)
[![docs.rs](https://docs.rs/corestore/badge.svg)](https://docs.rs/corestore)

Create and manage collections of related [Hypercores](https://crates.io/crates/hypercore), and
replicate them all over one connection. The Rust counterpart of JavaScript's
[corestore](https://github.com/holepunchto/corestore), compatible with version 7: the
same names give the same cores, and they replicate with each other. On disk it uses the layout of
corestore 6 and older, not version 7's database.

## Example

```rust
use corestore::Corestore;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), corestore::Error> {
    let store = Corestore::new_mem().await;

    // A named core is created on first use, with a key pair derived from the store's primary
    // key and the name.
    let feed = store.get_from_name("my-feed").await?;
    feed.append(b"hello").await?;
    assert_eq!(feed.get(0).await?, Some(b"hello".to_vec()));

    // The same name always gives the same core.
    let same_feed = store.get_from_name("my-feed").await?;
    assert_eq!(same_feed.key(), feed.key());
    Ok(())
}
```

- `Corestore::new_disk(path)` keeps the store on disk. Reopening the path restores its primary
  key, so named cores keep their identity across restarts.
- `get_from_key` opens someone else's core, read-only.
- `namespace(name)` is the same store with names of its own.
- `get_from_manifest` opens a core with a manifest you made.
- `replicate(stream)` replicates every core in the store, including ones opened later, over one
  encrypted connection (a `hypercore::hypercore_handshake` `CipherTrait` stream). Poll the
  returned `CorestoreConnection` to drive it.

## Status

Get and create cores by name, key or manifest, in memory or on disk, and replicate them.

## License

MIT OR Apache-2.0
