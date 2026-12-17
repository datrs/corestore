# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `Corestore::namespace`, JS `store.namespace(name)`: the same store with names of its own.
- `Corestore::get_from_manifest` opens the core with a given manifest, writable with its signer's
  key pair, like JS `store.get({ manifest, keyPair })`.
- `Error::OpenedReadOnly`, when a core is asked for with its secret key but the store already has
  it as a read-only replica. It used to be returned as it was.
- Tests against JS corestore 7.11.0 (`tests/js_corestore.rs`): the same names and namespaces give
  the same cores, and the two replicate both ways.

### Changed

- `hypercore-protocol` bumped to 0.10.0.
- **Breaking:** named cores are the ones JS corestore 7 makes: a core's key is the hash of its
  manifest, not its public key. The same name gives another, empty core than in 0.2.0. Cores
  already on disk are still opened by the key they had.
- **Breaking:** cores are identified by key (`[u8; 32]`) rather than `VerifyingKey`.
  `get_from_verifying_key` is now `get_from_key`, `verifying_key_from_discovery_key` is
  `key_from_discovery_key`, and `CorestoreEvents::CoreAdded` holds the key.

### Fixed

- A core the remote did not have when we connected, and opened later, never replicated on that
  connection.
- A core directory left empty by an interrupted creation got a core with a random key when the
  store was next opened.

### Removed

- `CorestoreEvents::Shutdown`, which was never sent.



## [0.2.0] - 2026-12-14

### Added

### Changed

- Bump `rand` to 0.10, `thiserror` to 2 and other dependencies.

### Fixed

### Removed



## [0.1.0] - 2026-12-06

The first release.

### Added

- `Corestore`, which creates and manages a collection of related Hypercores, like JavaScript's
  corestore.
  - `Corestore::get_from_name` gets a named core, creating it on first use with a key pair
    derived from the store's primary key and the name, so the same name always gives the same
    core. `Corestore::get_from_verifying_key` opens a core by its public key, read-only without
    its secret key. Concurrent requests for one core share a single open.
  - `Corestore::new_mem` keeps the store in memory, `Corestore::new_disk` on disk, with the same
    layout as JS corestore. Reopening a disk store restores its primary key, so named cores keep
    their identity across restarts. `CorestoreBuilder` sets the storage and primary key
    explicitly.
  - `Corestore::replicate` replicates every core in the store over one encrypted connection,
    multiplexed with `hypercore-protocol`, as JS's `.replicate()` does. Cores opened afterwards,
    and cores the remote side opens that this store has, are attached as they appear. Poll the
    returned `CorestoreConnection` to drive it.
  - `Corestore::verifying_keys` and `Corestore::verifying_key_from_discovery_key` list the open
    cores and look one up by the discovery key a peer announces.
- Built on `hypercore` 0.17.0-alpha.2 and `hypercore-protocol` 0.8. Streams passed to
  `replicate` implement `hypercore::hypercore_handshake::CipherTrait`.

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/corestore/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/cowlicks/corestore/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/cowlicks/corestore/compare/e021522c1663...v0.1.0
