//! [`Corestore`] provides a way to manage a related group of [`hypercore::Hypercore`]s.
//! Intended to be fully compatible with the [JavaScrpt `corestore`
//! library](https://github.com/holepunchto/corestore).
#![warn(
    missing_debug_implementations,
    missing_docs,
    redundant_lifetimes,
    //unsafe_code,
    non_local_definitions
)]

mod builder;
mod keys;
mod replicate;
mod storage;
use futures::future::{BoxFuture, FutureExt, Shared};
use hypercore_protocol::{discovery_key, DiscoveryKey, Key};
use keys::{child_namespace, key_pair_from_name};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use storage::{CoreIdentity, StorageKind};

use hypercore::{
    hypercore_handshake::CipherTrait, replication::CoreMethodsError, Hypercore, HypercoreError,
    Manifest, PartialKeypair,
};

pub use builder::{CorestoreBuilder, CorestoreBuilderError};
pub use replicate::CorestoreConnection;

static MAX_EVENT_QUEUE_CAPACITY: usize = 32;
const CORES_DIR_NAME: &str = "cores";
const PRIMARY_KEY_FILE_NAME: &str = "primary-key";

/// The key [`Corestore`] uses for deriving keys for it's [`hypercore::Hypercore`]s.
pub type PrimaryKey = [u8; 32];
/// Used to prefix names of names of [`hypercore::Hypercore`] to create namespaces
pub type Namespace = [u8; 32];

/// Corestore's Errors
#[non_exhaustive]
#[derive(thiserror::Error, Debug)]
#[allow(missing_docs)]
pub enum Error {
    #[error("error from hypercore: {0}")]
    Hypercore(#[from] HypercoreError),
    #[error("error from hypercore CoreMethods: {0}")]
    CoreMethods(#[from] CoreMethodsError),
    /// IO failed: the replication connection's (such as its peer going away) or storage's.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid primary key")]
    InvalidPrimaryKey,
    #[error("could not build the corestore: {0}")]
    Builder(#[from] CorestoreBuilderError),
    #[error("Could not build corestore because a primary key value was provided, but one already exists on disk at [{0}]")]
    PrimaryKeyConflict(String),
    #[error("libsodium's generichash function did not return `0`. Got: {0}")]
    LibSodiumGenericHash(i32),
    #[error("libsodium's sign_seed_keypair function did not return `0`. Got: {0}")]
    LibSodiumSignSeedKeypair(i32),
    #[error("error reading dirs {0}")]
    ReadDir(std::io::Error),
    /// Opening a core failed. Everyone who asked for the core while it was opening gets the
    /// same error, so it is shared.
    #[error("error opening core: {0}")]
    Opening(Arc<Error>),
    /// Asked to open a core with its secret key, but the store already has it as a read-only
    /// replica, opened earlier from its key alone.
    #[error("the store already has this core as a read-only replica")]
    OpenedReadOnly,
    #[error("error from Ed25519 signature: {0}")]
    Ed25519Signature(#[from] hypercore::SignatureError),
}

type Result<T> = std::result::Result<T, Error>;

mod events {
    use super::{Result, MAX_EVENT_QUEUE_CAPACITY};
    use hypercore_protocol::Key;
    use tokio::sync::broadcast;

    #[derive(Debug, Clone)]
    /// Coresstore events
    pub enum Event {
        /// A new core was added
        CoreAdded(Key),
    }

    #[derive(Debug, Clone)]
    /// Event bus for Corestore. Clones send to the same subscribers.
    pub struct Events {
        channel: broadcast::Sender<Event>,
    }

    impl Events {
        fn new() -> Self {
            Self {
                channel: broadcast::channel(MAX_EVENT_QUEUE_CAPACITY).0,
            }
        }

        pub fn send(&self, evt: Event) -> Result<()> {
            let _ = self.channel.send(evt);
            Ok(())
        }

        pub fn subscribe(&self) -> broadcast::Receiver<Event> {
            self.channel.subscribe()
        }
    }
    impl Default for Events {
        fn default() -> Self {
            Events::new()
        }
    }
}

pub use events::Event as CorestoreEvents;

/// A core being created, shared by everyone who asks for it before it is ready.
type OpeningCore = Shared<BoxFuture<'static, std::result::Result<Hypercore, Arc<Error>>>>;

#[derive(Clone)]
enum CachedCore {
    Ready(Hypercore),
    Opening(OpeningCore),
}

impl std::fmt::Debug for CachedCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CachedCore::Ready(core) => f.debug_tuple("Ready").field(core).finish(),
            CachedCore::Opening(_) => write!(f, "Opening"),
        }
    }
}

#[derive(Debug, Default)]
struct CoreCache {
    cores_by_key: HashMap<Key, CachedCore>,
}

impl CoreCache {
    fn get(&self, key: &Key) -> Option<CachedCore> {
        self.cores_by_key.get(key).cloned()
    }

    fn insert_ready(&mut self, key: Key, core: Hypercore) {
        self.cores_by_key.insert(key, CachedCore::Ready(core));
    }

    fn insert_opening(&mut self, key: Key, opening: OpeningCore) {
        self.cores_by_key.insert(key, CachedCore::Opening(opening));
    }

    fn remove(&mut self, key: &Key) {
        self.cores_by_key.remove(key);
    }

    /// The keys of every core that has finished opening.
    fn keys(&self) -> Vec<Key> {
        self.cores_by_key
            .iter()
            .filter(|(_, cached)| matches!(cached, CachedCore::Ready(_)))
            .map(|(key, _)| *key)
            .collect()
    }

    /// TODO make this O(1) by storing a discovery key -> key map
    fn key_from_discovery_key(&self, dk: &DiscoveryKey) -> Option<Key> {
        self.keys()
            .into_iter()
            .find(|key| dk == &discovery_key(key))
    }
}

/// Container for managing groups of related [`hypercore::Hypercore`]s. It should match the behavior of the
/// [JavaScript version](https://github.com/holepunchto/corestore?tab=readme-ov-file#api).
#[derive(Debug, Clone)]
pub struct Corestore {
    ///  shared ref to corestore
    corestore: Arc<RwLock<builder::InnerCorstore>>,
    /// What the names given to [`Corestore::get_from_name`] are relative to.
    namespace: Namespace,
    /// The same event bus the inner store sends on, kept outside its lock so subscribing never
    /// waits for, or misses events because of, a store operation in progress.
    events: events::Events,
}

impl Corestore {
    fn read(&self) -> RwLockReadGuard<'_, builder::InnerCorstore> {
        self.corestore.read().expect("corestore lock poisoned")
    }

    fn write(&self) -> RwLockWriteGuard<'_, builder::InnerCorstore> {
        self.corestore.write().expect("corestore lock poisoned")
    }

    /// Get the core key that corresponds to a [`DiscoveryKey`], among the cores that
    /// have finished opening.
    pub fn key_from_discovery_key(&self, dk: &DiscoveryKey) -> Option<Key> {
        self.read().key_from_discovery_key(dk)
    }

    /// The keys of every core that has finished opening.
    pub(crate) fn keys(&self) -> Vec<Key> {
        self.read().keys()
    }

    /// This store, with names that are separate from those in any other namespace: the same name
    /// gives another core in each. Namespaces nest. They share everything else, so any of them
    /// replicates and opens by key the cores of all. JS `store.namespace(name)`.
    pub fn namespace(&self, name: &str) -> Result<Corestore> {
        Ok(Corestore {
            namespace: child_namespace(&self.namespace, name)?,
            ..self.clone()
        })
    }

    /// Get the writable core with this name in this store's namespace, creating it if it does not
    /// exist. JS `store.get({ name })`.
    pub async fn get_from_name(&self, name: &str) -> Result<Hypercore> {
        let primary_key = self.read().primary_key();
        let key_pair = key_pair_from_name(primary_key, &self.namespace, name)?;
        let manifest = Manifest::default_signer(key_pair.public.to_bytes());
        self.get_from_manifest(manifest, Some(key_pair)).await
    }

    /// Get a core from its key. If the store does not have it yet, it is a read-only replica that
    /// learns the rest from peers. JS `store.get({ key })`.
    pub async fn get_from_key(&self, key: &Key) -> Result<Hypercore> {
        self.get_core(CoreIdentity::Key(*key)).await
    }

    /// Get the core whose key is the hash of `manifest`, creating it if it does not exist. It is
    /// writable if `key_pair` is the manifest's signer and has its secret key. JS
    /// `store.get({ manifest, keyPair })`.
    pub async fn get_from_manifest(
        &self,
        manifest: Manifest,
        key_pair: Option<PartialKeypair>,
    ) -> Result<Hypercore> {
        self.get_core(CoreIdentity::Manifest {
            manifest: Box::new(manifest),
            key_pair: key_pair.map(Box::new),
        })
        .await
    }

    /// [`Self::open_or_join`], failing if the core turns out less writable than asked for.
    async fn get_core(&self, identity: CoreIdentity) -> Result<Hypercore> {
        let must_be_writable = identity.is_writable();
        let core = self.open_or_join(identity).await?;
        if must_be_writable && !core.info().writeable {
            return Err(Error::OpenedReadOnly);
        }
        Ok(core)
    }

    /// Open the core, creating it if needed. Callers asking for a core that is already being
    /// opened wait on that same opening, so a key never gets two cores, and the lock is never held
    /// while a core is being opened.
    async fn open_or_join(&self, identity: CoreIdentity) -> Result<Hypercore> {
        let key = identity.key()?;
        let opening = {
            let mut inner = self.write();
            match inner.core_cache.get(&key) {
                Some(CachedCore::Ready(core)) => return Ok(core),
                Some(CachedCore::Opening(opening)) => opening,
                None => {
                    let storage = inner.storage().clone();
                    let opening =
                        async move { storage.open_core(identity).await.map_err(Arc::new) }
                            .boxed()
                            .shared();
                    inner.core_cache.insert_opening(key, opening.clone());
                    opening
                }
            }
        };

        let opened = opening.clone().await;

        // Whoever finishes first settles the entry. Leave it alone if it has already changed.
        let newly_ready = {
            let mut inner = self.write();
            let still_opening = matches!(
                inner.core_cache.get(&key),
                Some(CachedCore::Opening(current)) if current.ptr_eq(&opening)
            );
            match &opened {
                Ok(core) if still_opening => {
                    inner.core_cache.insert_ready(key, core.clone());
                    true
                }
                // Forget the failure, so asking again retries.
                Err(_) if still_opening => {
                    inner.core_cache.remove(&key);
                    false
                }
                _ => false,
            }
        };
        if newly_ready {
            let _ = self.events.send(CorestoreEvents::CoreAdded(key));
        }
        opened.map_err(Error::Opening)
    }

    /// Create a new [`Corestore`] that stores it data in RAM
    pub async fn new_mem() -> Corestore {
        CorestoreBuilder::default()
            .storage(StorageKind::new_mem())
            .build()
            .await
            .expect("should always work")
    }

    /// Create a new [`Corestore`] that stores its data on disk under `path`, creating the
    /// directory if it does not exist. Reopening the same `path` restores the store's primary
    /// key and every core previously written there, so named cores keep their identity across
    /// restarts.
    ///
    /// Unlike [`Corestore::new_mem`] this can fail, because it touches the filesystem.
    pub async fn new_disk(path: impl AsRef<std::path::Path>) -> Result<Corestore> {
        let path = path.as_ref();
        // Creating a store at a path that does not exist yet is the common case, and the
        // primary-key write below fails with a bare `NotFound` without this.
        std::fs::create_dir_all(path).map_err(hypercore::HypercoreError::from)?;
        CorestoreBuilder::default()
            .storage(StorageKind::new_disk(path))
            .build()
            .await
    }

    /// Subscribe to [`CorestoreEvents`], such as a core being added. Never waits on the store.
    pub(crate) fn subscribe(&self) -> tokio::sync::broadcast::Receiver<CorestoreEvents> {
        self.events.subscribe()
    }

    /// Start replicating every core in this store over `stream`, multiplexed via one
    /// `hypercore_protocol` connection — mirrors JS corestore's `.replicate()`
    /// (`corestore/index.js:481`). Poll (or `.await`) the returned [`CorestoreConnection`]
    /// to drive it. Cores opened in this store *after* this is called are attached as soon as
    /// they are added.
    pub fn replicate(&self, stream: impl CipherTrait + 'static) -> CorestoreConnection {
        CorestoreConnection::new(self.clone(), stream)
    }
}

#[cfg(test)]
mod test {
    use super::{storage::get_storage_root, *};
    use hypercore::{
        hypercore_handshake::{
            state_machine::{hc_specific::generate_keypair, SecStream},
            Cipher,
        },
        GetOptions,
    };
    use std::time::Duration;
    use tokio_util::compat::TokioAsyncReadCompatExt;
    use uint24le_framing::Uint24LELengthPrefixedFraming;

    /// How long a test waits for a block to replicate before failing.
    const REPLICATION_BUDGET: Duration = Duration::from_secs(5);

    /// Read block `index` of `core`, waiting for replication to deliver it. A `get` waits even
    /// before any channel is attached, so this also covers a core that has yet to get one.
    async fn replicated_block(core: &Hypercore, index: u64) -> Result<Vec<u8>> {
        let block = core
            .get_with_options(index, GetOptions::with_timeout(REPLICATION_BUDGET))
            .await?;
        Ok(block.expect("a waiting get resolves with the block, never None"))
    }

    /// A disk-backed store reopened from the same path keeps its primary key, so a named
    /// core resolves to the same public key and its data is still there. This is the whole
    /// point of `new_disk`, and it is what lets a publisher keep its feed id across restarts.
    #[tokio::test]
    async fn new_disk_round_trips_a_named_core() -> Result<()> {
        let tmp = tempfile::tempdir().expect("tempdir");
        // A path that does not exist yet: the usual case for a fresh store.
        let dir = tmp.path().join("store");

        let key = {
            let store = Corestore::new_disk(&dir).await?;
            let core = store.get_from_name("feed").await?;
            core.append(b"hello").await?;
            core.key()
        };

        let store = Corestore::new_disk(&dir).await?;
        let core = store.get_from_name("feed").await?;
        assert_eq!(core.key(), key, "named core changed identity");
        assert_eq!(core.get(0).await?.as_deref(), Some(&b"hello"[..]));
        Ok(())
    }

    /// Create a pair of connected in-memory encrypted streams, mirroring the same helper in
    /// `bee`/`hrss`'s tests.
    fn create_connected_streams() -> (impl CipherTrait + 'static, impl CipherTrait + 'static) {
        let (a_b, b_a) = tokio::io::duplex(64 * 1024);
        let a_b = Uint24LELengthPrefixedFraming::new(a_b.compat());
        let b_a = Uint24LELengthPrefixedFraming::new(b_a.compat());
        let keypair = generate_keypair().unwrap();
        let initiator = Cipher::new(
            Some(Box::new(a_b)),
            SecStream::new_initiator_xx(&[]).unwrap().into(),
        );
        let responder = Cipher::new(
            Some(Box::new(b_a)),
            SecStream::new_responder_xx(&keypair, &[]).unwrap().into(),
        );
        (initiator, responder)
    }

    const TEST_PK: PrimaryKey = [
        124, 229, 174, 223, 232, 201, 160, 10, 235, 143, 37, 249, 107, 92, 35, 125, 68, 246, 2,
        197, 41, 248, 234, 65, 9, 222, 77, 144, 50, 243, 222, 65,
    ];

    #[tokio::test]
    async fn disk_core_by_name() -> Result<()> {
        // initialize CS with a fixed primary key
        // check it producets the expected fixed file path
        let storage_dir = tempfile::tempdir().unwrap();
        let mut pk = TEST_PK;
        pk[0] = 0;

        let cs = CorestoreBuilder::default()
            .primary_key(pk)
            .storage(StorageKind::new_disk(storage_dir.path()))
            .build()
            .await?;

        let hc = cs.get_from_name("foo").await?;
        hc.append(b"hello").await?;
        assert_eq!(hc.get(0).await?, Some(b"hello".to_vec()));
        let key = hc.key();

        let core_path = storage_dir.path().join(get_storage_root(&key));
        assert!(core_path.exists());

        let hc2 = cs.get_from_key(&key).await?;
        assert_eq!(hc2.get(0).await?, Some(b"hello".to_vec()));
        Ok(())
    }

    #[tokio::test]
    async fn primary_key_cstore_dir_gets_used() -> Result<()> {
        let storage_dir = tempfile::tempdir().unwrap();
        let mut pk = TEST_PK;
        pk[0] = 1;

        {
            let cs = CorestoreBuilder::default()
                .primary_key(pk)
                .storage(StorageKind::new_disk(storage_dir.path()))
                .build()
                .await?;

            let hc = cs.get_from_name("foo").await?;
            hc.append(b"hello").await?;
        }
        {
            // corestore uses pk in directory if it exists already
            let cs = CorestoreBuilder::default()
                .storage(StorageKind::new_disk(storage_dir.path()))
                .build()
                .await?;
            let hc = cs.get_from_name("foo").await?;
            assert_eq!(hc.get(0).await?, Some(b"hello".to_vec()));
        }
        {
            // providing a pk while there is one on disk is err
            assert!(matches!(
                CorestoreBuilder::default()
                    .storage(StorageKind::new_disk(storage_dir.path()))
                    .primary_key(pk)
                    .build()
                    .await,
                Err(Error::PrimaryKeyConflict(_))
            ));
        }

        Ok(())
    }

    #[tokio::test]
    async fn prexisting_cores_replicate() -> Result<()> {
        let (cs_a, cs_b) = (Corestore::new_mem().await, Corestore::new_mem().await);
        let (a, b) = create_connected_streams();
        let name = "foo";
        let core_a = cs_a.get_from_name(name).await?;
        let key = core_a.key();
        let core_b = cs_b.get_from_key(&key).await?;

        core_a.append(b"hello").await?;
        let before_replicating = core_b
            .get_with_options(0, GetOptions::without_waiting())
            .await?;
        assert!(before_replicating.is_none());

        tokio::spawn(cs_a.replicate(a));
        tokio::spawn(cs_b.replicate(b));

        assert_eq!(replicated_block(&core_b, 0).await?, b"hello");
        Ok(())
    }

    #[tokio::test]
    async fn new_cores_replicate() -> Result<()> {
        let (cs_a, cs_b) = (Corestore::new_mem().await, Corestore::new_mem().await);
        let (a, b) = create_connected_streams();

        // No cores exist in either store yet: this proves cores opened *after* replicate()
        // is called still get attached (from their `CoreAdded` events), not just
        // ones that existed up front.
        tokio::spawn(cs_a.replicate(a));
        tokio::spawn(cs_b.replicate(b));

        let name = "foo";
        let core_a = cs_a.get_from_name(name).await?;
        core_a.append(b"hello").await?;

        let key = core_a.key();
        let core_b = cs_b.get_from_key(&key).await?;

        core_a.append(b"world").await?;
        assert_eq!(replicated_block(&core_b, 0).await?, b"hello");
        assert_eq!(replicated_block(&core_b, 1).await?, b"world");
        Ok(())
    }

    /// `hrss`'s reader opens its feed cores after the connection is running and quiet, once it
    /// has read their keys from a bootstrap core. The connection used to wake on `CoreAdded`
    /// while the store was still locked, find nothing with its non-blocking lookups, and never
    /// be woken again, so the core never got a channel. That can't happen now, since the event
    /// carries the key and lookups don't fail, but the scenario is what has to keep working.
    #[tokio::test]
    async fn a_core_opened_after_the_connection_goes_quiet_replicates() -> Result<()> {
        let (cs_a, cs_b) = (Corestore::new_mem().await, Corestore::new_mem().await);
        let (a, b) = create_connected_streams();

        // A core both sides have from the start, standing in for `hrss`'s keys core.
        let bootstrap_a = cs_a.get_from_name("bootstrap").await?;
        bootstrap_a.append(b"bootstrap").await?;
        let bootstrap_b = cs_b.get_from_key(&bootstrap_a.key()).await?;
        let late_a = cs_a.get_from_name("late").await?;
        late_a.append(b"late hello").await?;

        tokio::spawn(cs_a.replicate(a));
        tokio::spawn(cs_b.replicate(b));
        assert_eq!(replicated_block(&bootstrap_b, 0).await?, b"bootstrap");

        let late_b = cs_b.get_from_key(&late_a.key()).await?;

        // Times out if the late core never gets a channel.
        assert_eq!(replicated_block(&late_b, 0).await?, b"late hello");
        Ok(())
    }

    /// Two callers opening the same new key at once must share one core. Two cores for one
    /// key would mean two writers on the same storage. On disk, because creating an in-memory
    /// core never yields, so two opens of one would never overlap.
    #[tokio::test]
    async fn concurrent_opens_of_one_key_share_one_core() -> Result<()> {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Corestore::new_disk(tmp.path()).await?;

        let (first, second) =
            tokio::join!(store.get_from_name("feed"), store.get_from_name("feed"));
        let (first, second) = (first?, second?);
        first.append(b"hello").await?;

        assert_eq!(second.info().length, 1, "both handles are the same core");
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_opens_announce_the_core_once() -> Result<()> {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Corestore::new_disk(tmp.path()).await?;
        let mut events = store.subscribe();

        let (first, second) =
            tokio::join!(store.get_from_name("feed"), store.get_from_name("feed"));
        let key = first?.key();
        second?;

        assert!(matches!(events.try_recv(), Ok(CorestoreEvents::CoreAdded(added)) if added == key));
        assert!(events.try_recv().is_err(), "announced only once");
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_open_can_be_retried() -> Result<()> {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Corestore::new_disk(tmp.path()).await?;
        let key_pair = key_pair_from_name(store.read().primary_key(), &store.namespace, "feed")?;
        let key = Manifest::default_signer(key_pair.public.to_bytes())
            .hash()
            .unwrap();
        // A file where the core's storage directory should go.
        let blocker = tmp.path().join(get_storage_root(&key));
        std::fs::create_dir_all(blocker.parent().unwrap()).unwrap();
        std::fs::write(&blocker, b"not a directory").unwrap();

        assert!(matches!(
            store.get_from_name("feed").await,
            Err(Error::Opening(_))
        ));
        assert!(
            store.read().core_cache.get(&key).is_none(),
            "a failure is not cached"
        );

        std::fs::remove_file(&blocker).unwrap();
        let core = store.get_from_name("feed").await?;
        assert_eq!(core.key(), key);
        Ok(())
    }

    #[tokio::test]
    async fn multiple_cores_multiplex_over_one_connection() -> Result<()> {
        let (cs_a, cs_b) = (Corestore::new_mem().await, Corestore::new_mem().await);
        let (a, b) = create_connected_streams();

        let foo_a = cs_a.get_from_name("foo").await?;
        let bar_a = cs_a.get_from_name("bar").await?;
        foo_a.append(b"foo hello").await?;
        bar_a.append(b"bar hello").await?;

        let foo_b = cs_b.get_from_key(&foo_a.key()).await?;
        let bar_b = cs_b.get_from_key(&bar_a.key()).await?;

        // Only one connection for both cores.
        tokio::spawn(cs_a.replicate(a));
        tokio::spawn(cs_b.replicate(b));

        assert_eq!(replicated_block(&foo_b, 0).await?, b"foo hello");
        assert_eq!(replicated_block(&bar_b, 0).await?, b"bar hello");
        Ok(())
    }

    /// A namespace separates names and nothing else.
    #[tokio::test]
    async fn namespaces_separate_names_and_share_cores() -> Result<()> {
        let store = Corestore::new_mem().await;
        let drive = store.namespace("drive")?;
        let core = drive.get_from_name("db").await?;
        core.append(b"hello").await?;

        let others = [
            store.clone(),
            store.namespace("other")?,
            drive.namespace("drive")?,
        ];
        for other in others {
            assert_ne!(other.get_from_name("db").await?.key(), core.key());
        }
        let same_namespace = store.namespace("drive")?;
        assert_eq!(same_namespace.get_from_name("db").await?.info().length, 1);
        assert_eq!(store.get_from_key(&core.key()).await?.info().length, 1);
        Ok(())
    }

    /// Hyperdrive's blobs core: signed by the key pair of the drive's first core, with a manifest
    /// of its own.
    #[tokio::test]
    async fn a_core_from_a_manifest_is_writable_with_its_key_pair() -> Result<()> {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::new_disk(dir.path()).await?;
        let db = store.get_from_name("db").await?;
        let mut manifest = db.manifest().unwrap();
        manifest.signers[0].namespace = [7; 32];

        let blobs = store
            .get_from_manifest(manifest.clone(), db.key_pair())
            .await?;
        assert_eq!(blobs.key(), manifest.hash().unwrap());
        assert_ne!(blobs.key(), db.key());
        blobs.append(b"blob").await?;
        let key = blobs.key();
        drop((store, db, blobs));

        // Stored with its key pair, so the key alone opens it writable again.
        let store = Corestore::new_disk(dir.path()).await?;
        let blobs = store.get_from_key(&key).await?;
        blobs.append(b"another").await?;
        assert_eq!(blobs.info().length, 2);
        Ok(())
    }

    /// The caller wants to write, so must hear that it can't.
    #[tokio::test]
    async fn a_core_already_open_read_only_is_not_returned_as_writable() -> Result<()> {
        let elsewhere = Corestore::new_mem().await.get_from_name("db").await?;
        let (manifest, key_pair) = (elsewhere.manifest().unwrap(), elsewhere.key_pair());
        let store = Corestore::new_mem().await;
        store.get_from_key(&elsewhere.key()).await?;
        assert!(matches!(
            store.get_from_manifest(manifest, key_pair).await,
            Err(Error::OpenedReadOnly)
        ));
        Ok(())
    }

    /// If the process dies while making a core, its directory is left empty. The store still opens,
    /// and the name still gives the same core.
    #[tokio::test]
    async fn a_core_whose_creation_was_interrupted_is_created_again() -> Result<()> {
        let dir = tempfile::tempdir().expect("tempdir");
        let key = Corestore::new_disk(dir.path())
            .await?
            .get_from_name("feed")
            .await?
            .key();
        let oplog = dir.path().join(get_storage_root(&key)).join("oplog");
        std::fs::write(&oplog, b"").unwrap();

        let store = Corestore::new_disk(dir.path()).await?;
        assert_eq!(store.keys(), Vec::<Key>::new());
        let core = store.get_from_name("feed").await?;
        assert_eq!(core.key(), key);
        core.append(b"hello").await?;
        Ok(())
    }
}

/// The README's example, compiled and run as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
