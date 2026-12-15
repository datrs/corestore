use delegate::delegate;
use hypercore_protocol::{DiscoveryKey, Key};
use std::sync::Arc;

use crate::{
    events::Events, keys::DEFAULT_NAMESPACE, storage::StorageKind, CoreCache, Corestore, Error,
    PrimaryKey,
};
use std::sync::RwLock;

#[derive(Debug, derive_builder::Builder)]
#[builder(
    pattern = "owned",
    build_fn(skip),
    derive(Debug),
    name = "CorestoreBuilder"
)]
/// This holds all of [`Corestore`]s data. It gets wrappped with `Arc<Mutex<..>>` to make `Corestore` `Send` & `Sync`.
pub struct InnerCorstore {
    /// The [`PrimaryKey`] used to deterministically derive keys for cores owned by this
    /// [`Corestore`]
    primary_key: PrimaryKey,
    /// The kind of storage that [`Corestore`] will use to store it's data.
    storage: StorageKind,
    #[builder(default = "Default::default()")]
    /// The place we keep active cores
    pub(crate) core_cache: CoreCache,
}

impl CorestoreBuilder {
    /// Build the [`Corestore`]
    pub async fn build(self) -> std::result::Result<Corestore, Error> {
        let Some(storage) = self.storage else {
            return Err(CorestoreBuilderError::UninitializedField("storage").into());
        };
        // Somewhat complicated primary key logic
        let primary_key: PrimaryKey = storage.get_or_create_primary_key(&self.primary_key)?;
        let events = Events::default();
        let mut cs = InnerCorstore {
            primary_key,
            storage,
            core_cache: self.core_cache.unwrap_or_default(),
        };
        for existing_core in cs.storage.load_existing_cores().await? {
            cs.core_cache
                .insert_ready(existing_core.key(), existing_core);
        }
        Ok(Corestore {
            corestore: Arc::new(RwLock::new(cs)),
            namespace: DEFAULT_NAMESPACE,
            events,
        })
    }
}

impl InnerCorstore {
    delegate! {
        to self.core_cache {
            pub fn key_from_discovery_key(&self, dk: &DiscoveryKey) -> Option<Key>;
            pub fn keys(&self) -> Vec<Key>;
        }
    }

    pub(crate) fn primary_key(&self) -> PrimaryKey {
        self.primary_key
    }

    pub(crate) fn storage(&self) -> &StorageKind {
        &self.storage
    }
}
