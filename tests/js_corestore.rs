//! Agreement with JS corestore 7 (`tests/js`): the same names give the same cores, and the two
//! replicate with each other over TCP.
//!
//! Needs Node.js and npm; the first run installs `tests/js`'s packages if they are missing.
//!
//! Unix only: `rusty_nodejs_repl` starts Node.js through `sh` and stops it with `kill`.
#![cfg(unix)]

use std::{path::Path, process::Command, sync::Once, time::Duration};

use anyhow::{ensure, Context, Result};
use corestore::Corestore;
use data_encoding::HEXLOWER;
use hypercore::{
    hypercore_handshake::{state_machine::SecStream, Cipher},
    GetOptions, Hypercore,
};
use rusty_nodejs_repl::{Config, Repl};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::compat::TokioAsyncReadCompatExt;
use uint24le_framing::Uint24LELengthPrefixedFraming;

/// How long any one wait for the other side may take before the test fails instead of hanging.
const PATIENCE: Duration = Duration::from_secs(10);
const PRIMARY_KEY: [u8; 32] = [42; 32];

static INSTALL: Once = Once::new();

fn node_modules() -> String {
    let js_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/js");
    let node_modules = format!("{js_dir}/node_modules");
    INSTALL.call_once(|| {
        if Path::new(&node_modules).join("corestore").exists() {
            return;
        }
        let status = Command::new("npm")
            .current_dir(js_dir)
            .arg("install")
            .status()
            .expect("could not run npm install");
        assert!(status.success(), "npm install failed");
    });
    node_modules
}

/// A JS corestore in a Node.js REPL, as `store`, with [`PRIMARY_KEY`].
struct JsStore {
    repl: Repl,
    _storage: TempDir,
}

impl JsStore {
    async fn start() -> Result<Self> {
        let storage = TempDir::new()?;
        let mut config = Config::build()?;
        config
            .imports
            .push("Corestore = require('corestore'); net = require('net');".into());
        config.after.push(
            "if (globalThis.peerSocket) peerSocket.destroy();
if (globalThis.store) await store.close();"
                .into(),
        );
        config.path_to_node_modules = Some(node_modules());
        let mut repl = config.start().await?;
        repl.run(format!(
            "store = new Corestore({:?}, {{ primaryKey: Buffer.from('{}', 'hex'), unsafe: true }});
await store.ready();",
            storage.path().display().to_string(),
            HEXLOWER.encode(&PRIMARY_KEY),
        ))
        .await?;
        Ok(Self {
            repl,
            _storage: storage,
        })
    }

    /// Run `code` and return what it passes to the REPL's `output`, failing after [`PATIENCE`].
    async fn text(&mut self, code: &str) -> Result<String> {
        tokio::time::timeout(PATIENCE, self.repl.str_run(code))
            .await
            .with_context(|| format!("JS did not finish in time: {code}"))?
            .map_err(Into::into)
    }

    /// The key of the core JS gets with `store.get`, called on the JS expression `store`.
    async fn key_of(&mut self, store: &str, name: &str) -> Result<[u8; 32]> {
        let key = self
            .text(&format!(
                "const core = {store}.get({{ name: '{name}' }}); await core.ready();
output(core.key.toString('hex'))"
            ))
            .await?;
        HEXLOWER
            .decode(key.as_bytes())?
            .try_into()
            .map_err(|_| anyhow::anyhow!("a core key is 32 bytes"))
    }

    async fn connect(&mut self, listener: &TcpListener) -> Result<()> {
        let port = listener.local_addr()?.port();
        self.repl
            .run(format!(
                "peerSocket = net.connect({port}, '127.0.0.1');
peerSocket.pipe(store.replicate(false)).pipe(peerSocket);"
            ))
            .await?;
        Ok(())
    }
}

/// A Rust store with [`PRIMARY_KEY`], which a store on disk reads from this file.
async fn rust_store(dir: &TempDir) -> Result<Corestore> {
    std::fs::write(dir.path().join("primary-key"), PRIMARY_KEY)?;
    Ok(Corestore::new_disk(dir.path()).await?)
}

async fn block(core: &Hypercore, index: u64) -> Result<Vec<u8>> {
    core.get_with_options(index, GetOptions::with_timeout(PATIENCE))
        .await?
        .context("a waiting get resolves with the block")
}

#[tokio::test]
async fn names_and_namespaces_give_the_cores_they_do_in_js() -> Result<()> {
    let mut js = JsStore::start().await?;
    let dir = TempDir::new()?;
    let store = rust_store(&dir).await?;
    let drive = store.namespace("drive")?;
    let nested = drive.namespace("ünïcode")?;

    for (rust, js_store) in [
        (&store, "store"),
        (&drive, "store.namespace('drive')"),
        (&nested, "store.namespace('drive').namespace('ünïcode')"),
    ] {
        for name in ["db", "another name"] {
            let rust_key = rust.get_from_name(name).await?.key();
            let js_key = js.key_of(js_store, name).await?;
            ensure!(rust_key == js_key, "{js_store} differs for {name:?}");
        }
    }
    js.repl.stop().await?;
    Ok(())
}

/// Over one connection, each store reads a core the other wrote, knowing only its key.
#[tokio::test]
async fn stores_replicate_with_js_both_ways_by_key() -> Result<()> {
    let mut js = JsStore::start().await?;
    let store = Corestore::new_mem().await;
    let rust_written = store.namespace("rust")?.get_from_name("db").await?;
    rust_written.append(b"from rust").await?;

    let js_key = js.key_of("store", "db").await?;
    js.repl
        .run("await store.get({ name: 'db' }).append('from js');")
        .await?;
    let js_written = store.get_from_key(&js_key).await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    js.connect(&listener).await?;
    let (socket, _) = tokio::time::timeout(PATIENCE, listener.accept()).await??;
    let framed = Uint24LELengthPrefixedFraming::new(socket.compat());
    let cipher = Cipher::new(
        Some(Box::new(framed)),
        SecStream::new_initiator_xx(&[])?.into(),
    );
    let connection = tokio::spawn(store.replicate(cipher));

    assert_eq!(block(&js_written, 0).await?, b"from js");
    assert!(!js_written.info().writeable);

    // JS opens this one while the connection is already up.
    let rust_key = HEXLOWER.encode(&rust_written.key());
    let read_by_js = js
        .text(&format!(
            "const core = store.get({{ key: Buffer.from('{rust_key}', 'hex') }});
output((await core.get(0)).toString())"
        ))
        .await?;
    assert_eq!(read_by_js, "from rust");

    // And this one is opened in Rust while it is up.
    let late_key = js.key_of("store", "late").await?;
    js.repl
        .run("await store.get({ name: 'late' }).append('late');")
        .await?;
    let late = store.get_from_key(&late_key).await?;
    assert_eq!(block(&late, 0).await?, b"late");

    connection.abort();
    js.repl.stop().await?;
    Ok(())
}
