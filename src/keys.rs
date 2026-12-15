//! How a store's keys are derived, as in JS corestore:
//!
//! ```text
//! PrimaryKey + namespace + name -> key pair -> Manifest -> core key -> DiscoveryKey
//! ```
//!
//! A core's key is the hash of its manifest, which names the key pair's public key as the core's
//! one signer. The discovery key is the core key hashed, and names the core's storage directory.
use crate::{Error, Namespace, PrimaryKey, Result};
use hypercore::{PartialKeypair, SigningKey, VerifyingKey};
pub const DEFAULT_NAMESPACE: Namespace = [0; 32];
const HASH_SIZE: usize = 32;
const SODIUM_CRYPTO_SIGN_PUBLICKEYBYTES: usize = 32;
const SODIUM_CRYPTO_SIGN_SECRETKEYBYTES: usize = 64;

// comes from js corestore's
// https://github.com/holepunchto/corestore/blob/1cca652289b3be5bdf3d5da258865e0d3eff6bf6/index.js#L11
// should be constant?
const NS: [u8; 32] = [
    172, 92, 76, 191, 177, 6, 71, 118, 64, 70, 55, 162, 128, 199, 31, 172, 130, 50, 129, 211, 81,
    235, 236, 237, 3, 21, 23, 67, 39, 13, 239, 41,
];

/// BLAKE2b-256 of the concatenated `inputs`, keyed if there is a `key`.
fn hash(inputs: &[&[u8]], key: Option<&[u8; 32]>) -> Result<[u8; HASH_SIZE]> {
    let input = inputs.concat();
    let mut out = [0; HASH_SIZE];
    let (key_pointer, key_length) = key.map_or((std::ptr::null(), 0), |k| (k.as_ptr(), k.len()));
    // SAFETY: each pointer is valid for the length passed with it, and libsodium allows a null
    // key of length 0.
    let ret = unsafe {
        libsodium_sys::crypto_generichash(
            out.as_mut_ptr(),
            out.len(),
            input.as_ptr(),
            input.len() as u64,
            key_pointer,
            key_length,
        )
    };
    if ret != 0 {
        return Err(Error::LibSodiumGenericHash(ret));
    }
    Ok(out)
}

/// The namespace called `name` inside the namespace `parent`. JS `generateNamespace`.
pub(crate) fn child_namespace(parent: &Namespace, name: &str) -> Result<Namespace> {
    hash(&[parent, name.as_bytes()], None)
}

fn derive_seed(
    primary_key: PrimaryKey,
    namespace: &Namespace,
    name: &str,
) -> Result<[u8; HASH_SIZE]> {
    hash(&[&NS, namespace, name.as_bytes()], Some(&primary_key))
}

pub fn key_pair_from_name(
    primary_key: PrimaryKey,
    namespace: &Namespace,
    name: &str,
) -> Result<PartialKeypair> {
    let mut public_key: Vec<u8> = vec![0; SODIUM_CRYPTO_SIGN_PUBLICKEYBYTES];
    let mut secret_key: Vec<u8> = vec![0; SODIUM_CRYPTO_SIGN_SECRETKEYBYTES];
    let seed = derive_seed(primary_key, namespace, name)?;
    // SAFETY: the buffers have the sizes libsodium documents for keys and seed.
    let ret = unsafe {
        libsodium_sys::crypto_sign_seed_keypair(
            public_key.as_mut_ptr(),
            secret_key.as_mut_ptr(),
            seed.as_ptr(),
        )
    };
    if ret != 0 {
        return Err(Error::LibSodiumSignSeedKeypair(ret));
    }
    let signing_key = SigningKey::from_keypair_bytes(&secret_key.try_into().unwrap())?;
    let verifying_key = VerifyingKey::from_bytes(&public_key.try_into().unwrap())?;
    Ok(PartialKeypair {
        public: verifying_key,
        secret: Some(signing_key),
    })
}

#[test]
fn check_derive_seed() -> Result<()> {
    // got this from running js's derive seed
    let expected: [u8; 32] = [
        20, 199, 106, 232, 158, 115, 83, 70, 13, 9, 129, 194, 50, 190, 160, 158, 46, 252, 91, 200,
        138, 10, 110, 49, 141, 167, 190, 36, 160, 145, 113, 106,
    ];
    let name = "foo";
    let primary_key: [u8; 32] = [
        45, 168, 29, 102, 53, 33, 238, 58, 210, 74, 33, 141, 133, 20, 97, 2, 65, 13, 85, 203, 174,
        189, 180, 85, 43, 11, 202, 208, 12, 156, 36, 122,
    ];

    let result = derive_seed(primary_key, &DEFAULT_NAMESPACE, name)?;

    assert_eq!(result, expected);
    Ok(())
}
