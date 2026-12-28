//! Keys and sealing. One random 256-bit key per scope, wrapped by the master key; every
//! other key is derived from it. Each pack and manifest has a key of its own (from its
//! random id), so a chunk's slot number is a nonce that never repeats under a key.

use anyhow::{Result, anyhow, bail};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use zeroize::Zeroizing;

pub const TAG: usize = 16;
pub type Key = Zeroizing<[u8; 32]>;

pub fn random<const N: usize>() -> Result<[u8; N]> {
    let mut b = [0; N];
    SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| anyhow!("no randomness"))?;
    Ok(b)
}

pub struct Sealer(LessSafeKey);
impl Sealer {
    fn new(key: &[u8; 32]) -> Self {
        Self(LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, key).expect("32 bytes"),
        ))
    }
    fn nonce(slot: u32) -> Nonce {
        let mut n = [0; 12];
        n[8..].copy_from_slice(&slot.to_be_bytes());
        Nonce::assume_unique_for_key(n)
    }
    /// Appends the tag. A slot must be used once per key.
    pub fn seal(&self, slot: u32, aad: &[u8], data: &mut Vec<u8>) -> Result<()> {
        self.0
            .seal_in_place_append_tag(Self::nonce(slot), Aad::from(aad), data)
            .map_err(|_| anyhow!("sealing failed"))
    }
    pub fn open<'a>(&self, slot: u32, aad: &[u8], data: &'a mut [u8]) -> Result<&'a [u8]> {
        match self
            .0
            .open_in_place(Self::nonce(slot), Aad::from(aad), data)
        {
            Ok(p) => Ok(p),
            Err(_) => bail!("not authentic (corrupted, moved, or another key)"),
        }
    }
}

/// The keys of one scope.
#[derive(Clone)]
pub struct ScopeKeys {
    scope: String,
    id: Key,
    pack: Key,
    manifest: Key,
}
impl ScopeKeys {
    pub fn new(scope: &str, root: &[u8; 32]) -> Self {
        let d = |ctx: &str| Zeroizing::new(blake3::derive_key(ctx, root));
        Self {
            scope: scope.into(),
            id: d("orbd-store 2026-12 chunk ids"),
            pack: d("orbd-store 2026-12 packs"),
            manifest: d("orbd-store 2026-12 manifests"),
        }
    }
    /// A chunk's identity in this scope. Keyed: ids of two orbs cannot be compared.
    pub fn chunk_id(&self, data: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&self.id, data).as_bytes()
    }
    pub fn pack(&self, id: &[u8; 16]) -> Sealer {
        Sealer::new(blake3::keyed_hash(&self.pack, id).as_bytes())
    }
    pub fn manifest(&self, id: &[u8; 16]) -> Sealer {
        Sealer::new(blake3::keyed_hash(&self.manifest, id).as_bytes())
    }
    /// Binds a sealed chunk to its orb, pack, place in the pack and content.
    pub fn chunk_aad(&self, pack: &[u8; 16], slot: u32, chunk: &[u8; 32]) -> Vec<u8> {
        let mut a = Vec::with_capacity(200);
        a.extend_from_slice(b"orbd-store chunk v1\0");
        a.extend_from_slice(self.scope.as_bytes());
        a.push(0);
        a.extend_from_slice(pack);
        a.extend_from_slice(&slot.to_le_bytes());
        a.extend_from_slice(chunk);
        a
    }
    pub fn manifest_aad(&self, seq: u64, id: &[u8; 16]) -> Vec<u8> {
        let mut a = b"orbd-store manifest v1\0".to_vec();
        a.extend_from_slice(self.scope.as_bytes());
        a.push(0);
        a.extend_from_slice(&seq.to_le_bytes());
        a.extend_from_slice(id);
        a
    }
}

fn wrap_aad(scope: &str) -> Vec<u8> {
    [b"orbd-store scope key v1\0", scope.as_bytes()].concat()
}
/// `id || sealed key`; the key that seals it is the master key's for this random id.
pub fn wrap(master: &[u8; 32], scope: &str, key: &[u8; 32]) -> Result<Vec<u8>> {
    let id: [u8; 32] = random()?;
    let mut data = key.to_vec();
    Sealer::new(blake3::keyed_hash(master, &id).as_bytes()).seal(0, &wrap_aad(scope), &mut data)?;
    Ok([id.as_slice(), &data].concat())
}
/// Tells a master key from another without giving it away.
pub fn fingerprint(master: &[u8; 32]) -> String {
    let h = blake3::keyed_hash(master, b"orbd-store master key fingerprint");
    hex::encode(&h.as_bytes()[..16])
}
pub fn unwrap(master: &[u8; 32], scope: &str, wrapped: &[u8]) -> Result<Key> {
    if wrapped.len() != 32 + 32 + TAG {
        bail!("bad wrapped key");
    }
    let (id, data) = wrapped.split_at(32);
    let mut data = Zeroizing::new(data.to_vec());
    let k = Sealer::new(blake3::keyed_hash(master, id).as_bytes())
        .open(0, &wrap_aad(scope), &mut data)
        .map_err(|_| anyhow!("the key of {scope} does not open with this master key"))?;
    Ok(Zeroizing::new(k.try_into().expect("32 bytes")))
}
