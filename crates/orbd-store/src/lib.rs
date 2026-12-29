//! Disks in an object store: incremental, compressed and encrypted.
//!
//! * A disk is cut into fixed 64 KiB chunks. Each [`put`] reads every allocated chunk and
//!   compares its keyed BLAKE3 id with the last version's, so nothing has to track writes.
//! * Chunks not stored yet are compressed (zstd), sealed (AES-256-GCM) and grouped into
//!   packs of up to 16 MiB. Packs are immutable and named by a random id.
//! * A version is a sealed [`manifest`]: which chunk is where. It is written after its
//!   packs, and exists only once the caller has recorded its [`manifest::VersionRef`].
//! * Those records, and the keys, are not in the store: whoever controls it can withhold
//!   data, never pass off other or older data.
//! * A *scope* holds versions that share chunks: those of one project. Scopes have their
//!   own keys, and a version refers to nothing outside its own.
//!
//! [`put`] and [`get`] take [`Objects`]: a [`bucket::Bucket`], or an agent's way to the
//! coordinator, which has one.

/// Crash-test hook, as in orbd: `FAILPOINTS="name=return"` aborts the process here.
macro_rules! crash_point {
    ($name:literal) => {
        fail::fail_point!($name, |_| std::process::abort())
    };
}

pub mod bucket;
pub mod crypto;
pub mod disk;
mod folder;
pub mod gc;
pub mod get;
pub mod manifest;
pub mod put;
pub mod read;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub const CHUNK: usize = 64 << 10;
/// A pack is closed once it holds this much.
pub const PACK: usize = 16 << 20;
/// No object is larger: a pack closes with the chunk that fills it.
pub const MAX_OBJECT: usize = PACK + manifest::MAX_SEALED + put::PACK_HEADER;

/// Nor is a pack smaller than one with a single short chunk.
pub const MIN_PACK: usize = put::PACK_HEADER + crypto::TAG + 1;

/// Names an object. The random ids are never reused, so an object never changes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Object {
    Pack {
        scope: String,
        id: [u8; 16],
    },
    Manifest {
        scope: String,
        seq: u64,
        id: [u8; 16],
    },
}
impl Object {
    pub fn scope(&self) -> &str {
        match self {
            Self::Pack { scope, .. } | Self::Manifest { scope, .. } => scope,
        }
    }
}
impl std::fmt::Display for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pack { scope, id } => write!(f, "packs/{scope}/{}", hex::encode(id)),
            Self::Manifest { scope, seq, id } => {
                write!(f, "manifests/{scope}/{seq:010}-{}", hex::encode(id))
            }
        }
    }
}

impl std::str::FromStr for Object {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        let parse = || {
            let mut p = s.split('/');
            let (dir, scope, name) = (p.next()?, p.next()?.to_owned(), p.next()?);
            check_scope(&scope).ok()?;
            let id16 = |s: &str| {
                let mut id = [0; 16];
                hex::decode_to_slice(s, &mut id).ok().map(|()| id)
            };
            let o = match dir {
                "packs" => Self::Pack {
                    scope,
                    id: id16(name)?,
                },
                "manifests" => {
                    let (seq, id) = name.split_once('-')?;
                    Self::Manifest {
                        scope,
                        seq: seq.parse().ok()?,
                        id: id16(id)?,
                    }
                }
                _ => return None,
            };
            // One spelling only.
            (o.to_string() == s).then_some(o)
        };
        parse().with_context(|| format!("no object is called {s:?}"))
    }
}

/// Where objects are.
#[async_trait]
pub trait Objects: Send + Sync {
    /// Exactly these bytes of the object.
    async fn get_range(&self, o: &Object, range: Range<u64>) -> Result<Bytes>;
    /// All of an object of `len` bytes.
    async fn get(&self, o: &Object, len: u64) -> Result<Bytes> {
        self.get_range(o, 0..len).await
    }
    /// Stores a new object: complete, or not at all.
    async fn put(&self, o: &Object, data: Bytes) -> Result<()>;
}

pub type Store = Arc<dyn Objects>;

pub fn check_scope(s: &str) -> Result<()> {
    let ok = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    if s.is_empty() || s.len() > 100 || !s.bytes().all(ok) {
        bail!("bad scope name {s:?}");
    }
    Ok(())
}

/// Stops an operation at its next step.
#[derive(Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);
impl Cancel {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
    pub fn check(&self) -> Result<()> {
        if self.0.load(Ordering::SeqCst) {
            bail!("cancelled");
        }
        Ok(())
    }
}

/// Spreads disk reads and writes over time, across all threads.
pub struct RateLimit {
    /// 0: no limit.
    bytes_per_sec: AtomicU64,
    next: std::sync::Mutex<Instant>,
}
impl RateLimit {
    pub fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec: bytes_per_sec.into(),
            next: std::sync::Mutex::new(Instant::now()),
        }
    }
    pub fn set(&self, bytes_per_sec: u64) {
        self.bytes_per_sec.store(bytes_per_sec, Ordering::Relaxed);
    }
    pub fn get(&self) -> u64 {
        self.bytes_per_sec.load(Ordering::Relaxed)
    }
    pub fn take(&self, bytes: usize, cancel: &Cancel) -> Result<()> {
        cancel.check()?;
        let rate = self.get();
        if rate == 0 {
            return Ok(());
        }
        let until = {
            let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
            let start = (*next).max(Instant::now());
            *next = start + Duration::from_secs_f64(bytes as f64 / rate as f64);
            start
        };
        loop {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return cancel.check();
            }
            std::thread::sleep(left.min(Duration::from_millis(100)));
            cancel.check()?;
        }
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .context("a worker panicked")?
}

/// In errors about what is stored (missing, cut short, altered), not about the way to it.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("not as it was stored")]
pub struct Damage;

pub fn is_damage(e: &anyhow::Error) -> bool {
    e.is::<Damage>()
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
