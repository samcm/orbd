//! Rebuilds a disk: from a base image and an older copy on this host as far as their
//! content matches, the rest from the store.

use crate::crypto::ScopeKeys;
use crate::disk::{Buf, Disk, Sink};
use crate::manifest::{Manifest, Src, VersionRef};
use crate::read::{self, OnChunk, Want};
use crate::{CHUNK, Cancel, RateLimit, Store, blocking};
use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub struct GetOptions {
    /// The raw base image the base version was made from, or one like it.
    pub base_image: Option<PathBuf>,
    /// Any older copy of this disk.
    pub old_copy: Option<PathBuf>,
    pub threads: usize,
    pub downloads: usize,
    /// Disk bytes rebuilt per second.
    pub rate: Arc<RateLimit>,
    /// Refuses a disk that takes more than this before writing any of it.
    pub max_bytes: u64,
    pub progress: Arc<Progress>,
    pub cancel: Cancel,
}
impl Default for GetOptions {
    fn default() -> Self {
        Self {
            base_image: None,
            old_copy: None,
            threads: 4,
            downloads: 8,
            rate: Arc::new(RateLimit::new(0)),
            max_bytes: u64::MAX,
            progress: Arc::default(),
            cancel: Cancel::default(),
        }
    }
}

/// Bytes of the disk to write, at most (0 until known), and written.
#[derive(Default)]
pub struct Progress {
    pub total: AtomicU64,
    pub done: AtomicU64,
}
impl Progress {
    /// What may still be written.
    pub fn left(&self) -> u64 {
        let get = |n: &AtomicU64| n.load(Ordering::Relaxed);
        get(&self.total).saturating_sub(get(&self.done))
    }
}

#[derive(Debug, Default)]
pub struct GetReport {
    pub chunks: u64,
    pub from_base_image: u64,
    pub from_old_copy: u64,
    pub downloaded: u64,
    pub download_bytes: u64,
}

/// Writes version `v` to `dest`, a new file: complete, checked and on disk, or an error and
/// no file. `base`: the keys of the base's scope, if it has one.
pub async fn get(
    store: &Store,
    v: &VersionRef,
    keys: &ScopeKeys,
    base: Option<&ScopeKeys>,
    dest: &Path,
    o: GetOptions,
) -> Result<GetReport> {
    let r = run(store, v, keys, base, dest, &o).await;
    if r.is_err() {
        // Not another's file: creating it fails if it exists, and then nothing was written.
        if o.progress.total.load(Ordering::Relaxed) > 0 {
            let _ = std::fs::remove_file(dest);
        }
        o.progress.total.store(0, Ordering::Relaxed);
    }
    r
}

async fn run(
    store: &Store,
    v: &VersionRef,
    keys: &ScopeKeys,
    base: Option<&ScopeKeys>,
    dest: &Path,
    o: &GetOptions,
) -> Result<GetReport> {
    let m = Arc::new(Manifest::load(store, keys, v).await?);
    let base = match &v.base {
        None => None,
        Some(b) => {
            let k = base.context("no keys for the base")?;
            let bm = Manifest::load(store, k, b).await?;
            Some((k.clone(), Arc::new(bm), b.scope.clone()))
        }
    };
    for e in &m.entries {
        if let Src::Base(p) = e.src {
            let (_, b, _) = base.as_ref().context("no base")?;
            ensure!((p as usize) < b.entries.len(), "no such chunk in the base");
        }
    }
    let total = m.entries.len() as u64 * CHUNK as u64;
    ensure!(
        total <= o.max_bytes,
        "the disk takes up to {} MiB, there is room for {}",
        total >> 20,
        o.max_bytes >> 20
    );
    let sink = {
        let (p, size) = (dest.to_owned(), m.disk_size);
        Arc::new(blocking(move || Sink::create(&p, size)).await?)
    };
    // At least 1: from here on there is a file.
    o.progress.total.store(total.max(1), Ordering::Relaxed);
    crash_point!("get::after_create");
    let mut rep = GetReport {
        chunks: m.entries.len() as u64,
        ..GetReport::default()
    };

    // One flag per entry: each is written exactly once, whatever it comes from.
    let done: Arc<Vec<AtomicBool>> = Arc::new(m.entries.iter().map(|_| false.into()).collect());
    if o.base_image.is_some() || o.old_copy.is_some() {
        // Copies that vanished meanwhile, or cannot be read, are done without.
        let open = |p: &Option<PathBuf>| p.as_deref().and_then(|p| Disk::open(p).ok());
        let l = Local {
            m: m.clone(),
            keys: keys.clone(),
            base: base.as_ref().map(|(k, b, _)| (k.clone(), b.clone())),
            image: open(&o.base_image),
            old: open(&o.old_copy),
            sink: sink.clone(),
            done: done.clone(),
            cancel: o.cancel.clone(),
            rate: o.rate.clone(),
            progress: o.progress.clone(),
        };
        let threads = o.threads;
        (rep.from_base_image, rep.from_old_copy) = blocking(move || l.copy(threads)).await?;
    }
    crash_point!("get::after_local");

    let at: std::collections::HashMap<u32, usize> = m
        .entries
        .iter()
        .enumerate()
        .map(|(i, e)| (e.index, i))
        .collect();
    let at = Arc::new(at);
    let count = Arc::new(AtomicU64::new(0));
    let write: OnChunk = {
        let (sink, done, at, count) = (sink.clone(), done.clone(), at.clone(), count.clone());
        // Aligned buffers for writes past the page cache, reused.
        let bufs: Mutex<Vec<Buf>> = Mutex::new(Vec::new());
        let (cancel, rate, progress) = (o.cancel.clone(), o.rate.clone(), o.progress.clone());
        Arc::new(move |w, data| {
            let bufs = || bufs.lock().unwrap_or_else(|e| e.into_inner());
            let spare = bufs().pop();
            let mut buf = spare.unwrap_or_else(|| Buf::new(CHUNK));
            buf.get_mut()[..data.len()].copy_from_slice(data);
            for i in &w.indexes {
                rate.take(data.len(), &cancel)?;
                sink.write_chunk(*i, &buf.get()[..data.len()])?;
                ensure!(
                    !done[at[i]].swap(true, Ordering::SeqCst),
                    "chunk {i} was written twice"
                );
                count.fetch_add(1, Ordering::Relaxed);
                progress.done.fetch_add(CHUNK as u64, Ordering::Relaxed);
            }
            bufs().push(buf);
            crash_point!("get::during_download");
            Ok(())
        })
    };
    let missing = |i: u32| !done[at[&i]].load(Ordering::SeqCst);
    let own = read::wants(&m, missing);
    rep.download_bytes = read::fetch(
        store,
        &v.scope,
        keys,
        &m.packs,
        own,
        o.downloads,
        &o.cancel,
        write.clone(),
    )
    .await?;
    if let Some((k, b, scope)) = &base {
        // The same for chunks of the base, by the base's own places and ids.
        let mut by = std::collections::BTreeMap::<u32, Vec<u32>>::new();
        for e in m.entries.iter().filter(|e| missing(e.index)) {
            if let Src::Base(p) = e.src {
                by.entry(p).or_default().push(e.index);
            }
        }
        let mut w = Vec::new();
        for (p, indexes) in by {
            let Src::Own { id, loc } = b.entries[p as usize].src else {
                anyhow::bail!("a base has no base");
            };
            w.push(Want { loc, id, indexes });
        }
        rep.download_bytes +=
            read::fetch(store, scope, k, &b.packs, w, o.downloads, &o.cancel, write).await?;
    }
    rep.downloaded = count.load(Ordering::Relaxed);
    ensure!(
        done.iter().all(|d| d.load(Ordering::SeqCst)),
        "chunks are missing"
    );
    o.cancel.check()?;
    blocking(move || sink.sync()).await?;
    crash_point!("get::after_sync");
    Ok(rep)
}

struct Local {
    m: Arc<Manifest>,
    keys: ScopeKeys,
    base: Option<(ScopeKeys, Arc<Manifest>)>,
    image: Option<Disk>,
    old: Option<Disk>,
    sink: Arc<Sink>,
    done: Arc<Vec<AtomicBool>>,
    cancel: Cancel,
    rate: Arc<RateLimit>,
    progress: Arc<Progress>,
}
impl Local {
    /// Copies what matches. Local files are only ever a hint: content decides.
    fn copy(self, threads: usize) -> Result<(u64, u64)> {
        let next = AtomicUsize::new(0);
        let (image, old) = (AtomicU64::new(0), AtomicU64::new(0));
        let work = || -> Result<()> {
            let mut buf = Buf::new(CHUNK);
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(e) = self.m.entries.get(i) else {
                    return Ok(());
                };
                let len = crate::disk::chunk_len(self.m.disk_size, e.index);
                self.cancel.check()?;
                let (id, keys, in_image) = match e.src {
                    Src::Own { id, .. } => (id, &self.keys, None),
                    Src::Base(p) => {
                        let (k, b) = self.base.as_ref().context("no base")?;
                        let b = b.entries[p as usize];
                        let Src::Own { id, .. } = b.src else {
                            anyhow::bail!("a base has no base");
                        };
                        (id, k, Some(b.index))
                    }
                };
                let tries = [
                    (self.image.as_ref(), in_image, &image),
                    (self.old.as_ref(), Some(e.index), &old),
                ];
                for (disk, at, n) in tries {
                    let (Some(d), Some(at)) = (disk, at) else {
                        continue;
                    };
                    let off = at as u64 * CHUNK as u64;
                    let b = &mut buf.get_mut()[..len];
                    if off + len as u64 > d.size {
                        continue;
                    }
                    self.rate.take(len, &self.cancel)?;
                    if d.read(b, off).is_err() {
                        continue;
                    }
                    if keys.chunk_id(b) == id {
                        self.sink.write_chunk(e.index, b)?;
                        self.done[i].store(true, Ordering::SeqCst);
                        n.fetch_add(1, Ordering::Relaxed);
                        self.progress
                            .done
                            .fetch_add(CHUNK as u64, Ordering::Relaxed);
                        break;
                    }
                }
            }
        };
        std::thread::scope(|s| {
            let ts: Vec<_> = (0..threads.max(1)).map(|_| s.spawn(work)).collect();
            ts.into_iter()
                .try_for_each(|t| t.join().expect("a copy thread panicked"))
        })?;
        Ok((image.into_inner(), old.into_inner()))
    }
}
