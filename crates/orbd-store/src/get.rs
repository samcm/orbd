//! Rebuilds a disk: from older copies on this host as far as their
//! content matches, the rest from the store.

use crate::crypto::ScopeKeys;
use crate::disk::{Buf, Disk, Sink};
use crate::manifest::{Manifest, VersionRef};
use crate::read::{self, OnChunk};
use crate::{CHUNK, Cancel, RateLimit, Store, blocking};
use anyhow::{Result, ensure};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub type Room = Arc<dyn Fn(u64) -> Result<()> + Send + Sync>;

pub struct GetOptions {
    /// Older copies of this disk, or images it was made from, the likeliest first.
    pub old_copies: Vec<PathBuf>,
    pub threads: usize,
    pub downloads: usize,
    /// Disk bytes rebuilt per second.
    pub rate: Arc<RateLimit>,
    /// Asked before anything is written, with the bytes the disk takes at most: an error
    /// refuses it.
    pub room: Room,
    pub progress: Arc<Progress>,
    pub cancel: Cancel,
}
impl Default for GetOptions {
    fn default() -> Self {
        Self {
            old_copies: Vec::new(),
            threads: 4,
            downloads: 8,
            rate: Arc::new(RateLimit::new(0)),
            room: Arc::new(|_| Ok(())),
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
    pub from_old_copy: u64,
    pub downloaded: u64,
    pub download_bytes: u64,
}

/// Writes version `v` to `dest`, a new file: complete, checked and on disk, or an error and
/// no file.
pub async fn get(
    store: &Store,
    v: &VersionRef,
    keys: &ScopeKeys,
    dest: &Path,
    o: GetOptions,
) -> Result<GetReport> {
    let created = AtomicBool::new(false);
    let r = run(store, v, keys, dest, &o, &created).await;
    if r.is_err() {
        // Not another's file: creating it fails if it exists.
        if created.into_inner() {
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
    dest: &Path,
    o: &GetOptions,
    created: &AtomicBool,
) -> Result<GetReport> {
    let m = Arc::new(Manifest::load(store, keys, v).await?);
    let total = m.entries.len() as u64 * CHUNK as u64;
    (o.room)(total)?;
    let sink = {
        let (p, size) = (dest.to_owned(), m.disk_size);
        Arc::new(blocking(move || Sink::create(&p, size)).await?)
    };
    created.store(true, Ordering::Relaxed);
    o.progress.total.store(total, Ordering::Relaxed);
    crash_point!("get::after_create");
    let mut rep = GetReport {
        chunks: m.entries.len() as u64,
        ..GetReport::default()
    };

    // One flag per entry: each is written exactly once, whatever it comes from.
    let done: Arc<Vec<AtomicBool>> = Arc::new(m.entries.iter().map(|_| false.into()).collect());
    if !o.old_copies.is_empty() {
        // Copies that vanished meanwhile, or cannot be read, are done without.
        let open = |p: &PathBuf| Disk::open(p).ok();
        let l = Local {
            m: m.clone(),
            keys: keys.clone(),
            old: o.old_copies.iter().filter_map(open).collect(),
            sink: sink.clone(),
            done: done.clone(),
            cancel: o.cancel.clone(),
            rate: o.rate.clone(),
            progress: o.progress.clone(),
        };
        let threads = o.threads;
        rep.from_old_copy = blocking(move || l.copy(threads)).await?;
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
        let size = m.disk_size;
        Arc::new(move |w, data| {
            read::check_len(size, w, data.len())?;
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
        write,
    )
    .await?;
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
    old: Vec<Disk>,
    sink: Arc<Sink>,
    done: Arc<Vec<AtomicBool>>,
    cancel: Cancel,
    rate: Arc<RateLimit>,
    progress: Arc<Progress>,
}
impl Local {
    /// Copies what matches. Local files are only ever a hint: content decides.
    fn copy(self, threads: usize) -> Result<u64> {
        let next = AtomicUsize::new(0);
        let copied = AtomicU64::new(0);
        let work = || -> Result<()> {
            let mut buf = Buf::new(CHUNK);
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(e) = self.m.entries.get(i) else {
                    return Ok(());
                };
                let len = crate::disk::chunk_len(self.m.disk_size, e.index);
                self.cancel.check()?;
                let off = e.index as u64 * CHUNK as u64;
                for d in &self.old {
                    let b = &mut buf.get_mut()[..len];
                    if off + len as u64 > d.size {
                        continue;
                    }
                    self.rate.take(len, &self.cancel)?;
                    if d.read(b, off).is_err() {
                        continue;
                    }
                    if self.keys.chunk_id(b) == e.id {
                        self.sink.write_chunk(e.index, b)?;
                        self.done[i].store(true, Ordering::SeqCst);
                        copied.fetch_add(1, Ordering::Relaxed);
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
        Ok(copied.into_inner())
    }
}
