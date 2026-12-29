//! Stores a disk nobody writes to as a new version: reads all of it, uploads what is new.

use crate::crypto::{ScopeKeys, TAG};
use crate::disk::{Buf, Disk, is_zero};
use crate::manifest::{Entry, Loc, Manifest, Pack, Page, VersionRef};
use crate::{CHUNK, Cancel, Object, PACK, RateLimit, Store, blocking, crypto};
use anyhow::{Context, Result, bail, ensure};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

pub const PACK_MAGIC: &[u8; 8] = b"ORBDPAK1";
/// The magic and the pack's id.
pub const PACK_HEADER: usize = 24;
/// Chunks a thread takes and reads at a time.
const BATCH: usize = 16;

pub struct PutOptions {
    pub threads: usize,
    pub level: i32,
    pub uploads: usize,
    /// Size at which a pack is closed.
    pub pack: usize,
    /// Disk bytes read per second.
    pub rate: Arc<RateLimit>,
    /// Chunks still used in a pack that is less than this part used are stored again, so
    /// that gc can delete the pack.
    pub repack: f64,
    /// Called first on each thread that reads and compresses, to lower its priority.
    pub on_thread: fn(),
    pub cancel: Cancel,
}
impl Default for PutOptions {
    fn default() -> Self {
        Self {
            threads: 2,
            level: 3,
            uploads: 2,
            pack: PACK,
            rate: Arc::new(RateLimit::new(0)),
            repack: 0.3,
            on_thread: || {},
            cancel: Cancel::default(),
        }
    }
}

/// What a put works on.
pub struct Task {
    pub scope: String,
    pub keys: ScopeKeys,
    /// The new version's number and id. They are used for one put only.
    pub seq: u64,
    pub id: [u8; 16],
    /// The version whose chunks are used again, of the same scope.
    pub last: Option<VersionRef>,
    /// Sizes of the packs there are.
    pub packs: HashMap<[u8; 16], u64>,
}

#[derive(Debug, Default)]
pub struct PutReport {
    /// Nothing differed: no new version was made.
    pub unchanged: bool,
    pub disk_bytes: u64,
    pub read_bytes: u64,
    pub zero_chunks: u64,
    pub kept_chunks: u64,
    pub new_chunks: u64,
    pub new_bytes: u64,
    pub packs: usize,
    /// Mostly unused packs given up.
    pub repacked: usize,
    pub packs_total: usize,
    pub pack_bytes: u64,
    /// Of `pack_bytes`, manifest pages.
    pub page_bytes: u64,
    pub new_pages: u64,
    /// The manifest's root.
    pub manifest_bytes: u64,
}

/// What a scan compares with: the last version's chunks.
struct Known {
    keys: ScopeKeys,
    own: HashMap<[u8; 32], Loc>,
}

enum Found {
    Kept([u8; 32], Loc),
    New([u8; 32], Vec<u8>),
}

impl Known {
    fn find(&self, data: &[u8], level: i32) -> Result<Found> {
        let id = self.keys.chunk_id(data);
        Ok(match self.own.get(&id) {
            Some(loc) => Found::Kept(id, *loc),
            None => Found::New(id, pack_body(data, level)?),
        })
    }
}

/// What is sealed: a byte for the codec, then the data, compressed if that helps.
fn pack_body(data: &[u8], level: i32) -> Result<Vec<u8>> {
    let mut body = Vec::with_capacity(data.len() / 2 + 64);
    body.push(1);
    body.extend_from_slice(&zstd::bulk::compress(data, level)?);
    if body.len() > data.len() {
        body.clear();
        body.push(0);
        body.extend_from_slice(data);
    }
    Ok(body)
}

/// Uploads the disk at `path` and returns its version, which exists once the caller has
/// recorded it (for an unchanged disk, that is `t.last` again).
pub async fn put(
    store: &Store,
    t: &Task,
    path: PathBuf,
    o: PutOptions,
) -> Result<(PutReport, VersionRef)> {
    crate::check_scope(&t.scope)?;
    let (scope, keys) = (&t.scope, &t.keys);
    let mut rep = PutReport::default();

    // A last version that cannot be read is not built on: everything is uploaded again.
    let last = match &t.last {
        None => None,
        Some(v) => match Manifest::load(store, keys, v).await {
            Ok(m) => Some(m),
            Err(e) => {
                tracing::warn!(
                    scope,
                    error = format!("{e:#}"),
                    "storing the whole disk again"
                );
                None
            }
        },
    };
    let mut known = Known {
        keys: keys.clone(),
        own: HashMap::new(),
    };
    let mut pages: HashMap<[u8; 32], Loc> = HashMap::new();
    let mut intact = true;
    if let Some(m) = &last {
        // Packs that are gone or cut short cannot be built on.
        let there = |p: &Pack| t.packs.get(&p.id) == Some(&p.len);
        let mut ok: Vec<bool> = m.packs.iter().map(there).collect();
        let mut live = vec![0u64; ok.len()];
        for w in crate::read::wants(m, |_| true) {
            live[w.loc.pack as usize] += w.loc.len as u64;
        }
        for p in &m.pages {
            live[p.loc.pack as usize] += p.loc.len as u64;
        }
        for (i, p) in m.packs.iter().enumerate() {
            if ok[i] && (live[i] as f64) < p.len as f64 * o.repack {
                ok[i] = false;
                rep.repacked += 1;
            }
        }
        intact = ok.iter().all(|x| *x);
        pages.extend(
            m.pages
                .iter()
                .filter(|p| ok[p.loc.pack as usize])
                .map(|p| (p.id, p.loc)),
        );
        let own = m.entries.iter().filter(|e| ok[e.loc.pack as usize]);
        known.own.extend(own.map(|e| (e.id, e.loc)));
    }

    let disk = {
        let path = path.clone();
        blocking(move || {
            let d = Disk::open(&path)?;
            d.sync()?;
            Ok(d)
        })
        .await?
    };
    let stamp = disk.stamp()?;
    rep.disk_bytes = disk.size;
    ensure!(
        disk.size.div_ceil(CHUNK as u64) < u32::MAX as u64,
        "the disk is too large"
    );

    let disk = Arc::new(disk);
    let known = Arc::new(known);
    let reads = Arc::new(AtomicU64::new(0));
    let zeros = Arc::new(AtomicU64::new(0));
    let (tx, mut rx) = mpsc::channel::<(u32, Found)>(32);
    let scan = {
        let (disk, reads, zeros) = (disk.clone(), reads.clone(), zeros.clone());
        let rate = o.rate.clone();
        let (threads, level, cancel) = (o.threads.max(1), o.level, o.cancel.clone());
        let on_thread = o.on_thread;
        tokio::task::spawn_blocking(move || -> Result<()> {
            let todo = disk.allocated()?;
            let next = AtomicUsize::new(0);
            let work = |tx: mpsc::Sender<(u32, Found)>| -> Result<()> {
                on_thread();
                let mut buf = Buf::new(BATCH * CHUNK);
                loop {
                    let from = next.fetch_add(BATCH, Ordering::Relaxed);
                    let Some(batch) = todo.get(from..(from + BATCH).min(todo.len())) else {
                        return Ok(());
                    };
                    for run in batch.chunk_by(|a, b| a + 1 == *b) {
                        let len: usize = run.iter().map(|i| disk.chunk_len(*i)).sum();
                        rate.take(len, &cancel)?;
                        disk.read(&mut buf.get_mut()[..len], run[0] as u64 * CHUNK as u64)?;
                        reads.fetch_add(len as u64, Ordering::Relaxed);
                        for (i, data) in run.iter().zip(buf.get()[..len].chunks(CHUNK)) {
                            if is_zero(data) {
                                zeros.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            let f = known.find(data, level)?;
                            if tx.blocking_send((*i, f)).is_err() {
                                bail!("the upload stopped");
                            }
                        }
                    }
                }
            };
            std::thread::scope(|s| {
                let ts: Vec<_> = (0..threads)
                    .map(|_| {
                        let tx = tx.clone();
                        let work = &work;
                        s.spawn(move || work(tx))
                    })
                    .collect();
                drop(tx);
                ts.into_iter()
                    .try_for_each(|t| t.join().expect("a scan thread panicked"))
            })
        })
    };

    let mut packer = Packer::new(store.clone(), keys.clone(), scope, &o);
    let mut entries: Vec<Entry> = Vec::new();
    let mut kept_packs: HashMap<u32, u32> = HashMap::new();
    let uploaded = async {
        while let Some((index, f)) = rx.recv().await {
            let (id, loc) = match f {
                Found::Kept(id, mut loc) => {
                    rep.kept_chunks += 1;
                    let old = &last.as_ref().expect("a last version").packs;
                    loc.pack = *kept_packs
                        .entry(loc.pack)
                        .or_insert_with(|| packer.keep(old[loc.pack as usize].clone()));
                    (id, loc)
                }
                Found::New(id, body) => {
                    rep.new_chunks += 1;
                    rep.new_bytes += disk.chunk_len(index) as u64;
                    (id, packer.add(id, body).await?)
                }
            };
            entries.push(Entry { index, id, loc });
        }
        anyhow::Ok(())
    }
    .await;
    drop(rx);
    // The scan's own error says more than "the upload stopped".
    let scanned = scan.await.context("the scan panicked")?;
    uploaded?;
    scanned?;
    rep.read_bytes = reads.load(Ordering::Relaxed);
    rep.zero_chunks = zeros.load(Ordering::Relaxed);
    ensure!(
        disk.stamp()? == stamp,
        "the disk was written to while it was read"
    );
    entries.sort_unstable_by_key(|e| e.index);
    let mut m = Manifest {
        disk_size: disk.size,
        packs: packer.packs.clone(),
        entries,
        pages: Vec::new(),
    };
    if let (Some(l), Some(v)) = (&last, &t.last)
        && intact
        && same(l, &m)
    {
        rep.unchanged = true;
        return Ok((rep, v.clone()));
    }
    // The pages follow the data into the same pack.
    for (no, data) in m.encode_pages() {
        let id = keys.chunk_id(&data);
        let loc = match pages.get(&id) {
            Some(loc) => {
                let old = &last.as_ref().expect("a last version").packs;
                let pack = *kept_packs
                    .entry(loc.pack)
                    .or_insert_with(|| packer.keep(old[loc.pack as usize].clone()));
                Loc { pack, ..*loc }
            }
            None => {
                let body = pack_body(&data, o.level)?;
                rep.new_pages += 1;
                rep.page_bytes += body.len() as u64;
                packer.add(id, body).await?
            }
        };
        m.pages.push(Page { no, id, loc });
    }
    packer.finish().await?;
    o.cancel.check()?;
    crash_point!("put::after_packs");
    m.packs = std::mem::take(&mut packer.packs);
    rep.packs = packer.uploaded;
    rep.packs_total = m.packs.len();
    rep.pack_bytes = packer.bytes;

    let (seq, id) = (t.seq, t.id);
    let obj = m.seal(keys, seq, &id)?;
    let v = VersionRef {
        scope: scope.clone(),
        seq,
        id: hex::encode(id),
        hash: blake3::hash(&obj).to_hex().to_string(),
        bytes: obj.len() as u64,
        disk_size: disk.size,
        created_ms: crate::now_ms(),
    };
    rep.manifest_bytes = v.bytes;
    store.put(&v.object()?, obj).await?;
    crash_point!("put::after_manifest");
    o.cancel.check()?;
    Ok((rep, v))
}

/// The same content in the same places (packs may be listed in another order).
fn same(a: &Manifest, b: &Manifest) -> bool {
    let at = |m: &Manifest, e: &Entry| (e.index, e.id, m.packs[e.loc.pack as usize].id, e.loc.slot);
    a.disk_size == b.disk_size
        && a.entries.len() == b.entries.len()
        && a.entries
            .iter()
            .zip(&b.entries)
            .all(|(x, y)| at(a, x) == at(b, y))
}

struct Open {
    id: [u8; 16],
    pack: u32,
    slot: u32,
    sealer: crypto::Sealer,
    buf: Vec<u8>,
}

struct Packer {
    store: Store,
    keys: ScopeKeys,
    scope: String,
    packs: Vec<Pack>,
    open: Option<Open>,
    /// Chunks written by this put, by id: one copy each.
    seen: HashMap<[u8; 32], Loc>,
    slots: Arc<Semaphore>,
    uploads: JoinSet<Result<()>>,
    uploaded: usize,
    limit: usize,
    bytes: u64,
}
impl Packer {
    fn new(store: Store, keys: ScopeKeys, scope: &str, o: &PutOptions) -> Self {
        Self {
            store,
            keys,
            scope: scope.into(),
            packs: Vec::new(),
            open: None,
            seen: HashMap::new(),
            slots: Arc::new(Semaphore::new(o.uploads.max(1))),
            uploads: JoinSet::new(),
            uploaded: 0,
            limit: o.pack.min(PACK),
            bytes: 0,
        }
    }
    fn keep(&mut self, p: Pack) -> u32 {
        self.packs.push(p);
        self.packs.len() as u32 - 1
    }
    async fn add(&mut self, chunk: [u8; 32], mut body: Vec<u8>) -> Result<Loc> {
        if let Some(l) = self.seen.get(&chunk) {
            return Ok(*l);
        }
        if self.open.is_none() {
            // A fresh random id, and so a fresh key, for every pack ever written.
            let id = crypto::random()?;
            let pack = self.keep(Pack { id, len: 0 });
            let mut buf = Vec::new();
            buf.extend_from_slice(PACK_MAGIC);
            buf.extend_from_slice(&id);
            self.open = Some(Open {
                id,
                pack,
                slot: 0,
                sealer: self.keys.pack(&id),
                buf,
            });
        }
        let p = self.open.as_mut().expect("just opened");
        let aad = self.keys.chunk_aad(&p.id, p.slot, &chunk);
        let loc = Loc {
            pack: p.pack,
            slot: p.slot,
            off: p.buf.len() as u32,
            len: (body.len() + TAG) as u32,
        };
        p.sealer.seal(p.slot, &aad, &mut body)?;
        p.buf.extend_from_slice(&body);
        p.slot += 1;
        self.seen.insert(chunk, loc);
        if p.buf.len() >= self.limit {
            self.close().await?;
        }
        Ok(loc)
    }
    async fn close(&mut self) -> Result<()> {
        let Some(p) = self.open.take() else {
            return Ok(());
        };
        self.packs[p.pack as usize].len = p.buf.len() as u64;
        self.uploaded += 1;
        self.bytes += p.buf.len() as u64;
        // Waits for a free slot, so at most `uploads` + 1 packs are in memory.
        let slot = self.slots.clone().acquire_owned().await?;
        while let Some(r) = self.uploads.try_join_next() {
            r??;
        }
        let (store, path) = (
            self.store.clone(),
            Object::Pack {
                scope: self.scope.clone(),
                id: p.id,
            },
        );
        self.uploads.spawn(async move {
            let _slot = slot;
            store.put(&path, p.buf.into()).await?;
            crash_point!("put::after_pack");
            Ok(())
        });
        Ok(())
    }
    async fn finish(&mut self) -> Result<()> {
        self.close().await?;
        while let Some(r) = self.uploads.join_next().await {
            r??;
        }
        Ok(())
    }
}
