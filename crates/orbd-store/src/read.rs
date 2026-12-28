//! Reads chunks out of packs: neighbours in one request, each opened and checked against
//! its id before anyone sees it.

use crate::crypto::ScopeKeys;
use crate::manifest::{Loc, Manifest, Pack, Src};
use crate::{CHUNK, Cancel, Object, Store, blocking};
use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Unwanted bytes read rather than starting another request.
const GAP: u64 = 256 << 10;
pub const SPAN: u64 = 4 << 20;

/// A chunk to fetch and the disk chunks that hold it.
pub struct Want {
    pub loc: Loc,
    pub id: [u8; 32],
    pub indexes: Vec<u32>,
}

/// Gets each chunk once, checked, on several threads.
pub type OnChunk = Arc<dyn Fn(&Want, &[u8]) -> Result<()> + Send + Sync>;

struct Span {
    pack: Pack,
    range: std::ops::Range<u64>,
    chunks: Vec<Want>,
}

/// Resolves entries of `m` to the scope that holds them, one [`Want`] per stored chunk.
pub fn wants(m: &Manifest, indexes: impl Fn(u32) -> bool) -> Vec<Want> {
    let mut by: BTreeMap<(u32, u32), Want> = BTreeMap::new();
    for e in m.entries.iter().filter(|e| indexes(e.index)) {
        if let Src::Own { id, loc } = e.src {
            by.entry((loc.pack, loc.slot))
                .or_insert(Want {
                    loc,
                    id,
                    indexes: vec![],
                })
                .indexes
                .push(e.index);
        }
    }
    by.into_values().collect()
}

fn spans(packs: &[Pack], mut w: Vec<Want>) -> Result<Vec<Span>> {
    w.sort_by_key(|w| (w.loc.pack, w.loc.off));
    let mut out: Vec<Span> = Vec::new();
    let mut last = None;
    for w in w {
        let (a, b) = (w.loc.off as u64, w.loc.off as u64 + w.loc.len as u64);
        if last == Some(w.loc.pack)
            && let Some(s) = out.last_mut()
            && a >= s.range.end
            && a - s.range.end <= GAP
            && b - s.range.start <= SPAN
        {
            s.range.end = b;
            s.chunks.push(w);
            continue;
        }
        last = Some(w.loc.pack);
        out.push(Span {
            pack: packs
                .get(w.loc.pack as usize)
                .context("unknown pack")?
                .clone(),
            range: a..b,
            chunks: vec![w],
        });
    }
    Ok(out)
}

/// Fetches `w` from `packs` of the keys' scope and hands every chunk to `f`, on blocking
/// threads, `parallel` requests at a time. Returns the bytes read from the store.
#[allow(clippy::too_many_arguments)]
pub async fn fetch(
    store: &Store,
    scope: &str,
    keys: &ScopeKeys,
    packs: &[Pack],
    w: Vec<Want>,
    parallel: usize,
    cancel: &Cancel,
    f: OnChunk,
) -> Result<u64> {
    let total = AtomicU64::new(0);
    futures::stream::iter(spans(packs, w)?.into_iter().map(Ok))
        .try_for_each_concurrent(parallel.max(1), |s| {
            let (f, keys, total) = (f.clone(), keys.clone(), &total);
            async move {
                cancel.check()?;
                let path = Object::Pack {
                    scope: scope.to_owned(),
                    id: s.pack.id,
                };
                let b = store.get_range(&path, s.range.clone()).await?;
                ensure!(
                    b.len() as u64 == s.range.end - s.range.start,
                    "{path} is cut short"
                );
                total.fetch_add(b.len() as u64, Ordering::Relaxed);
                blocking(move || {
                    let mut b = Vec::from(b);
                    let sealer = keys.pack(&s.pack.id);
                    for w in &s.chunks {
                        let at = (w.loc.off as u64 - s.range.start) as usize;
                        let data = &mut b[at..at + w.loc.len as usize];
                        let aad = keys.chunk_aad(&s.pack.id, w.loc.slot, &w.id);
                        let plain = sealer
                            .open(w.loc.slot, &aad, data)
                            .and_then(unpack)
                            .and_then(|p| {
                                ensure!(keys.chunk_id(&p) == w.id, "other content than its id");
                                Ok(p)
                            })
                            .with_context(|| {
                                format!("chunk {} of {}", w.loc.slot, hex::encode(s.pack.id))
                            })?;
                        f(w, &plain)?;
                    }
                    Ok(())
                })
                .await
            }
        })
        .await?;
    Ok(total.into_inner())
}

fn unpack(b: &[u8]) -> Result<Vec<u8>> {
    match b.split_first() {
        Some((0, d)) => Ok(d.to_vec()),
        Some((1, d)) => Ok(zstd::bulk::decompress(d, CHUNK)?),
        _ => bail!("unknown codec"),
    }
}

/// Reads and checks every chunk of a version.
pub async fn verify(
    store: &Store,
    scope: &str,
    keys: &ScopeKeys,
    m: &Manifest,
    parallel: usize,
) -> Result<u64> {
    let size = m.disk_size;
    let check = move |w: &Want, d: &[u8]| {
        for i in &w.indexes {
            ensure!(
                d.len() == crate::disk::chunk_len(size, *i),
                "chunk {i} has another length"
            );
        }
        Ok(())
    };
    let all = wants(m, |_| true);
    let c = Cancel::default();
    fetch(
        store,
        scope,
        keys,
        &m.packs,
        all,
        parallel,
        &c,
        Arc::new(check),
    )
    .await
}
