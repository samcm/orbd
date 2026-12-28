//! Reads chunks out of packs: neighbours in one request, each opened and checked against
//! its id before anyone sees it.

use crate::crypto::ScopeKeys;
use crate::manifest::{Loc, Manifest, Pack, Src};
use crate::{CHUNK, Cancel, Damage, Object, Store, blocking};
use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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
    // By the id too: each reader gets what its entry names, or an error.
    let mut by: BTreeMap<(u32, u32, [u8; 32]), Want> = BTreeMap::new();
    for e in m.entries.iter().filter(|e| indexes(e.index)) {
        if let Src::Own { id, loc } = e.src {
            by.entry((loc.pack, loc.slot, id))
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
                            .context(Damage)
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

/// Its length fits the places in the disk that hold it.
pub fn check_len(disk_size: u64, w: &Want, len: usize) -> Result<()> {
    for i in &w.indexes {
        let fits = len == crate::disk::chunk_len(disk_size, *i);
        ensure!(
            fits,
            anyhow::anyhow!("chunk {i} has another length").context(Damage)
        );
    }
    Ok(())
}

fn unpack(b: &[u8]) -> Result<Vec<u8>> {
    match b.split_first() {
        Some((0, d)) => Ok(d.to_vec()),
        Some((1, d)) => Ok(zstd::bulk::decompress(d, CHUNK)?),
        _ => bail!("unknown codec"),
    }
}

/// Stored chunks found whole: pack, place (of its pack 0), id; and how long they are.
pub type Checked = Arc<Mutex<HashMap<([u8; 16], Loc, [u8; 32]), usize>>>;

/// Reads and checks every chunk of a version that is not in `checked` yet.
pub async fn verify(
    store: &Store,
    scope: &str,
    keys: &ScopeKeys,
    m: &Manifest,
    parallel: usize,
    checked: &Checked,
) -> Result<u64> {
    let place = |packs: &[Pack], w: &Want| {
        let loc = Loc { pack: 0, ..w.loc };
        (packs[w.loc.pack as usize].id, loc, w.id)
    };
    let mut all = wants(m, |_| true);
    {
        let known = checked.lock().unwrap_or_else(|e| e.into_inner());
        let mut fits = Ok(());
        all.retain(|w| match known.get(&place(&m.packs, w)) {
            Some(len) => {
                fits = std::mem::replace(&mut fits, Ok(())).and(check_len(m.disk_size, w, *len));
                false
            }
            None => true,
        });
        fits?;
    }
    let (size, packs, checked) = (m.disk_size, m.packs.clone(), checked.clone());
    let check = move |w: &Want, d: &[u8]| {
        check_len(size, w, d.len())?;
        let mut c = checked.lock().unwrap_or_else(|e| e.into_inner());
        c.insert(place(&packs, w), d.len());
        Ok(())
    };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::Entry;

    /// A place that two entries give different ids is read for both, so that the one
    /// that lies is noticed.
    #[test]
    fn every_id_is_checked() {
        let loc = Loc {
            pack: 0,
            slot: 0,
            off: 24,
            len: 99,
        };
        let e = |index, id| Entry {
            index,
            src: Src::Own { id: [id; 32], loc },
        };
        let m = Manifest {
            entries: vec![e(0, 1), e(1, 2), e(2, 1)],
            ..Default::default()
        };
        let w = wants(&m, |_| true);
        let w: Vec<_> = w.iter().map(|w| (w.id[0], w.indexes.clone())).collect();
        assert_eq!(w, [(1, vec![0, 2]), (2, vec![1])]);
    }
}
