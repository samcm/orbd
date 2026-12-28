//! One version of a disk: which chunk is where.
//!
//! The entries are cut into pages of 256 chunks (16 MiB of disk), which are stored in packs
//! as chunks are: a page that did not change is not sent again. The small root that lists
//! the pages is an object of its own, sealed, and read only if its bytes hash to what its
//! [`VersionRef`] says; the root holds the pages' ids, and they the chunks'.

use crate::crypto::{ScopeKeys, TAG};
use crate::read::{self, Want};
use crate::{CHUNK, Cancel, Damage, Object, Store, disk};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const MAGIC: &[u8; 8] = b"ORBDMAN1";
const ROOT: u32 = 2;
const PAGE: u32 = 256;
/// Largest root accepted, unpacked (a full 200 GB disk's has about 1 MB).
const MAX_BODY: usize = 16 << 20;
/// Sealed size of a chunk stored as it is: a codec byte, the data and the tag.
pub const MAX_SEALED: usize = CHUNK + 1 + TAG;

/// Names one version exactly. Never kept in the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionRef {
    pub scope: String,
    pub seq: u64,
    pub id: String,
    /// BLAKE3 of the stored object.
    pub hash: String,
    pub bytes: u64,
    pub disk_size: u64,
    pub created_ms: u64,
    /// The base version its chunks refer to.
    pub base: Option<Box<VersionRef>>,
}
impl VersionRef {
    pub fn id16(&self) -> Result<[u8; 16]> {
        let mut b = [0; 16];
        hex::decode_to_slice(&self.id, &mut b).context("bad manifest id")?;
        Ok(b)
    }
    pub fn object(&self) -> Result<Object> {
        crate::check_scope(&self.scope)?;
        Ok(Object::Manifest {
            scope: self.scope.clone(),
            seq: self.seq,
            id: self.id16()?,
        })
    }
}

/// A sealed chunk's place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Loc {
    pub pack: u32,
    pub slot: u32,
    pub off: u32,
    pub len: u32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Src {
    Own {
        id: [u8; 32],
        loc: Loc,
    },
    /// The base manifest's entry at this position (not chunk index).
    Base(u32),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub index: u32,
    pub src: Src,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pack {
    pub id: [u8; 16],
    pub len: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Page {
    pub no: u32,
    pub id: [u8; 32],
    pub loc: Loc,
}

/// Chunks without an entry are zero.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Manifest {
    pub disk_size: u64,
    /// `id` of the base version, repeated from the [`VersionRef`].
    pub base: Option<[u8; 16]>,
    pub packs: Vec<Pack>,
    pub entries: Vec<Entry>,
    pub pages: Vec<Page>,
}

fn check_loc(packs: &[Pack], l: &Loc) -> Result<()> {
    let p = packs.get(l.pack as usize).context("unknown pack")?;
    ensure!(
        l.len as usize > TAG
            && l.len as usize <= MAX_SEALED
            && l.off as u64 + l.len as u64 <= p.len,
        "chunk outside its pack"
    );
    Ok(())
}

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(self.0.len() >= n, "manifest is truncated");
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into()?))
    }
    fn col(&mut self, n: usize) -> Result<Vec<u32>> {
        let b = self.take(n.checked_mul(4).context("too many entries")?)?;
        Ok(b.as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect())
    }
    fn locs(&mut self, n: usize) -> Result<Vec<Loc>> {
        let (pack, mut slot) = (self.col(n)?, self.col(n)?);
        undo(&mut slot);
        let (off, len) = (self.col(n)?, self.col(n)?);
        Ok((0..n)
            .map(|i| Loc {
                pack: pack[i],
                slot: slot[i],
                off: off[i],
                len: len[i],
            })
            .collect())
    }
}

fn put_u32s(o: &mut Vec<u8>, v: impl Iterator<Item = u32>) {
    v.for_each(|x| o.extend_from_slice(&x.to_le_bytes()))
}
/// Small differences where values run on: they compress to little.
fn deltas(v: impl Iterator<Item = u32>) -> impl Iterator<Item = u32> {
    let mut last = 0u32;
    v.map(move |x| x.wrapping_sub(std::mem::replace(&mut last, x)))
}
fn undo(v: &mut [u32]) {
    let mut last = 0u32;
    for x in v {
        last = last.wrapping_add(*x);
        *x = last;
    }
}
fn put_locs(o: &mut Vec<u8>, l: &[Loc]) {
    put_u32s(o, l.iter().map(|l| l.pack));
    put_u32s(o, deltas(l.iter().map(|l| l.slot)));
    put_u32s(o, l.iter().map(|l| l.off));
    put_u32s(o, l.iter().map(|l| l.len));
}

/// One page, column by column. It names its packs itself, so its bytes, and with them its
/// id, stay the same as long as its chunks do.
fn encode_page(entries: &[Entry], packs: &[Pack]) -> Vec<u8> {
    let mut own: Vec<([u8; 32], Loc)> = entries
        .iter()
        .filter_map(|e| match e.src {
            Src::Own { id, loc } => Some((id, loc)),
            _ => None,
        })
        .collect();
    let mut used: Vec<u32> = Vec::new();
    for (_, l) in &mut own {
        l.pack = used.iter().position(|p| *p == l.pack).unwrap_or_else(|| {
            used.push(l.pack);
            used.len() - 1
        }) as u32;
    }
    let mut o = Vec::with_capacity(entries.len() * 54 + 64);
    put_u32s(
        &mut o,
        [used.len() as u32, entries.len() as u32].into_iter(),
    );
    for p in &used {
        o.extend_from_slice(&packs[*p as usize].id);
    }
    put_u32s(&mut o, deltas(entries.iter().map(|e| e.index)));
    o.extend(
        entries
            .iter()
            .map(|e| matches!(e.src, Src::Own { .. }) as u8),
    );
    let bases = entries.iter().filter_map(|e| match e.src {
        Src::Base(p) => Some(p),
        _ => None,
    });
    put_u32s(&mut o, deltas(bases));
    put_locs(&mut o, &own.iter().map(|x| x.1).collect::<Vec<_>>());
    own.iter().for_each(|(id, _)| o.extend_from_slice(id));
    o
}

fn decode_page(b: &[u8], no: u32, packs: &HashMap<[u8; 16], u32>) -> Result<Vec<Entry>> {
    let mut r = Reader(b);
    let (np, n) = (r.u32()? as usize, r.u32()? as usize);
    ensure!(np <= n && n <= PAGE as usize, "bad page");
    let mut used = Vec::new();
    for _ in 0..np {
        let id: [u8; 16] = r.take(16)?.try_into()?;
        used.push(*packs.get(&id).context("page of an unknown pack")?);
    }
    let mut index = r.col(n)?;
    undo(&mut index);
    ensure!(
        index.iter().all(|i| i / PAGE == no),
        "entry on the wrong page"
    );
    let kinds = r.take(n)?;
    ensure!(kinds.iter().all(|k| *k <= 1), "bad entry");
    let owns = kinds.iter().filter(|k| **k == 1).count();
    let mut bases = r.col(n - owns)?;
    undo(&mut bases);
    let locs = r.locs(owns)?;
    let ids = r.take(owns * 32)?;
    ensure!(r.0.is_empty(), "trailing bytes");
    let mut own = ids.as_chunks::<32>().0.iter().zip(locs);
    let mut bases = bases.into_iter();
    std::iter::zip(index, kinds)
        .map(|(index, k)| {
            let src = if *k == 1 {
                let (id, mut loc) = own.next().context("bad page")?;
                loc.pack = *used.get(loc.pack as usize).context("bad pack in page")?;
                Src::Own { id: *id, loc }
            } else {
                Src::Base(bases.next().context("bad page")?)
            };
            Ok(Entry { index, src })
        })
        .collect()
}

impl Manifest {
    /// The entries as pages: number and bytes. `entries` must be in order.
    pub fn encode_pages(&self) -> Vec<(u32, Vec<u8>)> {
        self.entries
            .chunk_by(|a, b| a.index / PAGE == b.index / PAGE)
            .map(|p| (p[0].index / PAGE, encode_page(p, &self.packs)))
            .collect()
    }

    fn encode_root(&self) -> Vec<u8> {
        let mut o = Vec::with_capacity(64 + self.packs.len() * 24 + self.pages.len() * 52);
        put_u32s(&mut o, [ROOT, CHUNK as u32].into_iter());
        o.extend_from_slice(&self.disk_size.to_le_bytes());
        o.push(self.base.is_some() as u8);
        o.extend_from_slice(&self.base.unwrap_or_default());
        let sizes = [self.packs.len(), self.pages.len(), self.entries.len()];
        put_u32s(&mut o, sizes.into_iter().map(|n| n as u32));
        for p in &self.packs {
            o.extend_from_slice(&p.id);
            o.extend_from_slice(&p.len.to_le_bytes());
        }
        put_u32s(&mut o, deltas(self.pages.iter().map(|p| p.no)));
        put_locs(
            &mut o,
            &self.pages.iter().map(|p| p.loc).collect::<Vec<_>>(),
        );
        self.pages.iter().for_each(|p| o.extend_from_slice(&p.id));
        o
    }

    /// The manifest without its entries, and how many there must be. Nothing in it takes
    /// more memory than a disk of `size` can need.
    fn decode_root(b: &[u8], size: u64) -> Result<(Self, usize)> {
        let mut r = Reader(b);
        ensure!(r.u32()? == ROOT, "unknown manifest version");
        ensure!(r.u32()? == CHUNK as u32, "another chunk size");
        let disk_size = r.u64()?;
        ensure!(disk_size == size, "another disk size");
        let has_base = r.take(1)?[0];
        let base: [u8; 16] = r.take(16)?.try_into()?;
        let (np, n, entries) = (r.u32()?, r.u32()? as usize, r.u32()? as usize);
        let chunks = disk_size.div_ceil(CHUNK as u64);
        let most = chunks.div_ceil(PAGE as u64);
        ensure!(n as u64 <= most, "more pages than the disk has");
        ensure!(entries as u64 <= chunks, "more entries than the disk has");
        ensure!(np as usize <= entries + n, "packs of nothing");
        let mut packs = Vec::new();
        for _ in 0..np {
            packs.push(Pack {
                id: r.take(16)?.try_into()?,
                len: r.u64()?,
            });
        }
        let mut no = r.col(n)?;
        undo(&mut no);
        ensure!(no.is_sorted_by(|a, b| a < b), "pages out of order");
        let last = no.last().map_or(0, |n| *n as u64 + 1);
        ensure!(last <= most, "page beyond the disk");
        let locs = r.locs(n)?;
        let ids = r.take(n.checked_mul(32).context("too many pages")?)?;
        ensure!(r.0.is_empty(), "trailing bytes");
        let ids = ids.as_chunks::<32>().0;
        let pages: Vec<Page> = (0..n)
            .map(|i| Page {
                no: no[i],
                id: ids[i],
                loc: locs[i],
            })
            .collect();
        for p in &pages {
            check_loc(&packs, &p.loc)?;
        }
        let m = Self {
            disk_size,
            base: (has_base == 1).then_some(base),
            packs,
            pages,
            entries: Vec::new(),
        };
        Ok((m, entries))
    }

    fn check(&self) -> Result<()> {
        let mut next = 0u64;
        for e in &self.entries {
            ensure!(e.index as u64 >= next, "entries out of order");
            next = e.index as u64 + 1;
            ensure!(
                disk::chunk_len(self.disk_size, e.index) > 0,
                "entry beyond the disk"
            );
            match e.src {
                Src::Base(_) => ensure!(self.base.is_some(), "entry of a base without one"),
                Src::Own { loc, .. } => check_loc(&self.packs, &loc)?,
            }
        }
        self.check_slots()
    }

    /// Everything at one place is the same chunk. Otherwise one entry's check would pass
    /// for another's.
    fn check_slots(&self) -> Result<()> {
        let at = |i: u32| -> Option<(Loc, &[u8; 32])> {
            let i = i as usize;
            match self.entries.get(i) {
                Some(e) => match &e.src {
                    Src::Own { id, loc } => Some((*loc, id)),
                    Src::Base(_) => None,
                },
                None => {
                    let p = self.pages.get(i - self.entries.len())?;
                    Some((p.loc, &p.id))
                }
            }
        };
        let mut all: Vec<(u32, u32, u32)> = (0..(self.entries.len() + self.pages.len()) as u32)
            .filter_map(|i| at(i).map(|(l, _)| (l.pack, l.slot, i)))
            .collect();
        all.sort_unstable();
        for two in all.windows(2) {
            let ((p, s, a), (q, t, b)) = (two[0], two[1]);
            ensure!(
                (p, s) != (q, t) || at(a) == at(b),
                "two chunks in one place"
            );
        }
        Ok(())
    }

    /// Everything it refers to in `base` is there, and as long as it must be.
    pub fn check_base(&self, base: &Manifest) -> Result<()> {
        let len = disk::chunk_len;
        for e in &self.entries {
            let Src::Base(p) = e.src else { continue };
            let b = base.entries.get(p as usize);
            let fits = b.is_some_and(|b| {
                matches!(b.src, Src::Own { .. })
                    && len(base.disk_size, b.index) == len(self.disk_size, e.index)
            });
            if !fits {
                return Err(anyhow::anyhow!("no such chunk in the base").context(Damage));
            }
        }
        Ok(())
    }

    pub fn seal(&self, keys: &ScopeKeys, seq: u64, id: &[u8; 16]) -> Result<Bytes> {
        self.check()?;
        let mut body = zstd::bulk::compress(&self.encode_root(), 3)?;
        keys.manifest(id)
            .seal(0, &keys.manifest_aad(seq, id), &mut body)?;
        Ok([MAGIC.as_slice(), id, &body].concat().into())
    }

    /// Reads the version `v` names, or fails: whatever else the store returns (older,
    /// newer, another orb's, damaged) does not have its hash.
    pub async fn load(store: &Store, keys: &ScopeKeys, v: &VersionRef) -> Result<Self> {
        let what = || format!("manifest {} of {}", v.seq, v.scope);
        let (mut m, n) = Self::load_root(store, keys, v).await?;
        let packs: HashMap<_, _> = (0..).zip(&m.packs).map(|(i, p)| (p.id, i)).collect();
        let wants = m.pages.iter().map(|p| Want {
            loc: p.loc,
            id: p.id,
            indexes: vec![p.no],
        });
        let pages = Arc::new(Mutex::new(Vec::new()));
        let out = pages.clone();
        let found = AtomicUsize::new(0);
        let decode = move |w: &Want, d: &[u8]| {
            let no = w.indexes[0];
            let p = decode_page(d, no, &packs)
                .and_then(|p| {
                    let sum = found.fetch_add(p.len(), Ordering::Relaxed) + p.len();
                    ensure!(sum <= n, "more entries than it says");
                    Ok(p)
                })
                .context(Damage)
                .with_context(|| format!("page {no}"))?;
            out.lock().unwrap_or_else(|e| e.into_inner()).push((no, p));
            Ok(())
        };
        let (wants, none) = (wants.collect(), Cancel::default());
        read::fetch(
            store,
            &v.scope,
            keys,
            &m.packs,
            wants,
            8,
            &none,
            Arc::new(decode),
        )
        .await
        .with_context(what)?;
        let mut pages = std::mem::take(&mut *pages.lock().unwrap_or_else(|e| e.into_inner()));
        pages.sort_unstable_by_key(|p| p.0);
        m.entries
            .reserve_exact(pages.iter().map(|p| p.1.len()).sum());
        pages.into_iter().for_each(|p| m.entries.extend(p.1));
        let check = || {
            ensure!(m.entries.len() == n, "entries are missing");
            m.check()
        };
        check().context(Damage).with_context(what)?;
        Ok(m)
    }

    /// The same without the entries: enough to know its packs.
    pub async fn root(store: &Store, keys: &ScopeKeys, v: &VersionRef) -> Result<Self> {
        Ok(Self::load_root(store, keys, v).await?.0)
    }

    async fn load_root(store: &Store, keys: &ScopeKeys, v: &VersionRef) -> Result<(Self, usize)> {
        let what = || format!("manifest {} of {}", v.seq, v.scope);
        let fits = || {
            ensure!(v.bytes <= crate::MAX_OBJECT as u64, "too large");
            v.object()
        };
        let obj = store
            .get(&fits().context(Damage).with_context(what)?, v.bytes)
            .await?;
        Self::open_root(keys, v, &obj)
            .context(Damage)
            .with_context(what)
    }

    fn open_root(keys: &ScopeKeys, v: &VersionRef, obj: &[u8]) -> Result<(Self, usize)> {
        ensure!(
            blake3::hash(obj) == blake3::Hash::from_hex(&v.hash)?,
            "not the recorded version (altered or replaced)"
        );
        let id = v.id16()?;
        ensure!(
            obj.len() > 24 && &obj[..8] == MAGIC && obj[8..24] == id,
            "not a manifest"
        );
        let mut body = obj[24..].to_vec();
        let body = keys
            .manifest(&id)
            .open(0, &keys.manifest_aad(v.seq, &id), &mut body)?;
        let (m, n) =
            Self::decode_root(&zstd::bulk::decompress(body, body_len(body)?)?, v.disk_size)?;
        let base = v.base.as_ref().map(|b| b.id16()).transpose()?;
        ensure!(m.base == base, "another base");
        Ok((m, n))
    }
}

fn body_len(b: &[u8]) -> Result<usize> {
    let n = zstd::zstd_safe::get_frame_content_size(b)
        .ok()
        .flatten()
        .context("no content size")? as usize;
    if n > MAX_BODY {
        bail!("manifest of {n} bytes");
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        let own = |pack, off, len| Src::Own {
            id: [off as u8; 32],
            loc: Loc {
                pack,
                slot: off / 9,
                off,
                len,
            },
        };
        let e = |index, src| Entry { index, src };
        Manifest {
            disk_size: 600 * CHUNK as u64 + 5,
            base: Some([9; 16]),
            packs: vec![
                Pack {
                    id: [1; 16],
                    len: 500,
                },
                Pack {
                    id: [2; 16],
                    len: 900,
                },
            ],
            entries: vec![
                e(0, Src::Base(4)),
                e(3, own(1, 24, 100)),
                e(4, Src::Base(2)),
                e(255, own(0, 124, 376)),
                e(256, own(1, 200, 90)),
                e(600, own(1, 24, 100)),
            ],
            pages: vec![Page {
                no: 0,
                id: [5; 32],
                loc: Loc {
                    pack: 0,
                    slot: 0,
                    off: 24,
                    len: 99,
                },
            }],
        }
    }
    fn reread(m: &Manifest, pages: &[(u32, Vec<u8>)]) -> Result<Manifest> {
        let (mut r, n) = Manifest::decode_root(&m.encode_root(), sample().disk_size)?;
        let packs = (0..).zip(&r.packs).map(|(i, p)| (p.id, i)).collect();
        for (no, b) in pages {
            r.entries.extend(decode_page(b, *no, &packs)?);
        }
        ensure!(r.entries.len() == n);
        r.check()?;
        Ok(r)
    }

    #[test]
    fn encodes_and_refuses_nonsense() {
        let m = sample();
        let pages = m.encode_pages();
        assert_eq!(pages.iter().map(|p| p.0).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(reread(&m, &pages).unwrap(), m);
        let root = m.encode_root();
        for n in 0..root.len() {
            assert!(
                Manifest::decode_root(&root[..n], m.disk_size).is_err(),
                "cut at {n}"
            );
        }
        for n in 0..pages[0].1.len() {
            let cut = [(0, pages[0].1[..n].to_vec())];
            assert!(reread(&m, &cut).is_err(), "cut at {n}");
        }
        // A page in another's place, twice or not at all.
        assert!(reread(&m, &[(1, pages[0].1.clone())]).is_err());
        assert!(reread(&m, &pages[..2]).is_err());
        let twice = [&pages[..1], &pages[..1], &pages[2..]].concat();
        assert!(reread(&m, &twice).is_err());
        let bad = |f: &dyn Fn(&mut Manifest)| {
            let mut x = m.clone();
            f(&mut x);
            assert!(reread(&x, &x.encode_pages()).is_err());
        };
        bad(&|m| m.entries[1].index = 0);
        bad(&|m| m.entries[5].index = 601);
        bad(&|m| m.packs[1].len = 123);
        bad(&|m| m.pages[0].loc.pack = 2);
        bad(&|m| m.base = None);
    }

    /// One place cannot hold two chunks: checking one would pass for the other.
    #[test]
    fn refuses_two_chunks_in_one_place() {
        let bad = |f: &dyn Fn(&mut Loc, &mut [u8; 32])| {
            let mut m = sample();
            let Src::Own { mut id, mut loc } = m.entries[5].src else {
                unreachable!()
            };
            f(&mut loc, &mut id);
            m.entries[5].src = Src::Own { id, loc };
            let e = reread(&m, &m.encode_pages()).unwrap_err();
            assert!(e.to_string().contains("two chunks"), "{e:#}");
        };
        bad(&|_, id| id[0] ^= 1);
        bad(&|l, _| l.off += 1);
        bad(&|l, _| l.len -= 1);
        let mut m = sample();
        m.pages[0].loc = Loc {
            pack: 1,
            slot: 2,
            off: 24,
            len: 100,
        };
        assert!(reread(&m, &m.encode_pages()).is_err(), "a page and a chunk");
    }

    /// Whoever holds a scope's key can seal any root: nothing is allocated for more than
    /// the disk can have.
    #[test]
    fn a_root_is_no_larger_than_its_disk() {
        let root = |f: &dyn Fn(&mut Manifest)| {
            let mut m = sample();
            f(&mut m);
            let r = Manifest::decode_root(&m.encode_root(), sample().disk_size);
            r.map(|_| ()).map_err(|e| e.to_string())
        };
        assert_eq!(root(&|_| {}), Ok(()));
        let e = root(&|m| m.entries = vec![m.entries[0]; 602]).unwrap_err();
        assert!(e.contains("more entries"), "{e}");
        let e = root(&|m| m.pages[0].no = 3).unwrap_err();
        assert!(e.contains("beyond the disk"), "{e}");
        let pages = |m: &mut Manifest| {
            m.pages = (0..4).map(|no| Page { no, ..m.pages[0] }).collect();
        };
        assert!(root(&pages).unwrap_err().contains("more pages"));
        let e = root(&|m| m.packs = vec![m.packs[0].clone(); 8]).unwrap_err();
        assert!(e.contains("packs of nothing"), "{e}");
        assert!(root(&|m| m.disk_size *= 2).unwrap_err().contains("size"));
    }

    /// Packs listed in another order, or more of them, leave a page's bytes alone.
    #[test]
    fn pages_do_not_depend_on_the_rest() {
        let a = sample();
        let mut b = a.clone();
        b.packs = vec![
            Pack {
                id: [7; 16],
                len: 1,
            },
            a.packs[1].clone(),
            a.packs[0].clone(),
        ];
        for e in &mut b.entries {
            if let Src::Own { loc, .. } = &mut e.src {
                loc.pack = if loc.pack == 1 { 1 } else { 2 };
            }
        }
        assert_eq!(a.encode_pages(), b.encode_pages());
    }
}
