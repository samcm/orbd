#![allow(dead_code)]
use orbd_store::CHUNK;
use orbd_store::bucket::Bucket;
use orbd_store::crypto::ScopeKeys;
use orbd_store::gc::GcReport;
use orbd_store::get::{GetOptions, GetReport};
use orbd_store::manifest::VersionRef;
use orbd_store::put::{PutOptions, PutReport, Task};
use rand::rngs::StdRng;
use rand::{Rng, RngExt, SeedableRng};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

pub struct Model {
    pub rng: StdRng,
    pub file: File,
}
impl Model {
    pub fn new(path: &Path, size: u64, seed: u64) -> Self {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .unwrap();
        file.set_len(size).unwrap();
        Self {
            rng: StdRng::seed_from_u64(seed),
            file,
        }
    }
    pub fn size(&self) -> u64 {
        self.file.metadata().unwrap().size()
    }
    pub fn data(&mut self, len: usize) -> Vec<u8> {
        let mut v = vec![0u8; len];
        if self.rng.random_bool(0.5) {
            self.rng.fill_bytes(&mut v);
        } else {
            let b: u8 = self.rng.random_range(1..=255);
            v.iter_mut()
                .enumerate()
                .for_each(|(i, x)| *x = b ^ (i / 700) as u8);
        }
        v
    }
    /// One change of the kinds a guest makes.
    pub fn change(&mut self) {
        let size = self.size();
        let at = self.rng.random_range(0..size);
        let max = (size - at).min(3 * CHUNK as u64);
        let len = self.rng.random_range(1..=max) as usize;
        match self.rng.random_range(0..12) {
            0..5 => {
                let d = self.data(len);
                self.file.write_all_at(&d, at).unwrap();
            }
            5 => {
                // Scattered 4 KiB writes.
                for _ in 0..8 {
                    let d = self.data(4096);
                    let b = self.rng.random_range(0..size / 4096);
                    self.file.write_all_at(&d, b * 4096).unwrap();
                }
            }
            6..8 => punch(&self.file, at, len as u64),
            8 => self.file.write_all_at(&vec![0; len], at).unwrap(),
            9 => {
                // The same chunk in two places.
                let n = size / CHUNK as u64;
                let (a, b) = (self.rng.random_range(0..n), self.rng.random_range(0..n));
                let mut d = vec![0; CHUNK];
                self.file.read_exact_at(&mut d, a * CHUNK as u64).unwrap();
                self.file.write_all_at(&d, b * CHUNK as u64).unwrap();
            }
            10 => {
                let grow = self.rng.random_range(1..=2 * CHUNK as u64);
                self.file.set_len(size + grow).unwrap();
            }
            _ => {
                let cut = self.rng.random_range(0..=(size / 8));
                self.file.set_len(size - cut).unwrap();
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub fn punch(f: &File, at: u64, len: u64) {
    use nix::fcntl::{FallocateFlags, fallocate};
    let fl = FallocateFlags::FALLOC_FL_PUNCH_HOLE | FallocateFlags::FALLOC_FL_KEEP_SIZE;
    fallocate(f, fl, at as i64, len as i64).unwrap();
}

#[cfg(not(target_os = "linux"))]
pub fn punch(f: &File, at: u64, len: u64) {
    f.write_all_at(&vec![0; len as usize], at).unwrap();
}

/// Every byte equal, and no more blocks allocated than the original's non-zero data needs.
pub fn assert_same(a: &Path, b: &Path) {
    let (x, y) = (std::fs::read(a).unwrap(), std::fs::read(b).unwrap());
    assert_eq!(x.len(), y.len(), "size");
    if x != y {
        let i = x.iter().zip(&y).position(|(a, b)| a != b).unwrap();
        panic!("byte {i} differs (chunk {})", i / CHUNK);
    }
    if !cfg!(target_os = "linux") {
        return;
    }
    let needed = x.chunks(4096).filter(|c| c.iter().any(|b| *b != 0)).count() as u64 * 8;
    let has = std::fs::metadata(b).unwrap().blocks();
    assert!(
        has <= needed + 64,
        "{has} blocks allocated, {needed} needed"
    );
}

/// What orbd's database does for the store: keys, and which versions there are.
#[derive(serde::Serialize, serde::Deserialize, Default)]
pub struct Book {
    pub scopes: std::collections::BTreeMap<String, ScopeRow>,
}
#[derive(serde::Serialize, serde::Deserialize, Default, Clone)]
pub struct ScopeRow {
    pub key: [u8; 32],
    pub next_seq: u64,
    pub putting: bool,
    pub versions: Vec<VersionRef>,
}

pub struct State(PathBuf);
impl State {
    pub fn new(file: PathBuf) -> Self {
        Self(file)
    }
    pub fn load(&self) -> Book {
        std::fs::read(&self.0)
            .map_or_else(|_| Book::default(), |b| serde_json::from_slice(&b).unwrap())
    }
    pub fn edit<T>(&self, f: impl FnOnce(&mut Book) -> T) -> T {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _l = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut b = self.load();
        let r = f(&mut b);
        let tmp = self.0.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(&b).unwrap()).unwrap();
        std::fs::rename(&tmp, &self.0).unwrap();
        r
    }
    pub fn row(&self, s: &str) -> ScopeRow {
        self.load().scopes.get(s).cloned().unwrap_or_default()
    }
    pub fn keys(&self, s: &str) -> ScopeKeys {
        ScopeKeys::new(s, &self.row(s).key)
    }
    pub fn current(&self, s: &str) -> VersionRef {
        self.row(s).versions.last().expect("a version").clone()
    }

    /// `full`: build on nothing (after a verify found damage).
    pub async fn put(
        &self,
        b: &Bucket,
        scope: &str,
        disk: &Path,
        base: Option<&str>,
        full: bool,
        o: PutOptions,
    ) -> anyhow::Result<PutReport> {
        let row = self.edit(|b| {
            let r = b.scopes.entry(scope.into()).or_insert_with(|| ScopeRow {
                key: orbd_store::crypto::random().unwrap(),
                ..Default::default()
            });
            r.next_seq += 1;
            r.putting = true;
            r.clone()
        });
        let run = async {
            let last = row.versions.last().filter(|_| !full).cloned();
            // The base the last version uses, else the one asked for.
            let base = match last.as_ref().and_then(|v| v.base.clone()) {
                Some(b) => Some(*b),
                None => base.map(|b| self.current(b)),
            };
            let base_packs = match &base {
                Some(v) => b.packs(&v.scope).await?,
                None => Default::default(),
            };
            let t = Task {
                scope: scope.into(),
                keys: ScopeKeys::new(scope, &row.key),
                seq: row.next_seq,
                id: orbd_store::crypto::random().unwrap(),
                last,
                base: base.map(|v| (v.clone(), self.keys(&v.scope))),
                packs: b.packs(scope).await?,
                base_packs,
            };
            let store: orbd_store::Store = std::sync::Arc::new(b.clone());
            orbd_store::put::put(&store, &t, disk.into(), o).await
        };
        let r = run.await;
        self.edit(|b| {
            let row = b.scopes.get_mut(scope).unwrap();
            row.putting = false;
            if let Ok((rep, v)) = &r
                && !rep.unchanged
            {
                row.versions.push(v.clone());
            }
        });
        Ok(r?.0)
    }

    pub async fn get(
        &self,
        b: &Bucket,
        v: &VersionRef,
        to: &Path,
        o: GetOptions,
    ) -> anyhow::Result<GetReport> {
        let keys = self.keys(&v.scope);
        let base = v.base.as_ref().map(|b| self.keys(&b.scope));
        let store: orbd_store::Store = std::sync::Arc::new(b.clone());
        orbd_store::get::get(&store, v, &keys, base.as_ref(), to, o).await
    }

    /// Keeps the newest `keep` versions of each scope, and bases in use.
    pub async fn gc(&self, b: &Bucket, keep: usize) -> anyhow::Result<GcReport> {
        let mut sum = GcReport::default();
        for scope in self.load().scopes.into_keys() {
            let live = async {
                Ok(self.edit(|b| {
                    let used: Vec<String> = b
                        .scopes
                        .values()
                        .flat_map(|r| &r.versions)
                        .filter_map(|v| v.base.as_ref().map(|b| b.id.clone()))
                        .collect();
                    let r = b.scopes.get_mut(&scope).unwrap();
                    if r.putting {
                        return None;
                    }
                    let from = r.versions.len().saturating_sub(keep);
                    let mut i = 0;
                    r.versions.retain(|v| {
                        i += 1;
                        i > from || used.contains(&v.id)
                    });
                    Some((ScopeKeys::new(&scope, &r.key), r.versions.clone()))
                }))
            };
            let r = orbd_store::gc::gc(b, &scope, std::time::Duration::ZERO, live).await?;
            if let Some(e) = r.unreadable {
                return Err(e);
            }
            sum.deleted += r.deleted;
            sum.kept_bytes += r.kept_bytes;
            sum.busy |= r.busy;
        }
        Ok(sum)
    }

    /// Reads and checks every chunk of every version.
    pub async fn verify(&self, b: &Bucket) -> anyhow::Result<()> {
        let store: orbd_store::Store = std::sync::Arc::new(b.clone());
        for (scope, r) in self.load().scopes {
            let k = ScopeKeys::new(&scope, &r.key);
            let checked = Default::default();
            for v in &r.versions {
                let m = orbd_store::manifest::Manifest::load(&store, &k, v).await?;
                orbd_store::read::verify(&store, &scope, &k, &m, 4, &checked).await?;
            }
        }
        Ok(())
    }
}
