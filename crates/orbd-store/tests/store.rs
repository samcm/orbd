mod common;
use common::*;
use orbd_store::bucket::Bucket;
use orbd_store::get::{GetOptions, GetReport};
use orbd_store::manifest::Manifest;
use orbd_store::put::{PutOptions, PutReport};
use orbd_store::{CHUNK, Cancel, Object, Objects, RateLimit, Store};
use rand::RngExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

struct Env {
    dir: tempfile::TempDir,
    state: State,
    bucket: Bucket,
}
impl Env {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = State::new(dir.path().join("state.json"));
        let folder = dir.path().join("store");
        assert!(
            Bucket::open(folder.to_str().unwrap()).await.is_err(),
            "not made"
        );
        std::fs::create_dir(&folder).unwrap();
        let bucket = Bucket::open(folder.to_str().unwrap()).await.unwrap();
        Self { dir, state, bucket }
    }
    fn store(&self) -> Store {
        Arc::new(self.bucket.clone())
    }
    fn p(&self, n: &str) -> PathBuf {
        self.dir.path().join(n)
    }
    async fn put_with(
        &self,
        orb: &str,
        disk: &Path,
        base: Option<&str>,
        o: PutOptions,
    ) -> anyhow::Result<PutReport> {
        self.state
            .put(&self.bucket, orb, disk, base, false, o)
            .await
    }
    async fn put(&self, orb: &str, disk: &Path, base: Option<&str>) -> anyhow::Result<PutReport> {
        let o = PutOptions {
            pack: 1 << 20,
            threads: 3,
            ..Default::default()
        };
        self.put_with(orb, disk, base, o).await
    }
    async fn get(&self, orb: &str, to: &str, o: GetOptions) -> anyhow::Result<GetReport> {
        let v = self.state.current(orb);
        self.get_version(&v, to, o).await
    }
    async fn get_version(
        &self,
        v: &orbd_store::manifest::VersionRef,
        to: &str,
        o: GetOptions,
    ) -> anyhow::Result<GetReport> {
        let _ = std::fs::remove_file(self.p(to));
        self.state.get(&self.bucket, v, &self.p(to), o).await
    }
    async fn check(&self, orb: &str, disk: &Path) {
        self.get(orb, "check", GetOptions::default()).await.unwrap();
        assert_same(disk, &self.p("check"));
    }
    async fn gc(&self, keep: usize) -> orbd_store::gc::GcReport {
        self.state.gc(&self.bucket, keep).await.unwrap()
    }
    async fn verify(&self) -> anyhow::Result<()> {
        self.state.verify(&self.bucket).await
    }
    fn files(&self, dir: &str) -> Vec<PathBuf> {
        let mut v: Vec<_> = std::fs::read_dir(self.p("store").join(dir))
            .map(|d| d.map(|e| e.unwrap().path()).collect())
            .unwrap_or_default();
        v.sort();
        v
    }
}
fn disk(e: &Env, name: &str, chunks: u64, seed: u64) -> (PathBuf, Model) {
    let p = e.p(name);
    let mut m = Model::new(&p, chunks * CHUNK as u64, seed);
    for _ in 0..12 {
        m.change();
    }
    (p, m)
}

/// A disk full of random data.
fn full(e: &Env, name: &str, chunks: u64) -> (PathBuf, Model) {
    let p = e.p(name);
    let mut m = Model::new(&p, chunks * CHUNK as u64, chunks);
    let mut d = vec![0; CHUNK];
    for i in 0..chunks {
        rand::Rng::fill_bytes(&mut m.rng, &mut d);
        m.file.write_all_at(&d, i * CHUNK as u64).unwrap();
    }
    (p, m)
}

/// The test that matters: whatever a guest does to a disk, every version comes back byte
/// for byte, from the store and from any mix of local copies, with gc running in between.
async fn cycles(seed: u64, rounds: usize) {
    let e = Env::new().await;
    let (base, _) = disk(&e, "base", 30, seed ^ 0xba5e);
    e.put("base", &base, None).await.unwrap();
    let orb = e.p("orb");
    std::fs::copy(&base, &orb).unwrap();
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&orb)
        .unwrap();
    let mut m = Model {
        rng: rand::SeedableRng::seed_from_u64(seed),
        file,
    };
    let mut kept: Vec<(orbd_store::manifest::VersionRef, PathBuf)> = Vec::new();
    for round in 0..rounds {
        for _ in 0..m.rng.random_range(0..5) {
            m.change();
        }
        let r = e.put("orb", &orb, Some("base")).await.unwrap();
        if !r.unchanged {
            let v = e.state.current("orb");
            let copy = e.p(&format!("v{}", v.seq));
            std::fs::copy(&orb, &copy).unwrap();
            kept.push((v, copy));
        }
        let old = &kept[m.rng.random_range(0..kept.len())].1;
        let o = GetOptions {
            base_image: m.rng.random_bool(0.5).then(|| base.clone()),
            old_copies: Vec::from_iter(m.rng.random_bool(0.5).then(|| old.clone())),
            ..Default::default()
        };
        let g = e
            .get("orb", "out", o)
            .await
            .unwrap_or_else(|x| panic!("seed {seed} round {round}: {x:#}"));
        assert_eq!(g.from_base_image + g.from_old_copy + g.downloaded, g.chunks);
        assert_same(&orb, &e.p("out"));
        if m.rng.random_bool(0.3) {
            let keep = m.rng.random_range(1..4);
            assert!(!e.gc(keep).await.busy);
            let left = e.state.row("orb").versions;
            kept.retain(|(v, _)| left.contains(v));
            assert_eq!(kept.len(), left.len());
        }
        let (v, p) = &kept[m.rng.random_range(0..kept.len())];
        e.get_version(v, "out", GetOptions::default())
            .await
            .unwrap();
        assert_same(p, &e.p("out"));
    }
    e.verify().await.unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn random_cycles_return_every_byte() {
    let n = std::env::var("CYCLE_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6);
    let from = std::env::var("CYCLE_FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut js = tokio::task::JoinSet::new();
    let slots = Arc::new(tokio::sync::Semaphore::new(6));
    for s in from..from + n {
        let slots = slots.clone();
        js.spawn(async move {
            let _s = slots.acquire_owned().await;
            cycles(s, 25).await
        });
    }
    while let Some(r) = js.join_next().await {
        r.unwrap();
    }
}

#[tokio::test]
async fn only_changes_are_stored() {
    let e = Env::new().await;
    let base = e.p("base");
    let mut m = Model::new(&base, 40 * CHUNK as u64, 1);
    for i in 0..30 {
        let mut d = vec![0; CHUNK];
        rand::Rng::fill_bytes(&mut m.rng, &mut d);
        m.file.write_all_at(&d, i * CHUNK as u64).unwrap();
    }
    e.put("base", &base, None).await.unwrap();
    let r = e.put("a", &base, Some("base")).await.unwrap();
    assert_eq!((r.new_chunks, r.base_chunks), (0, 30));
    assert!(r.pack_bytes < 400, "only a page");
    let r = e.put("a", &base, Some("base")).await.unwrap();
    assert!(r.unchanged);
    assert_eq!(e.files("manifests/a").len(), 1);
    // One byte; a hole; the same new chunk twice.
    m.file.write_all_at(b"x", 5 * CHUNK as u64 + 77).unwrap();
    punch(&m.file, 6 * CHUNK as u64, CHUNK as u64);
    for i in [32, 35] {
        m.file
            .write_all_at(&vec![3; CHUNK], i * CHUNK as u64)
            .unwrap();
    }
    let r = e.put("a", &base, None).await.unwrap();
    assert_eq!((r.new_chunks, r.base_chunks, r.packs), (3, 28, 1));
    let r = e.put("a", &base, None).await.unwrap();
    assert!(r.unchanged, "{r:?}");
    e.check("a", &base).await;
}

/// Packs left mostly unused are given up, so the store does not keep growing.
#[tokio::test]
async fn space_is_reclaimed() {
    let e = Env::new().await;
    let (a, mut m) = full(&e, "a", 40);
    e.put("a", &a, None).await.unwrap();
    let mut most = 0;
    for _ in 0..80 {
        for _ in 0..4 {
            let mut d = vec![0; CHUNK];
            rand::Rng::fill_bytes(&mut m.rng, &mut d);
            let i = m.rng.random_range(0..40u64);
            m.file.write_all_at(&d, i * CHUNK as u64).unwrap();
        }
        e.put("a", &a, None).await.unwrap();
        e.gc(1).await;
        let size = |p: &PathBuf| std::fs::metadata(p).unwrap().len();
        most = most.max(e.files("packs/a").iter().map(size).sum());
    }
    // Which chunks share a pack depends on timing: 1.8 to 2.0 times the disk, and 2.6 to
    // 2.8 times without repacking.
    assert!(most < 40 * CHUNK as u64 * 23 / 10, "{most} bytes");
    e.check("a", &a).await;
}

#[tokio::test]
async fn empty_and_tiny_disks() {
    let e = Env::new().await;
    for (i, size) in [0u64, 1, 4095, CHUNK as u64, CHUNK as u64 + 1]
        .into_iter()
        .enumerate()
    {
        let p = e.p(&format!("d{i}"));
        let f = std::fs::File::create(&p).unwrap();
        f.set_len(size).unwrap();
        e.put(&format!("o{i}"), &p, None).await.unwrap();
        e.check(&format!("o{i}"), &p).await;
        if size > 0 {
            f.write_all_at(b"z", size - 1).unwrap();
            e.put(&format!("o{i}"), &p, None).await.unwrap();
            e.check(&format!("o{i}"), &p).await;
        }
    }
}

/// Every object of the store: a flipped byte anywhere, a cut, another object in its place.
/// The result may only be an error or the right bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_hostile_store_is_noticed() {
    let e = Env::new().await;
    let (base, _) = disk(&e, "base", 12, 5);
    e.put("base", &base, None).await.unwrap();
    let (a, mut m) = disk(&e, "a", 16, 6);
    e.put("a", &a, Some("base")).await.unwrap();
    m.change();
    m.file.write_all_at(b"second", 99).unwrap();
    e.put("a", &a, None).await.unwrap();
    let (b, _) = disk(&e, "b", 16, 7);
    e.put("b", &b, Some("base")).await.unwrap();

    let mut all = Vec::new();
    for d in [
        "manifests/a",
        "packs/a",
        "manifests/base",
        "packs/base",
        "packs/b",
        "manifests/b",
    ] {
        all.extend(e.files(d));
    }
    let good: Vec<Vec<u8>> = all.iter().map(|p| std::fs::read(p).unwrap()).collect();
    let mut failed = 0;
    let mut tries = 0;
    for (i, p) in all.iter().enumerate() {
        let mut variants = vec![vec![], good[i][..good[i].len() / 2].to_vec()];
        for at in [0, 8, 20, 24, 30, good[i].len() / 2, good[i].len() - 1] {
            let mut v = good[i].clone();
            v[at] ^= 1;
            variants.push(v);
        }
        variants.extend(
            good.iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, g)| g.clone()),
        );
        for v in variants {
            std::fs::write(p, &v).unwrap();
            tries += 1;
            match e.get("a", "out", GetOptions::default()).await {
                Ok(_) => assert_same(&a, &e.p("out")),
                Err(_) => {
                    failed += 1;
                    assert!(!e.p("out").exists());
                }
            }
        }
        std::fs::remove_file(p).unwrap();
        if e.get("a", "out", GetOptions::default()).await.is_ok() {
            assert_same(&a, &e.p("out"));
        }
        std::fs::write(p, &good[i]).unwrap();
    }
    assert!(failed > tries / 4, "{failed} of {tries}");
    e.check("a", &a).await;
    // No partial files are left.
    let left = std::fs::read_dir(e.dir.path()).unwrap();
    assert!(
        !left
            .into_iter()
            .any(|x| x.unwrap().file_name().to_string_lossy().contains("partial"))
    );
}

/// The store replays an older, once valid version under the current one's name.
#[tokio::test]
async fn an_older_version_is_not_the_current_one() {
    let e = Env::new().await;
    let (a, m) = disk(&e, "a", 8, 1);
    e.put("a", &a, None).await.unwrap();
    m.file.write_all_at(b"newer", 0).unwrap();
    e.put("a", &a, None).await.unwrap();
    let f = e.files("manifests/a");
    std::fs::copy(&f[0], &f[1]).unwrap();
    let err = e.get("a", "out", GetOptions::default()).await.unwrap_err();
    assert!(orbd_store::is_damage(&err), "{err:#}");
}

#[tokio::test]
async fn damage_is_repaired_by_the_next_put() {
    let e = Env::new().await;
    let (a, _) = full(&e, "a", 16);
    e.put("a", &a, None).await.unwrap();
    // A pack lost, one cut short: the scan finds the content missing and stores it again.
    let f = e.files("packs/a");
    assert!(f.len() >= 2);
    std::fs::remove_file(&f[0]).unwrap();
    std::fs::write(&f[1], b"short").unwrap();
    assert!(e.get("a", "out", GetOptions::default()).await.is_err());
    let r = e.put("a", &a, None).await.unwrap();
    assert!(r.new_chunks > 0 && !r.unchanged);
    e.check("a", &a).await;
    // Damage a listing does not show: verify finds it, a full put repairs it.
    for f in e.files("packs/a") {
        let mut b = std::fs::read(&f).unwrap();
        let n = b.len() / 2;
        b[n] ^= 1;
        std::fs::write(&f, b).unwrap();
    }
    assert!(e.verify().await.is_err());
    e.state
        .put(&e.bucket, "a", &a, None, true, PutOptions::default())
        .await
        .unwrap();
    e.gc(1).await;
    e.verify().await.unwrap();
    e.check("a", &a).await;
    // The manifest lost: all of it again.
    for f in e.files("manifests/a") {
        std::fs::remove_file(f).unwrap();
    }
    e.put("a", &a, None).await.unwrap();
    e.check("a", &a).await;
}

#[tokio::test]
async fn a_lost_base_is_stored_with_the_orb() {
    let e = Env::new().await;
    let (base, _) = disk(&e, "base", 12, 3);
    e.put("base", &base, None).await.unwrap();
    let orb = e.p("orb");
    std::fs::copy(&base, &orb).unwrap();
    let r = e.put("orb", &orb, Some("base")).await.unwrap();
    assert_eq!(r.new_chunks, 0);
    for f in e.files("packs/base") {
        std::fs::remove_file(f).unwrap();
    }
    assert!(e.get("orb", "out", GetOptions::default()).await.is_err());
    let r = e.put("orb", &orb, None).await.unwrap();
    assert!(r.new_chunks > 0);
    e.check("orb", &orb).await;
}

/// Two orbs with the same data share the base's chunks and nothing else, and deleting one
/// leaves the other whole.
#[tokio::test]
async fn orbs_share_the_base_only() {
    let e = Env::new().await;
    let (base, _) = disk(&e, "base", 12, 8);
    e.put("base", &base, None).await.unwrap();
    let (a, b) = (e.p("a"), e.p("b"));
    std::fs::copy(&base, &a).unwrap();
    let f = std::fs::OpenOptions::new().write(true).open(&a).unwrap();
    f.write_all_at(&vec![42; CHUNK], 3 * CHUNK as u64).unwrap();
    std::fs::copy(&a, &b).unwrap();
    let (x, y) = (
        e.put("a", &a, Some("base")).await.unwrap(),
        e.put("b", &b, Some("base")).await.unwrap(),
    );
    assert_eq!(
        (x.new_chunks, y.new_chunks),
        (1, 1),
        "not taken from each other"
    );
    let load = async |s: &str| {
        let v = e.state.current(s);
        Manifest::load(&e.store(), &e.state.keys(s), &v).await
    };
    let (ma, mb) = (load("a").await.unwrap(), load("b").await.unwrap());
    assert!(ma.packs.iter().all(|p| !mb.packs.contains(p)));
    // One orb's key does not open the other's manifest.
    let v = e.state.current("a");
    assert!(
        Manifest::load(&e.store(), &e.state.keys("b"), &v)
            .await
            .is_err()
    );
    e.state
        .edit(|b| b.scopes.get_mut("a").unwrap().versions.clear());
    assert!(e.gc(1).await.deleted >= 2);
    assert!(e.files("packs/a").is_empty());
    e.check("b", &b).await;
}

/// A base replaced by a newer one stays while an orb uses it.
#[tokio::test]
async fn gc_keeps_a_base_in_use() {
    let e = Env::new().await;
    let (base, m) = disk(&e, "base", 12, 9);
    e.put("base", &base, None).await.unwrap();
    let orb = e.p("orb");
    std::fs::copy(&base, &orb).unwrap();
    e.put("orb", &orb, Some("base")).await.unwrap();
    for i in 0..12 {
        m.file
            .write_all_at(&vec![i as u8 + 1; CHUNK], i * CHUNK as u64)
            .unwrap();
    }
    e.put("base", &base, None).await.unwrap();
    e.gc(1).await;
    e.check("orb", &orb).await;
    e.verify().await.unwrap();
    e.state
        .edit(|b| b.scopes.get_mut("orb").unwrap().versions.clear());
    e.gc(1).await;
    e.gc(1).await;
    assert_eq!(e.state.row("base").versions.len(), 1);
    assert_eq!(e.files("manifests/base").len(), 1);
    e.check("base", &base).await;
}

/// gc in a loop, without grace, against puts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gc_races_with_puts() {
    let e = Arc::new(Env::new().await);
    let (a, mut m) = disk(&e, "a", 60, 10);
    e.put("a", &a, None).await.unwrap();
    let stop = Cancel::default();
    let bg = {
        let (e, stop) = (e.clone(), stop.clone());
        tokio::spawn(async move {
            let (mut n, mut busy) = (0, 0);
            while stop.check().is_ok() {
                let r = e.gc(1).await;
                n += r.deleted;
                busy += r.busy as u32;
            }
            (n, busy)
        })
    };
    for _ in 0..60 {
        m.change();
        e.put("a", &a, None).await.unwrap();
        // A gc that had already asked may still be deleting; what is current stays.
        e.check("a", &a).await;
    }
    stop.cancel();
    let (n, busy) = bg.await.unwrap();
    assert!(n > 30 && busy > 0, "{n} deleted, {busy} times busy");
    e.verify().await.unwrap();
}

#[tokio::test]
async fn gc_deletes_nothing_when_a_version_cannot_be_read() {
    let e = Env::new().await;
    let (a, m) = disk(&e, "a", 8, 12);
    e.put("a", &a, None).await.unwrap();
    m.file.write_all_at(b"more", 0).unwrap();
    e.put("a", &a, None).await.unwrap();
    let f = e.files("manifests/a");
    let good = std::fs::read(&f[1]).unwrap();
    std::fs::write(&f[1], b"?").unwrap();
    let before = e.files("packs/a");
    assert!(e.state.gc(&e.bucket, 1).await.is_err());
    assert_eq!(e.files("packs/a"), before);
    std::fs::write(&f[1], good).unwrap();
    // Young objects wait.
    let live = async { Ok(Some((e.state.keys("a"), vec![e.state.current("a")]))) };
    let r = orbd_store::gc::gc(&e.bucket, "a", Duration::from_secs(3600), live)
        .await
        .unwrap();
    assert!(r.deleted == 0 && r.young > 0);
    e.check("a", &a).await;
}

/// An object is written once: again with the same bytes is fine, with others is not.
#[tokio::test]
async fn objects_are_never_replaced() {
    let e = Env::new().await;
    let o = Object::Pack {
        scope: "a".into(),
        id: [7; 16],
    };
    e.bucket.put(&o, "one".into()).await.unwrap();
    e.bucket.put(&o, "one".into()).await.unwrap();
    assert!(e.bucket.put(&o, "two".into()).await.is_err());
    assert_eq!(e.bucket.get(&o, 3).await.unwrap(), "one");
    assert!(Bucket::list(&e.bucket, "../a").await.is_err());
}

/// The size is known before a byte is written, and a failed get leaves no file; one that
/// was there before stays.
#[tokio::test]
async fn a_disk_too_large_for_the_host_is_refused() {
    let e = Env::new().await;
    let (a, _) = full(&e, "a", 16);
    e.put("a", &a, None).await.unwrap();
    let o = GetOptions {
        room: std::sync::Arc::new(|n| {
            assert_eq!(n, 16 * CHUNK as u64);
            anyhow::bail!("no room")
        }),
        ..Default::default()
    };
    let err = e.get("a", "out", o).await.unwrap_err();
    assert!(format!("{err:#}").contains("room"), "{err:#}");
    assert!(!e.p("out").exists());
    std::fs::write(e.p("mine"), b"x").unwrap();
    let v = e.state.current("a");
    let to = e.p("mine");
    assert!(
        e.state
            .get(&e.bucket, &v, &to, GetOptions::default())
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(to).unwrap(), b"x");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_stops_quickly_and_changes_nothing() {
    let e = Env::new().await;
    let (a, m) = disk(&e, "a", 60, 13);
    e.put("a", &a, None).await.unwrap();
    for i in 0..60 {
        m.file
            .write_all_at(&vec![i as u8 + 1; CHUNK], i * CHUNK as u64)
            .unwrap();
    }
    let before = e.state.row("a").versions;
    let cancel = Cancel::default();
    let o = PutOptions {
        rate: Arc::new(RateLimit::new(1 << 20)),
        cancel: cancel.clone(),
        ..Default::default()
    };
    let t = std::time::Instant::now();
    let c = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        cancel.cancel();
    };
    let (r, ()) = tokio::join!(e.put_with("a", &a, None, o), c);
    assert!(format!("{:#}", r.unwrap_err()).contains("cancelled"));
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert_eq!(e.state.row("a").versions, before);
    // The next one is not held up.
    e.put("a", &a, None).await.unwrap();
    e.check("a", &a).await;
}

/// A disk written to during its scan is refused, not stored torn.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_in_use_is_refused() {
    let e = Env::new().await;
    let (a, m) = full(&e, "a", 60);
    let over = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let over2 = over.clone();
    let w = std::thread::spawn(move || {
        while !over2.load(std::sync::atomic::Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(50));
            m.file.write_all_at(b"live", 0).unwrap();
        }
    });
    let o = PutOptions {
        rate: Arc::new(RateLimit::new(5 << 20)),
        ..Default::default()
    };
    let r = e.put_with("a", &a, None, o).await;
    over.store(true, std::sync::atomic::Ordering::Relaxed);
    w.join().unwrap();
    assert!(format!("{:#}", r.unwrap_err()).contains("written to"));
    assert!(e.state.row("a").versions.is_empty());
}

/// Nothing readable in the store: no plaintext, no key.
#[tokio::test]
async fn the_store_sees_only_ciphertext() {
    let e = Env::new().await;
    let p = e.p("a");
    let f = std::fs::File::create(&p).unwrap();
    f.set_len(4 * CHUNK as u64).unwrap();
    let secret = b"AKIA-super-secret-token-0123456789";
    // Random data is stored uncompressed, so the secret would show.
    let mut d = vec![0; CHUNK];
    rand::Rng::fill_bytes(&mut rand::rng(), &mut d);
    d[1000..1000 + secret.len()].copy_from_slice(secret);
    f.write_all_at(&d, 0).unwrap();
    e.put("a", &p, None).await.unwrap();
    let objs = [e.files("packs/a"), e.files("manifests/a")].concat();
    assert_eq!(objs.len(), 2);
    for o in objs {
        let b = std::fs::read(o).unwrap();
        assert!(!b.windows(secret.len()).any(|w| w == secret));
        assert!(
            !b.windows(4).any(|w| w == [0x28, 0xb5, 0x2f, 0xfd]),
            "no bare zstd frame"
        );
    }
}

#[test]
fn object_names_have_one_spelling() {
    let id = "00112233445566778899aabbccddeeff";
    for s in [
        format!("packs/s-1/{id}"),
        format!("manifests/s/0000000012-{id}"),
    ] {
        assert_eq!(s.parse::<Object>().unwrap().to_string(), s);
    }
    for s in [
        format!("packs/../{id}"),
        format!("packs/s/{}", id.to_uppercase()),
        format!("packs/s/{id}/x"),
        format!("packs/s/{id}x"),
        format!("manifests/s/12-{id}"),
        format!("manifests/s/+000000012-{id}"),
        format!("other/s/{id}"),
        String::new(),
    ] {
        assert!(s.parse::<Object>().is_err(), "{s}");
    }
}

/// The HTTP client panics where the process has not chosen its cryptography yet.
#[tokio::test]
async fn a_bucket_opens_in_a_process_without_tls() {
    orbd_store::bucket::Bucket::open("s3://orbs").await.unwrap();
}

/// Checking all versions of a scope reads what they share once.
#[tokio::test]
async fn shared_chunks_are_checked_once() {
    let e = Env::new().await;
    let (p, m) = full(&e, "disk", 40);
    let mut checked = Vec::new();
    let once = Default::default();
    for n in 1..4u8 {
        m.file.write_all_at(&[n; 100], 5 * CHUNK as u64).unwrap();
        e.put("orb", &p, None).await.unwrap();
        let (v, k) = (e.state.current("orb"), e.state.keys("orb"));
        let m = Manifest::load(&e.store(), &k, &v).await.unwrap();
        let read = orbd_store::read::verify(&e.store(), "orb", &k, &m, 2, &once).await;
        checked.push(read.unwrap());
    }
    assert!(checked[0] > 40 * CHUNK as u64);
    assert!(checked[1] < 2 * CHUNK as u64 && checked[2] < 2 * CHUNK as u64);
}
