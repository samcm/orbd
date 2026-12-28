//! A store's folder may be damaged, written to by others, or stop answering.
mod common;
use bytes::Bytes;
use orbd_store::bucket::Bucket;
use orbd_store::crypto::ScopeKeys;
use orbd_store::{Object, Objects, is_damage};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn pack(scope: &str, n: u8) -> Object {
    Object::Pack {
        scope: scope.into(),
        id: [n; 16],
    }
}

async fn open(dir: &Path) -> (PathBuf, Bucket) {
    let store = dir.join("store");
    std::fs::create_dir(&store).unwrap();
    let b = Bucket::open(store.to_str().unwrap()).await.unwrap();
    (store, b)
}

/// The scope is one nobody uses: everything in it goes.
async fn gc(b: &Bucket, scope: &str) {
    let live = async { Ok(Some((ScopeKeys::new(scope, &[0; 32]), vec![]))) };
    orbd_store::gc::gc(b, scope, Duration::ZERO, live)
        .await
        .unwrap();
}

/// Whoever can write to the folder cannot use links in it to have files elsewhere read,
/// written or deleted; nor is anything touched there that is not ours by its name.
#[tokio::test]
async fn links_lead_nowhere() {
    let t = tempfile::tempdir().unwrap();
    let (store, b) = open(t.path()).await;
    let away = t.path().join("away");
    let name = "07".repeat(16);
    std::fs::create_dir(&away).unwrap();
    std::fs::write(away.join(&name), b"precious").unwrap();
    std::fs::create_dir(store.join("packs")).unwrap();
    symlink(&away, store.join("packs/evil")).unwrap();

    assert!(b.scopes().await.unwrap().is_empty());
    assert!(b.list("evil").await.is_err());
    assert!(b.get_range(&pack("evil", 7), 0..4).await.is_err());
    assert!(b.put(&pack("evil", 8), Bytes::from("x")).await.is_err());
    assert!(b.delete(&pack("evil", 7)).await.is_err());

    b.put(&pack("s", 1), Bytes::from("mine")).await.unwrap();
    symlink(away.join(&name), store.join("packs/s").join(&name)).unwrap();
    std::fs::write(store.join("packs/s/notes.txt"), b"someone's").unwrap();
    assert!(b.get_range(&pack("s", 7), 0..4).await.is_err());
    assert_eq!(b.list("s").await.unwrap().len(), 1);
    gc(&b, "s").await;
    assert!(b.list("s").await.unwrap().is_empty());
    assert!(store.join("packs/s/notes.txt").exists());

    // The folder of the kind itself.
    std::fs::rename(store.join("packs"), t.path().join("old")).unwrap();
    std::fs::create_dir(away.join("s")).unwrap();
    std::fs::write(away.join("s").join(&name), b"precious").unwrap();
    symlink(&away, store.join("packs")).unwrap();
    assert!(b.scopes().await.is_err());
    assert!(b.list("s").await.is_err());
    assert!(b.delete(&pack("s", 7)).await.is_err());
    let left = [away.join(&name), away.join("s").join(&name)];
    assert!(
        left.iter()
            .all(|p| std::fs::read(p).unwrap() == b"precious")
    );
    assert_eq!(std::fs::read_dir(&away).unwrap().count(), 2);
}

/// What is missing or cut short is told from what cannot be read just now.
#[tokio::test]
async fn damage_is_told_from_trouble() {
    let t = tempfile::tempdir().unwrap();
    let (store, b) = open(t.path()).await;
    let o = pack("s", 1);
    let file = store.join(o.to_string());
    assert!(b.put_new(&o, Bytes::from("0123456789")).await.unwrap());
    assert!(!b.put_new(&o, Bytes::from("0123456789")).await.unwrap());
    let other = b.put(&o, Bytes::from("0123456780")).await.unwrap_err();
    assert!(format!("{other:#}").contains("other content"));
    assert_eq!(b.get_range(&o, 2..5).await.unwrap(), "234");
    for left in ["01234", ""] {
        std::fs::write(&file, left).unwrap();
        for range in [2..8, 6..8] {
            assert!(is_damage(&b.get_range(&o, range).await.unwrap_err()));
        }
    }
    std::fs::remove_file(&file).unwrap();
    assert!(is_damage(&b.get_range(&o, 0..1).await.unwrap_err()));
    // In its place something that no read of works on; a pipe must not be waited for.
    nix::unistd::mkfifo(&file, nix::sys::stat::Mode::S_IRWXU).unwrap();
    assert!(!is_damage(&b.get_range(&o, 0..1).await.unwrap_err()));
}

/// A note of any size does not end up in memory, and what a crash left is cleared.
#[tokio::test]
async fn notes_are_small_and_leftovers_are_cleared() {
    let t = tempfile::tempdir().unwrap();
    let (store, b) = open(t.path()).await;
    assert!(b.read_note("n", 100).await.unwrap().is_none());
    b.write_note("n", Bytes::from("1")).await.unwrap();
    b.write_note("n", Bytes::from("22")).await.unwrap();
    assert_eq!(b.read_note("n", 100).await.unwrap().unwrap(), "22");
    let f = std::fs::File::create(store.join("n")).unwrap();
    f.set_len(1 << 40).unwrap();
    let e = b.read_note("n", 100).await.unwrap_err();
    assert!(format!("{e:#}").contains("bytes"));

    b.put(&pack("s", 1), Bytes::from("x")).await.unwrap();
    for at in ["", "packs/s"] {
        std::fs::write(store.join(at).join(".tmp-1"), b"half").unwrap();
    }
    Bucket::open(store.to_str().unwrap()).await.unwrap();
    assert!(!store.join(".tmp-1").exists() && !store.join("packs/s/.tmp-1").exists());
    assert_eq!(b.list("s").await.unwrap().len(), 1);

    // Opened again while objects are written: these are not leftovers.
    let writing: Vec<_> = (2..40)
        .map(|n| {
            let (b, data) = (b.clone(), Bytes::from(vec![n; 200_000]));
            tokio::spawn(async move { b.put(&pack("s", n), data).await })
        })
        .collect();
    while !writing.iter().all(|w| w.is_finished()) {
        Bucket::open(store.to_str().unwrap()).await.unwrap();
    }
    for w in writing {
        w.await.unwrap().unwrap();
    }
}

/// Once the disk is unmounted, its mount point is another folder, perhaps on the disk the
/// host runs from: nothing is written, deleted or found missing there.
#[tokio::test]
async fn an_unmounted_disks_mount_point_is_left_alone() {
    let t = tempfile::tempdir().unwrap();
    let (store, b) = open(t.path()).await;
    b.put(&pack("s", 1), Bytes::from("x")).await.unwrap();
    let away = t.path().join("away");
    std::fs::rename(&store, &away).unwrap();
    for there in [false, true] {
        if there {
            std::fs::create_dir(&store).unwrap();
        }
        let e = b.get_range(&pack("s", 1), 0..1).await.unwrap_err();
        assert!(
            !is_damage(&e) && format!("{e:#}").contains("mounted"),
            "{e:#}"
        );
        assert!(b.put(&pack("s", 2), Bytes::from("x")).await.is_err());
        assert!(b.write_note("n", Bytes::from("x")).await.is_err());
        assert!(b.list("s").await.is_err() && b.scopes().await.is_err());
        assert!(b.free_bytes().await.is_err());
        assert!(b.delete(&pack("s", 1)).await.is_err());
    }
    assert_eq!(std::fs::read_dir(&store).unwrap().count(), 0);
    std::fs::remove_dir(&store).unwrap();
    std::fs::rename(&away, &store).unwrap();
    assert_eq!(b.get_range(&pack("s", 1), 0..1).await.unwrap(), "x");
}

/// A disk that never answers costs a bounded number of threads, and nobody waits long.
#[cfg(all(feature = "failpoints", target_os = "linux"))]
#[tokio::test]
async fn a_disk_that_hangs_holds_few_threads() {
    let t = tempfile::tempdir().unwrap();
    let (store, _) = open(t.path()).await;
    let url = store.to_str().unwrap();
    let soon = Duration::from_millis(100);
    let shared = orbd_store::bucket::Threads::default();
    let b = Bucket::open_with(url, soon, shared.clone()).await.unwrap();
    let threads = || std::fs::read_dir("/proc/self/task").unwrap().count();
    let before = threads();
    fail::cfg("bucket::hang", &format!("return({url})")).unwrap();
    let all: Vec<_> = (0..200)
        .map(|_| {
            let b = b.clone();
            tokio::spawn(async move { b.free_bytes().await })
        })
        .collect();
    let mut done = Vec::new();
    for r in all {
        done.push(r.await.unwrap());
    }
    // Nor does trying it again every now and then cost ever more.
    for _ in 0..20 {
        assert!(Bucket::open_with(url, soon, shared.clone()).await.is_err());
    }
    let more = threads() - before;
    // First, or a failure waits for those threads.
    fail::remove("bucket::hang");
    for r in done {
        let e = r.unwrap_err();
        assert!(e.is::<orbd_store::bucket::NoAnswer>(), "{e:#}");
        assert!(!is_damage(&e));
    }
    assert!(more < 60, "{more} threads");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(b.free_bytes().await.unwrap().unwrap() > 0);
}
