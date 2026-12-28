//! Kills a put, get or gc at every step, then checks that the store holds a whole version
//! and that the next run succeeds.
#![cfg(feature = "failpoints")]
mod common;
use common::*;
use orbd_store::bucket::Bucket;
use orbd_store::get::GetOptions;
use orbd_store::put::PutOptions;
use std::path::Path;
use std::process::{Command, Output, Stdio};

/// Not a test: what the others run as a process of its own.
#[tokio::test]
async fn child() {
    let Ok(what) = std::env::var("ORBD_STORE_CHILD") else {
        return;
    };
    let _s = fail::FailScenario::setup();
    let b = Bucket::open("store").await.unwrap();
    let s = State::new("state.json".into());
    match what.as_str() {
        "put" => {
            let o = PutOptions {
                pack: 1 << 20,
                ..Default::default()
            };
            let disk = Path::new("disk");
            s.put(&b, "o", disk, None, false, o).await.unwrap();
        }
        "get" => {
            let v = s.current("o");
            let o = GetOptions::default();
            s.get(&b, &v, Path::new("out"), o).await.unwrap();
        }
        "gc" => {
            // Whoever put is dead.
            s.edit(|b| b.scopes.values_mut().for_each(|r| r.putting = false));
            s.gc(&b, 1).await.unwrap();
        }
        "verify" => s.verify(&b).await.unwrap(),
        _ => unreachable!(),
    }
}

fn command(dir: &Path, fp: &str, what: &str) -> Command {
    let mut c = Command::new(std::env::current_exe().unwrap());
    c.args(["child", "--exact", "--nocapture"])
        .env("ORBD_STORE_CHILD", what)
        .env("FAILPOINTS", fp)
        .current_dir(dir);
    c
}
fn run(dir: &Path, fp: &str, what: &str) -> Output {
    command(dir, fp, what).output().unwrap()
}
fn ok(dir: &Path, what: &str) {
    let o = run(dir, "", what);
    assert!(
        o.status.success(),
        "{what}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
}
fn killed(dir: &Path, fp: &str, what: &str) {
    use std::os::unix::process::ExitStatusExt;
    let o = run(dir, fp, what);
    let err = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.signal(), Some(6), "{fp}: {err}");
}
fn get_is(dir: &Path, want: &Path) {
    let _ = std::fs::remove_file(dir.join("out"));
    ok(dir, "get");
    assert_same(want, &dir.join("out"));
}
fn fill(m: &mut Model, n: u64, step: u64) {
    for c in 0..n {
        let mut b = vec![0; 256 << 10];
        rand::Rng::fill_bytes(&mut m.rng, &mut b);
        std::os::unix::fs::FileExt::write_all_at(&m.file, &b, c * step).unwrap();
    }
}
fn setup(size: u64, seed: u64) -> (tempfile::TempDir, Model) {
    let t = tempfile::tempdir().unwrap();
    std::fs::create_dir(t.path().join("store")).unwrap();
    let mut m = Model::new(&t.path().join("disk"), size, seed);
    for _ in 0..20 {
        m.change();
    }
    (t, m)
}

#[test]
fn killed_puts() {
    let (t, mut m) = setup(24 << 20, 1);
    let d = t.path();
    ok(d, "put");
    let last = d.join("last");
    std::fs::copy(d.join("disk"), &last).unwrap();
    let points = [
        "put::after_pack=return",
        "put::after_pack=1*off->return",
        "put::after_packs=return",
        "put::after_manifest=return",
    ];
    for round in 0..2 {
        for (i, fp) in points.iter().enumerate() {
            // Enough new data for several packs.
            fill(&mut m, 16, 512 << 10);
            m.change();
            killed(d, fp, "put");
            get_is(d, &last);
            // gc right after a crash, then the retry.
            if (round + i) % 2 == 0 {
                ok(d, "gc");
                get_is(d, &last);
            }
            ok(d, "put");
            std::fs::copy(d.join("disk"), &last).unwrap();
            get_is(d, &last);
        }
    }
    ok(d, "gc");
    ok(d, "verify");
    get_is(d, &last);
}

#[test]
fn killed_gets() {
    let (t, _m) = setup(20 << 20, 2);
    let d = t.path();
    ok(d, "put");
    for fp in [
        "get::after_create=return",
        "get::after_local=return",
        "get::during_download=return",
        "get::during_download=9*off->return",
        "get::after_sync=return",
    ] {
        killed(d, fp, "get");
        get_is(d, &d.join("disk"));
        std::fs::remove_file(d.join("out")).unwrap();
    }
}

#[test]
fn killed_gcs() {
    let (t, mut m) = setup(20 << 20, 3);
    let d = t.path();
    for fp in [
        "gc::after_list=return",
        "gc::before_delete=return",
        "gc::after_delete=return",
        "gc::after_delete=2*off->return",
    ] {
        for _ in 0..3 {
            fill(&mut m, 12, 1 << 20);
            ok(d, "put");
        }
        killed(d, fp, "gc");
        ok(d, "verify");
        ok(d, "gc");
        ok(d, "verify");
        // Nothing unused is left behind for good.
        let left = std::fs::read_dir(d.join("store/manifests/o")).unwrap();
        assert_eq!(left.count(), 1, "{fp}");
        get_is(d, &d.join("disk"));
    }
}

/// SIGKILL at any moment: the store always holds the last version that was recorded,
/// whole, and the next put works.
#[test]
fn killed_anywhere() {
    use rand::RngExt;
    let (t, mut m) = setup(24 << 20, 4);
    let d = t.path();
    ok(d, "put");
    let last = d.join("last");
    std::fs::copy(d.join("disk"), &last).unwrap();
    let seq = || State::new(d.join("state.json")).current("o").seq;
    let rounds = std::env::var("KILL_ROUNDS").map_or(12, |s| s.parse().unwrap());
    for _ in 0..rounds {
        fill(&mut m, 12, 1 << 20);
        let before = seq();
        let mut put = command(d, "", "put")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_micros(
            m.rng.random_range(0..60_000),
        ));
        let _ = put.kill();
        put.wait().unwrap();
        if seq() != before {
            std::fs::copy(d.join("disk"), &last).unwrap();
        }
        get_is(d, &last);
        ok(d, "gc");
        ok(d, "put");
        std::fs::copy(d.join("disk"), &last).unwrap();
        get_is(d, &last);
    }
}
