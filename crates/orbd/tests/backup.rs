//! Backups in an S3-compatible store and restores from it, through real processes. The
//! store is one in this process, or with `ORBD_TEST_S3=url,bucket,region,key,secret` a real
//! one, whose bucket must be empty; then run one test. Needs `--features failpoints`.
#![cfg(feature = "failpoints")]

mod common;
#[path = "../../orbd-store/tests/s3/mod.rs"]
mod s3;
use common::*;
use orbd::model::OrbId;
use orbd::runtime::fake::{load_orb_state, payload_file};
use s3::S3;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

const A: &str = "agent-a";
const B: &str = "agent-b";
const MIB: u64 = 1 << 20;
/// In the disk: nothing in the store may show it.
const SECRET: &[u8] = b"content-that-must-never-be-readable";
const DISK: u64 = 128 * MIB;
const LONG: Duration = Duration::from_secs(60);

struct Store {
    rt: tokio::runtime::Runtime,
    fake: Option<S3>,
    settings: Vec<String>,
}

impl Store {
    fn new() -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        if let Ok(at) = std::env::var("ORBD_TEST_S3") {
            let settings = at.split(',').map(str::to_owned).collect();
            return Self {
                rt,
                fake: None,
                settings,
            };
        }
        let s = rt.block_on(S3::start());
        let settings = [&s.url, "bucket", "us-east-1", "id", "secret"];
        Self {
            settings: settings.map(str::to_owned).to_vec(),
            fake: Some(s),
            rt,
        }
    }

    /// Has the coordinator back up here from its next start on.
    fn configure(&self, c: &Cluster, extra: &str) {
        let [url, bucket, region, id, secret] = &self.settings[..] else {
            panic!("five settings");
        };
        let file = c.root().join("s3-secret");
        std::fs::write(&file, secret).unwrap();
        let path = c.root().join("coordinator.yaml");
        let yaml = std::fs::read_to_string(&path).unwrap();
        let backup = format!(
            "backup:\n  endpoint: {url}\n  bucket: {bucket}\n  region: {region}\n  \
             access_key_id: {id}\n  secret_access_key_file: {}\n  after_secs: 1\n{extra}",
            file.display()
        );
        std::fs::write(&path, format!("{yaml}{backup}")).unwrap();
    }
}

fn state_dir(c: &Cluster, agent: &str) -> PathBuf {
    c.root().join("agents").join(agent).join("state")
}

fn disk(c: &Cluster, agent: &str) -> PathBuf {
    payload_file(&state_dir(c, agent), c.orb_id("amp-1"))
}

/// A sparse disk with `mib` of data that does not compress.
fn make_disk(path: &Path, mib: u64) {
    let f = std::fs::File::create(path).unwrap();
    f.set_len(DISK).unwrap();
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    for i in 0..mib {
        let block: Vec<u8> = (0..MIB / 8)
            .flat_map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_le_bytes()
            })
            .collect();
        f.write_all_at(&block, (i * 3 + 1) * MIB).unwrap();
    }
    f.write_all_at(SECRET, DISK - SECRET.len() as u64).unwrap();
}

/// The orb `amp-1` asleep on agent-a with a disk, backups on; no backup of it yet, perhaps.
fn asleep(store: &Store, agents: &[&str], mib: u64) -> Cluster {
    let mut c = Cluster::new(agents, 4);
    c.start_coordinator("");
    c.start_agent(A, "");
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    make_disk(&disk(&c, A), mib);
    c.kill_coordinator();
    store.configure(&c, "");
    c.start_coordinator("");
    for a in agents.iter().filter(|a| **a != A) {
        c.start_agent(a, "");
    }
    c.wait_connected(agents.len());
    c
}

fn info(c: &Cluster) -> serde_json::Value {
    let l = c.admin(&["orb", "list", "--json"]);
    assert_ok(&l, "orb list");
    let v: serde_json::Value = serde_json::from_str(&l.stdout).unwrap();
    v["orbs"][0].clone()
}

fn wait_backup(c: &Cluster) {
    wait_until(LONG, "a current backup", || {
        info(c)["backup_current"] == true
    });
}

fn restore(c: &Cluster, extra: &[&str]) -> Job {
    let args = ["orb", "restore", "amp-1", "--to", B];
    c.admin(&[args.as_slice(), extra].concat())
}

#[track_caller]
fn refused(j: &Job, why: &str) {
    assert_ne!(j.code, 0, "{}", j.stdout);
    assert!(j.stderr.contains(why), "{:?} is not in {}", why, j.stderr);
}

fn has_orb(c: &Cluster, agent: &str, id: OrbId) -> bool {
    let s = load_orb_state(&state_dir(c, agent), id).unwrap();
    s.is_some_and(|s| s.disk)
}

#[test]
fn a_lost_host() {
    let store = Store::new();
    let mut c = asleep(&store, &[A, B], 24);
    wait_backup(&c);

    // Used again: the next backup sends only what changed.
    let first = store.fake.as_ref().map(|s| s.puts("data/"));
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_eq!(info(&c)["backup_current"], false);
    let f = std::fs::File::options().write(true).open(disk(&c, A));
    f.unwrap().write_all_at(b"changed", 100 * MIB).unwrap();
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    wait_backup(&c);
    if let (Some(s), Some(first)) = (&store.fake, first) {
        // A pack and a manifest.
        assert_eq!(s.puts("data/") - first, 2);
        s.with(|s| {
            for (name, data) in &s.objects {
                assert!(!data.windows(SECRET.len()).any(|w| w == SECRET), "{name}");
            }
        });
    }
    let (id, was) = (c.orb_id("amp-1"), std::fs::read(disk(&c, A)).unwrap());

    // Nothing to restore while its agent has it, or may.
    refused(&restore(&c, &[]), "agent-a has the orb");
    c.kill_agent(A);
    c.wait_connected(1);
    refused(&restore(&c, &["--lose-changes"]), "may still be running it");
    assert!(!has_orb(&c, B, id));

    assert_ok(&c.admin(&["agent", "remove", A, "--force"]), "agent remove");
    let r = restore(&c, &[]);
    assert_ok(&r, "restore");
    assert!(r.stdout.contains("restored on agent-b"), "{}", r.stdout);
    assert_eq!(info(&c)["agent_id"], B);
    assert!(std::fs::read(disk(&c, B)).unwrap() == was, "the same disk");
    assert_ok(
        &c.dispatch("spawn", "amp-1", &[]),
        "spawn after the restore",
    );
    assert_ok(
        &c.dispatch("pause", "amp-1", &[]),
        "pause after the restore",
    );
    wait_backup(&c);
}

/// All that is left is the bucket and the key.
#[test]
fn a_lost_coordinator() {
    let store = Store::new();
    let c = asleep(&store, &[A], 12);
    wait_backup(&c);
    let was = std::fs::read(disk(&c, A)).unwrap();
    let key = c.root().join("coordinator/backup.key");

    let mut n = Cluster::new(&[B], 4);
    store.configure(&n, "");
    n.start_coordinator("");
    n.start_agent(B, "");
    n.wait_connected(1);
    // Without the key it says so, and touches nothing.
    let status = || n.admin(&["status"]).stdout;
    wait_until(LONG, "the reason in the status", || {
        status().contains("the key they are encrypted with is not at")
    });
    refused(&restore(&n, &[]), "no orb and no backup is named");
    std::fs::copy(&key, n.root().join("coordinator/backup.key")).unwrap();
    wait_until(LONG, "the backup in the list", || {
        n.admin(&["orb", "backups"]).stdout.contains("amp-1")
    });
    refused(&restore(&n, &[]), "--old-host-off");
    refused(&restore(&n, &["--old-host-off"]), "--lose-changes");
    let r = restore(&n, &["--old-host-off", "--lose-changes"]);
    assert_ok(&r, "restore");
    assert!(std::fs::read(disk(&n, B)).unwrap() == was, "the same disk");
    assert_ok(
        &n.dispatch("spawn", "amp-1", &[]),
        "spawn after the restore",
    );
    drop(c);
    store.rt.shutdown_background();
}

/// A wake neither waits for a backup nor for the store; what was sent by then is not sent
/// again.
#[test]
fn a_wake_goes_first() {
    let store = Store::new();
    let s = store
        .fake
        .as_ref()
        .expect("needs the store of this process");
    s.with(|s| s.slow_put = Duration::from_millis(700));
    let c = asleep(&store, &[A], 40);
    wait_until(LONG, "a first pack", || !s.names("data/").is_empty());
    let began = std::time::Instant::now();
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "{:?}",
        began.elapsed()
    );
    wait_until(LONG, "what was sent, in a record", || {
        s.names("records/").iter().any(|n| n.ends_with("-part"))
    });
    let is = info(&c);
    assert!(is["backup_unix_ms"].is_null(), "incomplete: {is}");
    refused(&restore(&c, &["--lose-changes"]), "has no backup");
    // The store is away: nothing is held up.
    s.with(|s| (s.cut, s.slow_put) = (true, Duration::ZERO));
    let sent = |s: &S3| s.with(|s| s.objects.values().map(|o| o.len() as u64).sum::<u64>());
    let before = sent(s);
    assert_ok(
        &c.dispatch("pause", "amp-1", &[]),
        "pause without the store",
    );
    std::thread::sleep(Duration::from_secs(4));
    assert_ok(
        &c.dispatch("spawn", "amp-1", &[]),
        "spawn without the store",
    );
    assert_ok(
        &c.dispatch("pause", "amp-1", &[]),
        "pause without the store",
    );
    s.with(|s| s.cut = false);
    wait_until(LONG * 2, "a current backup", || {
        info(&c)["backup_current"] == true
    });
    assert!(sent(s) < 42 * MIB, "{before}, then {}", sent(s));
}
