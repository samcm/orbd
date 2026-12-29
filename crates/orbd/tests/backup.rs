//! Backups in an S3-compatible store and restores from it, through real processes. The
//! store is one in this process, or with `ORBD_TEST_S3=url,bucket,region,key,secret` a real
//! one (`orbd-store/tests/stores.sh`): the tests under `real_stores` work with both, each in
//! an empty bucket of its own, `<bucket>-<test>`. Needs `--features failpoints`.
#![cfg(feature = "failpoints")]

mod common;
#[path = "../../orbd-store/tests/s3/mod.rs"]
mod s3;
use common::*;
use orbd::model::OrbId;
use orbd::runtime::fake::{load_orb_state, payload_file};
use orbd_proto::control::v1 as pb;
use orbd_store::manifest::{Pack, Ref};
use orbd_store::remote::Remote;
use orbd_store::s3::Bucket;
use s3::S3;
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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

/// The way to the store.
#[derive(Default)]
struct Line {
    /// Bytes a second towards the store, all connections together; 0: no limit.
    rate: AtomicU64,
    /// Every connection is cut once this many bytes went to the store over it; 0: never.
    cut_after: AtomicU64,
    cuts: AtomicU64,
    /// Bytes sent to the store.
    sent: AtomicU64,
}

impl Line {
    async fn pass(
        self: Arc<Self>,
        c: impl AsyncRead + AsyncWrite + Send + 'static,
        to: String,
    ) -> std::io::Result<()> {
        let s = TcpStream::connect(to).await?;
        let (mut cr, mut cw) = tokio::io::split(c);
        let (mut sr, mut sw) = s.into_split();
        let back = tokio::spawn(async move { tokio::io::copy(&mut sr, &mut cw).await });
        let (mut buf, mut n) = (vec![0; 16 << 10], 0);
        loop {
            let len = cr.read(&mut buf).await?;
            if len == 0 {
                break;
            }
            let rate = self.rate.load(SeqCst);
            if rate > 0 {
                // About as many connections send at once.
                tokio::time::sleep(Duration::from_secs_f64(5.0 * len as f64 / rate as f64)).await;
            }
            sw.write_all(&buf[..len]).await?;
            self.sent.fetch_add(len as u64, SeqCst);
            n += len as u64;
            let most = self.cut_after.load(SeqCst);
            if most > 0 && n >= most {
                self.cuts.fetch_add(1, SeqCst);
                back.abort();
                return Ok(());
            }
        }
        drop(sw);
        let _ = back.await;
        Ok(())
    }
}

impl Store {
    /// Puts a line between everyone and the store.
    fn line(&mut self) -> Arc<Line> {
        self.line_with(None)
    }

    /// The same, which speaks TLS. Returns its authority's certificate.
    fn private_ca(&mut self) -> String {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
        let (ca_key, key) = (KeyPair::generate().unwrap(), KeyPair::generate().unwrap());
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let pem = ca.self_signed(&ca_key).unwrap().pem();
        let leaf = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let leaf = leaf.signed_by(&key, &Issuer::new(ca, ca_key)).unwrap();
        #[allow(deprecated)] // as `orbd::pki::crypto_provider`
        let ring = Arc::new(rustls::crypto::ring::default_provider());
        let tls = rustls::ServerConfig::builder_with_provider(ring)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap();
        self.line_with(Some(tokio_rustls::TlsAcceptor::from(Arc::new(tls))));
        self.settings[0] = self.settings[0].replace("http://127.0.0.1", "https://localhost");
        pem
    }

    fn line_with(&mut self, tls: Option<tokio_rustls::TlsAcceptor>) -> Arc<Line> {
        let (line, to) = (Arc::new(Line::default()), self.settings[0].clone());
        let to = to.strip_prefix("http://").unwrap().to_owned();
        let l = self.rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        self.settings[0] = format!("http://{}", l.local_addr().unwrap());
        let line2 = line.clone();
        self.rt.spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let (line, to, tls) = (line2.clone(), to.clone(), tls.clone());
                tokio::spawn(async move {
                    match tls {
                        Some(t) => line.pass(t.accept(c).await?, to).await,
                        None => line.pass(c, to).await,
                    }
                });
            }
        });
        line
    }

    fn remote(&self) -> Remote<Bucket> {
        let [url, bucket, region, id, secret] = &self.settings[..] else {
            panic!("five settings");
        };
        let b = Bucket::new(url, bucket, region, id, secret.clone().into()).unwrap();
        Remote::new(b, 0, LONG, "").unwrap()
    }

    /// Opens every record, as a new coordinator would: each names only objects that are
    /// there, whole. Returns the names of the records.
    fn check(&self, c: &Cluster) -> Vec<String> {
        let key = std::fs::read_to_string(c.root().join("coordinator/backup.key")).unwrap();
        let key: [u8; 32] = hex::decode(key.trim()).unwrap().try_into().unwrap();
        let remote = self.remote();
        self.rt.block_on(async {
            let records = remote.list("records/").await.unwrap();
            // After the records: what a record names was there before it.
            let there: BTreeMap<_, _> = remote.list("data/").await.unwrap().into_iter().collect();
            for (name, _) in &records {
                let sealed = remote.read(name, 16 << 20).await.unwrap();
                let plain = orbd_store::crypto::open_record(&key, name, &sealed).unwrap();
                if !(name.ends_with("-full") || name.ends_with("-part")) {
                    continue;
                }
                let v: serde_json::Value = serde_json::from_slice(&plain).unwrap();
                assert_eq!(v["complete"], name.ends_with("-full"));
                let scope = v["scope"].as_str().unwrap();
                let manifest: Ref = serde_json::from_value(v["manifest"].clone()).unwrap();
                let packs: Vec<Pack> = serde_json::from_value(v["packs"].clone()).unwrap();
                assert_eq!(there.get(&manifest.name(scope)), Some(&manifest.bytes));
                for p in &packs {
                    assert_eq!(there.get(&p.name(scope)), Some(&p.len), "{name}");
                }
            }
            records.into_iter().map(|(n, _)| n).collect()
        })
    }

    /// `test`: the end of its bucket's name in a real store.
    fn new(test: &str) -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        if let Ok(at) = std::env::var("ORBD_TEST_S3") {
            let mut settings: Vec<_> = at.split(',').map(str::to_owned).collect();
            settings[1] += &format!("-{test}");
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
    asleep_with(store, agents, mib, "")
}
/// `extra`: more lines of `backup:`.
fn asleep_with(store: &Store, agents: &[&str], mib: u64, extra: &str) -> Cluster {
    let mut c = Cluster::new(agents, 4);
    c.start_coordinator("");
    c.start_agent(A, "");
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    make_disk(&disk(&c, A), mib);
    c.kill_coordinator();
    store.configure(&c, extra);
    c.start_coordinator("");
    for a in agents.iter().filter(|a| **a != A) {
        c.start_agent(a, "");
    }
    c.wait_connected(agents.len());
    c
}

/// 20 MiB of new data in place of old, other for each `n`.
fn change_disk(path: &Path, n: u64) {
    let f = std::fs::File::options().write(true).open(path).unwrap();
    let mut x = 0xdead_beef_cafe_f00d_u64 ^ (n + 1);
    for i in 0..20 {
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
}

/// The agent's host is gone for good.
fn lose(c: &mut Cluster, agent: &str) {
    c.kill_agent(agent);
    let removed = c.admin(&["agent", "remove", agent, "--force"]);
    assert_ok(&removed, "agent remove");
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

mod real_stores {
    use super::*;

    #[test]
    fn a_lost_host() {
        let store = Store::new("lost-host");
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

        refused(&c.admin(&["agent", "remove", A]), "its last backup is from");
        assert_ok(&c.admin(&["agent", "remove", A, "--force"]), "agent remove");
        let r = restore(&c, &[]);
        assert_ok(&r, "restore");
        for says in ["restored on agent-b", "It was not used after that"] {
            assert!(r.stdout.contains(says), "{}", r.stdout);
        }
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
        let store = Store::new("lost-coordinator");
        let c = asleep(&store, &[A], 12);
        wait_backup(&c);
        let was = std::fs::read(disk(&c, A)).unwrap();
        // It runs when all is lost.
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
        wait_until(LONG, "that it is used, in the store", || {
            store.check(&c).iter().any(|n| n.ends_with("-used"))
        });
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
        refused(&restore(&n, &["--old-host-off"]), "it was used again");
        // Amp was faster, and has a new orb for the thread.
        assert_ok(&n.dispatch("spawn", "amp-1", &[]), "spawn of a new orb");
        let r = restore(&n, &["--old-host-off", "--lose-changes"]);
        refused(&r, "has another orb now");
        assert_ok(&n.dispatch("delete", "amp-1", &[]), "delete");
        let l = n.admin(&["orb", "backups"]);
        assert!(l.stdout.contains("used since"), "{}", l.stdout);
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

    /// The agent and the coordinator die at each step of a backup.
    #[test]
    fn a_backup_and_kills() {
        let store = Store::new("backup-kills");
        let mut c = asleep(&store, &[A, B], 20);
        wait_backup(&c);
        let agent = ["put::after_pack", "put::after_packs", "put::after_manifest"];
        let coordinator = ["ordered", "recorded", "saved"];
        let points = agent.map(|p| (true, p.to_owned())).into_iter();
        let points =
            points.chain(coordinator.map(|p| (false, format!("coordinator::backup::{p}"))));
        for (i, (at_agent, point)) in points.enumerate() {
            eprintln!("{point}");
            let fail = format!("{point}=return");
            assert_ok(&c.dispatch("spawn", "amp-1", &[]), &point);
            change_disk(&disk(&c, A), i as u64);
            match at_agent {
                true => {
                    c.kill_agent(A);
                    c.start_agent(A, &fail);
                    c.wait_connected(2);
                    // The orb stopped with its agent, unless it is told to.
                    assert_ok(&c.dispatch("pause", "amp-1", &[]), &point);
                    c.wait_agent_crash(A, LONG);
                }
                false => {
                    c.kill_coordinator();
                    c.start_coordinator(&fail);
                    c.wait_connected(2);
                    assert_ok(&c.dispatch("pause", "amp-1", &[]), &point);
                    c.wait_coordinator_crash(LONG);
                }
            }
            store.check(&c);
            match at_agent {
                true => c.start_agent(A, ""),
                false => c.start_coordinator(""),
            }
            c.wait_connected(2);
            wait_backup(&c);
            store.check(&c);
        }
        let was = std::fs::read(disk(&c, A)).unwrap();
        lose(&mut c, A);
        assert_ok(&restore(&c, &[]), "restore");
        assert!(std::fs::read(disk(&c, B)).unwrap() == was, "the same disk");
    }

    /// A slow line that is cut again and again: backups and restores get there all the same, and
    /// a wake waits for neither.
    #[test]
    fn a_bad_line() {
        let mut store = Store::new("bad-line");
        let line = store.line();
        let mut c = asleep(&store, &[A, B], 2);
        wait_backup(&c);

        // 40 MiB at 4 MB/s.
        line.rate.store(4_000_000, SeqCst);
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
        make_disk(&disk(&c, A), 40);
        let before = line.sent.load(SeqCst);
        assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
        wait_until(LONG, "some of it sent", || {
            line.sent.load(SeqCst) > before + 5 * MIB
        });
        let t = Instant::now();
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn during a backup");
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        assert_eq!(info(&c)["backup_current"], false);

        // Every connection is good for one pack and a half.
        line.rate.store(0, SeqCst);
        line.cut_after.store(24 * MIB, SeqCst);
        make_disk(&disk(&c, A), 41);
        let cuts = line.cuts.load(SeqCst);
        assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
        wait_backup(&c);
        store.check(&c);
        // And one that is cut within the first pack, until it is not.
        line.cut_after.store(3 * MIB, SeqCst);
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
        change_disk(&disk(&c, A), 9);
        assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
        wait_until(LONG, "cuts", || line.cuts.load(SeqCst) > cuts + 3);
        assert_eq!(info(&c)["backup_current"], false);
        line.cut_after.store(24 * MIB, SeqCst);
        wait_backup(&c);
        store.check(&c);

        let was = std::fs::read(disk(&c, A)).unwrap();
        lose(&mut c, A);
        assert_ok(&restore(&c, &[]), "restore over a bad line");
        assert!(std::fs::read(disk(&c, B)).unwrap() == was, "the same disk");
    }
}

/// A wake neither waits for a backup nor for the store; what was sent by then is not sent
/// again.
#[test]
fn a_wake_goes_first() {
    let store = Store::new("");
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

/// Whatever dies in a restore, the orb is restored whole or not at all, and the next try
/// brings it.
#[test]
fn a_restore_and_kills() {
    let agent = [
        "get::during_download",
        "get::after_sync",
        "agent::move::received",
        "agent::move::staged",
        "agent::move::published",
        "agent::move::activated",
    ];
    let coordinator = [
        "coordinator::restore::begun",
        "coordinator::move::staged",
        "coordinator::move::committed",
        "coordinator::move::activated",
    ];
    let points: Vec<_> = agent
        .map(|p| (true, p))
        .into_iter()
        .chain(coordinator.map(|p| (false, p)))
        .collect();
    let next = AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                while let Some(p) = points.get(next.fetch_add(1, SeqCst) as usize) {
                    restore_and_kill(p.0, p.1);
                }
            });
        }
    });
}

fn restore_and_kill(at_agent: bool, point: &str) {
    let store = Store::new("");
    let mut c = asleep(&store, &[A, B], 6);
    wait_backup(&c);
    let (id, was) = (c.orb_id("amp-1"), std::fs::read(disk(&c, A)).unwrap());
    lose(&mut c, A);
    let fail = format!("{point}=return");
    match at_agent {
        true => {
            c.kill_agent(B);
            c.start_agent(B, &fail);
        }
        false => {
            c.kill_coordinator();
            c.start_coordinator(&fail);
        }
    }
    c.wait_connected(1);
    if !at_agent {
        wait_until(LONG, "the store open", || {
            !c.admin(&["status"])
                .stdout
                .contains("orbs are not backed up")
        });
    }
    let first = std::process::Command::new(env!("CARGO_BIN_EXE_orbd"))
        .args(["orb", "restore", "amp-1", "--to", B, "--config"])
        .arg(c.root().join("coordinator.yaml"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    let mut first = first.unwrap();
    match at_agent {
        true => c.wait_agent_crash(B, LONG),
        false => c.wait_coordinator_crash(LONG),
    }
    match at_agent {
        true => c.start_agent(B, ""),
        false => c.start_coordinator(""),
    }
    c.wait_connected(1);
    let mut said = String::new();
    wait_until(LONG * 2, &format!("[{point}] the orb on agent-b"), || {
        if let Ok(Some(_)) = first.try_wait()
            && info(&c)["agent_id"] != B
        {
            said = restore(&c, &[]).stderr;
        }
        info(&c)["agent_id"] == B && has_orb(&c, B, id)
    });
    eprintln!("[{point}] {said}");
    let _ = first.kill();
    let _ = first.wait();
    assert!(
        std::fs::read(disk(&c, B)).unwrap() == was,
        "[{point}] the same disk"
    );
    wait_until(LONG, &format!("[{point}] a wake"), || {
        c.dispatch("spawn", "amp-1", &[]).code == 0
    });
    let left = std::fs::read_dir(state_dir(&c, B).join("moves"));
    assert_eq!(left.map_or(0, |d| d.count()), 0, "[{point}] left behind");
}

/// Agents could write what they like: no backups there, and nothing else suffers.
#[test]
fn a_store_that_checks_nothing() {
    let store = Store::new("");
    let s = store.fake.as_ref().unwrap();
    s.with(|s| (s.ignores_md5, s.ignores_sha256) = (true, true));
    let c = asleep(&store, &[A], 2);
    wait_until(LONG, "the reason in the status", || {
        let status = c.admin(&["status"]).stdout;
        status.contains("orbs are not backed up")
    });
    std::thread::sleep(Duration::from_secs(4));
    assert!(s.names("data/").is_empty() && s.names("records/").is_empty());
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    refused(&restore(&c, &[]), "the store is not open");
}

/// Deleted here, and for a coordinator that has only the bucket and the key.
#[test]
fn a_deleted_orb() {
    let store = Store::new("");
    let mut c = asleep(&store, &[A, B], 3);
    wait_backup(&c);
    let (id, was) = (c.orb_id("amp-1"), std::fs::read(disk(&c, A)).unwrap());
    assert_ok(&c.dispatch("delete", "amp-1", &[]), "delete");
    wait_until(LONG, "that it is deleted, in the store", || {
        store.check(&c).iter().any(|n| n.ends_with("-deleted"))
    });
    c.kill_coordinator();
    let mut n = Cluster::new(&[B], 4);
    store.configure(&n, "");
    std::fs::create_dir_all(n.root().join("coordinator")).unwrap();
    let key = "coordinator/backup.key";
    std::fs::copy(c.root().join(key), n.root().join(key)).unwrap();
    n.start_coordinator("");
    n.start_agent(B, "");
    n.wait_connected(1);
    wait_until(LONG, "the backup in the list", || {
        let l = n.admin(&["orb", "backups"]).stdout;
        l.contains("amp-1") && l.contains("deleted")
    });
    refused(
        &restore(&n, &["--old-host-off", "--lose-changes"]),
        "--deleted",
    );
    drop(n);

    c.start_coordinator("");
    c.wait_connected(2);
    wait_until(LONG, "the store open", || {
        c.admin(&["orb", "backups"]).stdout.contains("deleted")
    });
    refused(&restore(&c, &[]), "was deleted");
    assert_ok(&restore(&c, &["--deleted"]), "restore");
    assert_eq!(c.orb_id("amp-1"), id);
    assert!(std::fs::read(disk(&c, B)).unwrap() == was, "the same disk");
    assert_ok(
        &c.dispatch("spawn", "amp-1", &[]),
        "spawn after the restore",
    );
    assert!(!has_orb(&c, A, id));
    assert_ok(
        &c.dispatch("pause", "amp-1", &[]),
        "pause after the restore",
    );
    wait_backup(&c);
    assert_ok(&c.dispatch("delete", "amp-1", &[]), "delete again");
}

/// A move is followed by a record that names the orb's new agent; a record that cannot be
/// read is shown, and followed by one that can.
#[test]
fn records_that_do_not_fit() {
    let store = Store::new("");
    let mut c = asleep(&store, &[A, B], 3);
    wait_backup(&c);
    let stored = store.fake.as_ref().unwrap().names("data/").len();
    assert_ok(&c.admin(&["orb", "move", "amp-1", "--to", B]), "move");
    wait_until(LONG, "a second record", || {
        info(&c)["backup_current"] == true && store.check(&c).len() == 2
    });
    let l = c.admin(&["orb", "backups"]).stdout;
    assert!(l.contains("on agent-b"), "{l}");
    // Built on what the other agent stored: no more than a manifest is new.
    let s = store.fake.as_ref().unwrap();
    assert_eq!(s.names("data/").len(), stored + 1);

    c.kill_coordinator();
    s.with(|s| {
        let name = s.objects.keys().rfind(|n| n.ends_with("-full")).unwrap();
        s.objects
            .insert(name.clone(), b"nonsense".as_slice().into());
    });
    let db = rusqlite::Connection::open(c.root().join("coordinator/coordinator.sqlite"));
    db.unwrap().execute("DELETE FROM backups", []).unwrap();
    c.start_coordinator("");
    c.wait_connected(2);
    wait_until(LONG, "a third record", || {
        info(&c)["backup_current"] == true
    });
    let status = c.admin(&["status"]).stdout;
    assert!(status.contains("1 records in the backup store"), "{status}");
    let names = s.names("records/");
    assert!(names.last().unwrap().contains("/0000000003-"), "{names:?}");
}

/// An agent gets requests signed for its own backup only, and records only that.
#[test]
fn agents_that_ask_for_more() {
    use orbd_proto::control::v1::agent_control_client::AgentControlClient;
    use tonic::Code;
    use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};
    let store = Store::new("");
    let s = store.fake.as_ref().unwrap();
    s.with(|s| s.slow_put = Duration::from_millis(1500));
    let c = asleep(&store, &[A, B], 60);
    wait_until(LONG, "a first pack", || !s.names("data/").is_empty());
    let first = s.names("data/")[0].clone();
    let [_, scope, task, _] = first.split('/').collect::<Vec<_>>()[..] else {
        panic!("{first}");
    };
    let connect = |agent: &str| {
        let pki =
            |a: &str, f: &str| std::fs::read(state_dir(&c, a).join("identity").join(f)).unwrap();
        let tls = ClientTlsConfig::new()
            .domain_name("localhost")
            .ca_certificate(Certificate::from_pem(pki(agent, "ca.pem")))
            .identity(Identity::from_pem(
                pki(agent, "agent.pem"),
                pki(agent, "agent.key"),
            ));
        let to = Channel::from_shared(format!("https://127.0.0.1:{}", c.control_port())).unwrap();
        let channel = store
            .rt
            .block_on(to.tls_config(tls).unwrap().connect())
            .unwrap();
        AgentControlClient::new(channel)
    };
    let (mut a, mut b) = (connect(A), connect(B));
    let sign = |name: String, put: bool| pb::SignObjectRequest {
        id: task.into(),
        name,
        store: put.then(|| pb::ObjectDigests {
            length: 1,
            md5: vec![0; 16],
            sha256: vec![0; 32],
        }),
    };
    let new = format!("data/{scope}/{task}/{}", "0".repeat(32));
    let ask = |a: &mut AgentControlClient<Channel>, r| store.rt.block_on(a.sign_object(r));
    assert!(ask(&mut a, sign(new.clone(), true)).is_ok(), "its own");
    // Not its backup.
    let e = ask(&mut b, sign(new.clone(), true)).unwrap_err();
    assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
    let other = "0".repeat(32);
    for (name, put) in [
        ("orbd.json".to_owned(), true),
        ("orbd.json".to_owned(), false),
        (format!("records/{scope}/0000000009-{other}-full"), true),
        (format!("data/{scope}/{other}/{other}"), true),
        (format!("data/orb-{other}/{task}/{other}"), true),
        (format!("data/{scope}/{task}/../{other}"), true),
        (format!("data/{scope}/{task}/{other}/x"), true),
        (new, false),
        (first.clone(), false),
    ] {
        let e = ask(&mut a, sign(name.clone(), put)).unwrap_err();
        assert_eq!(e.code(), Code::PermissionDenied, "{name}: {e}");
    }
    // Records of what is not there, or not its own.
    let save = |id: &str| {
        let m = serde_json::json!({"task": id, "id": other, "bytes": 5, "hash": "x"});
        pb::SaveBackupRequest {
            task_id: task.into(),
            complete: true,
            manifest: m.to_string(),
            packs: "[]".into(),
            disk_bytes: 1,
            used_bytes: 1,
            synced: true,
        }
    };
    for (who, id) in [(&a, task), (&a, other.as_str()), (&b, task)] {
        let mut who = who.clone();
        let e = store.rt.block_on(who.save_backup(save(id))).unwrap_err();
        let refused = [Code::InvalidArgument, Code::FailedPrecondition];
        assert!(refused.contains(&e.code()), "{e}");
    }
    assert!(s.names("records/").is_empty());
    s.with(|s| s.slow_put = Duration::ZERO);
    wait_backup(&c);
    store.check(&c);
}

/// Orbs of several agents are backed up at the same time, each on with its own after the
/// coordinator died.
#[test]
fn several_at_once() {
    let store = Store::new("");
    let mut c = asleep(&store, &[A, B], 40);
    wait_backup(&c);
    let s = store.fake.as_ref().unwrap();
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    make_disk(&disk(&c, A), 41);
    // The second one on the other agent, wherever it was put.
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "spawn");
    let id = c.orb_id("amp-2");
    if has_orb(&c, A, id) {
        assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause");
        assert_ok(&c.admin(&["orb", "move", "amp-2", "--to", B]), "move");
        assert_ok(&c.dispatch("spawn", "amp-2", &[]), "spawn");
    }
    let other = payload_file(&state_dir(&c, B), id);
    make_disk(&other, 60);
    let before = s.names("data/").len();
    s.with(|s| s.slow_put = Duration::from_millis(1500));
    for orb in ["amp-1", "amp-2"] {
        assert_ok(&c.dispatch("pause", orb, &[]), "pause");
    }
    let tasks = || {
        let sealed = rusqlite::Connection::open(c.root().join("coordinator/coordinator.sqlite"));
        let count = "SELECT count(*) FROM backup_tasks";
        sealed
            .unwrap()
            .query_row(count, [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    wait_until(LONG, "two backups under way", || {
        tasks() == 2 && s.names("data/").len() > before
    });
    c.kill_coordinator();
    c.start_coordinator("");
    c.wait_connected(2);
    s.with(|s| s.slow_put = Duration::ZERO);
    wait_until(LONG, "both current", || {
        let l = c.admin(&["orb", "list", "--json"]).stdout;
        l.matches("\"backup_current\": true").count() == 2
    });
    store.check(&c);
    // In one go each: nothing was begun anew.
    let of = |scope: &str| {
        let names = s.names(&format!("data/{scope}/"));
        let tasks: std::collections::BTreeSet<_> = names
            .iter()
            .map(|n| n.split('/').nth(2).unwrap().to_owned())
            .collect();
        tasks.len()
    };
    assert_eq!(of(&format!("orb-{}", c.orb_id("amp-1"))), 2);
    assert!(of(&format!("orb-{id}")) <= 2);
}

/// `https` with an authority of one's own: agents need nothing set for it. Without
/// `ca_file` there are no backups, and the status says why.
#[test]
fn a_private_ca() {
    let mut store = Store::new("");
    let pem = store.private_ca();
    let file = store.rt.block_on(async { tempfile::tempdir() }).unwrap();
    let ca = file.path().join("ca.pem");
    std::fs::write(&ca, pem).unwrap();
    let c = asleep(&store, &[A], 2);
    wait_until(LONG, "the reason in the status", || {
        c.admin(&["status"]).stdout.contains("certificate")
    });
    drop(c);

    let extra = format!("  ca_file: {}\n", ca.display());
    let mut c = asleep_with(&store, &[A, B], 2, &extra);
    wait_backup(&c);
    let was = std::fs::read(disk(&c, A)).unwrap();
    lose(&mut c, A);
    assert_ok(&restore(&c, &[]), "restore");
    assert!(std::fs::read(disk(&c, B)).unwrap() == was, "the same disk");
}

/// The limit of moves is not the store's, which has its own.
#[test]
fn limits() {
    let store = Store::new("");
    let mut c = asleep_with(&store, &[A], 40, "  upload_mbit: 80\n");
    c.start_agent_with(B, "", &[("ORBD_MOVE_MIB_S", "1")]);
    c.wait_connected(2);
    wait_backup(&c);
    let log = std::fs::read_to_string(c.root().join("agent-agent-a.log")).unwrap();
    let secs = log
        .split("orb backed up")
        .nth(1)
        .and_then(|l| l.split("secs=").nth(1));
    let secs: u64 = secs
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(secs >= 3, "40 MiB at 10 MB/s took {secs} s");
    lose(&mut c, A);
    let t = Instant::now();
    assert_ok(&restore(&c, &[]), "restore");
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
}
