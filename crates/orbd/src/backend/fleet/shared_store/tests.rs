//! The coordinator's side: who may store and fetch what, how long things are kept, and
//! which store it opens. Through real processes: `tests/shared_store.rs`.
use super::*;
use crate::model::*;
use orbd_store::get::GetOptions;
use orbd_store::put::PutOptions;
use pb::store_begin_reply::Reply;
use pb::store_begin_request::What;
use std::path::Path;

const DAY_MS: i64 = 24 * HOUR_MS;

struct T {
    dir: tempfile::TempDir,
    db: Db,
    s: Arc<SharedStore>,
}

fn at(agent: &str) -> Location {
    Location::Fleet {
        backend_id: BackendId::new("fleet"),
        agent_id: AgentId::new(agent.to_owned()),
    }
}

fn snap(key: &str) -> What {
    What::Snapshot(key.into())
}
fn image(key: &str) -> What {
    What::Image(key.into())
}

fn spec(from: Option<&str>) -> OrbSpec {
    let image_ref = "example.invalid/i:latest".to_owned();
    OrbSpec {
        template: SpecTemplate {
            target: ExecutionTarget::Fleet {
                runtime: RuntimeKind::Firecracker,
            },
            resources: Resources::default(),
            requirements: CapabilityRequirements {
                release_compute_when_paused: true,
                nested_kvm: NestedKvmRequirement::NotRequired,
                project_snapshots: SnapshotRequirement::NotRequired,
                arch: Arch::Amd64,
                egress: None,
            },
            pause_policy: PausePolicy::DiskOnly,
        },
        initial_disk: match from {
            Some(key) => InitialDiskSource::ProjectSnapshot {
                snapshot: ProjectSnapshotRef {
                    key: ProjectSnapshotKey(key.into()),
                },
                image_ref,
            },
            None => InitialDiskSource::Image { image_ref },
        },
    }
}

impl T {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("store")).unwrap();
        let db = Db::open(&dir.path().join("db.sqlite")).unwrap();
        let s = Self::coordinator(dir.path(), &db);
        s.open().await.unwrap();
        Self { dir, db, s }
    }

    fn coordinator(dir: &Path, db: &Db) -> Arc<SharedStore> {
        let cfg = StoreConfig {
            url: dir.join("store").display().to_string(),
            key_file: None,
            max_gib: 1,
            images_from: vec!["trusted".into()],
        };
        Arc::new(SharedStore::new(&cfg, dir, db.clone()))
    }

    /// The coordinator restarts.
    async fn restart(&mut self) -> Result<()> {
        self.s = Self::coordinator(self.dir.path(), &self.db);
        self.s.open().await
    }

    async fn sql(&self, q: &'static str) -> usize {
        self.db.call(move |c| Ok(c.execute(q, [])?)).await.unwrap()
    }
    async fn number(&self, q: &'static str) -> i64 {
        self.db
            .call(move |c| Ok(c.query_row(q, [], |r| r.get(0))?))
            .await
            .unwrap()
    }

    /// `agent` has the orb `id`, started from `from`, whose pause published `key`.
    async fn orb(&self, id: &str, agent: &str, from: Option<&str>, key: Option<&str>) {
        let (id, l, spec) = (id.to_owned(), js(&at(agent)), js(&spec(from)));
        let key = key.map(|k| ProjectSnapshotKey(k.into()));
        let action = js(&Action::Pause {
            publish_snapshot: key.clone(),
        });
        let outcome = js(&CommandOutcome {
            result: Ok(ActionResult::Paused { checkpoint: None }),
            observed: OrbState::known(StableOrbState::DiskOnlyStopped {
                reason: String::new(),
            }),
            processes: ProcessDisposition::Lost,
            snapshot: match key {
                Some(key) => SnapshotDisposition::Published {
                    snapshot: ProjectSnapshotRef { key },
                },
                None => SnapshotDisposition::NotRequested,
            },
        });
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO orbs VALUES (?1, 'e', ?1, 'o', ?2, 'd', ?3, 2, '{}', 2, 0, NULL)",
                    params![id, spec, l],
                )?;
                c.execute(
                    "INSERT INTO commands (operation_id, orb_id, generation, action_json,
                         command_digest, status, outcome_json, created_ms, terminal_ms,
                         work_deadline_ms, cleanup_deadline_ms)
                     VALUES ('op-' || ?1, ?1, 2, ?2, 'd', 'terminal', ?3, 0, ?4, 0, 0)",
                    params![id, action, outcome, now_ms()],
                )?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn ask(&self, agent: &str, what: What, put: bool) -> Result<pb::StoreTask, Reason> {
        let r = pb::StoreBeginRequest {
            what: Some(what),
            put,
            meta: "{}".into(),
        };
        let r = self.s.begin(agent, &at(agent), Some(Arch::Amd64), r).await;
        match r.unwrap().reply.unwrap() {
            Reply::Granted(t) => Ok(t),
            Reply::Refused(r) => Err(r.reason()),
        }
    }

    /// Stores a disk with these bytes for a granted task, as an agent does.
    async fn write(&self, t: &pb::StoreTask, content: &[u8]) -> VersionRef {
        let file = self.dir.path().join(format!("disk-{}", t.token));
        std::fs::write(&file, content).unwrap();
        let version = |s: &str| (!s.is_empty()).then(|| de::<VersionRef>(s).unwrap());
        let packs: HashMap<[u8; 16], u64> = t
            .packs
            .iter()
            .map(|p| (p.id[..].try_into().unwrap(), p.bytes))
            .collect();
        let task = orbd_store::put::Task {
            scope: t.scope.clone(),
            keys: keys(&t.scope, &t.key),
            seq: t.seq,
            last: version(&t.version),
            base: version(&t.base).map(|b| {
                let k = keys(&b.scope, &t.base_key);
                (b, k)
            }),
            base_packs: packs.clone(),
            packs,
        };
        let store = self.s.ready().unwrap().store.clone();
        let put = orbd_store::put::put(&store, &task, file, PutOptions::default());
        put.await.unwrap().1
    }

    async fn end(
        &self,
        agent: &str,
        t: &pb::StoreTask,
        v: Option<&VersionRef>,
    ) -> Result<Option<String>, Status> {
        let r = pb::StoreEndRequest {
            token: t.token.clone(),
            version: v.map(js).unwrap_or_default(),
            damaged: false,
        };
        self.s.end(agent, r).await
    }

    async fn store(&self, agent: &str, what: What, content: &[u8]) -> VersionRef {
        let t = self.ask(agent, what, true).await.unwrap();
        let v = self.write(&t, content).await;
        self.end(agent, &t, Some(&v)).await.unwrap();
        v
    }

    async fn read(&self, t: &pb::StoreTask) -> Vec<u8> {
        let dest = self.dir.path().join(format!("read-{}", t.token));
        let v: VersionRef = de(&t.version).unwrap();
        let base = v.base.as_ref().map(|b| keys(&b.scope, &t.base_key));
        let store = self.s.ready().unwrap().store.clone();
        let o = GetOptions::default();
        orbd_store::get::get(&store, &v, &keys(&t.scope, &t.key), base.as_ref(), &dest, o)
            .await
            .unwrap();
        std::fs::read(dest).unwrap()
    }
}

fn keys(scope: &str, key: &[u8]) -> ScopeKeys {
    ScopeKeys::new(scope, key.try_into().unwrap())
}

/// A disk that does not compress; `n` sets the bytes in its middle.
fn disk(n: u8) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut d: Vec<u8> = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()
    })
    .take((4 << 20) / 8)
    .flatten()
    .collect();
    d[2 << 20..(2 << 20) + 1000].fill(n);
    d
}

/// Only the agent that has the orb whose pause published a snapshot stores it, for three
/// days, and only an agent with an orb that starts from it fetches it.
#[tokio::test]
async fn snapshots_go_from_their_publisher_to_the_orbs_that_start_from_them() {
    let t = T::new().await;
    t.orb("1", "a", None, Some("k")).await;
    for (agent, key) in [("b", "k"), ("a", "other")] {
        assert_eq!(t.ask(agent, snap(key), true).await, Err(Reason::NotAllowed));
    }
    let v = t.store("a", snap("k"), &disk(1)).await;
    assert_eq!(t.ask("a", snap("k"), true).await, Err(Reason::Stored));
    assert_eq!(t.s.snapshot_arch("k").await, Some(Arch::Amd64));
    assert_eq!(t.s.snapshot_arch("other").await, None);

    assert_eq!(t.ask("b", snap("k"), false).await, Err(Reason::NotAllowed));
    t.orb("2", "b", Some("k"), None).await;
    let g = t.ask("b", snap("k"), false).await.unwrap();
    assert_eq!(de::<VersionRef>(&g.version).unwrap(), v);
    assert!(t.read(&g).await == disk(1));
    let fetched = t.end("b", &g, None).await.unwrap();
    assert_eq!(fetched.as_deref(), Some("k"));
    // Not once the orb is deleted.
    t.sql("INSERT INTO delete_tombstones VALUES ('e', '2', '2', 0)")
        .await;
    assert_eq!(t.ask("b", snap("k"), false).await, Err(Reason::NotAllowed));

    // Published too long ago.
    t.orb("3", "a", None, Some("late")).await;
    let old = now_ms() - 3 * DAY_MS - 1;
    t.db.call(move |c| Ok(c.execute("UPDATE commands SET terminal_ms = ?1", [old])?))
        .await
        .unwrap();
    assert_eq!(
        t.ask("a", snap("late"), true).await,
        Err(Reason::NotAllowed)
    );
    // But what the agent stored itself is kept for as long as it offers it.
    t.sql("UPDATE shared_versions SET used_ms = 0").await;
    assert_eq!(t.ask("b", snap("k"), true).await, Err(Reason::NotAllowed));
    assert_eq!(t.number("SELECT used_ms FROM shared_versions").await, 0);
    assert_eq!(t.ask("a", snap("k"), true).await, Err(Reason::Stored));
    assert!(t.number("SELECT used_ms FROM shared_versions").await > 0);
}

/// Only what was uploaded for the task is recorded, whatever the agent claims.
#[tokio::test]
async fn a_version_is_recorded_only_if_it_is_there_and_of_this_task() {
    let t = T::new().await;
    t.orb("1", "a", None, Some("k1")).await;
    t.orb("2", "b", None, Some("k2")).await;
    let other = t.store("b", snap("k2"), &disk(2)).await;
    let refused = |r: Result<_, Status>| r.unwrap_err().code() == tonic::Code::FailedPrecondition;

    let g = t.ask("a", snap("k1"), true).await.unwrap();
    assert!(
        refused(t.end("a", &g, Some(&other)).await),
        "another scope's"
    );
    let g = t.ask("a", snap("k1"), true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    let mut wrong = v.clone();
    wrong.disk_size = MAX_DISK + 1;
    assert!(refused(t.end("a", &g, Some(&wrong)).await), "too large");
    let g = t.ask("a", snap("k1"), true).await.unwrap();
    assert!(refused(t.end("a", &g, Some(&v)).await), "an earlier task's");
    let g = t.ask("a", snap("k1"), true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    let packs = t.dir.path().join("store/packs").join(&g.scope);
    for p in std::fs::read_dir(&packs).unwrap() {
        std::fs::remove_file(p.unwrap().path()).unwrap();
    }
    assert!(refused(t.end("a", &g, Some(&v)).await), "without its data");
    assert_eq!(t.s.snapshot_arch("k1").await, None);
    assert_eq!(t.s.snapshot_arch("k2").await, Some(Arch::Amd64));
}

/// An agent has one task to store at a time: a new one ends the one it had when it or
/// its connection died. Tasks outlive the coordinator, and end when nobody uses them.
#[tokio::test]
async fn tasks_are_renewed_replaced_and_run_out() {
    let mut t = T::new().await;
    t.orb("1", "a", None, Some("k")).await;
    let old = t.ask("a", snap("k"), true).await.unwrap();
    let new = t.ask("a", snap("k"), true).await.unwrap();
    assert!(t.s.renew("a", &old.token).await.is_err());
    let v = t.write(&new, &disk(1)).await;
    t.restart().await.unwrap();
    assert!(t.s.renew("b", &new.token).await.is_err());
    // Used, it goes on.
    let near = now_ms() + 1000;
    let q = "UPDATE shared_leases SET expires_ms = ?1";
    t.db.call(move |c| Ok(c.execute(q, [near])?)).await.unwrap();
    t.restart().await.unwrap();
    t.s.renew("a", &new.token).await.unwrap();
    let until = "SELECT expires_ms FROM shared_leases";
    assert!(t.number(until).await > near + LEASE_MS / 2);
    // The answer to the end was lost: the same again.
    t.end("a", &new, Some(&v)).await.unwrap();
    assert!(t.end("a", &new, Some(&v)).await.is_err());
    assert_eq!(t.ask("a", snap("k"), true).await, Err(Reason::Stored));

    t.orb("2", "a", None, Some("k2")).await;
    let g = t.ask("a", snap("k2"), true).await.unwrap();
    t.sql("UPDATE shared_leases SET expires_ms = 1").await;
    t.restart().await.unwrap();
    assert!(t.s.renew("a", &g.token).await.is_err());
}

/// Snapshots made from one another are stored one after another, and share what they have
/// in common; so do an image and the snapshots made from it.
#[tokio::test]
async fn what_belongs_together_is_stored_together() {
    let t = T::new().await;
    let stored = |t: &T| {
        let mut n = 0;
        for scope in std::fs::read_dir(t.dir.path().join("store/packs")).unwrap() {
            for p in std::fs::read_dir(scope.unwrap().path()).unwrap() {
                n += p.unwrap().metadata().unwrap().len();
            }
        }
        n
    };
    let i = t.store("trusted", image("img"), &disk(0)).await;
    let first = stored(&t);
    t.orb("1", "a", None, Some("k1")).await;
    let v1 = t.store("a", snap("k1"), &disk(1)).await;
    assert_eq!(v1.base.as_deref(), Some(&i));
    assert_ne!(v1.scope, i.scope);
    t.orb("2", "b", Some("k1"), Some("k2")).await;
    t.orb("3", "c", Some("k1"), Some("k3")).await;
    let g = t.ask("b", snap("k2"), true).await.unwrap();
    assert_eq!(g.scope, v1.scope);
    // Another agent waits for its turn in the scope.
    assert_eq!(t.ask("c", snap("k3"), true).await, Err(Reason::Busy));
    let v2 = t.write(&g, &disk(2)).await;
    t.end("b", &g, Some(&v2)).await.unwrap();
    t.store("c", snap("k3"), &disk(3)).await;
    assert!(stored(&t) < first + (1 << 20), "{} of {first}", stored(&t));

    let g = t.ask("b", snap("k1"), false).await.unwrap();
    assert_eq!(g.base_image, "img");
    assert!(t.read(&g).await == disk(1));
}

/// Images come only from the agents the operator listed, and are gone for everyone once
/// their agent is not listed any more. Every agent may fetch them.
#[tokio::test]
async fn images_come_from_listed_agents_only() {
    let mut t = T::new().await;
    assert_eq!(t.ask("a", image("i"), true).await, Err(Reason::NotAllowed));
    assert_eq!(t.ask("a", image("i"), false).await, Err(Reason::Absent));
    t.store("trusted", image("i"), &disk(0)).await;
    t.orb("1", "a", None, Some("k")).await;
    t.store("a", snap("k"), &disk(1)).await;
    let g = t.ask("a", image("i"), false).await.unwrap();
    assert!(t.read(&g).await == disk(0));
    // For its architecture.
    let r = pb::StoreBeginRequest {
        what: Some(image("i")),
        put: false,
        meta: String::new(),
    };
    let arm =
        t.s.begin("m", &at("m"), Some(Arch::Arm64), r)
            .await
            .unwrap();
    assert!(matches!(arm.reply, Some(Reply::Refused(r)) if r.reason() == Reason::Absent));

    let mut cfg = t.s.cfg.clone();
    cfg.images_from = vec!["another".into()];
    t.s = Arc::new(SharedStore::new(&cfg, t.dir.path(), t.db.clone()));
    t.s.open().await.unwrap();
    assert_eq!(t.ask("a", image("i"), false).await, Err(Reason::Absent));
    // What was stored relative to it still reads, and another agent's takes its place.
    t.s.gc(Duration::ZERO).await.unwrap();
    t.orb("2", "b", Some("k"), None).await;
    let g = t.ask("b", snap("k"), false).await.unwrap();
    assert!(t.read(&g).await == disk(1));
    t.store("another", image("i"), &disk(9)).await;
    let g = t.ask("a", image("i"), false).await.unwrap();
    assert!(t.read(&g).await == disk(9));
}

/// What nobody used for three days is deleted, but not what something else refers to;
/// what is deleted leaves nothing behind.
#[tokio::test]
async fn what_nobody_uses_is_deleted() {
    let t = T::new().await;
    t.store("trusted", image("img"), &disk(0)).await;
    t.orb("1", "a", None, Some("k1")).await;
    t.store("a", snap("k1"), &disk(1)).await;
    t.orb("2", "a", Some("k1"), Some("k2")).await;
    t.store("a", snap("k2"), &disk(2)).await;
    t.sql("UPDATE shared_versions SET used_ms = 0 WHERE key <> 'k2'")
        .await;
    t.s.gc(Duration::ZERO).await.unwrap();
    let versions = "SELECT count(*) FROM shared_versions";
    assert_eq!(t.number(versions).await, 2, "k1 gone, k2 and its base kept");
    t.orb("3", "b", Some("k2"), None).await;
    let g = t.ask("b", snap("k2"), false).await.unwrap();
    assert!(t.read(&g).await == disk(2));
    assert!(t.s.used.load(Ordering::Relaxed) > 0);

    t.sql("UPDATE shared_versions SET used_ms = 0").await;
    t.end("b", &g, None).await.unwrap();
    for _ in 0..2 {
        t.s.gc(Duration::ZERO).await.unwrap();
    }
    assert_eq!(t.number(versions).await, 0);
    assert_eq!(t.number("SELECT count(*) FROM shared_scopes").await, 0);
    assert_eq!(t.s.used.load(Ordering::Relaxed), 0);
}

/// Full, or out of reach: nothing is taken, and what is there may still be read.
#[tokio::test]
async fn a_full_store_takes_nothing_more() {
    let t = T::new().await;
    t.orb("1", "a", None, Some("k")).await;
    t.store("a", snap("k"), &disk(1)).await;
    t.s.used.store(1 << 30, Ordering::Relaxed);
    t.orb("2", "b", Some("k"), Some("k2")).await;
    assert_eq!(t.ask("b", snap("k2"), true).await, Err(Reason::Unavailable));
    assert!(t.ask("b", snap("k"), false).await.is_ok());
    t.s.trouble(&anyhow::anyhow!("no answer"));
    assert_eq!(t.ask("b", snap("k"), false).await, Err(Reason::Unavailable));
    assert_eq!(t.s.snapshot_arch("k").await, None);
}

/// Only the store the database knows is used, and only with its key: a folder whose disk
/// is not mounted, another store, or a lost or wrong key leave it off and untouched.
#[tokio::test]
async fn only_the_right_store_is_opened() {
    let mut t = T::new().await;
    t.orb("1", "a", None, Some("k")).await;
    t.store("a", snap("k"), &disk(1)).await;
    let (store, key) = (t.dir.path().join("store"), t.dir.path().join("store.key"));
    let (away, key_away) = (t.dir.path().join("away"), t.dir.path().join("key-away"));
    let error = async |t: &mut T| format!("{:#}", t.restart().await.unwrap_err());
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(&key).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "the key is its owner's");

    std::fs::rename(&store, &away).unwrap();
    assert!(error(&mut t).await.contains("is its disk mounted"));
    std::fs::create_dir(&store).unwrap();
    assert!(error(&mut t).await.contains("is its disk mounted"));
    assert_eq!(std::fs::read_dir(&store).unwrap().count(), 0, "untouched");
    std::fs::remove_dir(&store).unwrap();
    std::fs::rename(&away, &store).unwrap();

    std::fs::rename(&key, &key_away).unwrap();
    assert!(error(&mut t).await.contains("restore it from a backup"));
    assert!(!key.exists(), "no new key for a store that has one");
    secrets::create_key(&key).unwrap();
    assert!(error(&mut t).await.contains("is not this store's key"));
    std::fs::remove_file(&key).unwrap();
    std::fs::rename(&key_away, &key).unwrap();
    t.restart().await.unwrap();
    assert_eq!(t.ask("a", snap("k"), true).await, Err(Reason::Stored));

    // Another store.
    let note = store.join(NOTE);
    let mine = std::fs::read(&note).unwrap();
    let mut n: Note = serde_json::from_slice(&mine).unwrap();
    n.id = "another".into();
    std::fs::write(&note, js(&n)).unwrap();
    assert!(error(&mut t).await.contains("another coordinator database"));
    std::fs::write(&note, &mine).unwrap();

    // A new database: what it does not know is cleared, and stored again.
    t.db = Db::open(&t.dir.path().join("new.sqlite")).unwrap();
    t.restart().await.unwrap();
    assert_eq!(t.s.snapshot_arch("k").await, None);
    t.s.gc(Duration::ZERO).await.unwrap();
    assert_eq!(t.s.used.load(Ordering::Relaxed), 0);

    // Started over, as the message says: a new key.
    std::fs::remove_dir_all(&store).unwrap();
    std::fs::create_dir(&store).unwrap();
    let before = std::fs::read(&key).unwrap();
    std::fs::remove_file(&key).unwrap();
    t.restart().await.unwrap();
    assert_ne!(std::fs::read(&key).unwrap(), before);
    t.orb("1", "a", None, Some("k")).await;
    t.store("a", snap("k"), &disk(1)).await;
}

/// The store is swapped while it is open: gc notices before it deletes anything.
#[tokio::test]
async fn gc_deletes_nothing_from_another_store() {
    let t = T::new().await;
    let file = t.dir.path().join("store/packs/aa");
    std::fs::create_dir_all(&file).unwrap();
    std::fs::write(file.join("00".repeat(16)), b"someone's").unwrap();
    std::fs::write(t.dir.path().join("store").join(NOTE), b"{}").unwrap();
    assert!(t.s.gc(Duration::ZERO).await.is_err());
    assert!(file.join("00".repeat(16)).exists());
    assert!(t.s.ready().is_none(), "off until it is the right one again");
}
