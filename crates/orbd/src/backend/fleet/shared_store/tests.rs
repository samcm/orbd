//! The coordinator's side: who may store and fetch what, how long things are kept, and
//! which store it opens. Through real processes: `tests/shared_store.rs`.
use super::*;
use crate::coordinator::store;
use crate::model::*;
use futures::StreamExt as _;
use orbd_store::get::GetOptions;
use orbd_store::put::PutOptions;
use pb::store_begin_reply::Reply;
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

fn orb_id(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn spec(from: Option<&str>) -> OrbSpec {
    let image_ref = "example.invalid/i:latest".to_owned();
    OrbSpec {
        template: SpecTemplate {
            target: ExecutionTarget::Fleet {
                runtime: RuntimeKind::Firecracker,
            },
            resources: Resources {
                disk_bytes: 4 << 20,
                ..Default::default()
            },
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
        let t = Self { dir, db, s };
        t.up().await.unwrap();
        t
    }

    /// What the coordinator does first with a store.
    async fn up(&self) -> Result<()> {
        self.s.revive().await;
        let problem = lock(&self.s.problem).clone();
        problem.map_or(Ok(()), |p| Err(anyhow::anyhow!(p)))?;
        self.gc().await
    }
    async fn gc(&self) -> Result<()> {
        let open = lock(&self.s.open).clone().unwrap();
        self.s.gc(&open, Duration::ZERO).await
    }
    fn store_dir(&self) -> PathBuf {
        self.dir.path().join("store")
    }
    /// The scope's packs or manifests, oldest first.
    fn files(&self, dir: &str, scope: &str) -> Vec<PathBuf> {
        let all = std::fs::read_dir(self.store_dir().join(dir).join(scope)).unwrap();
        let mut all: Vec<_> = all.map(|e| e.unwrap().path()).collect();
        all.sort_by_key(|p| p.metadata().unwrap().modified().unwrap());
        all
    }

    fn coordinator(dir: &Path, db: &Db) -> Arc<SharedStore> {
        let cfg = StoreConfig {
            url: dir.join("store").display().to_string(),
            key_file: None,
            max_gib: 1,
        };
        Arc::new(SharedStore::new(&cfg, dir, db.clone()))
    }

    /// The coordinator restarts.
    async fn restart(&mut self) -> Result<()> {
        self.s = Self::coordinator(self.dir.path(), &self.db);
        self.up().await
    }

    /// The same with another setting, and nothing counted yet.
    async fn up_with(&mut self, set: impl FnOnce(&mut SharedStore)) {
        let mut s = SharedStore::new(&self.s.cfg, self.dir.path(), self.db.clone());
        set(&mut s);
        self.s = Arc::new(s);
        self.s.revive().await;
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
    async fn orb(&self, id: u32, agent: &str, from: Option<&str>, key: Option<&str>) {
        let (l, spec) = (js(&at(agent)), js(&spec(from)));
        let uuid = orb_id(id);
        let key = key.map(|k| ProjectSnapshotKey(k.into()));
        let action = js(&Action::Pause {
            publish_snapshot: key.clone(),
        });
        let outcome = CommandOutcome {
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
        };
        let key = CommandKey {
            operation_id: OperationId::parse(&uuid).unwrap(),
            orb_id: OrbId::parse(&uuid).unwrap(),
            generation: 2,
        };
        let observed = js(&VersionedObservation {
            state: OrbState::known(StableOrbState::DiskOnlyStopped {
                reason: String::new(),
            }),
            generation: 1,
            observed_at_unix_ms: 0,
        });
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO orbs VALUES (?1, 'e', ?1, 'o', ?2, 'd', ?3, 2, ?4, 1, 0, NULL)",
                    params![uuid, spec, l, observed],
                )?;
                c.execute(
                    "INSERT INTO commands (operation_id, orb_id, generation, action_json,
                         command_digest, status, created_ms, work_deadline_ms, cleanup_deadline_ms)
                     VALUES (?1, ?1, 2, ?2, 'd', 'accepted', 0, 0, 0)",
                    params![uuid, action],
                )?;
                let done = store::apply_completion(c, key, &outcome, unix_ms_now())?;
                assert!(matches!(done, store::Applied::Done(_)));
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn ask(&self, agent: &str, key: &str, put: bool) -> Result<pb::StoreTask, Reason> {
        let r = pb::StoreBeginRequest {
            snapshot: key.into(),
            put,
            meta: "{}".into(),
        };
        let r = self.s.begin(agent, &at(agent), r).await;
        match r.unwrap().reply.unwrap() {
            Reply::Granted(t) => Ok(t),
            Reply::Refused(r) => Err(r.reason()),
        }
    }

    /// Stores a disk with these bytes for a granted task, as an agent does.
    async fn write(&self, t: &pb::StoreTask, content: &[u8]) -> VersionRef {
        self.write_to(t, content, self.s.ready().unwrap().store.clone())
            .await
    }
    fn lease_task(&self, t: &pb::StoreTask) -> Task {
        lock(&self.s.leases)[&t.token].task.clone()
    }
    async fn write_to(&self, t: &pb::StoreTask, content: &[u8], store: Store) -> VersionRef {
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
            id: hex::decode(&t.id).unwrap().try_into().unwrap(),
            last: version(&t.version),
            packs,
        };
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
            fetched: !t.version.is_empty() && v.is_none(),
        };
        self.s.end(agent, r).await
    }

    async fn store(&self, agent: &str, key: &str, content: &[u8]) -> VersionRef {
        let t = self.ask(agent, key, true).await.unwrap();
        let v = self.write(&t, content).await;
        self.end(agent, &t, Some(&v)).await.unwrap();
        v
    }

    async fn read(&self, t: &pb::StoreTask) -> Vec<u8> {
        let dest = self.dir.path().join(format!("read-{}", t.token));
        let v: VersionRef = de(&t.version).unwrap();
        let store = self.s.ready().unwrap().store.clone();
        let o = GetOptions::default();
        orbd_store::get::get(&store, &v, &keys(&t.scope, &t.key), &dest, o)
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
    t.orb(1, "a", None, Some("k")).await;
    for (agent, key) in [("b", "k"), ("a", "other")] {
        assert_eq!(t.ask(agent, key, true).await, Err(Reason::NotAllowed));
    }
    let v = t.store("a", "k", &disk(1)).await;
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Stored));
    assert_eq!(t.s.snapshot_arch("k").await, Some(Arch::Amd64));
    assert_eq!(t.s.snapshot_arch("other").await, None);

    assert_eq!(t.ask("b", "k", false).await, Err(Reason::NotAllowed));
    t.orb(2, "b", Some("k"), None).await;
    let g = t.ask("b", "k", false).await.unwrap();
    assert_eq!(de::<VersionRef>(&g.version).unwrap(), v);
    assert!(t.read(&g).await == disk(1));
    let fetched = t.end("b", &g, None).await.unwrap();
    assert_eq!(fetched.as_deref(), Some("k"));
    // Not once the orb is deleted.
    t.sql("INSERT INTO delete_tombstones SELECT 'e', id, id, 0 FROM orbs WHERE location_json LIKE '%\"b\"%'")
        .await;
    assert_eq!(t.ask("b", "k", false).await, Err(Reason::NotAllowed));

    // Published too long ago.
    t.orb(3, "a", None, Some("late")).await;
    let old = now_ms() - 3 * DAY_MS - 1;
    let q = "UPDATE shared_published SET published_ms = ?1";
    t.db.call(move |c| Ok(c.execute(q, [old])?)).await.unwrap();
    assert_eq!(t.ask("a", "late", true).await, Err(Reason::NotAllowed));
    // But what the agent stored itself is kept for as long as it offers it.
    t.sql("UPDATE shared_versions SET used_ms = 0, offered_ms = 0")
        .await;
    let offered = "SELECT offered_ms FROM shared_versions";
    assert_eq!(t.ask("b", "k", true).await, Err(Reason::NotAllowed));
    assert_eq!(t.number(offered).await, 0);
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Stored));
    assert!(t.number(offered).await > 0);
    // Which is not to use it.
    assert_eq!(t.number("SELECT used_ms FROM shared_versions").await, 0);
}

/// Only what was uploaded for the task is recorded, whatever the agent claims.
#[tokio::test]
async fn a_version_is_recorded_only_if_it_is_there_and_of_this_task() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    t.orb(2, "b", None, Some("k2")).await;
    let other = t.store("b", "k2", &disk(2)).await;
    let refused = |r: Result<_, Status>| r.unwrap_err().code() == tonic::Code::FailedPrecondition;

    let g = t.ask("a", "k1", true).await.unwrap();
    assert!(
        refused(t.end("a", &g, Some(&other)).await),
        "another scope's"
    );
    let g = t.ask("a", "k1", true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    let mut wrong = v.clone();
    wrong.disk_size = MAX_DISK + 1;
    assert!(refused(t.end("a", &g, Some(&wrong)).await), "too large");
    let g = t.ask("a", "k1", true).await.unwrap();
    assert!(refused(t.end("a", &g, Some(&v)).await), "an earlier task's");
    let g = t.ask("a", "k1", true).await.unwrap();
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
    t.orb(1, "a", None, Some("k")).await;
    let old = t.ask("a", "k", true).await.unwrap();
    let new = t.ask("a", "k", true).await.unwrap();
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
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Stored));

    t.orb(2, "a", None, Some("k2")).await;
    let g = t.ask("a", "k2", true).await.unwrap();
    t.sql("UPDATE shared_leases SET expires_ms = 1").await;
    t.restart().await.unwrap();
    assert!(t.s.renew("a", &g.token).await.is_err());
}

/// Snapshots made from one another are stored one after another, and share what they have
/// in common; those of another project are apart.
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
    t.orb(1, "a", None, Some("k1")).await;
    let v1 = t.store("a", "k1", &disk(1)).await;
    let first = stored(&t);
    t.orb(2, "b", Some("k1"), Some("k2")).await;
    t.orb(3, "c", Some("k1"), Some("k3")).await;
    let g = t.ask("b", "k2", true).await.unwrap();
    assert_eq!(g.scope, v1.scope);
    // Another agent waits for its turn in the scope.
    assert_eq!(t.ask("c", "k3", true).await, Err(Reason::Busy));
    let v2 = t.write(&g, &disk(2)).await;
    t.end("b", &g, Some(&v2)).await.unwrap();
    t.store("c", "k3", &disk(3)).await;
    assert!(stored(&t) < first + (1 << 20), "{} of {first}", stored(&t));

    let g = t.ask("b", "k1", false).await.unwrap();
    assert!(t.read(&g).await == disk(1));
    t.orb(4, "a", None, Some("k4")).await;
    assert_ne!(t.store("a", "k4", &disk(1)).await.scope, v1.scope);
}

/// What nobody used for three days is deleted, and leaves nothing behind.
#[tokio::test]
async fn what_nobody_uses_is_deleted() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    t.store("a", "k1", &disk(1)).await;
    t.orb(2, "a", Some("k1"), Some("k2")).await;
    t.store("a", "k2", &disk(2)).await;
    t.sql("UPDATE shared_versions SET used_ms = 0, offered_ms = 0 WHERE key <> 'k2'")
        .await;
    t.gc().await.unwrap();
    let versions = "SELECT count(*) FROM shared_versions";
    assert_eq!(t.number(versions).await, 1, "k1 gone, k2 kept");
    t.orb(3, "b", Some("k2"), None).await;
    let g = t.ask("b", "k2", false).await.unwrap();
    assert!(t.read(&g).await == disk(2));
    assert!(t.s.used.load(Ordering::Relaxed) > 0);

    t.sql("UPDATE shared_versions SET used_ms = 0, offered_ms = 0")
        .await;
    t.end("b", &g, None).await.unwrap();
    for _ in 0..2 {
        t.gc().await.unwrap();
    }
    assert_eq!(t.number(versions).await, 0);
    assert_eq!(t.number("SELECT count(*) FROM shared_scopes").await, 0);
    assert_eq!(t.s.used.load(Ordering::Relaxed), 0);
}

/// Full, or out of reach: nothing is taken, and what is there may still be read.
#[tokio::test]
async fn a_full_store_takes_nothing_more() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.s.used.store(1 << 30, Ordering::Relaxed);
    t.orb(2, "b", Some("k"), Some("k2")).await;
    assert_eq!(t.ask("b", "k2", true).await, Err(Reason::Unavailable));
    assert!(t.ask("b", "k", false).await.is_ok());
    t.s.trouble(&anyhow::anyhow!("no answer"));
    assert_eq!(t.ask("b", "k", false).await, Err(Reason::Unavailable));
    assert_eq!(t.s.snapshot_arch("k").await, None);
}

/// Only the store the database knows is used, and only with its key: a folder whose disk
/// is not mounted, another store, or a lost or wrong key leave it off and untouched.
#[tokio::test]
async fn only_the_right_store_is_opened() {
    let mut t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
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
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Stored));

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
    t.gc().await.unwrap();
    assert_eq!(t.s.used.load(Ordering::Relaxed), 0);

    // Started over, as the message says: a new key.
    std::fs::remove_dir_all(&store).unwrap();
    std::fs::create_dir(&store).unwrap();
    let before = std::fs::read(&key).unwrap();
    std::fs::remove_file(&key).unwrap();
    t.restart().await.unwrap();
    assert_ne!(std::fs::read(&key).unwrap(), before);
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
}

/// The store is swapped while it is open: gc notices before it deletes anything.
#[tokio::test]
async fn gc_deletes_nothing_from_another_store() {
    let t = T::new().await;
    let file = t.dir.path().join("store/packs/aa");
    std::fs::create_dir_all(&file).unwrap();
    std::fs::write(file.join("00".repeat(16)), b"someone's").unwrap();
    std::fs::write(t.dir.path().join("store").join(NOTE), b"{}").unwrap();
    assert!(t.gc().await.is_err());
    assert!(file.join("00".repeat(16)).exists());
    assert!(
        lock(&t.s.open).is_none(),
        "off until it is the right one again"
    );
}

fn parts(token: &str, object: &str, data: &[u8]) -> Vec<Result<pb::StorePart, Status>> {
    vec![Ok(pb::StorePart {
        token: token.into(),
        object: object.into(),
        data: data.to_vec(),
    })]
}
/// As small as one can be.
const PACK: [u8; MIN_PACK] = [1; MIN_PACK];
fn pack_name(t: &pb::StoreTask, n: u8) -> String {
    format!("packs/{}/{}", t.scope, hex::encode([n; 16]))
}

/// A snapshot belongs to the agent whose pause published it, wherever its orb went since.
#[tokio::test]
async fn a_moved_orbs_snapshot_stays_its_publishers() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.sql("DROP TRIGGER orbs_location_moves").await;
    let to = js(&at("b"));
    t.db.call(move |c| Ok(c.execute("UPDATE orbs SET location_json = ?1", [to])?))
        .await
        .unwrap();
    assert_eq!(t.ask("b", "k", true).await, Err(Reason::NotAllowed));
    t.store("a", "k", &disk(1)).await;
}

/// An agent stores relative to the snapshot its orb started from, not to whatever was
/// stored last beside it, which it may not read.
#[tokio::test]
async fn a_task_reads_only_what_its_orb_started_from() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    let v1 = t.store("a", "k1", &disk(1)).await;
    t.orb(2, "b", Some("k1"), Some("k2")).await;
    let v2 = t.store("b", "k2", &disk(2)).await;
    t.orb(3, "c", Some("k1"), Some("k3")).await;
    let g = t.ask("c", "k3", true).await.unwrap();
    assert_eq!(de::<VersionRef>(&g.version).unwrap(), v1);
    let (_, lease) = t.s.lease("c", &g.token).await.unwrap();
    assert!(lease.may_read(&v1.object().unwrap()));
    assert!(!lease.may_read(&v2.object().unwrap()));
    let v3 = t.write(&g, &disk(3)).await;
    t.end("c", &g, Some(&v3)).await.unwrap();
    assert_eq!(v3.scope, v1.scope);
}

/// The coordinator chooses the id of a version, so none can pass for another's; and what
/// is forgotten for damage is that version, nothing else.
#[tokio::test]
async fn an_agent_cannot_have_others_versions_forgotten() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    let good = t.store("a", "k1", &disk(1)).await;
    t.orb(2, "evil", None, Some("k2")).await;
    // Whole and sealed as it should be, but under another's id or one of its own choice.
    for id in [good.id.clone(), "07".repeat(16)] {
        let mut g = t.ask("evil", "k2", true).await.unwrap();
        g.id = id;
        let v = t.write(&g, &disk(2)).await;
        assert_eq!(v.id, g.id);
        assert!(t.end("evil", &g, Some(&v)).await.is_err());
    }
    // Nor does the database take one, should two ever have the same.
    let g = t.ask("evil", "k2", true).await.unwrap();
    let v = t.write(&g, &disk(2)).await;
    let mut task = t.s.task("evil", &g.token).await.unwrap().0;
    task.id = good.id.clone();
    let mut twin = v.clone();
    twin.id = good.id.clone();
    let twice = t.db.call(move |c| record(c, &task, &twin, now_ms())).await;
    assert!(twice.unwrap_err().to_string().contains("has this id"));
    t.end("evil", &g, Some(&v)).await.unwrap();

    for p in t.files("packs", &v.scope) {
        std::fs::write(p, b"").unwrap();
    }
    let open = t.s.ready().unwrap();
    assert_eq!(t.s.forget_damaged(&open, &v.scope).await.unwrap(), 1);
    assert_eq!(t.s.snapshot_arch("k2").await, None);
    assert_eq!(t.s.snapshot_arch("k1").await, Some(Arch::Amd64));
}

/// A compromised agent stores garbage where a good chunk should be, under its right id.
/// Another agent's snapshot made from that one relies on it: whoever fetches it gets an
/// error, never wrong bytes, and it is forgotten and can be stored again, whole.
#[tokio::test]
async fn garbage_under_a_good_id_is_never_read_and_goes_away() {
    let t = T::new().await;
    t.orb(1, "evil", None, Some("k1")).await;
    let g = t.ask("evil", "k1", true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    // Its first chunk, sealed anew over other content with the scope's key.
    let k = keys(&g.scope, &g.key);
    let store = t.s.ready().unwrap().store.clone();
    let m = Manifest::load(&store, &k, &v).await.unwrap();
    let (id, loc) = (m.entries[0].id, m.entries[0].loc);
    let pack = &m.packs[loc.pack as usize];
    let path = t.files("packs", &g.scope).into_iter();
    let path = path.max_by_key(|p| p.metadata().unwrap().len()).unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    let mut body = vec![0u8; loc.len as usize - crypto::TAG];
    body[1..].fill(0x66);
    let aad = k.chunk_aad(&pack.id, loc.slot, &id);
    k.pack(&pack.id).seal(loc.slot, &aad, &mut body).unwrap();
    bytes[loc.off as usize..][..body.len()].copy_from_slice(&body);
    std::fs::write(&path, bytes).unwrap();
    t.end("evil", &g, Some(&v)).await.unwrap();

    t.orb(2, "b", Some("k1"), Some("k2")).await;
    t.store("b", "k2", &disk(2)).await;
    t.orb(3, "c", Some("k2"), None).await;
    let g = t.ask("c", "k2", false).await.unwrap();
    let v: VersionRef = de(&g.version).unwrap();
    let dest = t.dir.path().join("out");
    let o = GetOptions::default();
    let got = orbd_store::get::get(&store, &v, &keys(&g.scope, &g.key), &dest, o).await;
    assert!(is_damage(&got.unwrap_err()) && !dest.exists());
    let damaged = pb::StoreEndRequest {
        token: g.token.clone(),
        damaged: true,
        ..Default::default()
    };
    assert_eq!(t.s.end("c", damaged).await.unwrap(), None, "not there");
    for _ in 0..100 {
        if t.s.snapshot_arch("k2").await.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(t.s.snapshot_arch("k1").await, None);
    t.store("b", "k2", &disk(2)).await;
    let g = t.ask("c", "k2", false).await.unwrap();
    assert!(t.read(&g).await == disk(2));
}

/// Nobody gets what a removed agent stored.
#[tokio::test]
async fn a_removed_agents_versions_are_forgotten() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    t.store("a", "k1", &disk(1)).await;
    t.orb(2, "a", None, Some("k2")).await;
    t.store("a", "k2", &disk(2)).await;
    t.orb(3, "b", None, Some("k3")).await;
    t.store("b", "k3", &disk(3)).await;
    let done = t.db.call(|c| {
        let can = crate::coordinator::removal::Abilities::default();
        super::super::registry::remove(c, "a", &at("a"), &can, true)
    });
    done.await.unwrap();
    for (k, there) in [("k1", false), ("k2", false), ("k3", true)] {
        assert_eq!(t.s.snapshot_arch(k).await.is_some(), there, "{k}");
    }
}

/// Full, the store forgets the snapshots that nobody fetched for longest, whoever offers
/// them, and does not take those again while there is little room.
#[tokio::test]
async fn a_full_store_makes_room() {
    let t = T::new().await;
    for (n, k) in [(1, "k1"), (2, "k2"), (3, "k3")] {
        t.orb(n, "a", None, Some(k)).await;
        t.store("a", k, &disk(n as u8)).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    t.gc().await.unwrap();
    let used = t.s.used.load(Ordering::Relaxed);
    assert!(used > 12 << 20, "{used}");
    // k1 is fetched; k2 is only offered.
    t.orb(4, "b", Some("k1"), None).await;
    let g = t.ask("b", "k1", false).await.unwrap();
    t.end("b", &g, None).await.unwrap();
    assert_eq!(t.ask("a", "k2", true).await, Err(Reason::Stored));

    let mut t = t;
    t.up_with(|s| s.max = used - 1).await;
    assert_eq!(
        t.ask("a", "new", true).await,
        Err(Reason::Unavailable),
        "nothing before it is counted"
    );
    t.gc().await.unwrap();
    let there = async |k| t.s.snapshot_arch(k).await.is_some();
    assert!(there("k1").await && !there("k2").await && there("k3").await);
    let left = t.s.used.load(Ordering::Relaxed);
    assert!(left < used * 7 / 10, "{left} of {used}");

    // There is room for it now, but not for long.
    t.s.limit.store(left + (4 << 20), Ordering::Relaxed);
    let again = t.ask("a", "k2", true).await.unwrap();
    t.end("a", &again, None).await.unwrap();
    t.s.limit.store(left + (1 << 20), Ordering::Relaxed);
    assert_eq!(t.ask("a", "k2", true).await, Err(Reason::Unavailable));
    t.orb(5, "a", None, Some("k5")).await;
    assert!(t.ask("a", "k5", true).await.is_ok(), "a later one");
}

/// Whatever happened to a version's objects, that version is forgotten, and neither the
/// others nor the store as a whole suffer.
#[tokio::test]
async fn damage_costs_only_what_is_damaged() {
    type Harm = fn(&Path);
    let harms: [(&str, &str, Harm); 5] = [
        ("manifests", "emptied", |p| std::fs::write(p, b"").unwrap()),
        ("packs", "emptied", |p| std::fs::write(p, b"").unwrap()),
        ("packs", "cut short", |p| {
            let b = std::fs::read(p).unwrap();
            std::fs::write(p, &b[..b.len() - 1]).unwrap();
        }),
        ("packs", "unreadable", |p| {
            // As a bad sector, for root as well.
            let len = p.metadata().unwrap().len();
            std::fs::remove_file(p).unwrap();
            std::fs::create_dir(p).unwrap();
            assert!(len > 0);
        }),
        ("manifests", "unreadable", |p| {
            std::fs::remove_file(p).unwrap();
            std::fs::create_dir(p).unwrap();
        }),
    ];
    for (dir, what, harm) in harms {
        for by_gc in [true, false] {
            let t = T::new().await;
            t.orb(1, "a", None, Some("good")).await;
            t.store("a", "good", &disk(1)).await;
            t.orb(2, "a", None, Some("bad")).await;
            let v = t.store("a", "bad", &disk(2)).await;
            t.orb(3, "b", Some("bad"), None).await;
            t.orb(4, "b", Some("good"), None).await;
            harm(&t.files(dir, &v.scope)[0]);
            if by_gc && dir == "manifests" {
                t.gc().await.unwrap();
                assert!(t.s.used.load(Ordering::Relaxed) > 4 << 20, "counted");
            } else if let Ok(g) = t.ask("b", "bad", false).await {
                let pack = Object::Pack {
                    scope: v.scope.clone(),
                    id: Manifest::root(&t.s.ready().unwrap().store, &keys(&g.scope, &g.key), &v)
                        .await
                        .unwrap()
                        .packs[0]
                        .id,
                };
                let r = pb::StoreGetRequest {
                    token: g.token.clone(),
                    object: pack.to_string(),
                    offset: 1 << 20,
                    length: 4 << 20,
                };
                let e = t.s.get("b", r).await.map(|_| ()).unwrap_err();
                assert_eq!(e.code(), tonic::Code::NotFound, "{what}: {e}");
                let end = pb::StoreEndRequest {
                    token: g.token,
                    damaged: true,
                    ..Default::default()
                };
                t.s.end("b", end).await.unwrap();
            }
            for _ in 0..100 {
                if t.s.snapshot_arch("bad").await.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(t.s.snapshot_arch("bad").await, None, "{dir} {what}");
            let g = t.ask("b", "good", false).await.unwrap();
            assert!(t.read(&g).await == disk(1));
            t.store("a", "bad", &disk(2)).await;
        }
    }
}

/// One upload that fails is that agent's to repeat. Only a store that fails again and
/// again takes nothing more, until a test of it succeeds; what is there is fetched all
/// the same.
#[tokio::test]
async fn one_failure_does_not_stop_the_store() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.orb(2, "b", None, Some("k2")).await;
    t.store("b", "k2", &disk(2)).await;
    t.orb(3, "b", Some("k2"), None).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let put = async |n| {
        let p = parts(&g.token, &pack_name(&g, n), &PACK);
        t.s.put("a", futures::stream::iter(p)).await
    };
    // No folder can be made where a file is.
    let dir = t.store_dir().join("packs").join(&g.scope);
    std::fs::write(&dir, b"").unwrap();
    for _ in 0..FAILURES - 1 {
        assert_eq!(put(1).await.unwrap_err().code(), tonic::Code::Unavailable);
    }
    std::fs::remove_file(&dir).unwrap();
    put(2).await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    std::fs::write(&dir, b"").unwrap();
    for _ in 0..FAILURES {
        assert_eq!(t.s.state().await.unwrap().cannot_store, "");
        assert!(put(3).await.is_err());
    }
    let s = t.s.state().await.unwrap();
    assert!(s.problem.is_empty() && !s.cannot_store.is_empty());
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Unavailable));
    let get = t.ask("b", "k2", false).await.unwrap();
    assert!(t.read(&get).await == disk(2));
    // Tasks last meanwhile.
    t.s.renew("a", &g.token).await.unwrap();
    std::fs::remove_file(&dir).unwrap();
    assert!(put(3).await.is_err(), "not before it was tried");
    t.s.revive().await;
    put(3).await.unwrap();
}

/// The coordinator starts with a store whose disk takes no writes, as when others filled
/// it: what is there is fetched, and storing goes on once it can.
#[tokio::test]
async fn a_store_that_cannot_be_written_is_read() {
    let mut t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.orb(2, "b", Some("k"), Some("k2")).await;
    // For root as well: a file cannot take the place of a folder.
    let probe = t.store_dir().join(PROBE);
    std::fs::remove_file(&probe).unwrap();
    std::fs::create_dir(&probe).unwrap();
    t.restart().await.unwrap();
    assert!(!t.s.state().await.unwrap().cannot_store.is_empty());
    let g = t.ask("b", "k", false).await.unwrap();
    assert!(t.read(&g).await == disk(1));
    assert_eq!(t.ask("b", "k2", true).await, Err(Reason::Unavailable));
    std::fs::remove_dir(&probe).unwrap();
    t.s.revive().await;
    t.store("b", "k2", &disk(2)).await;
}

/// What an agent does wrong with its own objects is no trouble of the store's.
#[tokio::test]
async fn one_agent_cannot_stop_the_store() {
    let t = T::new().await;
    t.orb(1, "evil", None, Some("k")).await;
    let g = t.ask("evil", "k", true).await.unwrap();
    let put = async |n, data: &[u8]| {
        let p = parts(&g.token, &pack_name(&g, n), data);
        t.s.put("evil", futures::stream::iter(p)).await
    };
    put(1, &PACK).await.unwrap();
    for _ in 0..FAILURES * 2 {
        let e = put(1, &[9; MIN_PACK]).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::AlreadyExists);
    }
    let s = t.s.state().await.unwrap();
    assert_eq!((s.problem.as_str(), s.cannot_store.as_str()), ("", ""));

    // Files that would hardly count, one after another.
    let e = put(2, &PACK[1..]).await.unwrap_err();
    assert_eq!(e.code(), tonic::Code::InvalidArgument);
    let lease = lock(&t.s.leases)[&g.token].clone();
    let other = |n: usize| Object::Manifest {
        scope: "s".into(),
        seq: n as u64,
        id: [0; 16],
    };
    lock(&lease.stored)
        .objects
        .extend((1..TASK_OBJECTS).map(other));
    let e = put(3, &PACK).await.unwrap_err();
    assert_eq!(e.code(), tonic::Code::OutOfRange);
    put(1, &PACK).await.unwrap();
}

/// An upload whose agent goes away before the answer counts like any other, once.
#[tokio::test]
async fn uploads_cut_off_are_counted() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let before = t.s.used.load(Ordering::Relaxed);
    let data = vec![7; 400_000];
    let mut cut = 0;
    for n in 0..20 {
        let name = pack_name(&g, n);
        let put = || {
            t.s.put("a", futures::stream::iter(parts(&g.token, &name, &data)))
        };
        let file = t.store_dir().join(&name);
        {
            let mut put = std::pin::pin!(put());
            while futures::poll!(&mut put).is_pending() && !file.exists() {
                tokio::task::yield_now().await;
            }
            cut += file.exists() as u32;
        }
        if n % 2 == 0 {
            put().await.unwrap();
        }
    }
    assert!(cut > 10, "{cut} cut off");
    let there: u64 = t
        .files("packs", &g.scope)
        .iter()
        .map(|p| p.metadata().unwrap().len())
        .sum();
    let counted = || t.s.used.load(Ordering::Relaxed) - before;
    for _ in 0..100 {
        if counted() == there {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(counted(), there);
}

/// One agent's tasks are granted one after another, others' beside them.
#[tokio::test]
async fn an_agent_waits_for_its_own_tasks_only() {
    let t = T::new().await;
    let begins = t.s.slots("a").begins.clone();
    let _all = begins
        .acquire_many_owned(AGENT_BEGINS as u32)
        .await
        .unwrap();
    let soon = Duration::from_millis(300);
    assert!(
        tokio::time::timeout(soon, t.ask("a", "k", true))
            .await
            .is_err()
    );
    assert_eq!(t.ask("b", "k", true).await, Err(Reason::NotAllowed));
}

/// However often damage is reported, a scope waits for one look at it; and a scope that
/// was forgotten meanwhile has none, which is no trouble of the store's.
#[tokio::test]
async fn reports_of_damage_do_not_pile_up() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.orb(2, "b", Some("k"), None).await;
    let another = t.s.checking.lock().await;
    let tasks = || {
        let now = tokio::runtime::Handle::current().metrics();
        now.num_alive_tasks()
    };
    let before = tasks();
    for _ in 0..20 {
        let g = t.ask("b", "k", false).await.unwrap();
        let damaged = pb::StoreEndRequest {
            token: g.token,
            damaged: true,
            ..Default::default()
        };
        t.s.end("b", damaged).await.unwrap();
    }
    assert_eq!(tasks() - before, 1);
    t.db.call(|c| forget_agent(c, "a")).await.unwrap();
    t.gc().await.unwrap();
    assert_eq!(t.number("SELECT count(*) FROM shared_scopes").await, 0);
    drop(another);
    while tasks() > before {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(t.s.ready().is_some());
}

/// Full, the store keeps what is fetched just now and what another snapshot is being
/// stored relative to, however long ago they were used.
#[tokio::test]
async fn what_is_in_use_is_not_driven_out() {
    let mut t = T::new().await;
    for (n, k) in [(1, "fetched"), (2, "built-on"), (3, "last")] {
        t.orb(n, "a", None, Some(k)).await;
        t.store("a", k, &disk(n as u8)).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    t.orb(4, "b", Some("fetched"), None).await;
    let get = t.ask("b", "fetched", false).await.unwrap();
    t.sql("UPDATE shared_versions SET used_ms = 0 WHERE key = 'fetched'")
        .await;
    t.orb(5, "c", Some("built-on"), Some("new")).await;
    let put = t.ask("c", "new", true).await.unwrap();
    t.up_with(|s| s.max = 1).await;
    t.gc().await.unwrap();
    for (k, there) in [("fetched", true), ("built-on", true), ("last", false)] {
        assert_eq!(t.s.snapshot_arch(k).await.is_some(), there, "{k}");
    }
    assert!(t.read(&get).await == disk(1));
    t.s.renew("c", &put.token).await.unwrap();
}

/// A store opened again and again while its disk hangs keeps no more threads each time.
#[cfg(feature = "failpoints")]
#[tokio::test]
async fn a_disk_that_hangs_keeps_the_same_threads() {
    let mut t = T::new().await;
    let url = t.s.cfg.url.clone();
    t.up_with(|_| {}).await;
    let free = t.s.threads.free();
    fail::cfg("bucket::hang", &format!("return({url})")).unwrap();
    for _ in 0..3 {
        *lock(&t.s.problem) = Some("tried again".into());
        *lock(&t.s.open) = None;
        let soon = Duration::from_millis(200);
        assert!(tokio::time::timeout(soon, t.s.revive()).await.is_err());
    }
    let left = t.s.threads.free();
    fail::remove("bucket::hang");
    assert_eq!(left, free - 3);
}

/// An agent that sends nothing, or drips, holds up neither others nor its own place for
/// good; what it stores counts once, and is limited.
#[tokio::test]
async fn an_agent_cannot_take_all_places_or_all_room() {
    let t = T::new().await;
    for (n, a, k) in [(1, "a", "k1"), (2, "b", "k2")] {
        t.orb(n, a, None, Some(k)).await;
    }
    let evil = t.ask("a", "k1", true).await.unwrap();
    let good = t.ask("b", "k2", true).await.unwrap();
    let silent = || {
        let first = futures::stream::iter(parts(&evil.token, &pack_name(&evil, 1), &PACK));
        let (s, never) = (t.s.clone(), first.chain(futures::stream::pending()));
        tokio::spawn(async move { s.put("a", Box::pin(never)).await })
    };
    let held: Vec<_> = (0..PUTS * 2).map(|_| silent()).collect();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = t.s.used.load(Ordering::Relaxed);
    for _ in 0..3 {
        let p = parts(&good.token, &pack_name(&good, 2), &[1; 1000]);
        let put = t.s.put("b", futures::stream::iter(p));
        let put = tokio::time::timeout(Duration::from_secs(10), put).await;
        put.expect("a place").unwrap();
    }
    assert_eq!(t.s.used.load(Ordering::Relaxed) - before, 1000);
    // Not another version's manifest, though its number is right.
    let name = format!(
        "manifests/{}/{:010}-{}",
        good.scope,
        good.seq,
        "00".repeat(16)
    );
    let p = futures::stream::iter(parts(&good.token, &name, b"x"));
    assert!(t.s.put("b", p).await.is_err());
    t.s.limit.store(before + 4000, Ordering::Relaxed);
    let p = parts(&good.token, &pack_name(&good, 3), &vec![1; 4000]);
    let e = t.s.put("b", futures::stream::iter(p)).await.unwrap_err();
    assert_eq!(e.code(), tonic::Code::OutOfRange);
    held.iter().for_each(|h| h.abort());

    // A byte every now and then does not make it last.
    let drip = futures::stream::iter(0..).then(|n: u32| {
        let p = parts(&evil.token, &pack_name(&evil, 1), b"x").remove(0);
        async move {
            if n > 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            p
        }
    });
    let mut t = t;
    t.up_with(|s| s.net_timeout = Duration::from_millis(400))
        .await;
    let e = tokio::time::timeout(Duration::from_secs(10), t.s.put("a", Box::pin(drip)));
    let e = e.await.expect("an end").unwrap_err();
    assert_eq!(e.code(), tonic::Code::DeadlineExceeded);
}

/// However often it is renewed, a task ends; and an agent has only so many.
#[tokio::test]
async fn tasks_do_not_last_for_ever() {
    let mut t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let q = "UPDATE shared_leases SET expires_ms = expires_ms - ?1,
                 task_json = json_set(task_json, '$.created_ms', ?2)";
    let created = now_ms() - TASK_MS + 60_000;
    t.db.call(move |c| Ok(c.execute(q, params![LEASE_MS / 2, created])?))
        .await
        .unwrap();
    t.restart().await.unwrap();
    t.s.renew("a", &g.token).await.unwrap();
    let left = t.number("SELECT expires_ms FROM shared_leases").await - now_ms();
    assert!(left <= 60_000, "{left}");

    t.orb(2, "b", None, Some("k2")).await;
    t.store("b", "k2", &disk(1)).await;
    t.orb(3, "b", Some("k2"), None).await;
    let first = t.ask("b", "k2", false).await.unwrap();
    for _ in 0..AGENT_FETCHES {
        t.ask("b", "k2", false).await.unwrap();
    }
    assert!(t.s.renew("b", &first.token).await.is_err());
    let q = "SELECT count(*) FROM shared_leases WHERE agent_id = 'b'";
    assert_eq!(t.number(q).await, AGENT_FETCHES as i64);
}

/// A disk larger than the orb's is not one of that orb.
#[tokio::test]
async fn a_snapshot_is_no_larger_than_its_orbs_disk() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let v = t.write(&g, &[disk(1), vec![0; 1 << 20]].concat()).await;
    assert!(t.end("a", &g, Some(&v)).await.is_err());
    t.store("a", "k", &disk(1)).await;
}

/// A fetch that failed does not make its agent one that holds the snapshot.
#[tokio::test]
async fn a_failed_fetch_is_not_a_fetch() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.orb(2, "b", Some("k"), None).await;
    for fetched in [false, true] {
        let g = t.ask("b", "k", false).await.unwrap();
        let end = pb::StoreEndRequest {
            token: g.token,
            fetched,
            ..Default::default()
        };
        let holds = t.s.end("b", end).await.unwrap();
        assert_eq!(holds.is_some(), fetched);
    }
}

/// Whatever is put in place of the store's note, the coordinator goes on.
#[tokio::test]
async fn a_huge_note_is_not_read() {
    let mut t = T::new().await;
    let f = std::fs::File::create(t.store_dir().join(NOTE)).unwrap();
    f.set_len(1 << 40).unwrap();
    assert!(t.gc().await.is_err());
    let e = t.restart().await.unwrap_err();
    assert!(e.to_string().contains("bytes"), "{e:#}");
}

/// A disk that never answers: agents are told soon that there is no store.
#[cfg(feature = "failpoints")]
#[tokio::test]
async fn a_store_that_hangs_is_left_alone() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let url = t.s.cfg.url.clone();
    fail::cfg("bucket::hang", &format!("return({url})")).unwrap();
    let started = std::time::Instant::now();
    let mut asked = Vec::new();
    for _ in 0..5 {
        asked.push(t.ask("a", "k", true).await);
    }
    let took = started.elapsed();
    // First, or a failure waits for its threads.
    fail::remove("bucket::hang");
    assert!(asked.iter().all(|r| *r == Err(Reason::Unavailable)));
    assert!(took < QUICK * 2, "{took:?}");
    let s = t.s.state().await.unwrap();
    assert!(s.problem.contains("does not answer"), "{}", s.problem);
    t.s.revive().await;
    t.store("a", "k", &disk(1)).await;
}

/// Trouble with the store just as an upload ends does not cost the upload.
#[tokio::test]
async fn an_upload_ends_once_the_store_answers() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    let (dir, aside) = (t.store_dir().join("packs"), t.store_dir().join("aside"));
    std::fs::rename(&dir, &aside).unwrap();
    std::fs::write(&dir, b"").unwrap();
    let e = t.end("a", &g, Some(&v)).await.unwrap_err();
    assert_eq!(e.code(), tonic::Code::Unavailable);
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&aside, &dir).unwrap();
    t.end("a", &g, Some(&v)).await.unwrap();
    assert!(t.s.state().await.unwrap().last_stored_unix_ms > 0);
}

/// The store's disk is unmounted while it is in use: nothing is granted, taken or found
/// damaged, and nothing written below its mount point; back again, it is used again.
#[tokio::test]
async fn an_unmounted_store_is_noticed_at_once() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.orb(2, "b", None, Some("k2")).await;
    t.orb(3, "b", Some("k2"), None).await;
    t.store("b", "k2", &disk(2)).await;
    let up = t.ask("a", "k", true).await.unwrap();
    let v = t.write(&up, &disk(1)).await;
    let get = t.ask("b", "k2", false).await.unwrap();
    let object = get_pack(&t, &get).await;
    let away = t.dir.path().join("away");
    std::fs::rename(t.store_dir(), &away).unwrap();
    std::fs::create_dir(t.store_dir()).unwrap();
    let mounted = async || t.s.ready().is_some();

    let r = pb::StoreGetRequest {
        token: get.token.clone(),
        object,
        offset: 0,
        length: 10,
    };
    let e = t.s.get("b", r).await.map(drop).unwrap_err();
    assert_eq!(e.code(), tonic::Code::Unavailable, "not lost");
    assert!(!mounted().await);
    // Each of these, were it the first to come.
    let back = || *lock(&t.s.problem) = None;
    back();
    let p = parts(&up.token, &pack_name(&up, 1), &PACK);
    assert!(t.s.put("a", futures::stream::iter(p)).await.is_err());
    assert!(!mounted().await);
    back();
    let e = t.end("a", &up, Some(&v)).await.unwrap_err();
    assert_eq!(e.code(), tonic::Code::Unavailable);
    back();
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Unavailable));
    assert!(!mounted().await);
    t.s.revive().await;
    assert!(!mounted().await);
    assert_eq!(std::fs::read_dir(t.store_dir()).unwrap().count(), 0);

    // In use again when it is back, also as another folder than before.
    std::fs::remove_dir(t.store_dir()).unwrap();
    std::fs::rename(&away, t.store_dir()).unwrap();
    t.s.revive().await;
    assert!(mounted().await);
    let copied = std::process::Command::new("cp")
        .arg("-a")
        .args([&t.store_dir(), &away])
        .status();
    assert!(copied.unwrap().success());
    std::fs::rename(t.store_dir(), t.dir.path().join("old")).unwrap();
    std::fs::rename(&away, t.store_dir()).unwrap();
    *lock(&t.s.problem) = Some("tried again".into());
    t.s.revive().await;
    assert!(!mounted().await, "not the folder it was");
    t.s.revive().await;
    assert!(mounted().await);
    t.end("a", &up, Some(&v)).await.unwrap();
    assert!(t.read(&get).await == disk(2));
}

/// The largest pack a task may read.
async fn get_pack(t: &T, g: &pb::StoreTask) -> String {
    let (store, v) = (t.s.ready().unwrap().store.clone(), de(&g.version).unwrap());
    let m = Manifest::root(&store, &keys(&g.scope, &g.key), &v).await;
    let p = m.unwrap().packs.into_iter().max_by_key(|p| p.len).unwrap();
    let (scope, id) = (g.scope.clone(), p.id);
    Object::Pack { scope, id }.to_string()
}

/// The store emptied or replaced in place: no upload starts, and none ends well.
#[tokio::test]
async fn nothing_is_stored_without_the_note() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let g = t.ask("a", "k", true).await.unwrap();
    let v = t.write(&g, &disk(1)).await;
    let (note, aside) = (t.store_dir().join(NOTE), t.dir.path().join("note"));
    std::fs::rename(&note, &aside).unwrap();
    assert!(t.end("a", &g, Some(&v)).await.is_err());
    *lock(&t.s.problem) = None;
    assert_eq!(t.ask("a", "k", true).await, Err(Reason::Unavailable));
    assert_eq!(t.number("SELECT count(*) FROM shared_versions").await, 0);
    std::fs::rename(&aside, &note).unwrap();
    t.s.revive().await;
    t.end("a", &g, Some(&v)).await.unwrap();
}

/// The disk goes away while something is looked at for damage: that is no damage.
#[tokio::test]
async fn what_cannot_be_checked_is_kept() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    let v = t.store("a", "k", &disk(1)).await;
    // Unreadable, so it is tried once more a second later.
    let m = t.files("manifests", &v.scope).remove(0);
    let aside = t.dir.path().join("m");
    std::fs::rename(&m, &aside).unwrap();
    std::fs::create_dir(&m).unwrap();
    let open = t.s.ready().unwrap();
    let look = t.s.forget_damaged(&open, &v.scope);
    let unmount = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        std::fs::rename(t.store_dir(), t.dir.path().join("away")).unwrap();
    };
    let (looked, ()) = tokio::join!(look, unmount);
    assert!(looked.is_err());
    assert_eq!(t.s.snapshot_arch("k").await, Some(Arch::Amd64));
    // With the disk there, it is.
    std::fs::rename(t.dir.path().join("away"), t.store_dir()).unwrap();
    assert_eq!(t.s.forget_damaged(&open, &v.scope).await.unwrap(), 1);
}

/// Downloads that nobody reads end, and hold up no other agent meanwhile.
#[tokio::test]
async fn unread_downloads_end() {
    let mut t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.orb(2, "b", Some("k"), None).await;
    t.orb(3, "c", Some("k"), None).await;
    t.up_with(|s| s.net_timeout = Duration::from_secs(2)).await;
    let ask = async |agent: &'static str| {
        let g = t.ask(agent, "k", false).await.unwrap();
        pb::StoreGetRequest {
            object: get_pack(&t, &g).await,
            token: g.token,
            offset: 0,
            length: 3 << 20,
        }
    };
    let (of_b, of_c) = (ask("b").await, ask("c").await);
    let mut held = Vec::new();
    for _ in 0..AGENT_GETS {
        held.push(t.s.get("b", of_b.clone()).await.unwrap());
    }
    let s = t.s.clone();
    let more = tokio::spawn(async move { s.get("b", of_b).await.is_ok() });
    let other = tokio::time::timeout(Duration::from_secs(1), t.s.get("c", of_c)).await;
    let read = other.expect("a place").unwrap();
    let read: Vec<_> = read.try_collect().await.unwrap();
    let read: usize = read.iter().map(|p| p.data.len()).sum();
    assert_eq!(read, 3 << 20);
    assert!(!more.is_finished(), "an agent has only so many places");
    let more = tokio::time::timeout(Duration::from_secs(5), more).await;
    assert!(more.expect("a place in the end").unwrap());
    drop(held);
}

/// Cleaning up while something is stored leaves alone what the upload has written and
/// what it refers to, however old and unused.
#[tokio::test]
async fn an_upload_that_runs_loses_nothing() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    t.store("a", "k1", &disk(1)).await;
    t.orb(2, "a", Some("k1"), Some("k2")).await;
    t.orb(3, "b", None, Some("k3")).await;
    // One relative to its predecessor, one to nothing.
    let g2 = t.ask("a", "k2", true).await.unwrap();
    let g3 = t.ask("b", "k3", true).await.unwrap();
    assert!(!g2.version.is_empty() && g3.version.is_empty());
    let (v2, v3) = (t.write(&g2, &disk(2)).await, t.write(&g3, &disk(3)).await);
    t.sql("UPDATE shared_versions SET used_ms = 0, offered_ms = 0")
        .await;
    for _ in 0..2 {
        t.gc().await.unwrap();
    }
    assert_eq!(t.s.snapshot_arch("k1").await, None);
    t.end("a", &g2, Some(&v2)).await.unwrap();
    t.end("b", &g3, Some(&v3)).await.unwrap();
    for (n, k) in [(2, "k2"), (3, "k3")] {
        t.orb(10 + n, "c", Some(k), None).await;
        let g = t.ask("c", k, false).await.unwrap();
        assert!(t.read(&g).await == disk(n as u8));
    }
}

/// Under one key there is one version, whoever comes first, and none that was found damaged
/// meanwhile.
#[tokio::test]
async fn a_version_that_does_not_fit_is_refused() {
    let t = T::new().await;
    let refused = |r: Result<_, Status>| r.unwrap_err().code() == tonic::Code::FailedPrecondition;
    t.orb(2, "a", None, Some("k")).await;
    // Two agents published it. The other one's task ran out, but it does not know.
    t.orb(3, "b", None, Some("k")).await;
    let late = t.ask("a", "k", true).await.unwrap();
    let v_late = t.write(&late, &disk(1)).await;
    assert_eq!(t.ask("b", "k", true).await, Err(Reason::Busy));
    t.sql("UPDATE shared_leases SET expires_ms = 1").await;
    let v = t.store("b", "k", &disk(2)).await;
    let (open, task) = (t.s.ready().unwrap(), t.lease_task(&late));
    let e = t.s.commit(&open, &task, &js(&v_late)).await.unwrap_err();
    assert!(e.to_string().contains("too late"), "{e:#}");
    let later = now_ms() + LEASE_MS;
    let q = "INSERT OR REPLACE INTO shared_leases VALUES (?1, 'a', ?2, 1, ?3, ?4)";
    let row = (task.token.clone(), task.scope.clone(), js(&task), later);
    t.db.call(move |c| Ok(c.execute(q, row)?)).await.unwrap();
    assert!(refused(t.end("a", &late, Some(&v_late)).await), "a second");
    t.orb(4, "c", Some("k"), None).await;
    let g = t.ask("c", "k", false).await.unwrap();
    assert_eq!(de::<VersionRef>(&g.version).unwrap(), v);

    // Stored as it was already, which was found damaged meanwhile.
    t.orb(5, "a", Some("k"), Some("k5")).await;
    let g = t.ask("a", "k5", true).await.unwrap();
    let same = t.write(&g, &disk(2)).await;
    assert_eq!(same, v);
    t.sql("DELETE FROM shared_versions").await;
    assert!(refused(t.end("a", &g, Some(&same)).await), "it is gone");
}

/// A last version that cannot be read is done without.
#[tokio::test]
async fn a_lost_version_is_done_without() {
    let t = T::new().await;
    t.orb(1, "a", None, Some("k1")).await;
    let v1 = t.store("a", "k1", &disk(1)).await;
    t.orb(2, "a", Some("k1"), Some("k2")).await;
    std::fs::remove_file(&t.files("manifests", &v1.scope)[0]).unwrap();
    let g = t.ask("a", "k2", true).await.unwrap();
    assert!(g.version.is_empty() && g.packs.is_empty());
    let v = t.write(&g, &disk(2)).await;
    t.end("a", &g, Some(&v)).await.unwrap();
    t.orb(4, "b", Some("k2"), None).await;
    let g = t.ask("b", "k2", false).await.unwrap();
    assert!(t.read(&g).await == disk(2));
}

/// The last of the disk is not the store's to fill; and what one scope takes counts also
/// while that scope cannot be cleaned up.
#[tokio::test]
async fn the_disk_keeps_free_space_and_all_is_counted() {
    let mut t = T::new().await;
    t.orb(1, "a", None, Some("k")).await;
    t.store("a", "k", &disk(1)).await;
    t.orb(2, "a", None, Some("k2")).await;
    t.gc().await.unwrap();
    let used = t.s.used.load(Ordering::Relaxed);
    // Its key cannot be opened.
    t.sql("UPDATE shared_scopes SET sealed_key = x'00'").await;
    t.up_with(|_| {}).await;
    t.gc().await.unwrap();
    assert_eq!(t.s.used.load(Ordering::Relaxed), used);
    assert!(t.ask("a", "k2", true).await.is_ok());

    t.up_with(|s| s.keep_free = 1 << 60).await;
    t.gc().await.unwrap();
    assert_eq!(t.s.limit.load(Ordering::Relaxed), 0);
    t.s.limit.store(1 << 40, Ordering::Relaxed);
    assert_eq!(t.ask("a", "k2", true).await, Err(Reason::Unavailable));
}

/// A snapshot is offered only to agents that can run it.
#[test]
fn snapshots_go_to_agents_of_their_architecture() {
    let mut agent = super::super::capabilities::ceiling(RuntimeKind::Firecracker);
    agent.arch = Some(Arch::Amd64);
    assert!(can_start_from(Some(Arch::Amd64), &agent));
    assert!(!can_start_from(Some(Arch::Arm64), &agent));
    assert!(!can_start_from(None, &agent));
    agent.arch = None;
    assert!(!can_start_from(None, &agent));
}
