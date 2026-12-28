//! The shared store (`store:`): project snapshots and prepared images that one agent
//! stores and others fetch. The data is in a folder or bucket only the coordinator can
//! reach, in the format of the crate `orbd-store`; agents send and receive sealed objects
//! through the `Store*` calls. Which versions there are, their keys (sealed with a master
//! key from a file) and running tasks are in the coordinator's database.
//!
//! It is a cache. Whatever is wrong with it, agents are told that something is not there,
//! and orbs start and pause as they do without it.
//!
//! Who may do what is decided from the database, never from what an agent says:
//!
//! * store a project snapshot: the agent whose pause of an orb published it, for
//!   [`OFFERED_MS`] after that pause;
//! * fetch one: an agent that has an orb which was placed to start from it;
//! * store an image: the agents in `store.images_from`; fetch one: every agent.
//!
//! A granted task names the objects the agent may read, the scope it may add objects to,
//! and the number and id of the version it may add. Objects are never replaced, and what
//! was stored earlier is pinned by its hash: an agent can spoil only the versions it
//! stores itself, and those later made from them.
//!
//! What can go wrong with a version costs that version: it is forgotten, and stored again
//! by who has it. The store as a whole is left alone for a while only if it does not
//! answer, is not the one that was opened, or fails again and again.
//!
//! Crash points: `store::after_note`, `::before_commit`, `::after_commit`.
//! `store::get_ms=return(<ms>)` slows every read down; `store::down_ms` is [`DOWN`].

use super::Inner;
use crate::config::coordinator::StoreConfig;
use crate::coordinator::db::Db;
use crate::model::{
    Arch, InitialDiskSource, Location, OrbRecord, OrbSpec, ProjectSnapshotKey, unix_ms_now,
};
use crate::secrets;
use anyhow::{Context, Result, bail, ensure};
use bytes::{Bytes, BytesMut};
use futures::TryStreamExt;
use orbd_proto::control::v1 as pb;
use orbd_store::bucket::{ANSWER, Bucket, NoAnswer, Threads};
use orbd_store::crypto::{self, Key, ScopeKeys};
use orbd_store::gc::GcReport;
use orbd_store::manifest::{Manifest, VersionRef};
use orbd_store::{MAX_OBJECT, Object, Objects, Store, is_damage};
use pb::store_refusal::Reason;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

const HOUR_MS: i64 = 3_600_000;
/// How long a task lives without being used, and at most.
const LEASE_MS: i64 = 600_000;
const TASK_MS: i64 = 6 * HOUR_MS;
/// A version that nobody offered again or fetched for this long is deleted.
const UNUSED_MS: i64 = 72 * HOUR_MS;
/// How long after the pause that published it a project snapshot is taken.
const OFFERED_MS: i64 = 72 * HOUR_MS;
/// gc leaves objects younger than this alone.
const GRACE: Duration = Duration::from_secs(3600);
const GC_EVERY: Duration = Duration::from_secs(3600);
/// Sooner if the store is full.
const GC_FULL: Duration = Duration::from_secs(600);
/// After trouble with the folder or bucket it is left alone this long, then tried.
pub(crate) const DOWN: Duration = Duration::from_secs(60);
/// Failures in a row, each of one object while the store answers, that are trouble.
const FAILURES: u32 = 3;
/// For a question an agent waits for.
const QUICK: Duration = Duration::from_secs(5);
/// For an agent to send or take one object.
const NET_TIMEOUT: Duration = Duration::from_secs(300);
/// A folder's disk is not filled further than this.
const KEEP_FREE: u64 = 10 << 30;
/// Objects in memory at a time, coming in and going out: in all, and of one agent.
const PUTS: usize = 6;
const GETS: usize = 24;
const AGENT_PUTS: usize = 3;
const AGENT_GETS: usize = 8;
/// Fetches one agent may have open. Beyond, its oldest ends.
const AGENT_FETCHES: usize = 16;
const PART: usize = 1 << 20;
const MAX_META: usize = 16 << 10;
/// Larger disks are not stored (bounds the memory a manifest takes).
pub(crate) const MAX_DISK: u64 = 256 << 30;
/// In the store: whose it is, and a file written to see whether that works.
const NOTE: &str = "orbd-store.json";
const PROBE: &str = "orbd-store.probe";
const MAX_NOTE: u64 = 4 << 10;
/// `used` before anything was counted.
const UNCOUNTED: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Snapshot,
    Image,
}
impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Image => "image",
        }
    }
}

/// What an agent was allowed to do.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Task {
    token: String,
    agent: String,
    put: bool,
    kind: Kind,
    key: String,
    arch: Arch,
    scope: String,
    /// Of the version to store, chosen here.
    seq: i64,
    id: String,
    /// To fetch, or the one the new one is stored relative to.
    version: Option<VersionRef>,
    base: Option<VersionRef>,
    /// Key of the image that `base` is.
    base_image: String,
    meta: String,
    created_ms: i64,
    /// When what is stored was made (`used_ms` until somebody fetches it), and how large
    /// its disk can be.
    made_ms: i64,
    max_disk: u64,
}

struct Lease {
    task: Task,
    /// Names of the objects of `version` and `base`.
    readable: HashSet<String>,
    expires_ms: AtomicI64,
    /// What it stored.
    bytes: AtomicU64,
}

/// What one agent has in memory here.
struct Slots {
    puts: Arc<Semaphore>,
    gets: Arc<Semaphore>,
}

pub(super) struct SharedStore {
    cfg: StoreConfig,
    key_file: PathBuf,
    /// `max_gib` in bytes.
    max: u64,
    net_timeout: Duration,
    keep_free: u64,
    threads: Threads,
    db: Db,
    open: Mutex<Option<Arc<Open>>>,
    /// Why it is not used now, or not yet.
    problem: Mutex<Option<String>>,
    failures: AtomicU32,
    /// Bytes in the store: as gc last counted, and what was stored since.
    used: AtomicU64,
    /// Bytes stored since the start.
    added: AtomicU64,
    /// What it may hold, as gc last found: `max_gib`, or what the disk has room for.
    limit: AtomicU64,
    /// Something was not taken because the store is full.
    full: AtomicBool,
    /// Snapshots not used since then were deleted to make room.
    evicted_ms: AtomicI64,
    last_gc_ms: AtomicI64,
    last_stored_ms: AtomicI64,
    leases: Mutex<HashMap<String, Arc<Lease>>>,
    puts: Arc<Semaphore>,
    gets: Arc<Semaphore>,
    slots: Mutex<HashMap<String, Arc<Slots>>>,
    /// When each scope was last checked for damage. One check runs at a time.
    checked: tokio::sync::Mutex<HashMap<String, i64>>,
}

struct Open {
    bucket: Bucket,
    store: Store,
    master: Key,
    note: Note,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Note {
    id: String,
    /// Tells a wrong master key before anything is sealed with it.
    key_check: String,
}

/// What was stored could not be looked at just now.
#[derive(Debug, thiserror::Error)]
#[error("cannot read what was stored")]
struct Unread;

/// The same answer whatever is wrong with a token.
fn not_yours() -> Status {
    Status::permission_denied("no such store task for this agent")
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// `f`, if it answers soon enough for an agent that waits.
async fn quick<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    let done = tokio::time::timeout(QUICK, f).await;
    done.map_err(|_| NoAnswer)?
}

/// The argument of a failpoint that is on.
#[cfg(feature = "failpoints")]
fn ms_point(name: &str) -> Option<u64> {
    fail::eval(name, |a| a.and_then(|a| a.parse().ok())).flatten()
}

fn slot(s: &Arc<Semaphore>) -> impl Future<Output = OwnedSemaphorePermit> + Send + use<> {
    let s = s.clone();
    async move { s.acquire_owned().await.expect("never closed") }
}

/// As the database keeps times.
fn now_ms() -> i64 {
    unix_ms_now() as i64
}

fn js<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("serializable")
}

fn count(task: &'static str, kind: Kind, result: &'static str) {
    metrics::counter!("orbd_shared_store_tasks_total", "task" => task, "kind" => kind.as_str(), "result" => result)
        .increment(1);
}

impl Open {
    /// The scope's keys, as the root and derived.
    fn keys(&self, scope: &str, sealed: &[u8]) -> Result<(Key, ScopeKeys)> {
        let root = crypto::unwrap(&self.master, scope, sealed)?;
        let keys = ScopeKeys::new(scope, &root);
        Ok((root, keys))
    }

    /// The store is there and still the one that was opened.
    async fn check(&self) -> Result<()> {
        let note = quick(self.bucket.read_note(NOTE, MAX_NOTE)).await?;
        let note = note.and_then(|b| serde_json::from_slice::<Note>(&b).ok());
        ensure!(
            note.as_ref() == Some(&self.note),
            "{NOTE} is gone or another"
        );
        Ok(())
    }

    /// The same, and it takes what is written to it.
    async fn probe(&self) -> Result<()> {
        self.check().await?;
        self.bucket.write_note(PROBE, Bytes::from("1")).await
    }
}

impl SharedStore {
    /// Starts opening the store; until that succeeds nothing is in it.
    pub fn start(
        cfg: &StoreConfig,
        state_dir: &std::path::Path,
        db: Db,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Arc<Self> {
        let s = Arc::new(Self::new(cfg, state_dir, db));
        let run = s.clone();
        tokio::spawn(shutdown.clone().run_until_cancelled_owned(async move {
            loop {
                run.revive().await;
                #[cfg(feature = "failpoints")]
                if let Some(ms) = ms_point("store::down_ms") {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    continue;
                }
                tokio::time::sleep(DOWN).await;
            }
        }));
        let run = s.clone();
        tokio::spawn(shutdown.run_until_cancelled_owned(async move {
            let mut last: Option<tokio::time::Instant> = None;
            loop {
                let full = run.full.load(Ordering::Relaxed);
                let every = if full { GC_FULL } else { GC_EVERY };
                if let Some(open) = run.ready()
                    && last.is_none_or(|t| t.elapsed() >= every)
                {
                    match run.gc(&open, GRACE).await {
                        // Anything is stored only once this has succeeded.
                        Ok(()) => last = Some(tokio::time::Instant::now()),
                        Err(e) => run.trouble(&e),
                    }
                }
                let poll = if last.is_none() { 200 } else { 5000 };
                tokio::time::sleep(Duration::from_millis(poll)).await;
            }
        }));
        s
    }

    fn new(cfg: &StoreConfig, state_dir: &std::path::Path, db: Db) -> Self {
        let max = cfg.max_gib.saturating_mul(1 << 30);
        metrics::gauge!("orbd_shared_store_max_bytes").set(max as f64);
        metrics::gauge!("orbd_shared_store_up").set(0.0);
        Self {
            cfg: cfg.clone(),
            key_file: cfg.key_file(state_dir),
            max,
            net_timeout: NET_TIMEOUT,
            keep_free: KEEP_FREE,
            threads: Threads::default(),
            db,
            open: Mutex::default(),
            problem: Mutex::new(Some("it is being opened".into())),
            failures: 0.into(),
            used: UNCOUNTED.into(),
            added: 0.into(),
            limit: max.into(),
            full: false.into(),
            evicted_ms: 0.into(),
            last_gc_ms: 0.into(),
            last_stored_ms: 0.into(),
            leases: Mutex::default(),
            puts: Arc::new(Semaphore::new(PUTS)),
            gets: Arc::new(Semaphore::new(GETS)),
            slots: Mutex::default(),
            checked: tokio::sync::Mutex::default(),
        }
    }

    /// Opens the store, or tries it again after trouble.
    async fn revive(&self) {
        if self.ready().is_some() {
            return;
        }
        let known = lock(&self.open).clone();
        let try_it = async || match known {
            Some(open) => open.probe().await,
            None => self.open().await?.probe().await,
        };
        let tried = try_it().await;
        match tried {
            Ok(()) => {
                tracing::info!(url = %self.cfg.url, "shared store ready");
                self.failures.store(0, Ordering::Relaxed);
                *lock(&self.problem) = None;
                metrics::gauge!("orbd_shared_store_up").set(1.0);
            }
            Err(e) => {
                // Next time from the start: its disk may be mounted anew.
                *lock(&self.open) = None;
                let e = format!("{e:#}");
                tracing::error!(url = %self.cfg.url, error = %e, "shared store not used; orbs run without it");
                *lock(&self.problem) = Some(e);
            }
        }
    }

    /// Opens the store if it is the one the database knows, or a new one. Anything else
    /// is refused: a disk that is not mounted looks like an empty store.
    async fn open(&self) -> Result<Arc<Open>> {
        let bucket = Bucket::open_with(&self.cfg.url, ANSWER, self.threads.clone()).await?;
        let note: Option<Note> = match bucket.read_note(NOTE, MAX_NOTE).await? {
            None => None,
            Some(b) => Some(serde_json::from_slice(&b).with_context(|| format!("reading {NOTE}"))?),
        };
        let known: Option<String> = self
            .db
            .call(|c| {
                let q = "SELECT id FROM shared_store";
                Ok(c.query_row(q, [], |r| r.get(0)).optional()?)
            })
            .await?;
        let key_file = self.key_file.display();
        let over = format!("to start over, empty the store and delete {key_file}");
        let (note, master) = match (note, self.key_file.exists()) {
            (Some(_), false) => {
                bail!("the store's key {key_file} is missing: restore it from a backup, or {over}")
            }
            (None, true) if known.is_some() => {
                bail!("nothing of the store is there (is its disk mounted?); {over}")
            }
            (Some(n), true) => {
                let master = secrets::read_key(&self.key_file)?;
                ensure!(
                    n.key_check == crypto::fingerprint(&master),
                    "{key_file} is not this store's key: restore the right one, or {over}"
                );
                match known {
                    Some(id) => ensure!(
                        id == n.id,
                        "the store belongs to another coordinator database; {over}"
                    ),
                    // Made just before a crash, or the database is new: nothing in it is
                    // known, so gc clears it.
                    None => self.remember(Some(n.id.clone())).await?,
                }
                (n, master)
            }
            (None, key) => {
                // In this order, so that a crash in between leads here again.
                self.remember(None).await?;
                if !key {
                    secrets::create_key(&self.key_file)?;
                    tracing::warn!(key_file = %key_file, "made a new key for the shared store; keep a copy of it");
                }
                let master = secrets::read_key(&self.key_file)?;
                let n = Note {
                    id: hex::encode(crypto::random::<16>()?),
                    key_check: crypto::fingerprint(&master),
                };
                bucket.write_note(NOTE, js(&n).into()).await?;
                crate::crash_point!("store::after_note");
                self.remember(Some(n.id.clone())).await?;
                (n, master)
            }
        };
        let store: Store = Arc::new(bucket.clone());
        let open = Arc::new(Open {
            bucket,
            store,
            master,
            note,
        });
        *lock(&self.open) = Some(open.clone());
        Ok(open)
    }

    /// Forgets everything stored, and which store it was, or records the new one.
    async fn remember(&self, id: Option<String>) -> Result<()> {
        let done = self.db.call(move |c| {
            let tx = c.transaction()?;
            tx.execute_batch(
                "DELETE FROM shared_leases; DELETE FROM shared_versions;
                 DELETE FROM shared_scopes; DELETE FROM shared_store;",
            )?;
            if let Some(id) = id {
                tx.execute("INSERT INTO shared_store VALUES (1, ?1)", [id])?;
            }
            Ok(tx.commit()?)
        });
        done.await
    }

    fn ready(&self) -> Option<Arc<Open>> {
        match *lock(&self.problem) {
            Some(_) => None,
            None => lock(&self.open).clone(),
        }
    }

    /// The store failed: nobody waits for it until it was tried again.
    fn trouble(&self, e: &anyhow::Error) {
        let before = lock(&self.problem).replace(format!("{e:#}"));
        if before.is_none() {
            tracing::warn!(error = %format!("{e:#}"), "the shared store has trouble; orbs run without it");
            metrics::counter!("orbd_shared_store_errors_total").increment(1);
            metrics::gauge!("orbd_shared_store_up").set(0.0);
        }
    }

    /// What an error means that a read or write of an object gave. An object that cannot
    /// be read while the store answers is as good as lost.
    async fn failed(&self, open: &Open, e: anyhow::Error, write: bool) -> Status {
        if !is_damage(&e) {
            if let Err(e) = open.check().await {
                self.trouble(&e);
                return Status::unavailable("the shared store is not working");
            }
            if write || e.is::<NoAnswer>() {
                if self.failures.fetch_add(1, Ordering::Relaxed) + 1 >= FAILURES {
                    self.trouble(&e);
                } else {
                    tracing::warn!(error = %format!("{e:#}"), "the shared store failed once");
                }
                return Status::unavailable("the shared store is not working");
            }
        }
        tracing::warn!(error = %format!("{e:#}"), "the shared store lacks an object");
        Status::not_found("not in the store as it was stored")
    }

    /// For `orbd status`.
    pub async fn state(&self) -> Result<pb::SharedStoreState> {
        let count = |c: &mut Connection| {
            let q = "SELECT count(*) FILTER (WHERE kind = 'snapshot'),
                            count(*) FILTER (WHERE kind = 'image') FROM shared_versions";
            Ok(c.query_row(q, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
        };
        let (snapshots, images) = self.db.call(count).await?;
        let used = self.used.load(Ordering::Relaxed);
        Ok(pb::SharedStoreState {
            url: self.cfg.url.clone(),
            problem: lock(&self.problem).clone().unwrap_or_default(),
            used_bytes: if used == UNCOUNTED { 0 } else { used },
            max_bytes: self.limit.load(Ordering::Relaxed),
            snapshots,
            images,
            last_gc_unix_ms: self.last_gc_ms.load(Ordering::Relaxed) as u64,
            last_stored_unix_ms: self.last_stored_ms.load(Ordering::Relaxed) as u64,
        })
    }

    pub fn takes_images_of(&self, agent: &str) -> bool {
        self.cfg.images_from.iter().any(|a| a == agent)
    }

    /// The architecture of the project snapshot `key`, if the store has it.
    pub async fn snapshot_arch(&self, key: &str) -> Option<Arch> {
        self.ready()?;
        let key = key.to_owned();
        let found = self.db.call(move |c| {
            let q = "SELECT arch FROM shared_versions WHERE kind = 'snapshot' AND key = ?1";
            let a: Option<String> = c.query_row(q, [key], |r| r.get(0)).optional()?;
            Ok(a.map(|a| de::<Arch>(&a)).transpose()?)
        });
        found.await.unwrap_or_else(|e| {
            tracing::error!(error = %format!("{e:#}"), "looking a project snapshot up in the shared store");
            None
        })
    }

    /// `at`, `arch`: of the agent, as the coordinator knows them.
    pub async fn begin(
        self: &Arc<Self>,
        agent: &str,
        at: &Location,
        arch: Option<Arch>,
        r: pb::StoreBeginRequest,
    ) -> Result<pb::StoreBeginReply, Status> {
        use pb::store_begin_request::What;
        let (kind, key) = match r.what {
            Some(What::Snapshot(k)) => (Kind::Snapshot, k),
            Some(What::Image(k)) => (Kind::Image, k),
            None => return Err(Status::invalid_argument("nothing named")),
        };
        if key.len() > 128 || r.meta.len() > MAX_META {
            return Err(Status::invalid_argument("too long"));
        }
        let what = if r.put { "put" } else { "get" };
        let ask = Ask {
            agent: agent.to_owned(),
            at: js(at),
            agent_arch: arch,
            put: r.put,
            kind,
            key,
            meta: r.meta,
            images_from: self.cfg.images_from.clone(),
            made_after: 0,
        };
        let reply = match self.grant(ask).await {
            Ok(Ok(task)) => {
                count(what, kind, "granted");
                pb::store_begin_reply::Reply::Granted(task)
            }
            Ok(Err(why)) => {
                count(what, kind, label(why));
                let reason = why as i32;
                pb::store_begin_reply::Reply::Refused(pb::StoreRefusal { reason })
            }
            Err(e) => return Err(self.internal(e)),
        };
        Ok(pb::StoreBeginReply { reply: Some(reply) })
    }

    async fn grant(self: &Arc<Self>, ask: Ask) -> Result<Result<pb::StoreTask, Reason>> {
        let Some(open) = self.ready() else {
            return Ok(Err(Reason::Unavailable));
        };
        let mut ask = ask;
        if ask.put {
            // Not a day of uploads to a store that was emptied or replaced.
            let room = async {
                open.check().await?;
                self.has_room(&open).await
            };
            match room.await {
                Ok(true) => {}
                Ok(false) => return Ok(Err(Reason::Unavailable)),
                Err(e) => {
                    self.trouble(&e);
                    return Ok(Err(Reason::Unavailable));
                }
            }
            // While there is little room, what was deleted for it does not come back.
            let full = self.limit.load(Ordering::Relaxed) / 100 * 80;
            if self.used.load(Ordering::Relaxed) > full {
                ask.made_after = self.evicted_ms.load(Ordering::Relaxed);
            }
        }
        let (o, now) = (open.clone(), now_ms());
        let planned = self
            .db
            .call(move |c| {
                let tx = c.transaction()?;
                let planned = plan(&tx, &o, ask, now)?;
                tx.commit()?;
                Ok(planned)
            })
            .await?;
        let (task, ended) = match planned {
            Ok(t) => t,
            Err(why) => return Ok(Err(why)),
        };
        {
            let mut leases = lock(&self.leases);
            ended.iter().for_each(|t| drop(leases.remove(t)));
        }
        match self.grant_task(&open, task.clone(), now + LEASE_MS).await {
            Ok(t) => Ok(Ok(t)),
            Err(e) => {
                self.release(&task.token).await;
                let what = if task.put { "store" } else { "fetch" };
                tracing::warn!(error = %format!("{e:#}"), "cannot {what} by the shared store");
                if self.failed(&open, e, false).await.code() == tonic::Code::NotFound {
                    self.look_for_damage(open, task);
                }
                Ok(Err(Reason::Unavailable))
            }
        }
    }

    async fn grant_task(
        &self,
        open: &Arc<Open>,
        mut task: Task,
        expires_ms: i64,
    ) -> Result<pb::StoreTask> {
        let (readable, packs) = self.contents(open, &mut task).await?;
        let (key, _) = open.keys(&task.scope, &self.sealed_key(&task.scope).await?)?;
        let base_key = match &task.base {
            Some(b) => open
                .keys(&b.scope, &self.sealed_key(&b.scope).await?)?
                .0
                .to_vec(),
            None => Vec::new(),
        };
        let json = |v: &Option<VersionRef>| v.as_ref().map(js).unwrap_or_default();
        let reply = pb::StoreTask {
            token: task.token.clone(),
            scope: task.scope.clone(),
            key: key.to_vec(),
            version: json(&task.version),
            base: json(&task.base),
            base_key,
            meta: task.meta.clone(),
            seq: task.seq as u64,
            id: task.id.clone(),
            max_disk_bytes: task.max_disk,
            base_image: task.base_image.clone(),
            packs: if task.put { packs } else { Vec::new() },
            lease_secs: (LEASE_MS / 1000) as u32,
        };
        self.keep(task, readable, expires_ms);
        Ok(reply)
    }

    /// `expires_ms`: not later than the database has it, which gc goes by.
    fn keep(&self, task: Task, readable: HashSet<String>, expires_ms: i64) -> Arc<Lease> {
        let lease = Arc::new(Lease {
            expires_ms: expires_ms.into(),
            bytes: 0.into(),
            readable,
            task,
        });
        lock(&self.leases).insert(lease.task.token.clone(), lease.clone());
        lease
    }

    /// The objects a task may read, and the whole packs among them. To store, a last
    /// version or base that cannot be read is done without.
    async fn contents(
        &self,
        open: &Open,
        task: &mut Task,
    ) -> Result<(HashSet<String>, Vec<pb::StorePack>)> {
        let (mut names, mut packs) = (HashSet::new(), Vec::new());
        let mut kept = [None, None];
        for (i, v) in [task.version.take(), task.base.take()]
            .into_iter()
            .enumerate()
        {
            let Some(v) = v else { continue };
            let (_, keys) = open.keys(&v.scope, &self.sealed_key(&v.scope).await?)?;
            let m = match Manifest::root(&open.store, &keys, &v).await {
                Ok(m) => m,
                Err(e) if task.put && (is_damage(&e) || open.check().await.is_ok()) => {
                    tracing::warn!(error = %format!("{e:#}"), "storing without an earlier version");
                    continue;
                }
                Err(e) => return Err(e),
            };
            names.insert(v.object()?.to_string());
            let there = match task.put {
                true => open.bucket.packs(&v.scope).await?,
                false => HashMap::new(),
            };
            for p in m.packs {
                let (scope, id) = (v.scope.clone(), p.id);
                names.insert(Object::Pack { scope, id }.to_string());
                if there.get(&p.id) == Some(&p.len) {
                    packs.push(pb::StorePack {
                        id: p.id.to_vec(),
                        bytes: p.len,
                    });
                }
            }
            kept[i] = Some(v);
        }
        [task.version, task.base] = kept;
        // Chunks of a last version may be in its base: not used without it.
        if task.put
            && task.base.is_none()
            && task.version.as_ref().is_some_and(|v| v.base.is_some())
        {
            task.version = None;
        }
        Ok((names, packs))
    }

    async fn sealed_key(&self, scope: &str) -> Result<Vec<u8>> {
        let s = scope.to_owned();
        let q = "SELECT sealed_key FROM shared_scopes WHERE name = ?1";
        self.db
            .call(move |c| Ok(c.query_row(q, [s], |r| r.get(0))?))
            .await
    }

    /// Whether anything more is stored.
    async fn has_room(&self, open: &Open) -> Result<bool> {
        let used = self.used.load(Ordering::Relaxed);
        if used == UNCOUNTED {
            return Ok(false);
        }
        let free = quick(open.bucket.free_bytes()).await?;
        let room =
            used < self.limit.load(Ordering::Relaxed) && free.is_none_or(|f| f > self.keep_free);
        self.full.store(!room, Ordering::Relaxed);
        Ok(room)
    }

    /// The task `token` of `agent`, which this renews, and what it stored. Works without
    /// the store.
    async fn task(&self, agent: &str, token: &str) -> Result<(Task, Option<Arc<Lease>>), Status> {
        let known = lock(&self.leases).get(token).cloned();
        let now = now_ms();
        if let Some(l) = known {
            let left = l.expires_ms.load(Ordering::Relaxed) - now;
            if l.task.agent != agent || left <= 0 {
                return Err(not_yours());
            }
            if left < LEASE_MS * 3 / 4 {
                let until = self.extend(&l.task, now).await?;
                l.expires_ms.store(until, Ordering::Relaxed);
            }
            return Ok((l.task.clone(), Some(l)));
        }
        // Granted before the coordinator restarted.
        let t = token.to_owned();
        let q = "SELECT task_json FROM shared_leases WHERE token = ?1";
        let task: Option<String> = self
            .db
            .call(move |c| Ok(c.query_row(q, [t], |r| r.get(0)).optional()?))
            .await
            .map_err(|e| self.internal(e))?;
        let task = task.ok_or_else(not_yours)?;
        let task: Task = serde_json::from_str(&task).map_err(|e| self.internal(e.into()))?;
        if task.agent != agent {
            return Err(not_yours());
        }
        self.extend(&task, now).await?;
        Ok((task, None))
    }

    /// Until when the task lasts now.
    async fn extend(&self, t: &Task, now: i64) -> Result<i64, Status> {
        let until = (now + LEASE_MS).min(t.created_ms + TASK_MS);
        let token = t.token.clone();
        let q = "UPDATE shared_leases SET expires_ms = ?2 WHERE token = ?1 AND expires_ms > ?3";
        let n = self
            .db
            .call(move |c| Ok(c.execute(q, params![token, until, now])?));
        if n.await.map_err(|e| self.internal(e))? == 0 || until <= now {
            return Err(not_yours());
        }
        Ok(until)
    }

    /// The same with what it may read, and the store.
    async fn lease(&self, agent: &str, token: &str) -> Result<(Arc<Open>, Arc<Lease>), Status> {
        let (mut task, known) = self.task(agent, token).await?;
        let open = self
            .ready()
            .ok_or_else(|| Status::unavailable("the shared store is not working"))?;
        if let Some(l) = known {
            return Ok((open, l));
        }
        let names = match self.contents(&open, &mut task).await {
            Ok((names, _)) => names,
            Err(e) => return Err(self.failed(&open, e, false).await),
        };
        let until = (now_ms() + LEASE_MS * 3 / 4).min(task.created_ms + TASK_MS);
        Ok((open, self.keep(task, names, until)))
    }

    fn slots(&self, agent: &str) -> Arc<Slots> {
        let new = || {
            Arc::new(Slots {
                puts: Arc::new(Semaphore::new(AGENT_PUTS)),
                gets: Arc::new(Semaphore::new(AGENT_GETS)),
            })
        };
        let mut all = lock(&self.slots);
        all.entry(agent.to_owned()).or_insert_with(new).clone()
    }

    async fn release(&self, token: &str) {
        lock(&self.leases).remove(token);
        let t = token.to_owned();
        let q = "DELETE FROM shared_leases WHERE token = ?1";
        if let Err(e) = self.db.call(move |c| Ok(c.execute(q, [t])?)).await {
            tracing::error!(error = %format!("{e:#}"), "ending a shared store task");
        }
    }

    fn internal(&self, e: anyhow::Error) -> Status {
        tracing::error!(error = %format!("{e:#}"), "shared store request failed");
        Status::internal("internal error")
    }

    pub async fn renew(&self, agent: &str, token: &str) -> Result<(), Status> {
        self.task(agent, token).await.map(|_| ())
    }

    pub async fn put(
        &self,
        agent: &str,
        mut from: impl futures::Stream<Item = Result<pb::StorePart, Status>> + Unpin,
    ) -> Result<(), Status> {
        let _mine = slot(&self.slots(agent).puts).await;
        let slow = |_| Status::deadline_exceeded("the object took too long to arrive");
        // Per object, not per part: an agent that dawdles holds memory and a place.
        let first = tokio::time::timeout(self.net_timeout, from.try_next());
        let first = first
            .await
            .map_err(slow)??
            .ok_or_else(|| Status::invalid_argument("no data"))?;
        let (open, lease) = self.lease(agent, &first.token).await?;
        let o: Object = first.object.parse().map_err(|_| not_yours())?;
        let t = &lease.task;
        let new = match &o {
            Object::Pack { .. } => true,
            Object::Manifest { seq, id, .. } => *seq == t.seq as u64 && hex::encode(id) == t.id,
        };
        if !t.put || o.scope() != t.scope || !new {
            return Err(not_yours());
        }
        let _one = slot(&self.puts).await;
        let mut data = BytesMut::from(&first.data[..]);
        let rest = async {
            while let Some(p) = from.try_next().await? {
                if data.len() + p.data.len() > MAX_OBJECT {
                    return Err(Status::invalid_argument("too large"));
                }
                data.extend_from_slice(&p.data);
            }
            Ok(())
        };
        tokio::time::timeout(self.net_timeout, rest)
            .await
            .map_err(slow)??;
        match self.has_room(&open).await {
            Ok(true) => {}
            Ok(false) => return Err(Status::resource_exhausted("the shared store is full")),
            Err(e) => return Err(self.failed(&open, e, true).await),
        }
        let len = data.len() as u64;
        // One disk does not take the place of all others.
        let most = self.limit.load(Ordering::Relaxed) / 2;
        if lease.bytes.load(Ordering::Relaxed) + len > most {
            // Which the agent does not try again.
            return Err(Status::out_of_range("too much for one task"));
        }
        match open.bucket.put_new(&o, data.freeze()).await {
            Err(e) => return Err(self.failed(&open, e, true).await),
            // The agent did not get the first answer.
            Ok(false) => return Ok(()),
            Ok(true) => self.failures.store(0, Ordering::Relaxed),
        }
        lease.bytes.fetch_add(len, Ordering::Relaxed);
        self.used.fetch_add(len, Ordering::Relaxed);
        self.added.fetch_add(len, Ordering::Relaxed);
        metrics::counter!("orbd_shared_store_bytes_total", "direction" => "in").increment(len);
        Ok(())
    }

    pub async fn get(
        &self,
        agent: &str,
        r: pb::StoreGetRequest,
    ) -> Result<impl futures::Stream<Item = Result<pb::StorePart, Status>> + Send + use<>, Status>
    {
        let (open, lease) = self.lease(agent, &r.token).await?;
        let o: Object = r.object.parse().map_err(|_| not_yours())?;
        if !lease.readable.contains(&r.object) {
            return Err(not_yours());
        }
        if r.length == 0 || r.length > MAX_OBJECT as u64 {
            return Err(Status::invalid_argument("bad length"));
        }
        let end = r
            .offset
            .checked_add(r.length)
            .ok_or_else(|| Status::invalid_argument("bad range"))?;
        let permit = (slot(&self.slots(agent).gets).await, slot(&self.gets).await);
        #[cfg(feature = "failpoints")]
        if let Some(ms) = ms_point("store::get_ms") {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        let data = match open.bucket.get_range(&o, r.offset..end).await {
            Ok(d) => d,
            Err(e) => return Err(self.failed(&open, e, false).await),
        };
        self.failures.store(0, Ordering::Relaxed);
        metrics::counter!("orbd_shared_store_bytes_total", "direction" => "out")
            .increment(data.len() as u64);
        // On a task of its own: nobody asks for the next part of what an agent does not
        // read, and then no time limit in the stream would end it either. Cut off, it is
        // shorter than asked for, which the agent notices.
        let (parts, stream) = tokio::sync::mpsc::channel(1);
        let mut data = data;
        let send = async move {
            let _places = permit;
            while !data.is_empty() {
                let part: Bytes = data.split_to(PART.min(data.len()));
                let part = pb::StorePart {
                    data: part.to_vec(),
                    ..Default::default()
                };
                if parts.send(Ok(part)).await.is_err() {
                    return;
                }
            }
        };
        tokio::spawn(tokio::time::timeout(self.net_timeout, send));
        Ok(tokio_stream::wrappers::ReceiverStream::new(stream))
    }

    /// Ends a task. Returns the project snapshot that `agent` says it has now.
    pub async fn end(
        self: &Arc<Self>,
        agent: &str,
        r: pb::StoreEndRequest,
    ) -> Result<Option<String>, Status> {
        let (t, _) = self.task(agent, &r.token).await?;
        let what = if t.put { "put" } else { "get" };
        let result = if t.put && !r.version.is_empty() {
            // As it was granted: what could not be read then is not part of it.
            let (open, lease) = self.lease(agent, &r.token).await?;
            match self.commit(&open, &lease.task, &r.version).await {
                Ok(()) => "stored",
                // The store's trouble, not the version's: the agent asks again.
                Err(e) if e.is::<Unread>() => return Err(self.failed(&open, e, true).await),
                Err(e) => {
                    tracing::warn!(agent, error = %format!("{e:#}"), "not recorded in the shared store");
                    "refused"
                }
            }
        } else if r.damaged {
            if let Some(open) = self.ready() {
                self.look_for_damage(open, t.clone());
            }
            "damaged"
        } else if t.put {
            "given_up"
        } else if r.fetched {
            "fetched"
        } else {
            "failed"
        };
        count(what, t.kind, result);
        self.release(&r.token).await;
        match result {
            "refused" => Err(Status::failed_precondition("not a version of this task")),
            "fetched" if t.kind == Kind::Snapshot => Ok(Some(t.key.clone())),
            _ => Ok(None),
        }
    }

    async fn commit(&self, open: &Open, t: &Task, version: &str) -> Result<()> {
        ensure!(version.len() < 8 << 10, "too long");
        let v: VersionRef = serde_json::from_str(version)?;
        let unchanged = Some(&v) == t.version.as_ref();
        // What was uploaded may be in another folder than what is read later.
        open.check().await.context(Unread)?;
        if !unchanged {
            ensure!(
                v.scope == t.scope && v.seq == t.seq as u64 && v.id == t.id,
                "another task's"
            );
            ensure!(v.disk_size <= t.max_disk, "the disk is too large");
            ensure!(
                v.base.is_none() || v.base.as_deref() == t.base.as_ref(),
                "another base"
            );
            let (_, keys) = open.keys(&t.scope, &self.sealed_key(&t.scope).await?)?;
            let m = match Manifest::root(&open.store, &keys, &v).await {
                Err(e) if !is_damage(&e) => return Err(e.context(Unread)),
                m => m?,
            };
            let there = open.bucket.packs(&t.scope).await.context(Unread)?;
            ensure!(
                m.packs.iter().all(|p| there.get(&p.id) == Some(&p.len)),
                "packs are missing"
            );
        }
        crate::crash_point!("store::before_commit");
        let t = t.clone();
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                record(&tx, &t, &v, now_ms())?;
                Ok(tx.commit()?)
            })
            .await?;
        crate::crash_point!("store::after_commit");
        self.last_stored_ms.store(now_ms(), Ordering::Relaxed);
        metrics::gauge!("orbd_shared_store_last_stored_timestamp_seconds")
            .set((now_ms() / 1000) as f64);
        Ok(())
    }

    fn look_for_damage(self: &Arc<Self>, open: Arc<Open>, t: Task) {
        let s = self.clone();
        tokio::spawn(async move { s.check_damage(&open, &t).await });
    }

    /// An agent could not use what it fetched: whatever is damaged in those scopes is
    /// forgotten, and stored again by who still has it.
    async fn check_damage(&self, open: &Open, t: &Task) {
        let mut checked = self.checked.lock().await;
        let scopes = std::iter::once(&t.scope).chain(t.base.as_ref().map(|b| &b.scope));
        for scope in scopes {
            let now = now_ms();
            checked.retain(|_, at| *at > now - HOUR_MS);
            // Whoever said so may be wrong: not again for a while.
            if checked.insert(scope.clone(), now).is_some() {
                continue;
            }
            match self.forget_damaged(open, scope).await {
                Ok(0) => tracing::info!(%scope, "nothing in the shared store is damaged there"),
                Ok(_) => {}
                Err(e) => {
                    checked.remove(scope);
                    self.trouble(&e);
                }
            }
        }
    }

    /// Reads all of the scope, each chunk once, and forgets the versions that are damaged.
    /// An error is one of the whole store.
    async fn forget_damaged(&self, open: &Open, scope: &str) -> Result<u64> {
        open.check().await?;
        let s = scope.to_owned();
        let versions = self.db.call(move |c| versions_of(c, &s)).await?;
        let (_, keys) = open.keys(scope, &self.sealed_key(scope).await?)?;
        let packs = open.bucket.packs(scope).await?;
        let checked = orbd_store::read::Checked::default();
        let mut bases: HashMap<String, Manifest> = HashMap::new();
        let mut bad = Vec::new();
        for v in versions {
            let whole = async |bases: &mut HashMap<String, Manifest>| {
                // Cheapest first.
                let m = Manifest::root(&open.store, &keys, &v).await?;
                let there = m.packs.iter().all(|p| packs.get(&p.id) == Some(&p.len));
                ensure!(there, orbd_store::Damage);
                let m = Manifest::load(&open.store, &keys, &v).await?;
                if let Some(b) = &v.base {
                    if !bases.contains_key(&b.id) {
                        let sealed = self.sealed_key(&b.scope).await?;
                        let k = open.keys(&b.scope, &sealed)?.1;
                        let base = Manifest::load(&open.store, &k, b).await?;
                        bases.insert(b.id.clone(), base);
                    }
                    m.check_base(&bases[&b.id])?;
                }
                orbd_store::read::verify(&open.store, scope, &keys, &m, 2, &checked).await
            };
            let mut r = whole(&mut bases).await;
            if r.as_ref().is_err_and(|e| !is_damage(e)) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                r = whole(&mut bases).await;
            }
            let Err(e) = r else { continue };
            // Not because the disk went away meanwhile.
            open.check().await?;
            let error = format!("{e:#}");
            if e.is::<NoAnswer>() {
                tracing::warn!(%scope, error, "cannot check a version in the shared store");
            } else {
                tracing::warn!(%scope, error, "forgetting a damaged version in the shared store");
                bad.push(v);
            }
        }
        let n = bad.len() as u64;
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                for v in bad {
                    forget(&tx, &v)?;
                }
                Ok(tx.commit()?)
            })
            .await?;
        metrics::counter!("orbd_shared_store_damaged_total").increment(n);
        Ok(n)
    }

    /// Deletes the scope's objects that nothing refers to. An error is one of the whole
    /// store; None: this scope could not be cleaned up.
    async fn gc_scope(
        &self,
        open: &Open,
        scope: &str,
        grace: Duration,
    ) -> Result<Option<GcReport>> {
        for again in [true, false] {
            let live = async {
                let s = scope.to_owned();
                let (sealed, versions) = match self.db.call(move |c| live(c, &s, now_ms())).await? {
                    Live::Busy => return Ok(None),
                    // Scopes are recorded before their objects, under names never used
                    // again: these are of one forgotten.
                    Live::Unknown => {
                        return Ok(Some((ScopeKeys::new(scope, &[0; 32]), vec![])));
                    }
                    Live::Versions(k, v) => (k, v),
                };
                Ok(Some((open.keys(scope, &sealed)?.1, versions)))
            };
            match orbd_store::gc::gc(&open.bucket, scope, grace, live).await {
                Err(e) => {
                    open.check().await?;
                    tracing::warn!(%scope, error = %format!("{e:#}"), "cannot clean up in the shared store");
                    return Ok(None);
                }
                Ok(r) => {
                    metrics::counter!("orbd_shared_store_deleted_bytes_total")
                        .increment(r.deleted_bytes);
                    let forgot = r.unreadable.is_some()
                        && again
                        && self.forget_damaged(open, scope).await? > 0;
                    if !forgot {
                        return Ok(Some(r));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Forgets what is no longer used, then deletes the objects nothing refers to. If the
    /// store is full, the snapshots go that nobody fetched for longest.
    async fn gc(&self, open: &Open, grace: Duration) -> Result<()> {
        if let Err(e) = open.check().await {
            // Opened again only if it is the right one.
            *lock(&self.open) = None;
            return Err(e);
        }
        let now = now_ms();
        lock(&self.leases).retain(|_, l| l.expires_ms.load(Ordering::Relaxed) > now);
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                expire(&tx, now)?;
                Ok(tx.commit()?)
            })
            .await?;
        let added = self.added.load(Ordering::Relaxed);
        // Bytes of each scope: there, and there only until they are old enough.
        let mut scopes: HashMap<String, (u64, u64)> = HashMap::new();
        let mut unknown = false;
        for scope in open.bucket.scopes().await? {
            let bytes = match self.gc_scope(open, &scope, grace).await? {
                Some(r) => (r.kept_bytes, r.young_bytes),
                // What cannot be cleaned up takes its room all the same.
                None => match open.bucket.list(&scope).await {
                    Ok(all) => (all.iter().map(|o| o.size).sum(), 0),
                    Err(_) => {
                        unknown = true;
                        continue;
                    }
                },
            };
            scopes.insert(scope, bytes);
        }
        let sum = |s: &HashMap<String, (u64, u64)>| s.values().map(|b| b.0).sum::<u64>();
        let staying = |s: &HashMap<String, (u64, u64)>| s.values().map(|b| b.0 - b.1).sum::<u64>();

        let mut limit = self.max;
        if let Some(free) = open.bucket.free_bytes().await? {
            limit = limit.min((sum(&scopes) + free).saturating_sub(self.keep_free));
        }
        self.limit.store(limit, Ordering::Relaxed);
        if sum(&scopes) > limit / 100 * 95 {
            while staying(&scopes) > limit / 100 * 90 {
                let Some((scope, used_ms)) = self.db.call(evict).await? else {
                    break;
                };
                self.evicted_ms.fetch_max(used_ms, Ordering::Relaxed);
                metrics::counter!("orbd_shared_store_evicted_total").increment(1);
                tracing::info!(%scope, "the shared store is full: forgot the snapshot not fetched for longest");
                match self.gc_scope(open, &scope, grace).await? {
                    Some(r) => drop(scopes.insert(scope, (r.kept_bytes, r.young_bytes))),
                    None => unknown = true,
                }
            }
        }
        // While this ran, more was stored.
        let mut used = sum(&scopes) + self.added.load(Ordering::Relaxed) - added;
        let before = self.used.load(Ordering::Relaxed);
        if unknown && before != UNCOUNTED {
            used = used.max(before);
        }
        self.used.store(used, Ordering::Relaxed);
        self.full.store(false, Ordering::Relaxed);
        self.last_gc_ms.store(now_ms(), Ordering::Relaxed);
        metrics::gauge!("orbd_shared_store_max_bytes").set(limit as f64);
        metrics::gauge!("orbd_shared_store_last_gc_timestamp_seconds")
            .set((now_ms() / 1000) as f64);
        metrics::gauge!("orbd_shared_store_bytes").set(used as f64);
        let s = self.state().await?;
        for (kind, n) in [("snapshot", s.snapshots), ("image", s.images)] {
            metrics::gauge!("orbd_shared_store_versions", "kind" => kind).set(n as f64);
        }
        Ok(())
    }
}

fn label(why: Reason) -> &'static str {
    match why {
        Reason::Unspecified => "unknown",
        Reason::Stored => "already_stored",
        Reason::Absent => "absent",
        Reason::Busy => "busy",
        Reason::Unavailable => "unavailable",
        Reason::NotAllowed => "not_allowed",
    }
}

/// Whether an agent can start orbs from a snapshot the store has for `arch`.
pub(super) fn can_start_from(
    arch: Option<Arch>,
    agent: &crate::model::BackendCapabilities,
) -> bool {
    arch.is_some()
        && arch == agent.arch
        && agent.project_snapshots != crate::model::SnapshotCapability::Unsupported
}

struct Ask {
    agent: String,
    /// The agent's location, as in `orbs`.
    at: String,
    agent_arch: Option<Arch>,
    put: bool,
    kind: Kind,
    key: String,
    meta: String,
    images_from: Vec<String>,
    /// A snapshot is taken only if it was made later.
    made_after: i64,
}

fn de<T: serde::de::DeserializeOwned>(s: &str) -> serde_json::Result<T> {
    serde_json::from_str(s)
}

/// A pause of `orb`, where it is now, published the project snapshot `key`.
pub(crate) fn published(
    c: &Connection,
    orb: &OrbRecord,
    key: &ProjectSnapshotKey,
    now: u64,
) -> Result<()> {
    let q = "DELETE FROM shared_published WHERE published_ms < ?1";
    c.execute(q, [now as i64 - OFFERED_MS])?;
    c.execute(
        "INSERT OR REPLACE INTO shared_published (key, location_json, orb_id, published_ms)
         VALUES (?1, ?2, ?3, ?4)",
        params![
            key.as_str(),
            js(&orb.location),
            orb.id.to_string(),
            now as i64
        ],
    )?;
    Ok(())
}

/// The spec of the orb whose pause at `at` published the snapshot `key`, and when.
fn published_by(c: &Connection, at: &str, key: &str, now: i64) -> Result<Option<(OrbSpec, i64)>> {
    let q = "SELECT o.spec_json, p.published_ms
             FROM shared_published p JOIN orbs o ON o.id = p.orb_id
             WHERE p.key = ?1 AND p.location_json = ?2 AND p.published_ms > ?3";
    let row: Option<(String, i64)> = c
        .query_row(q, params![key, at, now - OFFERED_MS], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    row.map(|(s, at)| Ok((de(&s)?, at))).transpose()
}

/// The spec of an orb at `at` that starts from the snapshot `key`.
fn starts_from(c: &Connection, at: &str, key: &str) -> Result<Option<OrbSpec>> {
    let q = "SELECT spec_json FROM orbs o
             WHERE location_json = ?1 AND retired_ms IS NULL
               AND json_extract(spec_json, '$.initial_disk.snapshot.key') = ?2
               AND NOT EXISTS (SELECT 1 FROM delete_tombstones d WHERE d.orb_id = o.id)
             LIMIT 1";
    let spec: Option<String> = c.query_row(q, [at, key], |r| r.get(0)).optional()?;
    Ok(spec.map(|s| de(&s)).transpose()?)
}

struct Row {
    scope: String,
    version: VersionRef,
    meta: String,
    agent: String,
}

fn find(c: &Connection, kind: Kind, key: &str, arch: Arch) -> Result<Option<Row>> {
    let q = "SELECT scope, version_json, meta, agent_id FROM shared_versions
             WHERE kind = ?1 AND key = ?2 AND arch = ?3";
    let row = c
        .query_row(q, params![kind.as_str(), key, js(&arch)], |r| {
            Ok((r.get(0)?, r.get::<_, String>(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;
    Ok(match row {
        None => None,
        Some((scope, v, meta, agent)) => Some(Row {
            scope,
            version: de(&v)?,
            meta,
            agent,
        }),
    })
}

/// Of those the agents `from` stored.
fn newest_image(c: &Connection, arch: Arch, from: &[String]) -> Result<Option<VersionRef>> {
    let mut q = c.prepare(
        "SELECT version_json, agent_id FROM shared_versions WHERE kind = 'image' AND arch = ?1
         ORDER BY created_ms DESC, seq DESC",
    )?;
    let mut rows = q.query([js(&arch)])?;
    while let Some(r) = rows.next()? {
        if from.contains(&r.get(1)?) {
            return Ok(Some(de(&r.get::<_, String>(0)?)?));
        }
    }
    Ok(None)
}

/// An agent has it and offers it.
fn offered(c: &Connection, kind: Kind, key: &str, now: i64) -> Result<()> {
    let q = "UPDATE shared_versions SET offered_ms = ?3 WHERE kind = ?1 AND key = ?2";
    c.execute(q, params![kind.as_str(), key, now])?;
    Ok(())
}

/// Decides on what an agent asks, and records the task. Also returns the tokens of the
/// agent's tasks that end for it.
fn plan(
    c: &Connection,
    open: &Open,
    a: Ask,
    now: i64,
) -> Result<Result<(Task, Vec<String>), Reason>> {
    let mut made_ms = now;
    let spec = match (a.kind, a.put) {
        (Kind::Snapshot, true) => published_by(c, &a.at, &a.key, now)?.map(|(spec, at)| {
            made_ms = at;
            spec
        }),
        (Kind::Snapshot, false) => starts_from(c, &a.at, &a.key)?,
        (Kind::Image, _) => None,
    };
    let arch = match (a.kind, &spec) {
        (Kind::Snapshot, Some(s)) => s.template.requirements.arch,
        (Kind::Snapshot, None) => {
            // Its own, which it still has: kept, though too old to be stored again.
            if a.put && offered_own(c, &a, now)? {
                return Ok(Err(Reason::Stored));
            }
            return Ok(Err(Reason::NotAllowed));
        }
        (Kind::Image, _) if a.put && !a.images_from.contains(&a.agent) => {
            return Ok(Err(Reason::NotAllowed));
        }
        (Kind::Image, _) => match a.agent_arch {
            Some(arch) => arch,
            None => return Ok(Err(Reason::NotAllowed)),
        },
    };
    let mut found = find(c, a.kind, &a.key, arch)?;
    if a.kind == Kind::Image
        && let Some(by) = found.take_if(|r| !a.images_from.contains(&r.agent))
    {
        // Stored by an agent no longer listed: only what refers to it still uses it.
        let q = "UPDATE shared_versions SET key = id WHERE scope = ?1 AND seq = ?2";
        c.execute(q, params![by.scope, by.version.seq as i64])?;
    }
    let mut task = Task {
        token: hex::encode(crypto::random::<16>()?),
        agent: a.agent,
        put: a.put,
        kind: a.kind,
        key: a.key,
        arch,
        scope: String::new(),
        seq: 0,
        id: String::new(),
        version: None,
        base: None,
        base_image: String::new(),
        meta: a.meta,
        created_ms: now,
        made_ms,
        max_disk: 0,
    };
    if !a.put {
        let Some(row) = found else {
            return Ok(Err(Reason::Absent));
        };
        let q = "UPDATE shared_versions SET used_ms = ?3 WHERE kind = ?1 AND key = ?2";
        c.execute(q, params![a.kind.as_str(), task.key, now])?;
        task.scope = row.scope;
        task.base = row.version.base.as_deref().cloned();
        if let Some(b) = &task.base {
            let q = "SELECT key FROM shared_versions WHERE id = ?1 AND kind = 'image'";
            let key = c.query_row(q, [&b.id], |r| r.get(0)).optional()?;
            task.base_image = key.unwrap_or_default();
        }
        task.version = Some(row.version);
        task.meta = row.meta;
        let ended = end_tasks(c, &task.agent, false, AGENT_FETCHES - 1)?;
        lease_row(c, &task, now)?;
        return Ok(Ok((task, ended)));
    }
    if found.is_some() {
        offered(c, a.kind, &task.key, now)?;
        return Ok(Err(Reason::Stored));
    }
    if a.kind == Kind::Snapshot && made_ms <= a.made_after {
        return Ok(Err(Reason::Unavailable));
    }

    // Relative to what it shares most with: the snapshot its orb started from, which its
    // agent could read anyway, or the last image. Not to others beside it: they are none
    // of the agent's business.
    let newest = newest_image(c, arch, &a.images_from)?;
    let from = match (a.kind, spec.as_ref().map(|s| &s.initial_disk)) {
        (Kind::Snapshot, Some(InitialDiskSource::ProjectSnapshot { snapshot, .. })) => {
            find(c, Kind::Snapshot, snapshot.key.as_str(), arch)?.map(|r| r.version)
        }
        (Kind::Snapshot, _) => None,
        (Kind::Image, _) => newest.clone(),
    };
    task.max_disk = match &spec {
        None => MAX_DISK,
        // A disk keeps the size of what it was made from if that is larger.
        Some(s) => {
            let made_from = [&from, &newest].into_iter().flatten().map(|v| v.disk_size);
            let own = s.template.resources.disk_bytes;
            made_from.fold(own, u64::max).min(MAX_DISK)
        }
    };
    // An agent stores one disk at a time: what it stored when it or its connection died
    // is over.
    let ended = end_tasks(c, &task.agent, true, 0)?;
    let running = "SELECT 1 FROM shared_leases WHERE put = 1 AND expires_ms > ?1
                   AND (scope = ?2 OR json_extract(task_json, '$.key') = ?3)";
    let scope = from.as_ref().map(|v| v.scope.as_str()).unwrap_or_default();
    if c.prepare(running)?.exists(params![now, scope, task.key])? {
        return Ok(Err(Reason::Busy));
    }
    match &from {
        Some(v) => task.scope = v.scope.clone(),
        None => {
            task.scope = hex::encode(crypto::random::<16>()?);
            let sealed = crypto::wrap(&open.master, &task.scope, &crypto::random()?)?;
            let q = "INSERT INTO shared_scopes (name, sealed_key, next_seq) VALUES (?1, ?2, 1)";
            c.execute(q, params![task.scope, sealed])?;
        }
    }
    task.version = from;
    if a.kind == Kind::Snapshot {
        task.base = match task.version.as_ref().and_then(|v| v.base.as_deref()) {
            Some(b) => Some(b.clone()),
            // Maybe not the image its orb was made from, but most of it is the same.
            None => newest,
        };
    }
    let q = "UPDATE shared_scopes SET next_seq = next_seq + 1 WHERE name = ?1
             RETURNING next_seq - 1";
    task.seq = c.query_row(q, [&task.scope], |r| r.get(0))?;
    task.id = hex::encode(crypto::random::<16>()?);
    lease_row(c, &task, now)?;
    Ok(Ok((task, ended)))
}

/// Ends the agent's tasks except the `keep` used last, and returns their tokens.
fn end_tasks(c: &Connection, agent: &str, put: bool, keep: usize) -> Result<Vec<String>> {
    let mut q = c.prepare(
        "DELETE FROM shared_leases WHERE token IN (
             SELECT token FROM shared_leases WHERE agent_id = ?1 AND put = ?2
             ORDER BY expires_ms DESC, rowid DESC LIMIT -1 OFFSET ?3)
         RETURNING token",
    )?;
    let rows = q.query_map(params![agent, put, keep as i64], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn offered_own(c: &Connection, a: &Ask, now: i64) -> Result<bool> {
    let q = "UPDATE shared_versions SET offered_ms = ?4
             WHERE kind = ?1 AND key = ?2 AND agent_id = ?3";
    Ok(c.execute(q, params![a.kind.as_str(), a.key, a.agent, now])? > 0)
}

/// Forgets a version under all its keys, and those that cannot be read without it.
fn forget(c: &Connection, v: &VersionRef) -> Result<()> {
    let q = "DELETE FROM shared_versions WHERE scope = ?1 AND seq = ?2";
    c.execute(q, params![v.scope, v.seq as i64])?;
    c.execute("DELETE FROM shared_versions WHERE base_id = ?1", [&v.id])?;
    Ok(())
}

/// The agent was removed, maybe because it cannot be trusted: nobody gets what it stored.
pub(super) fn forget_agent(c: &Connection, agent: &str) -> Result<()> {
    c.execute("DELETE FROM shared_leases WHERE agent_id = ?1", [agent])?;
    let mut q = c.prepare("SELECT version_json FROM shared_versions WHERE agent_id = ?1")?;
    let its = q
        .query_map([agent], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for v in its {
        forget(c, &de(&v)?)?;
    }
    Ok(())
}

/// Forgets the snapshot nobody fetched for longest, except in scopes being stored to and
/// while it is fetched. Returns its scope, and when it was last fetched or made.
fn evict(c: &mut Connection) -> Result<Option<(String, i64)>> {
    let q = "DELETE FROM shared_versions WHERE rowid = (
                 SELECT v.rowid FROM shared_versions v
                 WHERE v.kind = 'snapshot' AND NOT EXISTS (
                     SELECT 1 FROM shared_leases l WHERE l.scope = v.scope
                     AND (l.put = 1 OR json_extract(l.task_json, '$.version.id') = v.id))
                 ORDER BY v.used_ms, v.seq LIMIT 1)
             RETURNING scope, used_ms";
    let row = c.query_row(q, [], |r| Ok((r.get(0)?, r.get(1)?)));
    Ok(row.optional()?)
}

fn lease_row(c: &Connection, t: &Task, now: i64) -> Result<()> {
    c.execute(
        "INSERT INTO shared_leases (token, agent_id, scope, put, task_json, expires_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![t.token, t.agent, t.scope, t.put, js(t), now + LEASE_MS],
    )?;
    Ok(())
}

/// The scope's versions, oldest first, each once.
fn versions_of(c: &Connection, scope: &str) -> Result<Vec<VersionRef>> {
    let mut q = c.prepare(
        "SELECT DISTINCT version_json FROM shared_versions WHERE scope = ?1 ORDER BY seq",
    )?;
    let rows = q.query_map([scope], |r| r.get::<_, String>(0))?;
    rows.map(|r| Ok(de(&r?)?)).collect()
}

/// Records what the task stored, if the task still stands.
fn record(c: &Connection, t: &Task, v: &VersionRef, now: i64) -> Result<()> {
    let q = "SELECT 1 FROM shared_leases WHERE token = ?1 AND expires_ms > ?2";
    ensure!(c.prepare(q)?.exists(params![t.token, now])?, "too late");
    // What it refers to may have been found damaged meanwhile.
    let known = |v: &VersionRef| -> Result<bool> {
        let q = "SELECT 1 FROM shared_versions WHERE id = ?1";
        Ok(c.prepare(q)?.exists([&v.id])?)
    };
    if Some(v) == t.version.as_ref() {
        ensure!(known(v)?, "the version is gone");
    }
    if let Some(b) = &v.base {
        ensure!(known(b)?, "the base is gone");
    }
    // Ids are chosen here; what goes by them must be sure of one version.
    let q = "SELECT 1 FROM shared_versions WHERE id = ?1 AND (scope <> ?2 OR seq <> ?3)";
    let twice = c.prepare(q)?.exists(params![v.id, v.scope, v.seq as i64])?;
    ensure!(!twice, "another version has this id");
    // Once more if the agent did not get the answer.
    let n = c.execute(
        "INSERT INTO shared_versions (kind, key, arch, scope, seq, version_json, id, base_id,
                                      meta, agent_id, created_ms, used_ms, offered_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?11)
         ON CONFLICT (kind, key, arch) DO UPDATE SET offered_ms = excluded.offered_ms
         WHERE id = excluded.id",
        params![
            t.kind.as_str(),
            t.key,
            js(&t.arch),
            t.scope,
            v.seq as i64,
            js(v),
            v.id,
            v.base.as_ref().map(|b| &b.id),
            t.meta,
            t.agent,
            now,
            t.made_ms
        ],
    )?;
    ensure!(n == 1, "another version is stored under this key");
    Ok(())
}

/// Forgets versions nobody uses or offers, except bases of others, and scopes without any.
fn expire(c: &Connection, now: i64) -> Result<()> {
    c.execute("DELETE FROM shared_leases WHERE expires_ms <= ?1", [now])?;
    let before = now - UNUSED_MS;
    c.execute(
        "DELETE FROM shared_versions AS v WHERE max(used_ms, offered_ms) < ?1 AND kind = 'snapshot'",
        [before],
    )?;
    c.execute(
        "DELETE FROM shared_versions AS v WHERE max(used_ms, offered_ms) < ?1
           AND NOT EXISTS (SELECT 1 FROM shared_versions o WHERE o.base_id = v.id)
           AND NOT EXISTS (SELECT 1 FROM shared_leases l
                           WHERE json_extract(l.task_json, '$.base.id') = v.id)",
        [before],
    )?;
    c.execute(
        "DELETE FROM shared_scopes AS s
         WHERE NOT EXISTS (SELECT 1 FROM shared_versions v WHERE v.scope = s.name)
           AND NOT EXISTS (SELECT 1 FROM shared_leases l WHERE l.scope = s.name)",
        [],
    )?;
    Ok(())
}

enum Live {
    Busy,
    Unknown,
    Versions(Vec<u8>, Vec<VersionRef>),
}

fn live(c: &mut Connection, scope: &str, now: i64) -> Result<Live> {
    let tx = c.transaction()?;
    let q = "SELECT 1 FROM shared_leases WHERE scope = ?1 AND put = 1 AND expires_ms > ?2";
    if tx.prepare(q)?.exists(params![scope, now])? {
        return Ok(Live::Busy);
    }
    let q = "SELECT sealed_key FROM shared_scopes WHERE name = ?1";
    Ok(match tx.query_row(q, [scope], |r| r.get(0)).optional()? {
        None => Live::Unknown,
        Some(key) => Live::Versions(key, versions_of(&tx, scope)?),
    })
}

impl Inner {
    /// Whether `agent` runs orbs of an architecture this coordinator knows, and which.
    pub(super) fn arch_of(&self, agent: &crate::model::AgentId) -> Option<Arch> {
        let st = self.lock();
        let hello = st.agents.get(agent)?.hello.as_ref()?;
        let info = hello.runtimes.first()?;
        crate::model::wire::arch(info.arch).ok()
    }
}

#[cfg(test)]
mod tests;
