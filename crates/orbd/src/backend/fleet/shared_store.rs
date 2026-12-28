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
//! * store a project snapshot: the agent that has the orb whose pause published it, for
//!   [`OFFERED_MS`] after that pause;
//! * fetch one: an agent that has an orb which was placed to start from it;
//! * store an image: the agents in `store.images_from`; fetch one: every agent.
//!
//! A granted task names the objects the agent may read, and the scope it may add objects
//! to. Objects are never replaced, and what was stored earlier is pinned by its hash: an
//! agent can spoil only the version it stores itself.
//!
//! Crash points: `store::after_note`, `::before_commit`, `::after_commit`.
//! `store::get_ms=return(<ms>)` slows every read down.

use super::Inner;
use crate::config::coordinator::StoreConfig;
use crate::coordinator::db::Db;
use crate::model::{
    Arch, CommandOutcome, InitialDiskSource, Location, OrbSpec, SnapshotDisposition, unix_ms_now,
};
use crate::secrets;
use anyhow::{Context, Result, bail, ensure};
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use orbd_proto::control::v1 as pb;
use orbd_store::bucket::Bucket;
use orbd_store::crypto::{self, Key, ScopeKeys};
use orbd_store::manifest::{Manifest, VersionRef};
use orbd_store::{MAX_OBJECT, Object, Objects, Store};
use pb::store_refusal::Reason;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Semaphore;
use tonic::{Status, Streaming};

const HOUR_MS: i64 = 3_600_000;
/// How long a task lives without being used.
const LEASE_MS: i64 = 600_000;
/// A version that nobody offered again or fetched for this long is deleted.
const UNUSED_MS: i64 = 72 * HOUR_MS;
/// How long after the pause that published it a project snapshot is taken.
const OFFERED_MS: i64 = 72 * HOUR_MS;
/// gc leaves objects younger than this alone.
const GRACE: Duration = Duration::from_secs(3600);
const GC_EVERY: Duration = Duration::from_secs(3600);
/// After trouble with the folder or bucket it is left alone this long.
const DOWN: Duration = Duration::from_secs(60);
/// For one object, or one question to the store.
const IO_TIMEOUT: Duration = Duration::from_secs(60);
/// For an agent to send or take one object.
const NET_TIMEOUT: Duration = Duration::from_secs(120);
/// A folder's disk is not filled further than this.
const KEEP_FREE: u64 = 10 << 30;
/// Objects in memory at a time, coming in and going out.
const PUTS: usize = 6;
const GETS: usize = 24;
const PART: usize = 1 << 20;
const MAX_META: usize = 16 << 10;
/// Larger disks are not stored (bounds the memory a manifest takes).
const MAX_DISK: u64 = 512 << 30;
/// In the store: whose it is.
const NOTE: &str = "orbd-store.json";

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
    seq: i64,
    /// To fetch, or the last one of the scope.
    version: Option<VersionRef>,
    base: Option<VersionRef>,
    /// Key of the image that `base` is.
    base_image: String,
    meta: String,
}

struct Lease {
    task: Task,
    /// Names of the objects of `version` and `base`.
    readable: HashSet<String>,
    expires_ms: AtomicI64,
}

pub(super) struct SharedStore {
    cfg: StoreConfig,
    key_file: PathBuf,
    db: Db,
    open: Mutex<Option<Arc<Open>>>,
    down_until_ms: AtomicI64,
    /// Bytes in the store: as gc last counted, and what was stored since.
    used: AtomicU64,
    leases: Mutex<HashMap<String, Arc<Lease>>>,
    puts: Arc<Semaphore>,
    gets: Arc<Semaphore>,
    /// When each scope was last checked for damage.
    checked: Mutex<HashMap<String, i64>>,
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

/// The same answer whatever is wrong with a token.
fn not_yours() -> Status {
    Status::permission_denied("no such store task for this agent")
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

async fn timed<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(IO_TIMEOUT, f)
        .await
        .context("the store does not answer")?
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
        let note = timed(self.bucket.read_note(NOTE)).await?;
        let note = note.and_then(|b| serde_json::from_slice::<Note>(&b).ok());
        ensure!(
            note.as_ref() == Some(&self.note),
            "{NOTE} is gone or another"
        );
        Ok(())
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
        tokio::spawn(shutdown.run_until_cancelled_owned(async move {
            let mut gc_at = tokio::time::Instant::now();
            loop {
                if lock(&run.open).is_none() {
                    match run.open().await {
                        Ok(()) => tracing::info!(url = %run.cfg.url, "shared store ready"),
                        Err(e) => {
                            tracing::error!(url = %run.cfg.url, error = %format!("{e:#}"), "shared store not used; orbs run without it");
                        }
                    }
                }
                let up = run.ready().is_some();
                metrics::gauge!("orbd_shared_store_up").set(up as u8 as f64);
                if up && tokio::time::Instant::now() >= gc_at {
                    if let Err(e) = run.gc(GRACE).await {
                        run.trouble(&e);
                    }
                    gc_at = tokio::time::Instant::now() + GC_EVERY;
                }
                tokio::time::sleep(DOWN).await;
            }
        }));
        s
    }

    fn new(cfg: &StoreConfig, state_dir: &std::path::Path, db: Db) -> Self {
        Self {
            cfg: cfg.clone(),
            key_file: cfg.key_file(state_dir),
            db,
            open: Mutex::default(),
            down_until_ms: 0.into(),
            used: 0.into(),
            leases: Mutex::default(),
            puts: Arc::new(Semaphore::new(PUTS)),
            gets: Arc::new(Semaphore::new(GETS)),
            checked: Mutex::default(),
        }
    }

    /// Opens the store if it is the one the database knows, or a new one. Anything else
    /// is refused: a disk that is not mounted looks like an empty store.
    async fn open(&self) -> Result<()> {
        let bucket = Bucket::open(&self.cfg.url)?;
        let note: Option<Note> = match timed(bucket.read_note(NOTE)).await? {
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
                timed(bucket.write_note(NOTE, js(&n).into())).await?;
                crate::crash_point!("store::after_note");
                self.remember(Some(n.id.clone())).await?;
                (n, master)
            }
        };
        let store: Store = Arc::new(bucket.clone());
        *lock(&self.open) = Some(Arc::new(Open {
            bucket,
            store,
            master,
            note,
        }));
        Ok(())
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
        if now_ms() < self.down_until_ms.load(Ordering::Relaxed) {
            return None;
        }
        lock(&self.open).clone()
    }

    /// The store failed: nobody waits for it for a while.
    fn trouble(&self, e: &anyhow::Error) {
        let now = now_ms();
        let until = now + DOWN.as_millis() as i64;
        if self.down_until_ms.swap(until, Ordering::Relaxed) < now {
            tracing::warn!(error = %format!("{e:#}"), "the shared store has trouble; orbs run without it");
            metrics::counter!("orbd_shared_store_errors_total").increment(1);
        }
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
        &self,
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

    async fn grant(&self, ask: Ask) -> Result<Result<pb::StoreTask, Reason>> {
        let Some(open) = self.ready() else {
            return Ok(Err(Reason::Unavailable));
        };
        if ask.put && !self.has_room().await {
            return Ok(Err(Reason::Unavailable));
        }
        let (o, now) = (open.clone(), now_ms());
        let task = self
            .db
            .call(move |c| {
                let tx = c.transaction()?;
                let task = plan(&tx, &o, ask, now)?;
                tx.commit()?;
                Ok(task)
            })
            .await?;
        let task = match task {
            Ok(t) => t,
            Err(why) => return Ok(Err(why)),
        };
        let (token, put) = (task.token.clone(), task.put);
        if put {
            lock(&self.leases).retain(|_, l| !l.task.put || l.task.agent != task.agent);
        }
        match self.grant_task(&open, task, now + LEASE_MS).await {
            Ok(t) => Ok(Ok(t)),
            Err(e) => {
                self.release(&token).await;
                let (kind, damage) = (
                    if put { "store" } else { "fetch" },
                    orbd_store::is_damage(&e),
                );
                tracing::warn!(error = %format!("{e:#}"), "cannot {kind} by the shared store");
                if !damage {
                    self.trouble(&e);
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
            let m = match timed(Manifest::root(&open.store, &keys, &v)).await {
                Ok(m) => m,
                Err(e) if task.put && orbd_store::is_damage(&e) => {
                    tracing::warn!(error = %format!("{e:#}"), "storing without an earlier version");
                    continue;
                }
                Err(e) => return Err(e),
            };
            names.insert(v.object()?.to_string());
            let there = match task.put {
                true => timed(open.bucket.packs(&v.scope)).await?,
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
    async fn has_room(&self) -> bool {
        if self.used.load(Ordering::Relaxed) >= self.cfg.max_gib << 30 {
            return false;
        }
        if !self.cfg.url.starts_with('/') {
            return true;
        }
        let folder = PathBuf::from(&self.cfg.url);
        let free = tokio::task::spawn_blocking(move || orbd_store::disk::free_bytes(&folder));
        let free = tokio::time::timeout(Duration::from_secs(5), free).await;
        matches!(free, Ok(Ok(Ok(free))) if free > KEEP_FREE)
    }

    /// The task `token` of `agent`, whose use renews it.
    async fn lease(&self, agent: &str, token: &str) -> Result<(Arc<Open>, Arc<Lease>), Status> {
        let open = self
            .ready()
            .ok_or_else(|| Status::unavailable("the shared store is not working"))?;
        let known = lock(&self.leases).get(token).cloned();
        let lease = match known {
            Some(l) => l,
            // Granted before the coordinator restarted.
            None => {
                let t = token.to_owned();
                let q = "SELECT task_json, expires_ms FROM shared_leases WHERE token = ?1";
                let row: Option<(String, i64)> = self
                    .db
                    .call(move |c| {
                        let row = c.query_row(q, [t], |r| Ok((r.get(0)?, r.get(1)?)));
                        Ok(row.optional()?)
                    })
                    .await
                    .map_err(|e| self.internal(e))?;
                let (task, expires) = row.ok_or_else(not_yours)?;
                let mut task: Task =
                    serde_json::from_str(&task).map_err(|e| self.internal(e.into()))?;
                if task.agent != agent || expires <= now_ms() {
                    return Err(not_yours());
                }
                let (names, _) = self
                    .contents(&open, &mut task)
                    .await
                    .map_err(|e| self.io_error(e))?;
                self.keep(task, names, expires)
            }
        };
        let now = now_ms();
        let left = lease.expires_ms.load(Ordering::Relaxed) - now;
        if lease.task.agent != agent || left <= 0 {
            return Err(not_yours());
        }
        if left < LEASE_MS * 3 / 4 {
            let (t, until) = (token.to_owned(), now + LEASE_MS);
            let q = "UPDATE shared_leases SET expires_ms = ?2 WHERE token = ?1 AND expires_ms > ?3";
            let n = self
                .db
                .call(move |c| Ok(c.execute(q, params![t, until, now])?));
            if n.await.map_err(|e| self.internal(e))? == 0 {
                return Err(not_yours());
            }
            lease.expires_ms.store(until, Ordering::Relaxed);
        }
        Ok((open, lease))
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

    fn io_error(&self, e: anyhow::Error) -> Status {
        if orbd_store::is_damage(&e) {
            tracing::warn!(error = %format!("{e:#}"), "the shared store lacks an object");
            return Status::not_found("not in the store as it was stored");
        }
        self.trouble(&e);
        Status::unavailable("the shared store is not working")
    }

    pub async fn renew(&self, agent: &str, token: &str) -> Result<(), Status> {
        self.lease(agent, token).await.map(|_| ())
    }

    pub async fn put(&self, agent: &str, mut from: Streaming<pb::StorePart>) -> Result<(), Status> {
        let part = async |from: &mut Streaming<pb::StorePart>| {
            tokio::time::timeout(NET_TIMEOUT, from.message())
                .await
                .map_err(|_| Status::deadline_exceeded("no data"))?
        };
        let first = part(&mut from)
            .await?
            .ok_or_else(|| Status::invalid_argument("no data"))?;
        let (open, lease) = self.lease(agent, &first.token).await?;
        let o: Object = first.object.parse().map_err(|_| not_yours())?;
        let t = &lease.task;
        let new = match &o {
            Object::Pack { .. } => true,
            Object::Manifest { seq, .. } => *seq == t.seq as u64,
        };
        if !t.put || o.scope() != t.scope || !new {
            return Err(not_yours());
        }
        let _permit = self.puts.acquire().await.expect("never closed");
        let mut data = BytesMut::from(&first.data[..]);
        while let Some(p) = part(&mut from).await? {
            if data.len() + p.data.len() > MAX_OBJECT {
                return Err(Status::invalid_argument("too large"));
            }
            data.extend_from_slice(&p.data);
        }
        if !self.has_room().await {
            return Err(Status::resource_exhausted("the shared store is full"));
        }
        let len = data.len() as u64;
        timed(open.bucket.put(&o, data.freeze()))
            .await
            .map_err(|e| self.io_error(e))?;
        self.used.fetch_add(len, Ordering::Relaxed);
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
        let permit = self.gets.clone().acquire_owned().await;
        #[cfg(feature = "failpoints")]
        if let Some(ms) = fail::eval("store::get_ms", |a| a.and_then(|a| a.parse::<u64>().ok())) {
            tokio::time::sleep(Duration::from_millis(ms.unwrap_or(0))).await;
        }
        let data = timed(open.bucket.get_range(&o, r.offset..end))
            .await
            .map_err(|e| self.io_error(e))?;
        metrics::counter!("orbd_shared_store_bytes_total", "direction" => "out")
            .increment(data.len() as u64);
        // Cut off, it is shorter than asked for, which the agent notices.
        let parts = futures::stream::unfold((data, permit), |(mut data, permit)| async move {
            if data.is_empty() {
                return None;
            }
            let part: Bytes = data.split_to(PART.min(data.len()));
            let part = pb::StorePart {
                data: part.to_vec(),
                ..Default::default()
            };
            Some((Ok(part), (data, permit)))
        });
        Ok(parts.take_until(tokio::time::sleep(NET_TIMEOUT)))
    }

    /// Ends a task. Returns the project snapshot that `agent` says it fetched.
    pub async fn end(
        self: &Arc<Self>,
        agent: &str,
        r: pb::StoreEndRequest,
    ) -> Result<Option<String>, Status> {
        let (open, lease) = self.lease(agent, &r.token).await?;
        let t = &lease.task;
        let what = if t.put { "put" } else { "get" };
        let result = if t.put && !r.version.is_empty() {
            let done = self.commit(&open, t, &r.version).await;
            if let Err(e) = &done {
                tracing::warn!(agent, error = %format!("{e:#}"), "not recorded in the shared store");
            }
            if done.is_ok() { "stored" } else { "refused" }
        } else if r.damaged {
            let (s, scopes) = (self.clone(), t.clone());
            tokio::spawn(async move { s.check_damage(&open, &scopes).await });
            "damaged"
        } else if t.put {
            "given_up"
        } else {
            "fetched"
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
        if !unchanged {
            ensure!(
                v.scope == t.scope && v.seq == t.seq as u64,
                "another task's"
            );
            ensure!(v.disk_size <= MAX_DISK, "the disk is too large");
            ensure!(
                v.base.is_none() || v.base.as_deref() == t.base.as_ref(),
                "another base"
            );
            let (_, keys) = open.keys(&t.scope, &self.sealed_key(&t.scope).await?)?;
            let m = timed(Manifest::root(&open.store, &keys, &v)).await?;
            let there = timed(open.bucket.packs(&t.scope)).await?;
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
        Ok(())
    }

    /// An agent could not use what it fetched: whatever is damaged in those scopes is
    /// forgotten, and stored again by who still has it.
    async fn check_damage(&self, open: &Open, t: &Task) {
        let scopes = std::iter::once(&t.scope).chain(t.base.as_ref().map(|b| &b.scope));
        for scope in scopes {
            let now = now_ms();
            let hour_ago = now - HOUR_MS;
            let mut checked = lock(&self.checked).clone();
            checked.retain(|_, at| *at > hour_ago);
            if checked.insert(scope.clone(), now).is_some() {
                continue;
            }
            *lock(&self.checked) = checked;
            match self.forget_damaged(open, scope).await {
                Ok(0) => tracing::info!(%scope, "nothing in the shared store is damaged there"),
                Ok(n) => {
                    tracing::warn!(%scope, versions = n, "forgot damaged versions in the shared store");
                    metrics::counter!("orbd_shared_store_damaged_total").increment(n);
                }
                Err(e) => self.trouble(&e),
            }
        }
    }

    async fn forget_damaged(&self, open: &Open, scope: &str) -> Result<u64> {
        open.check().await?;
        let s = scope.to_owned();
        let versions = self.db.call(move |c| versions_of(c, &s)).await?;
        let (_, keys) = open.keys(scope, &self.sealed_key(scope).await?)?;
        let packs = timed(open.bucket.packs(scope)).await?;
        let mut bad = Vec::new();
        for v in versions {
            let whole = async {
                let m = Manifest::load(&open.store, &keys, &v).await?;
                ensure!(
                    m.packs.iter().all(|p| packs.get(&p.id) == Some(&p.len)),
                    "a pack is missing or cut short"
                );
                orbd_store::read::verify(&open.store, scope, &keys, &m, 2).await
            };
            match whole.await {
                Ok(_) => {}
                Err(e) if orbd_store::is_damage(&e) => bad.push(v.id),
                Err(e) => return Err(e),
            }
        }
        // Not because the disk went away meanwhile.
        open.check().await?;
        let n = bad.len() as u64;
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                for id in bad {
                    let q = "DELETE FROM shared_versions WHERE id = ?1 OR base_id = ?1";
                    tx.execute(q, [id])?;
                }
                Ok(tx.commit()?)
            })
            .await?;
        Ok(n)
    }

    /// Forgets what is no longer used, then deletes the objects nothing refers to.
    async fn gc(&self, grace: Duration) -> Result<()> {
        let Some(open) = self.ready() else {
            return Ok(());
        };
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
        let mut used = 0;
        for scope in timed(open.bucket.scopes()).await? {
            let live = async {
                let s = scope.clone();
                let (sealed, versions) = match self.db.call(move |c| live(c, &s, now_ms())).await? {
                    Live::Busy => return Ok(None),
                    // Scopes are recorded before their objects, under names never used
                    // again: these are of one forgotten.
                    Live::Unknown => {
                        return Ok(Some((ScopeKeys::new(&scope, &[0; 32]), vec![])));
                    }
                    Live::Versions(k, v) => (k, v),
                };
                Ok(Some((open.keys(&scope, &sealed)?.1, versions)))
            };
            match orbd_store::gc::gc(&open.bucket, &scope, grace, live).await {
                Ok(r) => {
                    used += r.kept_bytes;
                    metrics::counter!("orbd_shared_store_deleted_bytes_total")
                        .increment(r.deleted_bytes);
                }
                Err(e) if orbd_store::is_damage(&e) => {
                    tracing::warn!(%scope, error = %format!("{e:#}"), "a version in the shared store cannot be read");
                    self.forget_damaged(&open, &scope).await?;
                }
                Err(e) => return Err(e),
            }
        }
        self.used.store(used, Ordering::Relaxed);
        metrics::gauge!("orbd_shared_store_bytes").set(used as f64);
        let q = "SELECT count(*) FROM shared_versions WHERE kind = ?1";
        for k in [Kind::Snapshot, Kind::Image] {
            let n: u32 = self
                .db
                .call(move |c| Ok(c.query_row(q, [k.as_str()], |r| r.get(0))?))
                .await?;
            metrics::gauge!("orbd_shared_store_versions", "kind" => k.as_str()).set(n as f64);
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
}

fn de<T: serde::de::DeserializeOwned>(s: &str) -> serde_json::Result<T> {
    serde_json::from_str(s)
}

/// The spec of the orb at `at` whose pause published the snapshot `key`.
fn published_by(c: &Connection, at: &str, key: &str, now: i64) -> Result<Option<OrbSpec>> {
    let mut q = c.prepare(
        "SELECT o.spec_json, m.outcome_json FROM commands m JOIN orbs o ON o.id = m.orb_id
         WHERE json_extract(m.action_json, '$.publish_snapshot') = ?1 AND m.status = 'terminal'
           AND m.outcome_json IS NOT NULL AND m.terminal_ms > ?2 AND o.location_json = ?3",
    )?;
    let since = now - OFFERED_MS;
    let rows = q.query_map(params![key, since, at], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    for row in rows {
        let (spec, outcome) = row?;
        let outcome: CommandOutcome = de(&outcome)?;
        if matches!(outcome.snapshot, SnapshotDisposition::Published { snapshot } if snapshot.key.as_str() == key)
        {
            return Ok(Some(de(&spec)?));
        }
    }
    Ok(None)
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

fn newest_image(c: &Connection, arch: Arch) -> Result<Option<VersionRef>> {
    let q = "SELECT version_json FROM shared_versions WHERE kind = 'image' AND arch = ?1
             ORDER BY created_ms DESC, seq DESC LIMIT 1";
    let v: Option<String> = c.query_row(q, [js(&arch)], |r| r.get(0)).optional()?;
    Ok(v.map(|v| de(&v)).transpose()?)
}

fn touch(c: &Connection, kind: Kind, key: &str, now: i64) -> Result<()> {
    let q = "UPDATE shared_versions SET used_ms = ?3 WHERE kind = ?1 AND key = ?2";
    c.execute(q, params![kind.as_str(), key, now])?;
    Ok(())
}

/// Decides on what an agent asks, and records the task.
fn plan(c: &Connection, open: &Open, a: Ask, now: i64) -> Result<Result<Task, Reason>> {
    let spec = match (a.kind, a.put) {
        (Kind::Snapshot, true) => published_by(c, &a.at, &a.key, now)?,
        (Kind::Snapshot, false) => starts_from(c, &a.at, &a.key)?,
        (Kind::Image, _) => None,
    };
    let arch = match (a.kind, &spec) {
        (Kind::Snapshot, Some(s)) => s.template.requirements.arch,
        (Kind::Snapshot, None) => {
            // Its own, which it still has: kept, though too old to be stored again.
            if a.put && touch_own(c, &a, now)? {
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
        let q = "UPDATE shared_versions SET key = id WHERE id = ?1";
        c.execute(q, [&by.version.id])?;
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
        version: None,
        base: None,
        base_image: String::new(),
        meta: a.meta,
    };
    if !a.put {
        let Some(row) = found else {
            return Ok(Err(Reason::Absent));
        };
        touch(c, a.kind, &task.key, now)?;
        task.scope = row.scope;
        task.base = row.version.base.as_deref().cloned();
        if let Some(b) = &task.base {
            let q = "SELECT key FROM shared_versions WHERE id = ?1 AND kind = 'image'";
            let key = c.query_row(q, [&b.id], |r| r.get(0)).optional()?;
            task.base_image = key.unwrap_or_default();
        }
        task.version = Some(row.version);
        task.meta = row.meta;
        lease_row(c, &task, now)?;
        return Ok(Ok(task));
    }
    if found.is_some() {
        touch(c, a.kind, &task.key, now)?;
        return Ok(Err(Reason::Stored));
    }

    // Beside what it shares most with: the snapshot its orb started from, or the images.
    let beside = match (a.kind, spec.map(|s| s.initial_disk)) {
        (Kind::Snapshot, Some(InitialDiskSource::ProjectSnapshot { snapshot, .. })) => {
            find(c, Kind::Snapshot, snapshot.key.as_str(), arch)?.map(|r| r.scope)
        }
        (Kind::Snapshot, _) => None,
        (Kind::Image, _) => newest_image(c, arch)?.map(|v| v.scope),
    };
    // An agent stores one disk at a time: what it stored when it or its connection died
    // is over.
    let q = "DELETE FROM shared_leases WHERE put = 1 AND agent_id = ?1";
    c.execute(q, [&task.agent])?;
    let running = "SELECT 1 FROM shared_leases WHERE put = 1 AND expires_ms > ?1
                   AND (scope = ?2 OR json_extract(task_json, '$.key') = ?3)";
    let scope = beside.clone().unwrap_or_default();
    if c.prepare(running)?.exists(params![now, scope, task.key])? {
        return Ok(Err(Reason::Busy));
    }
    match beside {
        Some(s) => {
            task.version = versions_of(c, &s)?.pop();
            task.scope = s;
        }
        None => {
            task.scope = hex::encode(crypto::random::<16>()?);
            let sealed = crypto::wrap(&open.master, &task.scope, &crypto::random()?)?;
            let q = "INSERT INTO shared_scopes (name, sealed_key, next_seq) VALUES (?1, ?2, 1)";
            c.execute(q, params![task.scope, sealed])?;
        }
    }
    if a.kind == Kind::Snapshot {
        task.base = match task.version.as_ref().and_then(|v| v.base.as_deref()) {
            Some(b) => Some(b.clone()),
            // Maybe not the image its orb was made from, but most of it is the same.
            None => newest_image(c, arch)?,
        };
    }
    let q = "UPDATE shared_scopes SET next_seq = next_seq + 1 WHERE name = ?1
             RETURNING next_seq - 1";
    task.seq = c.query_row(q, [&task.scope], |r| r.get(0))?;
    lease_row(c, &task, now)?;
    Ok(Ok(task))
}

fn touch_own(c: &Connection, a: &Ask, now: i64) -> Result<bool> {
    let q = "UPDATE shared_versions SET used_ms = ?4
             WHERE kind = ?1 AND key = ?2 AND agent_id = ?3";
    Ok(c.execute(q, params![a.kind.as_str(), a.key, a.agent, now])? > 0)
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
    // Once more if the agent did not get the answer.
    let n = c.execute(
        "INSERT INTO shared_versions (kind, key, arch, scope, seq, version_json, id, base_id,
                                      meta, agent_id, created_ms, used_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)
         ON CONFLICT (kind, key, arch) DO UPDATE SET used_ms = excluded.used_ms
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
            now
        ],
    )?;
    ensure!(n == 1, "another version is stored under this key");
    Ok(())
}

/// Forgets versions nobody uses, except bases of others, and scopes without any.
fn expire(c: &Connection, now: i64) -> Result<()> {
    c.execute("DELETE FROM shared_leases WHERE expires_ms <= ?1", [now])?;
    let before = now - UNUSED_MS;
    c.execute(
        "DELETE FROM shared_versions AS v WHERE used_ms < ?1 AND kind = 'snapshot'",
        [before],
    )?;
    c.execute(
        "DELETE FROM shared_versions AS v WHERE used_ms < ?1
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
