//! This agent's use of the shared store, which the coordinator keeps (see
//! `backend::fleet::shared_store` for who may do what): a cache of project snapshots and
//! prepared images. Everything here may fail at any time, and orbs then start and pause as
//! they do without it.
//!
//! * After a pause published a project snapshot, and hourly, the snapshots published here
//!   are offered and, if the store lacks them, stored: one at a time, on threads of the
//!   lowest priority, at `ORBD_MOVE_MIB_S`. A published snapshot never changes, so this
//!   holds up neither the pause nor the orb.
//! * A new orb whose snapshot is not here waits for it to be fetched, up to
//!   `ORBD_STORE_WAIT_SECS` and as long as enough of Amp's five minutes stays for starting
//!   it ([`KEEP_FOR_START`]). A fetch that takes longer goes on, at that rate, for the
//!   next orb.
//! * Agents in the coordinator's `store.images_from` store the images they prepared; every
//!   agent asks for one before it prepares it itself.
//!
//! What is fetched is checked chunk by chunk, and gets its name here only once it is
//! complete and on disk.
//!
//! Crash points: `agent::store::fetched`, `::installed`, `::stored`.

use super::{Shared, db, identity::Identity};
use crate::model::{ProjectSnapshotKey, unix_ms_now};
use crate::runtime::OpContext;
use crate::runtime::vm::{self, BASES};
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use orbd_proto::control::v1 as pb;
use orbd_proto::control::v1::agent_control_client::AgentControlClient;
use orbd_store::crypto::ScopeKeys;
use orbd_store::get::{GetOptions, Progress, Room};
use orbd_store::manifest::VersionRef;
use orbd_store::put::PutOptions;
use orbd_store::{Cancel, Object, Objects, RateLimit, Store};
use pb::store_begin_request::What;
use pb::store_refusal::Reason;
use std::collections::HashMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use tonic::{Code, Status};

/// Of the time a spawn has, what is left for creating the disk (from the image, if it
/// comes to that) and starting the orb.
const KEEP_FOR_START: Duration = Duration::from_secs(100);
/// A fetch has this long before it is judged by its speed.
const FIRST_LOOK: Duration = Duration::from_secs(15);
/// Disk a fetch leaves free beyond the agent's reserve, for the orbs here.
const KEEP_FREE: u64 = 20 << 30;
const EVERY: Duration = Duration::from_secs(3600);
/// After something was refused only for now.
const AGAIN: Duration = Duration::from_secs(60);
/// After a failure, or while the store takes nothing.
const LATER: Duration = Duration::from_secs(300);
/// From a publication until the coordinator surely knows of it.
const SETTLE: Duration = Duration::from_secs(3);
/// How long something is asked for while the coordinator does not answer (it restarts) or
/// its store has trouble, which it tries again after a minute.
const RETRY: Duration = Duration::from_secs(180);
const _: () = assert!(RETRY.as_secs() > 2 * crate::backend::fleet::STORE_DOWN.as_secs());
/// An upload waits longer, and goes on with what it has stored: nobody waits for it.
const PUT_RETRY: Duration = Duration::from_secs(1800);
const CALL_TIMEOUT: Duration = Duration::from_secs(120);
/// For the coordinator to take one object and put it into a bucket far away.
const PUT_TIMEOUT: Duration = Duration::from_secs(960);
/// What a disk is copied at, at least, where files cannot be cloned.
const COPY_RATE: u64 = 100 << 20;
/// Everything about fetching one image; then it is prepared here.
const IMAGE_TIMEOUT: Duration = Duration::from_secs(600);
/// How long the first session is waited for, which tells whether there is a store.
const FIRST_SESSION: Duration = Duration::from_secs(20);
const PART: usize = 1 << 20;
const MAX_DISK: u64 = crate::backend::fleet::STORE_MAX_DISK;
/// How often a fetch looks whether other writes took the space it counted on.
const LOOK: Duration = Duration::from_secs(1);

/// What the coordinator last said: None until it said anything.
type Said = Option<Option<pb::SharedStore>>;

pub(crate) struct SharedStore {
    identity: Identity,
    said: watch::Sender<Said>,
    offer: Notify,
    /// For what no orb waits for.
    background: Arc<RateLimit>,
    move_rate: u64,
    /// The longest an orb waits for its snapshot.
    wait: Duration,
    /// By the snapshot's key, or `image:` and the image's.
    fetches: Mutex<HashMap<String, Fetch>>,
    /// Held while a fetch counts the room there is and takes its part of it.
    taking: Mutex<()>,
}

#[derive(Clone)]
struct Fetch {
    progress: Arc<Progress>,
    rate: Arc<RateLimit>,
    /// Turns true when it is over, however it ended.
    done: watch::Receiver<bool>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl SharedStore {
    pub fn new(identity: Identity, move_rate: u64, wait: Duration) -> Self {
        Self {
            identity,
            said: watch::Sender::new(None),
            offer: Notify::new(),
            background: Arc::new(RateLimit::new(move_rate)),
            move_rate,
            wait,
            fetches: Mutex::default(),
            taking: Mutex::default(),
        }
    }

    /// A session has started: whether there is a store.
    pub fn welcome(&self, store: Option<pb::SharedStore>) {
        self.said.send_replace(Some(store));
        self.offer.notify_one();
    }

    /// A project snapshot was published here.
    pub fn offer_soon(&self) {
        self.offer.notify_one();
    }

    fn there(&self) -> Option<pb::SharedStore> {
        (*self.said.borrow()).flatten()
    }

    /// The same, once the first session since this agent started has said it. Without a
    /// session there is nobody to report an orb's start to either.
    async fn there_soon(&self, within: Duration) -> Option<pb::SharedStore> {
        let mut said = self.said.subscribe();
        let known = said.wait_for(|s| s.is_some());
        let _ = tokio::time::timeout(within, known).await;
        self.there()
    }

    /// What the fetches running may still write.
    pub fn disk_in_flight(&self) -> u64 {
        lock(&self.fetches)
            .values()
            .map(|f| f.progress.left())
            .sum()
    }

    /// On a connection of its own, so that nothing holds up the session.
    async fn begin(
        &self,
        what: What,
        put: bool,
        meta: String,
        cancel: &CancellationToken,
    ) -> Result<Result<Granted, Reason>> {
        let ask = async {
            fail::fail_point!("agent::store::begin", |_| bail!("injected"));
            let channel = self.identity.mtls_channel().await?;
            let r = pb::StoreBeginRequest {
                what: Some(what),
                put,
                meta,
            };
            let mut client = AgentControlClient::new(channel.clone());
            let reply = client.store_begin(r).await?.into_inner().reply;
            anyhow::Ok((channel, reply))
        };
        let ask = tokio::time::timeout(CALL_TIMEOUT, ask);
        let (channel, reply) = tokio::select! {
            r = ask => r.context("the coordinator does not answer")??,
            _ = cancel.cancelled() => bail!("cancelled"),
        };
        use pb::store_begin_reply::Reply;
        let t = match reply.context("no answer")? {
            Reply::Granted(t) => t,
            Reply::Refused(r) => return Ok(Err(r.reason())),
        };
        let remote = Remote {
            channel,
            token: t.token.clone(),
            cancel: cancel.clone(),
        };
        Granted::new(remote, t).map(Ok)
    }
}

/// How a task ended.
enum End<'a> {
    /// The new version is in the store.
    Stored(&'a VersionRef),
    /// What was fetched has its name here now.
    Fetched,
    /// What was fetched is not what was stored.
    Damaged,
    Failed,
}

/// A task the coordinator granted.
struct Granted {
    remote: Remote,
    store: Store,
    keys: ScopeKeys,
    version: Option<VersionRef>,
    base: Option<(VersionRef, ScopeKeys)>,
    task: pb::StoreTask,
}

impl Granted {
    fn new(remote: Remote, task: pb::StoreTask) -> Result<Self> {
        let keys = |scope: &str, key: &[u8]| -> Result<ScopeKeys> {
            Ok(ScopeKeys::new(scope, key.try_into().context("bad key")?))
        };
        let version = |s: &str| -> Result<Option<VersionRef>> {
            (!s.is_empty())
                .then(|| serde_json::from_str(s).context("bad version"))
                .transpose()
        };
        let base = match version(&task.base)? {
            Some(b) => {
                let k = keys(&b.scope, &task.base_key)?;
                Some((b, k))
            }
            None => None,
        };
        Ok(Self {
            store: Arc::new(remote.clone()),
            keys: keys(&task.scope, &task.key)?,
            version: version(&task.version)?,
            base,
            remote,
            task,
        })
    }

    /// Runs `work`, and keeps the task from running out meanwhile. When the agent stops,
    /// `work` is told, and ends soon.
    async fn during<T>(&self, cancel: &Cancel, work: impl Future<Output = T>) -> T {
        let every = Duration::from_secs((self.task.lease_secs as u64 / 4).max(1));
        let keep = async {
            loop {
                tokio::time::sleep(every).await;
                let token = self.task.token.clone();
                let mut client = self.remote.client();
                let r = client.store_renew(pb::StoreRenewRequest { token }).await;
                if let Err(e) = r {
                    tracing::debug!(error = e.message(), "renewing a shared store task");
                }
            }
        };
        let stop = async {
            self.remote.cancel.cancelled().await;
            cancel.cancel();
            std::future::pending::<()>().await
        };
        tokio::select! {
            r = work => r,
            _ = keep => unreachable!(),
            _ = stop => unreachable!(),
        }
    }

    async fn end(&self, how: End<'_>) -> Result<()> {
        let version = match how {
            End::Stored(v) => serde_json::to_string(v)?,
            _ => String::new(),
        };
        // Otherwise the task runs out by itself.
        let patience = match how {
            End::Stored(_) => PUT_RETRY,
            _ => Duration::from_secs(5),
        };
        let r = pb::StoreEndRequest {
            token: self.task.token.clone(),
            version,
            damaged: matches!(how, End::Damaged),
            fetched: matches!(how, End::Fetched),
        };
        let end = async |mut c: AgentControlClient<Channel>, r| c.store_end(r).await.map(|_| ());
        self.remote
            .retried(patience, CALL_TIMEOUT, || {
                end(self.remote.client(), r.clone())
            })
            .await
    }

    async fn end_quietly(&self, how: End<'_>) {
        if let Err(e) = self.end(how).await {
            tracing::debug!(error = %format!("{e:#}"), "ending a shared store task");
        }
    }

    /// Fetches the version to the new file `dest`.
    async fn fetch(&self, dest: &Path, o: GetOptions) -> Result<()> {
        let v = self.version.as_ref().context("no version")?;
        ensure!(v.disk_size <= MAX_DISK, "the disk is too large");
        let cancel = o.cancel.clone();
        let base = self.base.as_ref().map(|b| &b.1);
        let get = orbd_store::get::get(&self.store, v, &self.keys, base, dest, o);
        let r = match self.during(&cancel, get).await {
            Ok(r) => r,
            Err(e) => {
                // The coordinator looks for itself; a wrong guess costs it only that.
                let how = match orbd_store::is_damage(&e) {
                    true => End::Damaged,
                    false => End::Failed,
                };
                self.end_quietly(how).await;
                return Err(e);
            }
        };
        tracing::info!(
            mib = (r.chunks * orbd_store::CHUNK as u64) >> 20,
            downloaded_mib = r.download_bytes >> 20,
            from_image_mib = (r.from_base_image * orbd_store::CHUNK as u64) >> 20,
            from_older_mib = (r.from_old_copy * orbd_store::CHUNK as u64) >> 20,
            "fetched from the shared store"
        );
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the disk takes up to {needs} MiB, and there is room for {room}")]
struct NoRoom {
    needs: u64,
    room: u64,
}

/// The store's objects, by way of the coordinator.
#[derive(Clone)]
struct Remote {
    channel: Channel,
    token: String,
    cancel: CancellationToken,
}

impl Remote {
    fn client(&self) -> AgentControlClient<Channel> {
        AgentControlClient::new(self.channel.clone())
    }

    /// `f` again while the coordinator is away or its store has trouble.
    async fn retried<T, F>(
        &self,
        patience: Duration,
        timeout: Duration,
        f: impl Fn() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let started = Instant::now();
        let mut wait = Duration::from_millis(100);
        loop {
            let r = tokio::select! {
                r = tokio::time::timeout(timeout, f()) => r,
                _ = self.cancel.cancelled() => bail!("cancelled"),
            };
            let e = match r {
                Ok(Ok(t)) => return Ok(t),
                Ok(Err(e)) => e,
                Err(_) => Status::deadline_exceeded("the coordinator does not answer"),
            };
            let passing = matches!(
                e.code(),
                Code::Unavailable | Code::Unknown | Code::Cancelled | Code::DeadlineExceeded
            );
            if e.code() == Code::NotFound {
                return Err(anyhow::Error::from(e).context(orbd_store::Damage));
            }
            if !passing || started.elapsed() + wait > patience {
                return Err(e.into());
            }
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.cancel.cancelled() => bail!("cancelled"),
            }
            wait = (wait * 2).min(Duration::from_secs(10));
        }
    }
}

async fn get(
    mut client: AgentControlClient<Channel>,
    r: pb::StoreGetRequest,
) -> Result<Bytes, Status> {
    let want = r.length;
    let mut parts = client.store_get(r).await?.into_inner();
    let mut data = BytesMut::with_capacity(want as usize);
    while let Some(p) = parts.message().await? {
        data.extend_from_slice(&p.data);
        if data.len() as u64 > want {
            return Err(Status::internal("more than was asked for"));
        }
    }
    match data.len() as u64 == want {
        true => Ok(data.freeze()),
        false => Err(Status::unavailable("cut short")),
    }
}

async fn put(
    mut client: AgentControlClient<Channel>,
    token: String,
    object: String,
    mut data: Bytes,
) -> Result<(), Status> {
    let first = pb::StorePart {
        token,
        object,
        data: data.split_to(PART.min(data.len())).to_vec(),
    };
    let rest = std::iter::from_fn(move || {
        (!data.is_empty()).then(|| pb::StorePart {
            data: data.split_to(PART.min(data.len())).to_vec(),
            ..Default::default()
        })
    });
    let parts = tokio_stream::iter(std::iter::once(first).chain(rest));
    client.store_put(parts).await.map(|_| ())
}

#[async_trait]
impl Objects for Remote {
    async fn get_range(&self, o: &Object, range: Range<u64>) -> Result<Bytes> {
        let r = pb::StoreGetRequest {
            token: self.token.clone(),
            object: o.to_string(),
            offset: range.start,
            length: range.end - range.start,
        };
        self.retried(RETRY, CALL_TIMEOUT, || get(self.client(), r.clone()))
            .await
            .with_context(|| format!("fetching {o}"))
    }

    async fn put(&self, o: &Object, data: Bytes) -> Result<()> {
        let name = o.to_string();
        self.retried(PUT_RETRY, PUT_TIMEOUT, || {
            put(
                self.client(),
                self.token.clone(),
                name.clone(),
                data.clone(),
            )
        })
        .await
        .with_context(|| format!("storing {o}"))
    }
}

// --- storing ----------------------------------------------------------------

/// Deletes what an earlier agent left half fetched.
pub(super) fn remove_leftovers(state_dir: &Path) {
    let all = std::fs::read_dir(state_dir.join("staging"));
    for e in all.into_iter().flatten().flatten() {
        if e.file_name().to_string_lossy().starts_with("shared-") {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

pub(super) async fn run_loop(sh: Arc<Shared>) {
    let store = &sh.shared_store;
    let mut wait = EVERY;
    let mut failed: HashMap<String, Failed> = HashMap::new();
    loop {
        tokio::select! {
            _ = sh.draining.cancelled() => return,
            _ = tokio::time::sleep(wait) => {}
            _ = store.offer.notified() => tokio::time::sleep(SETTLE).await,
        }
        wait = EVERY;
        let Some(there) = store.there() else {
            continue;
        };
        let mut todo = Vec::new();
        if let (true, Some(images)) = (there.put_images, sh.images.clone()) {
            let current = tokio::task::spawn_blocking(move || images.current());
            for i in current.await.unwrap_or_default() {
                todo.push((What::Image(i.key), i.rootfs, i.meta));
            }
        }
        match snapshots(&sh).await {
            Ok(s) => todo.extend(s),
            Err(e) => tracing::warn!(error = %format!("{e:#}"), "listing project snapshots"),
        }
        for (what, disk, meta) in todo {
            let name = format!("{what:?}");
            if let Some(f) = failed.get(&name) {
                let left = f.until.map(|t| t.saturating_duration_since(Instant::now()));
                match left {
                    None => continue,
                    Some(t) if !t.is_zero() => {
                        wait = wait.min(t);
                        continue;
                    }
                    Some(_) => {}
                }
            }
            match offer(&sh, what, disk, meta).await {
                Ok(next) => {
                    failed.remove(&name);
                    wait = wait.min(next);
                }
                Err(_) if sh.draining.is_cancelled() => return,
                Err(e) => {
                    let f = failed.entry(name.clone()).or_default();
                    let again = f.again(&e);
                    tracing::warn!(
                        what = name,
                        error = %format!("{e:#}"),
                        again_in_secs = again.map(|t| t.as_secs()),
                        "not stored in the shared store"
                    );
                    wait = wait.min(again.unwrap_or(EVERY));
                }
            }
        }
    }
}

/// What was offered and not stored. Trying costs up to a whole upload each time.
#[derive(Default)]
struct Failed {
    times: u32,
    /// None: not again while this agent runs.
    until: Option<Instant>,
}
impl Failed {
    /// Counts one more failure and says when to try again.
    fn again(&mut self, e: &anyhow::Error) -> Option<Duration> {
        // Other refusals may pass, as when the image it was relative to was found damaged.
        let too_large = |s: &Status| s.code() == Code::OutOfRange;
        let never = e.is::<TooLarge>() || e.downcast_ref().is_some_and(too_large);
        let wait = LATER * 2u32.pow(self.times.min(6));
        self.times += 1;
        let wait = (!never).then_some(wait);
        self.until = wait.map(|w| Instant::now() + w);
        wait
    }
}

/// A published snapshot never changes, so this stays true.
#[derive(Debug, thiserror::Error)]
#[error("the disk is too large for the shared store: {0} MiB")]
struct TooLarge(u64);

/// The project snapshots published here, oldest first, so that one is stored before those
/// made from it: key, disk and `meta.json`.
async fn snapshots(sh: &Arc<Shared>) -> Result<Vec<(What, PathBuf, String)>> {
    let keys = sh.db.call(|c| db::list_project_snapshots(c)).await?;
    let projects = sh.config.agent.state_dir.join("projects");
    let mut found = Vec::new();
    for key in keys {
        let dir = projects.join(&key);
        let Ok(text) = std::fs::read_to_string(dir.join("meta.json")) else {
            continue;
        };
        let Ok(meta) = serde_json::from_str::<serde_json::Value>(&text) else {
            continue;
        };
        if meta.get(FETCHED).is_none() {
            let created = meta.get("created_unix_ms").and_then(|v| v.as_u64());
            found.push((created, What::Snapshot(key), dir.join("disk.raw"), text));
        }
    }
    found.sort_by_key(|f| f.0);
    Ok(found.into_iter().map(|(_, w, d, m)| (w, d, m)).collect())
}

/// Stores a disk the store lacks. Returns when to ask again.
async fn offer(sh: &Arc<Shared>, what: What, disk: PathBuf, meta: String) -> Result<Duration> {
    let store = &sh.shared_store;
    let meta_of_disk = std::fs::metadata(&disk)?;
    let size = meta_of_disk.len();
    if size > MAX_DISK {
        return Err(TooLarge(size >> 20).into());
    }
    let recent = meta_of_disk
        .modified()
        .is_ok_and(|t| t.elapsed().is_ok_and(|e| e < AGAIN * 10));
    let stop = sh.draining.child_token();
    let g = match store.begin(what.clone(), true, meta, &stop).await {
        Ok(Ok(g)) => g,
        Ok(Err(Reason::Busy)) => return Ok(AGAIN),
        Ok(Err(Reason::Unavailable)) => return Ok(LATER),
        // The coordinator may not have heard yet of the pause that published it.
        Ok(Err(Reason::NotAllowed)) if recent => return Ok(AGAIN),
        Ok(Err(_)) => return Ok(EVERY),
        Err(e) if sh.draining.is_cancelled() => return Err(e),
        // Nothing was sent, so it does not count as a failed upload: when the coordinator
        // is back, it is asked at once.
        Err(e) => {
            let error = format!("{e:#}");
            tracing::warn!(?what, error, "cannot ask the coordinator to store it");
            return Ok(LATER);
        }
    };
    // Known before anything is sent; it would be refused at the end.
    if size > g.task.max_disk_bytes {
        g.end_quietly(End::Failed).await;
        return Err(TooLarge(size >> 20).into());
    }
    let (mut packs, mut base_packs) = (HashMap::new(), HashMap::new());
    // Which scope a pack is of does not matter: ids are random.
    for p in &g.task.packs {
        let id: [u8; 16] = p.id[..].try_into().context("bad pack")?;
        packs.insert(id, p.bytes);
        base_packs.insert(id, p.bytes);
    }
    let task = orbd_store::put::Task {
        scope: g.task.scope.clone(),
        keys: g.keys.clone(),
        seq: g.task.seq,
        id: hex_id(&g.task.id)?,
        last: g.version.clone(),
        base: g.base.clone(),
        packs,
        base_packs,
    };
    let cancel = Cancel::default();
    let o = PutOptions {
        rate: store.background.clone(),
        on_thread: vm::idle_thread,
        cancel: cancel.clone(),
        ..Default::default()
    };
    let started = Instant::now();
    let put = orbd_store::put::put(&g.store, &task, disk, o);
    let (r, v) = match g.during(&cancel, put).await {
        Ok(r) => r,
        Err(e) => {
            g.end_quietly(End::Failed).await;
            return Err(e);
        }
    };
    crate::crash_point!("agent::store::stored");
    g.end(End::Stored(&v)).await?;
    tracing::info!(
        ?what,
        read_mib = r.read_bytes >> 20,
        stored_mib = (r.pack_bytes + r.manifest_bytes) >> 20,
        secs = started.elapsed().as_secs(),
        "stored in the shared store"
    );
    Ok(EVERY)
}

fn hex_id(s: &str) -> Result<[u8; 16]> {
    let mut id = [0; 16];
    hex::decode_to_slice(s, &mut id).context("bad version id")?;
    Ok(id)
}

// --- fetching ---------------------------------------------------------------

/// In `meta.json`: the snapshot came from the shared store (and is not offered to it).
const FETCHED: &str = "fetched";

/// Waits for the project snapshot `key` to be fetched, if it is not here, for as long as
/// the spawn `ctx` can afford. `copies`: the orb's disk is made as a full copy of it.
pub(super) async fn fetch_for_spawn(
    sh: &Arc<Shared>,
    key: &ProjectSnapshotKey,
    image_ref: &str,
    copies: bool,
    ctx: &OpContext,
    log: impl Fn(&str),
) {
    let started = Instant::now();
    let store = &sh.shared_store;
    let dir = sh
        .config
        .agent
        .state_dir
        .join("projects")
        .join(key.as_str());
    let left = |size: u64| {
        let deadline = ctx.work_deadline.saturating_duration_since(Instant::now());
        let wait = store.wait.saturating_sub(started.elapsed());
        may_wait(deadline, if copies { size } else { 0 }).min(wait)
    };
    if dir.join("disk.raw").is_file()
        || store.there_soon(left(0).min(FIRST_SESSION)).await.is_none()
    {
        return;
    }
    let f = start_fetch(sh, key, image_ref);
    let fetching = Instant::now();
    log("fetching the project snapshot from the shared store");
    let mut done = f.done.clone();
    f.rate.set(0);
    let why = loop {
        tokio::select! {
            _ = done.wait_for(|d| *d) => {
                let secs = fetching.elapsed().as_secs();
                match dir.join("disk.raw").is_file() {
                    true => log(&format!("project snapshot fetched in {secs}s")),
                    false => log("the shared store did not give the project snapshot"),
                }
                return;
            }
            _ = ctx.cancel.cancelled() => break "the job was cancelled",
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
        let left = left(f.size());
        if left.is_zero() || fetching.elapsed() > FIRST_LOOK && f.expected(fetching) > left {
            break "it takes too long";
        }
    };
    // For the next orb, without getting in this one's way.
    f.rate.set(store.move_rate);
    log(&format!("not waiting for the project snapshot: {why}"));
    metrics::counter!("orbd_shared_store_fetches_total", "result" => "too_slow").increment(1);
}

/// How much of the time to a spawn's deadline is not needed to start the orb, whose disk
/// is made by copying `copy` bytes.
fn may_wait(deadline: Duration, copy: u64) -> Duration {
    deadline.saturating_sub(KEEP_FOR_START + Duration::from_secs(copy / COPY_RATE))
}

impl Fetch {
    /// Bytes the disk takes, once that is known.
    fn size(&self) -> u64 {
        let total = &self.progress.total;
        total.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How long the rest takes at the speed so far.
    fn expected(&self, since: Instant) -> Duration {
        let done = self
            .progress
            .done
            .load(std::sync::atomic::Ordering::Relaxed);
        match done {
            0 => Duration::MAX,
            _ => since
                .elapsed()
                .mul_f64((self.progress.left() as f64 / done as f64).min(1e6)),
        }
    }
}

/// The fetch of `key` that runs, or a new one.
fn start_fetch(sh: &Arc<Shared>, key: &ProjectSnapshotKey, image_ref: &str) -> Fetch {
    let (f, end) = match sh.shared_store.fetching(key.0.clone()) {
        Ok(new) => new,
        Err(f) => return f,
    };
    let (sh2, key, image_ref, f2) = (sh.clone(), key.clone(), image_ref.to_owned(), f.clone());
    sh.tasks.spawn(async move {
        let _end = end;
        let r = fetch_snapshot(&sh2, &key, &image_ref, &f2).await;
        let result = match &r {
            Ok(Ok(())) => "ok",
            Ok(Err(_)) => "refused",
            Err(_) => "failed",
        };
        metrics::counter!("orbd_shared_store_fetches_total", "result" => result).increment(1);
        match r {
            Ok(Ok(())) => {}
            Ok(Err(why)) => tracing::info!(%key, ?why, "not fetched from the shared store"),
            Err(e) => {
                tracing::warn!(%key, error = %format!("{e:#}"), "not fetched from the shared store");
            }
        }
    });
    f
}

/// A fetch that runs, among [`SharedStore::fetches`]. Dropped however the work ends, a
/// panic included.
struct Running {
    store: Arc<SharedStore>,
    name: String,
    done: watch::Sender<bool>,
}
impl Drop for Running {
    fn drop(&mut self) {
        lock(&self.store.fetches).remove(&self.name);
        let _ = self.done.send(true);
    }
}

impl SharedStore {
    /// A new fetch, or the one that runs already.
    fn fetching(self: &Arc<Self>, name: String) -> Result<(Fetch, Running), Fetch> {
        let mut all = lock(&self.fetches);
        if let Some(f) = all.get(&name) {
            return Err(f.clone());
        }
        let (tx, done) = watch::channel(false);
        let f = Fetch {
            progress: Arc::default(),
            rate: Arc::new(RateLimit::new(0)),
            done,
        };
        all.insert(name.clone(), f.clone());
        let store = self.clone();
        let done = tx;
        Ok((f, Running { store, name, done }))
    }

    /// Takes room for `f` when its size is known, if `room`, which counts what the others
    /// still write ([`disk_in_flight`](Self::disk_in_flight)), has that much.
    fn room(
        self: &Arc<Self>,
        f: &Fetch,
        room: impl Fn() -> Result<u64> + Send + Sync + 'static,
    ) -> Room {
        let (store, progress) = (self.clone(), f.progress.clone());
        Arc::new(move |bytes| {
            let _one = lock(&store.taking);
            let room = room()?;
            let too_little = NoRoom {
                needs: bytes >> 20,
                room: room >> 20,
            };
            ensure!(bytes <= room, too_little);
            let total = &progress.total;
            total.store(bytes, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        })
    }
}

async fn fetch_snapshot(
    sh: &Arc<Shared>,
    key: &ProjectSnapshotKey,
    image_ref: &str,
    f: &Fetch,
) -> Result<Result<(), Reason>> {
    let state = &sh.config.agent.state_dir;
    let stop = sh.draining.child_token();
    let what = What::Snapshot(key.0.clone());
    let begun = sh.shared_store.begin(what, false, String::new(), &stop);
    let g = match begun.await? {
        Ok(g) => g,
        Err(why) => return Ok(Err(why)),
    };
    let own_image = match &sh.vm_images {
        Some(i) => i.prepared(image_ref).await.ok(),
        None => None,
    };
    let mut meta: serde_json::Value = serde_json::from_str(&g.task.meta).unwrap_or_default();
    let known = meta
        .as_object_mut()
        .context("a description of another form");
    let checked = known.and_then(|m| {
        // One from another image than the orb's would be passed over (`vm::initial_source`).
        let wanted = own_image.as_ref().and_then(|i| i.lineage.clone());
        let lineage = m.get("lineage").and_then(|l| l.as_str());
        ensure!(
            wanted.is_none() || wanted.as_deref() == lineage,
            "it was built on another image lineage"
        );
        m.insert("key".into(), key.as_str().into());
        m.insert(FETCHED.into(), unix_ms_now().into());
        Ok(())
    });
    if let Err(e) = checked {
        g.end_quietly(End::Failed).await;
        return Err(e);
    }
    let there = |p: PathBuf| p.is_file().then_some(p);
    let parent = meta.get("parent").and_then(|p| p.as_str());
    let parent = parent.filter(|p| p.bytes().all(|b| b.is_ascii_hexdigit()));
    let image = &g.task.base_image;
    let image = Some(image).filter(|i| !i.is_empty() && i.bytes().all(|b| b.is_ascii_hexdigit()));
    let nonce = uuid::Uuid::new_v4().simple();
    let staging = state.join("staging").join(format!("shared-{nonce}"));
    // The snapshot it was made from, and an image: the one it was stored relative to if
    // that is here, else the orb's own, of which most is the same.
    let base_image = image.and_then(|i| there(state.join("images").join(i).join("rootfs.ext4")));
    let mut old_copies =
        Vec::from_iter(parent.and_then(|p| there(state.join("projects").join(p).join("disk.raw"))));
    if base_image.is_none() {
        old_copies.extend(own_image.map(|i| i.rootfs));
    }
    let disk = staging.join("disk.raw");
    let work = async {
        std::fs::create_dir_all(&staging)?;
        let sh2 = sh.clone();
        let o = GetOptions {
            base_image,
            old_copies,
            rate: f.rate.clone(),
            room: sh.shared_store.room(f, move || Ok(room(&sh2))),
            progress: f.progress.clone(),
            ..Default::default()
        };
        // Whatever else fills the disk meanwhile, a fetch does not take the last of it.
        let cancel = o.cancel.clone();
        let watch = async {
            while sh.disk_stats().0 >= sh.disk_reserve && !disk_fills_up() {
                tokio::time::sleep(LOOK).await;
            }
            cancel.cancel();
            std::future::pending::<()>().await
        };
        let fetched = tokio::select! {
            r = g.fetch(&disk, o) => r,
            _ = watch => unreachable!(),
        };
        if fetched.is_err() && cancel.check().is_err() && !sh.draining.is_cancelled() {
            bail!("the disk is about to be full");
        }
        fetched?;
        crate::crash_point!("agent::store::fetched");
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&disk, std::fs::Permissions::from_mode(0o444))?;
        std::fs::File::open(&disk)?.sync_all()?;
        vm::fsutil::write_json_atomic(&staging.join("meta.json"), &meta)?;
        vm::fsutil::fsync_dir(&staging)?;
        {
            let _bases = BASES.read().await;
            std::fs::create_dir_all(state.join("projects"))?;
            vm::install_project(state, key, &staging)?;
        }
        crate::crash_point!("agent::store::installed");
        let k = key.clone();
        sh.db
            .call(move |c| db::record_project_snapshot(c, &k, unix_ms_now()))
            .await?;
        sh.snapshot_published(key.as_str());
        // So that the coordinator knows it is here now.
        g.end_quietly(End::Fetched).await;
        anyhow::Ok(())
    };
    let r = work.await;
    f.progress
        .total
        .store(0, std::sync::atomic::Ordering::Relaxed);
    if r.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    r.map(Ok)
}

/// For tests: `agent::store::disk_full=return` is what others write meanwhile.
fn disk_fills_up() -> bool {
    fail::fail_point!("agent::store::disk_full", |_| true);
    false
}

/// How much a fetch may write: what is free, less what this agent keeps for its orbs.
fn room(sh: &Shared) -> u64 {
    let free = sh.disk_room().saturating_sub(sh.disk_reserve);
    let allocated = sh.disk_allocated.load(std::sync::atomic::Ordering::Relaxed);
    let allowed = sh.capacity.disk_bytes.saturating_sub(allocated);
    free.min(allowed).saturating_sub(KEEP_FREE)
}

#[async_trait]
impl crate::image::ImageCache for Arc<SharedStore> {
    async fn fetch(&self, key: &str, rootfs: &Path) -> Option<String> {
        self.there_soon(FIRST_SESSION).await?;
        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let work = async {
            // The image store prepares one at a time.
            let Ok((f, _running)) = self.fetching(format!("image:{key}")) else {
                bail!("it is being fetched");
            };
            let what = What::Image(key.to_owned());
            let g = match self.begin(what, false, String::new(), &stop).await? {
                Ok(g) => g,
                Err(_) => return Ok(None),
            };
            let folder = rootfs.parent().context("no folder")?.to_owned();
            let store = self.clone();
            let half = move || {
                let free = orbd_store::disk::free_bytes(&folder)?;
                Ok(free.saturating_sub(store.disk_in_flight()) / 2)
            };
            let o = GetOptions {
                room: self.room(&f, half),
                progress: f.progress.clone(),
                ..Default::default()
            };
            g.fetch(rootfs, o).await?;
            g.end_quietly(End::Fetched).await;
            anyhow::Ok(Some(g.task.meta.clone()))
        };
        match tokio::time::timeout(IMAGE_TIMEOUT, work).await {
            Ok(Ok(meta)) => meta,
            Ok(Err(e)) => {
                tracing::warn!(key, error = %format!("{e:#}"), "image not fetched from the shared store");
                None
            }
            Err(_) => {
                tracing::warn!(key, "image not fetched from the shared store in time");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without clones, the copy of a large disk is part of what a spawn still has to do.
    #[test]
    fn a_wait_leaves_time_for_the_rest() {
        let secs = Duration::from_secs;
        assert_eq!(may_wait(secs(240), 0), secs(140));
        assert_eq!(may_wait(secs(240), 10 << 30), secs(38));
        assert_eq!(may_wait(secs(240), 40 << 30), Duration::ZERO);
        assert_eq!(may_wait(secs(90), 0), Duration::ZERO);
    }

    /// What is too large is not uploaded again; what failed otherwise ever less often.
    #[test]
    fn a_refused_upload_is_not_repeated() {
        for e in [
            TooLarge(1).into(),
            anyhow::Error::from(Status::out_of_range("too much for one task")).context("storing"),
        ] {
            let mut f = Failed::default();
            assert_eq!(f.again(&e), None);
            assert!(f.until.is_none());
        }
        let e = Status::failed_precondition("not a version of this task").into();
        let mut f = Failed::default();
        let waits: Vec<_> = (0..12).map(|_| f.again(&e).unwrap()).collect();
        assert_eq!(waits[..3], [LATER, LATER * 2, LATER * 4]);
        assert!(waits[11] < Duration::from_secs(6 * 3600) && f.until.is_some());
    }
}
