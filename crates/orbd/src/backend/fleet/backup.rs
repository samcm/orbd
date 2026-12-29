//! Backups of orbs' disks in one S3-compatible store: the coordinator's part.
//!
//! An agent reads an orb's disk while the orb is at rest and sends what is new of it to the
//! store itself ([`orbd_store::put`]); no content passes through here. The coordinator has
//! the store's credentials and the master key. It says which orb is next, signs the agent's
//! requests one object at a time, and writes a *record* of what was stored.
//!
//! * The records in the store are the truth. A record has all it takes to restore the orb,
//!   its key too, sealed with the master key; the rows here are a copy, read from there at
//!   the start. A coordinator that has only the store and the master key can restore every
//!   orb in it (`coordinator::restore`).
//! * An agent may store objects only under the name of its task, which was never used
//!   before, and only the bytes the signature is for: it cannot touch an earlier backup, nor
//!   another orb's. Whether the store enforces that is tried at the start.
//! * An incomplete record, written now and then and when an orb is used again, only saves
//!   sending the same twice. It is never restored.
//! * That an orb was used after its backup, or deleted, is written to the store within
//!   seconds, for a coordinator that has nothing else to know it by. No wake waits for it, so
//!   that nothing of it is there does not mean that the orb was not used.
//! * A few backups at a time in the fleet, one on each agent: there, the orb that has waited
//!   longest first.
//! * Nothing is ever deleted from the store.
//!
//! ```text
//! orbd.json                      which key the records need
//! records/<scope>/<seq>-<id>-full|part
//! records/<scope>/<seq>-<id>-used|deleted    of the orb, after that full one
//! data/<scope>/<task>/<id>       see `orbd_store`
//! ```
//!
//! Crash points: `coordinator::backup::ordered`, `::recorded` (in the store, not yet here),
//! `::saved`.

use super::{Inner, State};
use crate::config::coordinator::BackupConfig;
use crate::coordinator::db::Db;
use crate::coordinator::store;
use crate::model::*;
use crate::secrets;
use anyhow::{Context, Result, bail, ensure};
use orbd_proto::control::v1 as pb;
use orbd_store::crypto;
use orbd_store::manifest::{Pack, Ref};
use orbd_store::remote::{Digests, Remote, Signer};
use orbd_store::s3::Bucket;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tonic::Status;
use uuid::Uuid;

/// Version of the records.
const RECORD: u32 = 1;
const NOTE: &str = "orbd.json";
const TICK: Duration = Duration::from_secs(2);
/// Backups under way in the fleet, of one orb on each agent. One can fill 1 Gbit/s, but most
/// only read a disk of which little has changed.
const AT_ONCE: usize = 4;
/// An agent away this long loses its task. One that is there, but asks for nothing, is told
/// again.
const SILENT: Duration = Duration::from_secs(20 * 60);
/// How long the coordinator's own requests are tried.
const PATIENCE: Duration = Duration::from_secs(60);
/// The next try for an orb whose backup failed, doubling up to a limit. One that was only
/// used meanwhile, or whose agent restarted, waits as after any use.
const RETRY: Duration = Duration::from_secs(300);
const RETRY_MAX: Duration = Duration::from_secs(6 * 3600);
/// More than any object an agent stores.
const MAX_OBJECT: u64 = 1 << 30;

mod key {
    use orbd_store::crypto::Key;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    use zeroize::Zeroizing;
    pub fn serialize<S: Serializer>(k: &Key, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&Zeroizing::new(hex::encode(**k)))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Key, D::Error> {
        let mut k = Key::default();
        let text = Zeroizing::new(String::deserialize(d)?);
        hex::decode_to_slice(&*text, &mut k[..]).map_err(D::Error::custom)?;
        Ok(k)
    }
}

/// One backup, as the store has it (sealed). A reader refuses another version.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    version: u32,
    /// The orb as it was, after which command. The agent it was on matters only to a
    /// coordinator that has to find out who may still run it: any agent can restore it.
    pub orb: OrbRecord,
    /// All of the disk as it was at rest after the orb's last command, and all of it in the
    /// store: it is written only once every object it names was seen there in its full size,
    /// and the store took none whose hash is not the one signed for. Which objects the
    /// manifest needs is the agent's word. Else it is not the disk's state at any one time.
    pub complete: bool,
    pub made_ms: u64,
    /// When the orb went to rest in this state.
    pub rest_ms: u64,
    /// Whether its guest had written its files out by then.
    pub synced: bool,
    pub scope: String,
    #[serde(with = "key")]
    pub key: crypto::Key,
    pub manifest: Ref,
    packs: Vec<Pack>,
    pub disk_bytes: u64,
    pub used_bytes: u64,
}

/// What happened to the orb after a whole backup, sealed as that is.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Mark {
    version: u32,
    at_ms: u64,
}

/// A whole backup, and what became of the orb since, as far as the store says.
pub struct Found {
    pub record: Record,
    pub access: StoreAccess,
    pub used_ms: Option<u64>,
    pub deleted_ms: Option<u64>,
}

/// `orbd.json`, in the clear.
#[derive(Serialize, Deserialize)]
struct Note {
    version: u32,
    /// Tells the master key from another.
    key: String,
}

/// The backup an agent is at. Kept, sealed, so that a coordinator that restarts does not
/// cost the agent what it has sent.
#[derive(Clone, Serialize, Deserialize)]
struct Task {
    id: String,
    orb: OrbRecord,
    agent: AgentId,
    /// The agent process that was told.
    boot: String,
    scope: String,
    #[serde(with = "key")]
    key: crypto::Key,
    base: Option<Ref>,
    began_ms: u64,
    /// The session the order went to.
    #[serde(skip)]
    session: Option<Uuid>,
    #[serde(skip)]
    heard: Option<Instant>,
}

struct Backoff {
    until: Instant,
    wait: Duration,
    why: String,
}

#[derive(Default)]
struct Now {
    /// Why there are no backups. None: there are.
    problem: Option<String>,
    /// Under way, of an orb each.
    tasks: Vec<Task>,
    failed: HashMap<OrbId, Backoff>,
    /// Records that cannot be read.
    unreadable: Vec<String>,
    /// Requests signed for each restore under way.
    restores: HashMap<MoveId, u64>,
}

pub struct Backups {
    remote: Remote<Bucket>,
    key_file: PathBuf,
    /// Once the store is open.
    master: std::sync::OnceLock<crypto::Key>,
    after: Duration,
    /// PEM, for the agents too.
    ca: String,
    /// Bytes a second of one transfer.
    upload: u64,
    download: u64,
    now: Mutex<Now>,
    /// One record at a time.
    saving: tokio::sync::Mutex<()>,
}

/// What the rows here say of a record.
#[derive(Clone, Debug)]
pub struct Row {
    name: String,
    pub orb: OrbId,
    pub amp_orb_id: String,
    pub agent: String,
    pub generation: u64,
    pub rest_ms: u64,
    pub used_bytes: u64,
    /// As the store has it: see [`Found`].
    pub used_ms: Option<u64>,
    pub deleted_ms: Option<u64>,
}

impl Row {
    /// Whether it is of `orb` as it is, and where it is: a record of its last agent would
    /// have a new coordinator look for the orb there.
    pub fn is_current(&self, orb: &OrbRecord) -> bool {
        self.generation == orb.last_issued_generation && self.agent == host(&orb.location)
    }
}

const ROW: &str = "name, orb_id, amp_orb_id, agent, generation, rest_ms, used_bytes, used_ms, \
     deleted_ms";

fn row(r: &rusqlite::Row) -> rusqlite::Result<Row> {
    let n = |i: usize| r.get::<_, i64>(i).map(|n| n as u64);
    let orb: String = r.get(1)?;
    Ok(Row {
        name: r.get(0)?,
        orb: OrbId::parse(&orb).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(e))
        })?,
        amp_orb_id: r.get(2)?,
        agent: r.get(3)?,
        generation: n(4)?,
        rest_ms: n(5)?,
        used_bytes: n(6)?,
        used_ms: r.get::<_, Option<i64>>(7)?.map(|n| n as u64),
        deleted_ms: r.get::<_, Option<i64>>(8)?.map(|n| n as u64),
    })
}

/// The last backup of every orb that has one.
pub fn last_backups(c: &Connection) -> Result<HashMap<OrbId, Row>> {
    let mut st = c.prepare_cached(&format!(
        "SELECT {ROW} FROM backups WHERE complete = 1 ORDER BY seq"
    ))?;
    let rows = st.query_map([], row)?;
    rows.map(|r| r.map(|r| (r.orb, r)).map_err(Into::into))
        .collect()
}

/// The last record of `orb`; only a whole one if `complete`.
fn last_record(c: &Connection, orb: OrbId, complete: bool) -> Result<Option<(Row, Vec<u8>)>> {
    let sql = format!(
        "SELECT {ROW}, sealed FROM backups WHERE orb_id = ?1 AND complete >= ?2
         ORDER BY seq DESC LIMIT 1"
    );
    let get = |r: &rusqlite::Row| Ok((row(r)?, r.get(9)?));
    Ok(c.query_row(&sql, params![orb.to_string(), complete], get)
        .optional()?)
}

/// Remembers a record that is in the store, and forgets here those it replaces.
fn remember(c: &mut Connection, name: &str, seq: u64, r: &Record, sealed: &[u8]) -> Result<()> {
    let tx = c.transaction()?;
    let orb = r.orb.id.to_string();
    tx.execute(
        "INSERT OR REPLACE INTO backups(name, orb_id, amp_orb_id, agent, seq, complete, generation,
            rest_ms, used_bytes, sealed)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            name,
            orb,
            r.orb.identity.amp_orb_id.as_str(),
            host(&r.orb.location),
            seq as i64,
            r.complete,
            r.orb.last_issued_generation as i64,
            r.rest_ms as i64,
            r.used_bytes as i64,
            sealed
        ],
    )?;
    tx.execute(
        "DELETE FROM backups WHERE orb_id = ?1 AND seq < ?2 AND complete <= ?3",
        params![orb, seq as i64, r.complete],
    )?;
    tx.commit()?;
    Ok(())
}

fn host(l: &Location) -> String {
    match l {
        Location::Fleet { agent_id, .. } => agent_id.to_string(),
        Location::External { backend_id, .. } => backend_id.to_string(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Full,
    Part,
    Used,
    Deleted,
}

/// `records/<scope>/<seq>-<id>-<kind>`: its scope, number and kind.
fn parse_name(name: &str) -> Option<(&str, u64, Kind)> {
    let (scope, rest) = name.strip_prefix("records/")?.split_once('/')?;
    let mut parts = rest.split('-');
    let (seq, _id, kind) = (parts.next()?, parts.next()?, parts.next()?);
    let kind = match kind {
        "full" => Kind::Full,
        "part" => Kind::Part,
        "used" => Kind::Used,
        "deleted" => Kind::Deleted,
        _ => return None,
    };
    (parts.next().is_none()).then_some((scope, seq.parse().ok()?, kind))
}

/// The name of what is said of the whole record `full`.
fn mark_name(full: &str, deleted: bool) -> String {
    let kind = if deleted { "deleted" } else { "used" };
    format!("{}-{kind}", full.strip_suffix("-full").unwrap_or(full))
}

/// What the store does not say yet of orbs that have a backup: its name, whether the orb was
/// deleted (else used), and when.
fn unmarked(c: &Connection) -> Result<Vec<(String, bool, u64)>> {
    let mut out = Vec::new();
    for (id, row) in last_backups(c)? {
        if row.deleted_ms.is_some() {
            continue;
        }
        let Some(orb) = store::get_orb(c, id)? else {
            continue;
        };
        let deleted = matches!(orb.observation.state.last_known(), StableOrbState::Deleted);
        if row.used_ms.is_none()
            && let Some(at) = store::used_since(c, id, row.generation)?
        {
            out.push((row.name.clone(), false, at));
        }
        if deleted {
            out.push((row.name, true, orb.observation.observed_at_unix_ms));
        }
    }
    Ok(out)
}

fn remember_mark(c: &Connection, full: &str, deleted: bool, at_ms: u64) -> Result<()> {
    let column = if deleted { "deleted_ms" } else { "used_ms" };
    let sql = format!("UPDATE backups SET {column} = ?2 WHERE name = ?1");
    c.execute(&sql, params![full, at_ms as i64])?;
    Ok(())
}

fn at_rest(s: &OrbState) -> bool {
    matches!(
        s,
        OrbState::Known {
            state: StableOrbState::Sleeping { .. } | StableOrbState::DiskOnlyStopped { .. }
        }
    )
}

impl Backups {
    pub fn new(c: &BackupConfig, state_dir: &std::path::Path) -> Result<Self> {
        let secret = std::fs::read_to_string(&c.secret_access_key_file)
            .with_context(|| format!("reading {}", c.secret_access_key_file.display()))?;
        let secret = zeroize::Zeroizing::new(secret);
        let secret = zeroize::Zeroizing::new(secret.trim().to_owned());
        let bucket = Bucket::new(&c.endpoint, &c.bucket, &c.region, &c.access_key_id, secret)?;
        let ca = match &c.ca_file {
            Some(f) => {
                ensure!(
                    c.endpoint.starts_with("https:"),
                    "ca_file is of use only with an https:// endpoint"
                );
                std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?
            }
            None => String::new(),
        };
        let now = Now {
            problem: Some("the store has not been opened yet".into()),
            ..Now::default()
        };
        Ok(Self {
            remote: Remote::new(bucket, 0, PATIENCE, &ca)?,
            key_file: c
                .key_file
                .clone()
                .unwrap_or_else(|| state_dir.join("backup.key")),
            master: Default::default(),
            after: Duration::from_secs(c.after_secs),
            ca,
            upload: c.upload_mbit.saturating_mul(1_000_000 / 8),
            download: c.download_mbit.saturating_mul(1_000_000 / 8),
            now: Mutex::new(now),
            saving: Default::default(),
        })
    }

    fn now(&self) -> MutexGuard<'_, Now> {
        self.now.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn master(&self) -> Result<&crypto::Key> {
        self.master.get().context("the store is not open")
    }

    fn access(&self, scope: &str, key: &crypto::Key, bytes_per_sec: u64) -> StoreAccess {
        StoreAccess {
            scope: scope.into(),
            key: key.clone(),
            ca: self.ca.clone(),
            bytes_per_sec,
        }
    }

    fn open_record(&self, name: &str, sealed: &[u8]) -> Result<Record> {
        let plain = crypto::open_record(self.master()?, name, sealed)
            .with_context(|| format!("record {name}"))?;
        let r: Record = serde_json::from_slice(&plain).with_context(|| format!("record {name}"))?;
        ensure!(
            r.version == RECORD,
            "{name} is of version {}, not {RECORD}",
            r.version
        );
        Ok(r)
    }

    /// Tries the store out, finds the master key it needs and reads its records.
    async fn open(&self, db: &Db) -> Result<()> {
        let by = self.remote.check().await?;
        let off = |m: String| Err(anyhow::anyhow!(m));
        let listed = self.remote.list("records/").await?;
        let note = self.remote.list(NOTE).await?;
        let path = self.key_file.display();
        let master = if note.iter().any(|(n, _)| n == NOTE) {
            let b = self.remote.read(NOTE, 1 << 16).await?;
            let note: Note = serde_json::from_slice(&b).with_context(|| format!("{NOTE} in it"))?;
            if !self.key_file.exists() {
                return off(format!(
                    "the store has backups, and the key they are encrypted with is not at {path}: \
                     put it there"
                ));
            }
            let key = secrets::read_key(&self.key_file)?;
            if note.version != RECORD || crypto::fingerprint(&key) != note.key {
                return off(format!(
                    "the store's backups are encrypted with another key than {path}, or by a \
                     newer orbd"
                ));
            }
            key
        } else if !listed.is_empty() {
            return off(format!(
                "the store has records but no {NOTE}: it is not whole"
            ));
        } else {
            if !self.key_file.exists() {
                secrets::create_key(&self.key_file)?;
                tracing::warn!(key = %path, "made the key that all backups are encrypted with: keep a copy of it elsewhere, without it they are lost");
            }
            let key = secrets::read_key(&self.key_file)?;
            let note = Note {
                version: RECORD,
                key: crypto::fingerprint(&key),
            };
            let b = serde_json::to_vec(&note)?;
            self.remote.put(NOTE, b.into()).await?;
            key
        };
        let _ = self.master.set(master);
        self.sync(db, listed).await?;
        tracing::info!(uploads_bound_by = ?by, "backup store open");
        Ok(())
    }

    /// Makes the rows here say what the store's records do.
    async fn sync(&self, db: &Db, listed: Vec<(String, u64)>) -> Result<()> {
        // Of each orb the last whole one, and what is newer.
        let mut last: HashMap<&str, u64> = HashMap::new();
        let all: Vec<_> = listed
            .iter()
            .filter_map(|(n, _)| parse_name(n).map(|p| (n, p)))
            .collect();
        for (_, (scope, seq, _)) in all.iter().filter(|(_, p)| p.2 == Kind::Full) {
            let l = last.entry(scope).or_default();
            *l = (*l).max(*seq);
        }
        let wanted: HashSet<&String> = all
            .iter()
            .filter(|(_, (_, _, k))| matches!(k, Kind::Full | Kind::Part))
            .filter(|(_, (scope, seq, _))| *seq >= last.get(scope).copied().unwrap_or(0))
            .map(|(n, _)| *n)
            .collect();
        let have: Vec<String> = db
            .call(|c| {
                let mut st = c.prepare("SELECT name FROM backups")?;
                let names = st.query_map([], |r| r.get(0))?;
                Ok(names.collect::<rusqlite::Result<_>>()?)
            })
            .await?;
        let gone: Vec<String> = have
            .iter()
            .filter(|n| !listed.iter().any(|(l, _)| l == *n))
            .cloned()
            .collect();
        if !gone.is_empty() {
            tracing::warn!(
                records = gone.len(),
                "backups recorded here are not in the store any more"
            );
            db.call(move |c| {
                for n in gone {
                    c.execute("DELETE FROM backups WHERE name = ?1", [n])?;
                }
                Ok(())
            })
            .await?;
        }
        let mut unreadable = Vec::new();
        let mut new: Vec<&String> = wanted.into_iter().filter(|n| !have.contains(n)).collect();
        new.sort();
        for name in new {
            let sealed = self.remote.read(name, 16 << 20).await?;
            let r = match self.open_record(name, &sealed) {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!(error = %format!("{e:#}"), "a record in the store cannot be read");
                    unreadable.push(name.clone());
                    continue;
                }
            };
            let (name, seq) = (name.clone(), parse_name(name).expect("parsed before").1);
            db.call(move |c| remember(c, &name, seq, &r, &sealed))
                .await?;
        }
        let rows = db.call(|c| last_backups(c)).await?;
        for (orb, row) in rows {
            for (deleted, known) in [(false, row.used_ms), (true, row.deleted_ms)] {
                let name = mark_name(&row.name, deleted);
                if known.is_some() || !listed.iter().any(|(n, _)| *n == name) {
                    continue;
                }
                let sealed = self.remote.read(&name, 1 << 16).await?;
                let at_ms = match self.open_mark(&name, &sealed) {
                    Ok(at) => at,
                    // That it is there says enough.
                    Err(e) => {
                        tracing::error!(%orb, error = %format!("{e:#}"), "a record in the store cannot be read");
                        unreadable.push(name);
                        row.rest_ms
                    }
                };
                let full = row.name.clone();
                db.call(move |c| remember_mark(c, &full, deleted, at_ms))
                    .await?;
            }
        }
        self.now().unreadable = unreadable;
        Ok(())
    }

    fn open_mark(&self, name: &str, sealed: &[u8]) -> Result<u64> {
        let plain = crypto::open_record(self.master()?, name, sealed)?;
        let m: Mark = serde_json::from_slice(&plain)?;
        ensure!(m.version == RECORD, "of version {}", m.version);
        Ok(m.at_ms)
    }

    /// Writes to the store what became of orbs since their backups.
    async fn mark(&self, db: &Db) -> Result<()> {
        for (full, deleted, at_ms) in db.call(|c| unmarked(c)).await? {
            let name = mark_name(&full, deleted);
            let version = RECORD;
            let plain = serde_json::to_vec(&Mark { version, at_ms })?;
            let sealed = crypto::seal_record(self.master()?, &name, &plain)?;
            self.remote.put(&name, sealed.into()).await?;
            db.call(move |c| remember_mark(c, &full, deleted, at_ms))
                .await?;
        }
        Ok(())
    }

    fn failed(&self, orb: OrbId, why: &str) {
        let mut now = self.now();
        let last = now.failed.get(&orb).filter(|b| !b.why.is_empty());
        let wait = match (why.is_empty(), last) {
            (true, _) => self.after,
            (_, None) => RETRY,
            (_, Some(b)) => (b.wait * 2).min(RETRY_MAX),
        };
        let b = Backoff {
            until: Instant::now() + wait,
            wait,
            why: why.to_owned(),
        };
        now.failed.insert(orb, b);
    }

    /// Of `agent`, if `id` is its task.
    fn task_of(&self, agent: &AgentId, id: &str) -> Result<Task, Status> {
        let mut now = self.now();
        let mut tasks = now.tasks.iter_mut();
        match tasks.find(|t| t.id == id && t.agent == *agent) {
            Some(t) => {
                t.heard = Some(Instant::now());
                Ok(t.clone())
            }
            None => Err(Status::failed_precondition("no such backup is under way")),
        }
    }

    /// How many requests a restore has asked for.
    pub(super) fn restore_progress(&self, id: MoveId) -> u64 {
        self.now().restores.get(&id).copied().unwrap_or_default()
    }

    pub(super) fn restore_over(&self, id: MoveId) {
        self.now().restores.remove(&id);
    }

    /// For operators; the orb is named by its Amp id.
    pub fn status(&self) -> pb::BackupStatus {
        let now = self.now();
        pb::BackupStatus {
            problem: now.problem.clone().unwrap_or_default(),
            unreadable: now.unreadable.clone(),
        }
    }

    /// The last whole backup of `orb`. All its objects were just seen in the store.
    async fn find(&self, db: &Db, orb: OrbId) -> Result<Option<Found>> {
        self.master()?;
        let (full, any) = db
            .call(move |c| Ok((last_record(c, orb, true)?, last_record(c, orb, false)?)))
            .await?;
        let Some((row, sealed)) = full else {
            return Ok(None);
        };
        // One that was not finished says so, too.
        let later = any.filter(|(a, _)| a.generation > row.generation);
        let used_ms = row.used_ms.or(later.map(|(a, _)| a.rest_ms));
        let r = self.open_record(&row.name, &sealed)?;
        ensure!(r.complete, "an incomplete backup is not restored");
        let missing = self.missing(&r.scope, &r.manifest, &r.packs).await?;
        if missing > 0 {
            bail!("the store lacks {missing} of the backup's objects, or has them damaged");
        }
        Ok(Some(Found {
            access: self.access(&r.scope, &r.key, self.download),
            record: r,
            used_ms,
            deleted_ms: row.deleted_ms,
        }))
    }

    /// How many of these objects are not in the store as they should be.
    async fn missing(&self, scope: &str, manifest: &Ref, packs: &[Pack]) -> Result<usize> {
        let there = self.remote.list(&format!("data/{scope}/")).await?;
        let there: HashMap<String, u64> = there.into_iter().collect();
        let mut wanted = vec![(manifest.name(scope), manifest.bytes)];
        wanted.extend(packs.iter().map(|p| (p.name(scope), p.len)));
        Ok(wanted
            .iter()
            .filter(|(n, len)| there.get(n) != Some(len))
            .count())
    }
}

/// Why the orb gets no backup now, though it has been at rest.
fn obstacle(st: &State, orb: &OrbRecord) -> Option<String> {
    let (Location::Fleet { agent_id, .. }, ExecutionTarget::Fleet { runtime }) =
        (&orb.location, &orb.spec.template.target)
    else {
        return Some("it is not on an agent".into());
    };
    let Some(slot) = st.agents.get(agent_id).filter(|s| !s.removed) else {
        return Some(format!("{agent_id} was removed"));
    };
    let kind = pb::RuntimeKind::from(*runtime) as i32;
    let hello = slot.hello.as_ref();
    let info = hello.and_then(|h| h.runtimes.iter().find(|r| r.kind == kind));
    if slot.session.as_ref().is_none_or(|s| s.draining) {
        return Some(format!("{agent_id} is not connected"));
    }
    if !info.is_some_and(|i| i.backs_up) {
        return Some(format!("{} orbs are not backed up", runtime.as_str()));
    }
    let id = orb.id.to_string();
    let used = slot.heartbeat.as_ref().map(|(hb, _)| &hb.orb_disk);
    let used = used.and_then(|u| u.iter().find(|u| u.orb_id == id));
    used.is_some_and(|u| u.archived)
        .then(|| "its disk was archived; it is backed up after its next use".into())
}

fn put_task(c: &Connection, id: &str, sealed: Vec<u8>) -> Result<()> {
    let sql = "INSERT INTO backup_tasks(id, sealed) VALUES (?1, ?2)";
    c.execute(sql, params![id, sealed])?;
    Ok(())
}

fn drop_task(c: &Connection, id: &str) -> Result<()> {
    c.execute("DELETE FROM backup_tasks WHERE id = ?1", [id])?;
    Ok(())
}

/// The orb as it is, if it is at rest at its agent and nothing wants it.
fn resting(c: &Connection, id: OrbId) -> Result<Option<OrbRecord>> {
    let Some(orb) = store::get_orb(c, id)?.filter(|o| at_rest(&o.observation.state)) else {
        return Ok(None);
    };
    let busy = store::open_command(c, id)?.is_some()
        || store::is_tombstoned(c, id)?
        || crate::coordinator::holding_move(c, id)?.is_some();
    Ok((!busy).then_some(orb))
}

fn fine(e: anyhow::Error) -> Status {
    tracing::warn!(error = %format!("{e:#}"), "a backup request failed");
    Status::unavailable("the coordinator cannot do this now")
}

impl Inner {
    /// Makes backups until the coordinator stops.
    pub(super) async fn make_backups(self: Arc<Self>) {
        let Some(b) = &self.backups else { return };
        let mut wait = Duration::from_secs(5);
        loop {
            let e = tokio::select! {
                r = b.open(&self.db) => match r {
                    Ok(()) => break,
                    Err(e) => e,
                },
                _ = self.shutdown.cancelled() => return,
            };
            let why = format!("{e:#}");
            if b.now().problem.as_ref() != Some(&why) {
                tracing::error!(error = %why, "there are no backups");
                b.now().problem = Some(why);
            }
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.shutdown.cancelled() => return,
            }
            wait = (wait * 2).min(Duration::from_secs(300));
        }
        b.now().problem = None;
        if let Err(e) = self.load_tasks(b).await {
            tracing::warn!(error = %format!("{e:#}"), "the backups under way before the restart are given up");
        }
        loop {
            tokio::select! {
                _ = tokio::time::sleep(TICK) => {}
                _ = self.shutdown.cancelled() => return,
            }
            let problem = match self.backup_tick(b).await {
                Ok(()) => None,
                Err(e) => Some(format!("{e:#}")),
            };
            let mut now = b.now();
            if now.problem != problem {
                match &problem {
                    Some(e) => tracing::warn!(error = %e, "backups do not go on"),
                    None => tracing::info!("backups go on"),
                }
                now.problem = problem;
            }
        }
    }

    async fn load_tasks(&self, b: &Backups) -> Result<()> {
        let found: Vec<(String, Vec<u8>)> = self
            .db
            .call(|c| {
                let mut st = c.prepare("SELECT id, sealed FROM backup_tasks")?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<rusqlite::Result<_>>()?)
            })
            .await?;
        for (id, sealed) in found {
            let read = crypto::open_record(b.master()?, &id, &sealed)
                .and_then(|plain| Ok(serde_json::from_slice::<Task>(&plain)?));
            match read {
                Ok(mut t) => {
                    t.heard = Some(Instant::now());
                    b.now().tasks.push(t);
                }
                Err(e) => {
                    tracing::warn!(task = id, error = %format!("{e:#}"), "a backup under way before the restart is given up");
                    self.db.call(move |c| drop_task(c, &id)).await?;
                }
            }
        }
        Ok(())
    }

    /// Ends a task under way, `why` it failed if it did.
    async fn end_task(&self, b: &Backups, t: &Task, why: Option<&str>) -> Result<()> {
        {
            let mut now = b.now();
            let Some(i) = now.tasks.iter().position(|n| n.id == t.id) else {
                return Ok(());
            };
            now.tasks.swap_remove(i);
        }
        if let Some(why) = why {
            tracing::info!(orb = %t.orb.id, agent = %t.agent, reason = why, "backup ended without a result");
            b.failed(t.orb.id, why);
        }
        let id = t.id.clone();
        self.db.call(move |c| drop_task(c, &id)).await
    }

    async fn backup_tick(&self, b: &Backups) -> Result<()> {
        b.mark(&self.db).await?;
        let tasks = b.now().tasks.clone();
        for t in &tasks {
            self.look_after(b, t).await?;
        }
        self.next_backups(b).await
    }

    async fn look_after(&self, b: &Backups, t: &Task) -> Result<()> {
        let (gone, session) = {
            let st = self.lock();
            let slot = st.agents.get(&t.agent).filter(|s| !s.removed);
            let boot = slot.and_then(|s| s.hello.as_ref()).map(|h| &h.boot_id);
            let session = slot.and_then(|s| s.session.as_ref()).map(|s| s.id);
            let gone = slot.is_none() || boot.is_some_and(|b| *b != t.boot);
            (gone, session)
        };
        if gone {
            return self.end_task(b, t, Some("")).await; // its agent restarted
        }
        let silent = t.heard.is_none_or(|h| h.elapsed() > SILENT);
        if session.is_none() && silent {
            let why = "the agent was away for a long time";
            return self.end_task(b, t, Some(why)).await;
        }
        // It may not have got the order, or be done and not have got to say so. One it is
        // at already it ignores.
        if session.is_some() && (session != t.session || silent) {
            self.order_backup(b, t);
        }
        Ok(())
    }

    fn order_backup(&self, b: &Backups, t: &Task) {
        let definition = OrbDefinition {
            id: t.orb.id,
            identity: t.orb.identity.clone(),
            offering_id: t.orb.offering_id.clone(),
            spec: t.orb.spec.clone(),
            spec_digest: t.orb.spec_digest.clone(),
            egress: None,
        };
        let Ok(orb) = (&definition).try_into() else {
            return;
        };
        let order = pb::BackupOrder {
            task_id: t.id.clone(),
            controller_epoch: self.controller_epoch,
            orb: Some(orb),
            generation: t.orb.last_issued_generation,
            store: Some((&b.access(&t.scope, &t.key, b.upload)).into()),
            base: t
                .base
                .as_ref()
                .map(|r| serde_json::to_string(r).expect("serializes"))
                .unwrap_or_default(),
        };
        let event = Some(pb::coordinator_event::Event::Backup(order));
        let session = {
            let st = self.lock();
            let slot = st.agents.get(&t.agent);
            slot.and_then(|s| s.session.as_ref()).map(|s| s.id)
        };
        if self
            .send_to(&t.agent, pb::CoordinatorEvent { event })
            .is_ok()
            && let Some(now) = b.now().tasks.iter_mut().find(|n| n.id == t.id)
        {
            (now.session, now.heard) = (session, Some(Instant::now()));
        }
    }

    /// Starts backups while there is room for more: on each agent of the orb that has been at
    /// rest longest since its last one.
    async fn next_backups(&self, b: &Backups) -> Result<()> {
        if b.now().tasks.len() >= AT_ONCE {
            return Ok(());
        }
        let before = unix_ms_now().saturating_sub(b.after.as_millis() as u64);
        let mut due: Vec<OrbRecord> = self
            .db
            .call(move |c| {
                let last = last_backups(c)?;
                let mut due = Vec::new();
                for (orb, ..) in store::live_orbs_created(c)? {
                    if !last.get(&orb.id).is_some_and(|r| r.is_current(&orb))
                        && orb.observation.observed_at_unix_ms <= before
                        && let Some(orb) = resting(c, orb.id)?
                    {
                        due.push(orb);
                    }
                }
                Ok(due)
            })
            .await?;
        {
            let (st, now) = (self.lock(), b.now());
            let waits = |o: &OrbRecord| {
                let f = now.failed.get(&o.id);
                f.is_some_and(|f| f.until > Instant::now())
            };
            due.retain(|o| obstacle(&st, o).is_none() && !waits(o));
        }
        due.sort_by_key(|o| o.observation.observed_at_unix_ms);
        for orb in due {
            let Location::Fleet { agent_id, .. } = orb.location.clone() else {
                continue; // never: see `obstacle`
            };
            let (busy, all) = {
                let now = b.now();
                let busy = now.tasks.iter().any(|t| t.agent == agent_id);
                (busy, now.tasks.len() >= AT_ONCE)
            };
            if all {
                break;
            }
            if !busy {
                self.start_backup(b, orb, agent_id).await?;
            }
        }
        Ok(())
    }

    async fn start_backup(&self, b: &Backups, orb: OrbRecord, agent_id: AgentId) -> Result<()> {
        let boot = {
            let st = self.lock();
            let hello = st.agents.get(&agent_id).and_then(|s| s.hello.as_ref());
            hello.map(|h| h.boot_id.clone()).unwrap_or_default()
        };
        let id = orb.id;
        let last = self.db.call(move |c| last_record(c, id, false)).await?;
        let last = match last {
            Some((row, sealed)) => Some(b.open_record(&row.name, &sealed)?),
            None => None,
        };
        let (key, base) = match last {
            None => (crypto::Key::from(crypto::random()?), None),
            // Built on only if all of it is there.
            Some(r) => match b.missing(&r.scope, &r.manifest, &r.packs).await? {
                0 => (r.key, Some(r.manifest)),
                n => {
                    tracing::error!(orb = %id, missing = n, "the store lost part of an orb's last backup: backing all of it up again");
                    (r.key, None)
                }
            },
        };
        let t = Task {
            id: hex::encode(crypto::random::<16>()?),
            scope: format!("orb-{id}"),
            agent: agent_id,
            boot,
            orb,
            key,
            base,
            began_ms: unix_ms_now(),
            session: None,
            heard: Some(Instant::now()),
        };
        let sealed = crypto::seal_record(b.master()?, &t.id, &serde_json::to_vec(&t)?)?;
        let tid = t.id.clone();
        self.db.call(move |c| put_task(c, &tid, sealed)).await?;
        b.now().tasks.push(t.clone());
        tracing::info!(orb = %id, agent = %t.agent, again = t.base.is_some(), "backing an orb up");
        self.order_backup(b, &t);
        crate::crash_point!("coordinator::backup::ordered");
        Ok(())
    }

    fn store_open(&self) -> Result<&Backups, Status> {
        let b = self.backups.as_ref();
        b.filter(|b| b.master.get().is_some())
            .ok_or_else(|| Status::unavailable("the backup store is not open"))
    }

    /// Signs one request of `agent`, for its backup or its restore.
    pub(super) async fn sign_object(
        &self,
        agent: &AgentId,
        r: pb::SignObjectRequest,
    ) -> Result<pb::SignedRequest, Status> {
        let b = self.store_open()?;
        let no = |m: &str| Err(Status::permission_denied(format!("{}: {m}", r.name)));
        let signer = &b.remote.signer;
        // Tasks have no dashes in their ids, moves do.
        let signed = if let Some(id) = MoveId::parse(&r.id).ok().filter(|_| r.id.contains('-')) {
            let at = self.location(agent);
            let orb = self
                .db
                .call(move |c| crate::coordinator::restoring(c, id, &at))
                .await
                .map_err(fine)?;
            let Some(orb) = orb else {
                return Err(Status::failed_precondition("no such restore is under way"));
            };
            if r.store.is_some() || !r.name.starts_with(&format!("data/orb-{orb}/")) {
                return no("not part of the backup");
            }
            *b.now().restores.entry(id).or_default() += 1;
            signer.get(&r.name).await
        } else {
            let t = b.task_of(agent, &r.id)?;
            match &r.store {
                Some(d) => {
                    let id = r
                        .name
                        .strip_prefix(&format!("data/{}/{}/", t.scope, t.id))
                        .filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
                    let (md5, sha256) =
                        (d.md5.as_slice().try_into(), d.sha256.as_slice().try_into());
                    let (Some(_), Ok(md5), Ok(sha256)) = (id, md5, sha256) else {
                        return no("not for this backup");
                    };
                    if d.length > MAX_OBJECT {
                        return no("too large");
                    }
                    let len = d.length;
                    signer.put(&r.name, &Digests { len, md5, sha256 }).await
                }
                None if t.base.is_some_and(|m| m.name(&t.scope) == r.name) => {
                    signer.get(&r.name).await
                }
                None => return no("not what this backup builds on"),
            }
        };
        let s = signed.map_err(fine)?;
        Ok(pb::SignedRequest {
            url: s.url,
            headers: s
                .headers
                .into_iter()
                .map(|(name, value)| pb::HttpHeader { name, value })
                .collect(),
        })
    }

    pub(super) async fn save_backup(
        &self,
        agent: &AgentId,
        r: pb::SaveBackupRequest,
    ) -> Result<(), Status> {
        let b = self.store_open()?;
        let _one = b.saving.lock().await;
        let bad = |e: serde_json::Error| Status::invalid_argument(e.to_string());
        let manifest: Ref = serde_json::from_str(&r.manifest).map_err(bad)?;
        let packs: Vec<Pack> = serde_json::from_str(&r.packs).map_err(bad)?;
        let id = hex::encode(manifest.id);
        let ending = format!("-{id}-{}", if r.complete { "full" } else { "part" });
        let like = format!("%{ending}");
        // It was, and the answer got lost.
        let done = self
            .db
            .call(move |c| {
                let sql = "SELECT 1 FROM backups WHERE name LIKE ?1";
                Ok(c.prepare(sql)?.exists([like])?)
            })
            .await
            .map_err(fine)?;
        if done {
            return Ok(());
        }
        let t = b.task_of(agent, &r.task_id)?;
        if hex::encode(manifest.task) != t.id {
            return Err(Status::invalid_argument("another backup's manifest"));
        }
        let (orb, at, complete) = (t.orb.id, self.location(agent), r.complete);
        let generation = t.orb.last_issued_generation;
        let fits = self
            .db
            .call(move |c| {
                Ok(match complete {
                    // What it read is this orb as it is.
                    true => resting(c, orb)?.is_some_and(|o| {
                        o.location == at && o.last_issued_generation == generation
                    }),
                    false => store::get_orb(c, orb)?.is_some_and(|o| o.location == at),
                })
            })
            .await
            .map_err(fine)?;
        if !fits {
            return Err(Status::failed_precondition(
                "the orb was used, or moved, meanwhile",
            ));
        }
        let missing = b.missing(&t.scope, &manifest, &packs).await.map_err(fine)?;
        if missing > 0 {
            tracing::error!(%orb, %agent, missing, "an agent says that it stored what is not in the store");
            return Err(Status::invalid_argument(format!(
                "{missing} objects are not in the store"
            )));
        }
        // After every one there is, also those that nobody can read.
        let prefix = format!("records/{}/", t.scope);
        let there = b.remote.list(&prefix).await.map_err(fine)?;
        let seqs = there.iter().filter_map(|(n, _)| parse_name(n).map(|p| p.1));
        let seq = seqs.max().unwrap_or(0) + 1;
        let rest_ms = t.orb.observation.observed_at_unix_ms;
        let record = Record {
            version: RECORD,
            complete,
            made_ms: unix_ms_now(),
            rest_ms,
            synced: r.synced,
            scope: t.scope.clone(),
            key: t.key.clone(),
            manifest,
            packs,
            disk_bytes: r.disk_bytes,
            used_bytes: r.used_bytes,
            orb: t.orb.clone(),
        };
        let name = format!("{prefix}{seq:010}{ending}");
        let save = async {
            let plain = zeroize::Zeroizing::new(serde_json::to_vec(&record)?);
            let sealed = crypto::seal_record(b.master()?, &name, &plain)?;
            b.remote.put(&name, sealed.clone().into()).await?;
            crate::crash_point!("coordinator::backup::recorded");
            let used = record.used_bytes;
            self.db
                .call(move |c| remember(c, &name, seq, &record, &sealed))
                .await?;
            crate::crash_point!("coordinator::backup::saved");
            anyhow::Ok(used)
        };
        let used = save.await.map_err(fine)?;
        metrics::counter!("orbd_backups_total", "kind" => if complete { "full" } else { "part" })
            .increment(1);
        if complete {
            tracing::info!(%orb, %agent, used_bytes = used, secs = unix_ms_now().saturating_sub(t.began_ms) / 1000, "orb backed up");
            b.now().failed.remove(&orb);
            self.end_task(b, &t, None).await.map_err(fine)?;
        }
        Ok(())
    }

    pub(super) async fn end_backup(
        &self,
        agent: &AgentId,
        r: pb::EndBackupRequest,
    ) -> Result<(), Status> {
        let b = self.store_open()?;
        if let Ok(t) = b.task_of(agent, &r.task_id) {
            let why: String = r.error.chars().take(500).collect();
            self.end_task(b, &t, Some(&why)).await.map_err(fine)?;
        }
        Ok(())
    }

    /// Why each of `orbs` that has no current backup gets none for now.
    pub(super) fn without_backup(&self, orbs: &[OrbRecord]) -> HashMap<OrbId, String> {
        let Some(b) = &self.backups else {
            return HashMap::new();
        };
        let (st, now) = (self.lock(), b.now());
        let why = |o: &OrbRecord| {
            if let Some(w) = obstacle(&st, o) {
                return Some(w);
            }
            if !at_rest(&o.observation.state) {
                return Some("it is running; only orbs at rest are backed up".into());
            }
            let failed = now.failed.get(&o.id).filter(|f| !f.why.is_empty());
            failed.map(|f| format!("the last try failed: {}", f.why))
        };
        orbs.iter()
            .filter_map(|o| why(o).map(|w| (o.id, w)))
            .collect()
    }
}

/// The coordinator's backups, for its operators.
#[derive(Clone)]
pub struct Handle(pub(super) Arc<Inner>);

impl Handle {
    fn get(&self) -> Option<&Backups> {
        self.0.backups.as_ref()
    }
    pub fn status(&self) -> Option<pb::BackupStatus> {
        self.get().map(Backups::status)
    }
    pub fn without_backup(&self, orbs: &[OrbRecord]) -> HashMap<OrbId, String> {
        self.0.without_backup(orbs)
    }
    /// The last whole backup of `orb`.
    pub async fn find(&self, orb: OrbId) -> Result<Found, Status> {
        let b = self
            .get()
            .ok_or_else(|| Status::failed_precondition("no backup store is configured"))?;
        if b.master.get().is_none() {
            let why = b.now().problem.clone().unwrap_or_default();
            return Err(Status::unavailable(format!("the store is not open: {why}")));
        }
        match b.find(&self.0.db, orb).await {
            Ok(Some(r)) => Ok(r),
            Ok(None) => Err(Status::not_found("the orb has no backup")),
            Err(e) => Err(Status::unavailable(format!("{e:#}"))),
        }
    }
}
