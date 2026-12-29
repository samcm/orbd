//! Deleting from the store what nothing needs any more.
//!
//! An orb needs its last whole record and what came after that, all that these name, and its
//! newest statement of place. It needs its memory only while it is in the store as the version
//! that the memory belongs to: once it woke, that is used. An orb that the store says was deleted
//! needs nothing after a day ([`KEEP_DELETED`]). Its record and the statement stay for a month, so
//! that a host that comes back with a copy is not taken for its owner.
//!
//! * Once an hour the store is listed and compared with the rows here, orb by orb. Only what the
//!   listing before that had, and was not needed then either, is deleted, and only if it is still
//!   not needed right then. By that time the signed requests of anybody who read it are over.
//! * Nothing is touched of an orb that a host is just storing, fetching or checking, whose last
//!   record is damaged, or of which the store has something that cannot be read or is not known
//!   here: it says what it needs, or may.
//! * Nor of any orb before an operator said that all hosts are back (`confirm-hosts`): the
//!   database that has the memory's keys may be lost only for now.
//! * Records go before what they name, and memory's key before the memory.
//! * It never holds up a sleep or a wake: a failure is told and tried again an hour later.

use super::super::Inner;
use super::{Backups, Kind, object, objects, parse_name};
use crate::coordinator::store;
use crate::model::*;
use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};
use rusqlite::Connection;
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

/// How long the store keeps the disk of a deleted orb, and then what says that it was deleted.
pub const KEEP_DELETED: Duration = Duration::from_secs(24 * 3600);
const KEEP_WORD: Duration = Duration::from_secs(30 * 24 * 3600);
/// Requests at a time.
const AT_ONCE: usize = 16;
/// How many objects go before the coordinator looks after the backups again.
const IN_A_ROW: usize = 200;

/// How often, and [`KEEP_DELETED`].
fn times() -> (Duration, Duration) {
    // Seconds, `every,keep`.
    fail::fail_point!("coordinator::clear::times", |v| {
        let v = v.unwrap_or_default();
        let mut v = v.split('/').map(|n| n.parse().expect("seconds"));
        let mut next = || Duration::from_secs(v.next().expect("two numbers"));
        (next(), next())
    });
    (Duration::from_secs(3600), KEEP_DELETED)
}

/// Whether nothing is left of the disk of an orb that was deleted at `ms`, or may be.
pub fn cleared(ms: u64) -> bool {
    unix_ms_now().saturating_sub(ms) > times().1.as_millis() as u64
}

/// How far it is.
#[derive(Default)]
pub(super) struct Clearing {
    /// When the store was last listed.
    listed: Option<Instant>,
    /// What was listed of each orb and is still to be looked at.
    left: BTreeMap<OrbId, Vec<String>>,
    /// What was not needed the last time, and this time.
    before: HashSet<String>,
    now: HashSet<String>,
}

impl Clearing {
    /// Until the next listing.
    pub(super) fn give_up(&mut self) {
        self.left.clear();
        self.listed.get_or_insert_with(Instant::now);
    }
    pub(super) fn is_done(&self) -> bool {
        self.left.is_empty()
    }
}

/// What the rows here say that the store has to keep of an orb.
struct Needs {
    /// Rows of `backups`, sealed.
    records: Vec<(String, Vec<u8>)>,
    place: Option<String>,
    /// The orb sleeps with the memory of this record.
    memory: Option<String>,
    /// Since when it is deleted.
    deleted_ms: Option<u64>,
}

/// None: nothing of the orb may be touched now.
fn needs(c: &Connection, orb: OrbId) -> Result<Option<Needs>> {
    let id = orb.to_string();
    if c.prepare_cached("SELECT 1 FROM trips WHERE orb_id = ?1")?
        .exists([&id])?
    {
        return Ok(None);
    }
    let mut st = c.prepare_cached(
        "SELECT name, sealed, version, seq, damaged_ms IS NOT NULL FROM backups
         WHERE orb_id = ?1 ORDER BY seq",
    )?;
    struct Kept {
        name: String,
        sealed: Vec<u8>,
        version: Option<String>,
        seq: i64,
        damaged: bool,
    }
    let row = |r: &rusqlite::Row| {
        Ok(Kept {
            name: r.get(0)?,
            sealed: r.get(1)?,
            version: r.get(2)?,
            seq: r.get(3)?,
            damaged: r.get(4)?,
        })
    };
    let rows = st
        .query_map([&id], row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let place: Option<(String, i64, bool, i64)> = {
        let mut st = c.prepare_cached(
            "SELECT name, seq, agent IS NULL AND version IS NULL, at_ms FROM places
             WHERE orb_id = ?1",
        )?;
        let mut all = st.query_map([&id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        all.next().transpose()?
    };
    let known = store::get_orb(c, orb)?;
    let here =
        known.filter(|o| !matches!(o.observation.state.last_known(), StableOrbState::Deleted));
    let last = rows.iter().map(|r| r.seq).max().unwrap_or(0);
    let deleted_ms = place
        .as_ref()
        .filter(|p| p.2 && p.1 > last)
        .map(|p| p.3 as u64);
    // The store says that it was deleted, and this database has it: not decided here.
    if deleted_ms.is_some() && here.is_some()
        || deleted_ms.is_none() && rows.iter().any(|r| r.damaged)
    {
        return Ok(None);
    }
    let at = here.as_ref().and_then(|o| o.location.stored());
    let memory = rows
        .iter()
        .find(|r| at.is_some_and(|v| r.version.as_ref() == Some(&v.0)))
        .map(|r| r.name.clone());
    Ok(Some(Needs {
        memory,
        records: rows.into_iter().map(|r| (r.name, r.sealed)).collect(),
        place: place.map(|p| p.0),
        deleted_ms,
    }))
}

impl Backups {
    /// Which of the objects `listed` of `orb` nothing needs, records first.
    fn unneeded(&self, orb: OrbId, listed: &[String], n: &Needs) -> Result<Vec<String>> {
        let scope = format!("orb-{orb}");
        let old = |keep: Duration| {
            let since = n.deleted_ms.map(|t| unix_ms_now().saturating_sub(t));
            since.is_some_and(|s| s > keep.as_millis() as u64)
        };
        let (mut keep, mut last) = (HashSet::new(), 0);
        for (name, sealed) in &n.records {
            last = last.max(super::seq_of(name).unwrap_or(0));
            if old(KEEP_WORD) {
                continue;
            }
            keep.insert(name.clone());
            if old(times().1) {
                continue;
            }
            let r = self.open_record(name, sealed)?;
            keep.extend(r.disk().objects(&r.scope).map(|(n, _)| n));
            if let Some(m) = r
                .memory
                .as_ref()
                .filter(|_| n.memory.as_ref() == Some(name))
            {
                keep.extend(objects(&r.scope, &m.manifest, &m.packs).map(|(n, _)| n));
            }
        }
        keep.extend(n.place.clone().filter(|_| !old(KEEP_WORD)));
        let place = n.place.as_deref().and_then(super::seq_of).unwrap_or(0);
        let mut out = Vec::new();
        for name in listed.iter().filter(|n| !keep.contains(*n)) {
            let known = match parse_name(name) {
                Some((s, seq, Kind::Place)) => s == scope && seq <= place.max(last),
                Some((s, seq, _)) => s == scope && seq <= last,
                None => object(name, &scope).is_some(),
            };
            if !known {
                return Ok(Vec::new()); // it may need anything
            }
            out.push(name.clone());
        }
        out.sort_by_key(|n| !n.starts_with("records/"));
        Ok(out)
    }
}

impl Inner {
    /// Goes on with clearing the store, for about a second.
    pub(super) async fn clear(&self, b: &Backups, state: &mut Clearing) -> Result<()> {
        let (every, _) = times();
        if state.left.is_empty() && state.listed.is_none_or(|t| t.elapsed() >= every) {
            state.before = std::mem::take(&mut state.now);
            state.listed = Some(Instant::now());
            let mut bytes = 0;
            for what in ["records/", "data/"] {
                for (name, size) in b.remote.list(what).await? {
                    bytes += size;
                    let scope = name[what.len()..].split('/').next().unwrap_or_default();
                    // Nothing else is orbd's.
                    let id = scope.strip_prefix("orb-").map(OrbId::parse);
                    if let Some(Ok(orb)) = id {
                        state.left.entry(orb).or_default().push(name);
                    }
                }
            }
            b.now().bytes = bytes;
        }
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(1)
            && let Some((orb, listed)) = state.left.pop_first()
        {
            // Nobody writes a record or a statement, or has an orb restored, meanwhile.
            let _one = b.saving.lock().await;
            let kept = {
                let now = b.now();
                let scope = format!("orb-{orb}");
                let unreadable = |n: &String| parse_name(n).is_some_and(|p| p.0 == scope);
                now.no_delete.is_some()
                    || now.tasks.iter().any(|t| t.orb.id == orb)
                    || now.settling.contains_key(&orb)
                    || now.checks.values().any(|c| c.of(&scope))
                    || now.unreadable.iter().any(unreadable)
            };
            if kept {
                continue;
            }
            let read = self.db.call(move |c| {
                let ready = store::hosts_unconfirmed(c)?.is_none();
                Ok(if ready { needs(c, orb)? } else { None })
            });
            let Some(needs) = read.await? else { continue };
            let unneeded = b.unneeded(orb, &listed, &needs)?;
            let known = |n: &&String| state.before.contains(*n);
            let due: Vec<String> = unneeded.iter().filter(known).cloned().collect();
            state.now.extend(unneeded);
            if due.is_empty() {
                continue;
            }
            b.still_owns().await?;
            let part: Vec<String> = due.iter().take(IN_A_ROW).cloned().collect();
            let all = part.len() == due.len();
            let gone = part.clone();
            // Its key first: no memory is then something that got lost.
            let names = part.clone();
            self.db.call(move |c| forget(c, orb, &names)).await?;
            let (records, data): (Vec<_>, Vec<_>) =
                part.into_iter().partition(|n| n.starts_with("records/"));
            for names in [records, data] {
                let each = names
                    .into_iter()
                    .map(|n| async move { b.remote.delete(&n).await });
                futures::stream::iter(each)
                    .buffer_unordered(AT_ONCE)
                    .try_collect::<Vec<()>>()
                    .await
                    .context("clearing the store")?;
            }
            crate::crash_point!("coordinator::clear::deleted");
            tracing::info!(%orb, objects = gone.len(), "deleted from the store what nothing needs any more");
            metrics::counter!("orbd_backup_objects_deleted_total").increment(gone.len() as u64);
            let done = gone.clone();
            self.db
                .call(move |c| {
                    let tx = c.transaction()?;
                    for n in done {
                        for sql in [
                            "DELETE FROM bad_objects WHERE name = ?1",
                            "DELETE FROM backups WHERE name = ?1",
                            "DELETE FROM places WHERE name = ?1",
                        ] {
                            tx.prepare_cached(sql)?.execute([&n])?;
                        }
                    }
                    Ok(tx.commit()?)
                })
                .await?;
            if !all {
                let part: HashSet<String> = gone.into_iter().collect();
                let left = listed.into_iter().filter(|n| !part.contains(n));
                state.left.insert(orb, left.collect());
            }
        }
        Ok(())
    }
}

/// The keys of the memory of `orb` that is among `names`, and of what never was all there: no
/// backup of it is under way.
fn forget(c: &mut Connection, orb: OrbId, names: &[String]) -> Result<()> {
    let (id, scope) = (orb.to_string(), format!("orb-{orb}"));
    let tx = c.transaction()?;
    let tasks = names.iter().filter_map(|n| object(n, &scope));
    for task in tasks.map(|(t, _)| t).collect::<HashSet<_>>() {
        tx.execute("DELETE FROM memories WHERE task = ?1", [task])?;
    }
    let half = "DELETE FROM memories WHERE orb_id = ?1 AND backup IS NULL";
    tx.execute(half, [id])?;
    Ok(tx.commit()?)
}
