//! Which version of an orb this host holds.
//!
//! An orb that sleeps in the store has a version there, and hosts may hold copies of it. That
//! the files here are such a copy, and of which version, is a row in the agent's database
//! ([`db::Copy`]): written once they are complete and the version is recorded, and deleted in
//! the transaction that accepts a command for the orb, before anything can write to them
//! ([`db::decide_delivery`]). A start names the version it means; it is accepted only if the row
//! names the same and the files are as they were then, by their sizes and times. So whatever a
//! host missed while it was away, or a crash left behind, never starts as something it is not.

use super::{Shared, db, executor, maintenance};
use crate::model::{OrbDefinition, OrbId, OrbState, StableOrbState};
use anyhow::{Context, Result};
use orbd_proto::control::v1 as pb;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long deleting a copy may take.
const DELETE_BUDGET: Duration = Duration::from_secs(900);

/// An order about this host's copy of an orb.
pub(crate) struct Order {
    orb: OrbDefinition,
    generation: u64,
    keep: String,
}

/// The files a wake of the orb would read, as they are now: names, sizes and times of change.
async fn stamp(sh: &Shared, orb: &OrbDefinition) -> Result<String> {
    use std::os::unix::fs::MetadataExt;
    let id = orb.id;
    let row = sh.db.call(move |c| db::get_orb(c, id)).await?;
    let checkpoint = match row.and_then(|r| r.last_state) {
        Some(OrbState::Known { state }) => match state {
            StableOrbState::Sleeping { checkpoint } => Some(checkpoint),
            StableOrbState::DiskOnlyStopped { .. } => None,
            other => anyhow::bail!("the orb is {other:?}"),
        },
        other => anyhow::bail!("the orb is {other:?}"),
    };
    let rt = executor::runtime_for(sh, orb).context("no such runtime here")?;
    let soon = Instant::now() + Duration::from_secs(20);
    let ctx = maintenance::context(id, 0, soon, soon);
    let mut files = Vec::new();
    for f in rt.export(orb, checkpoint.as_ref(), &ctx).await?.files {
        let m = tokio::fs::metadata(&f.path)
            .await
            .with_context(|| f.name.clone())?;
        files.push((f.name, m.len(), m.mtime(), m.mtime_nsec()));
    }
    Ok(serde_json::to_string(&files)?)
}

/// What the orb's files are, if they are `version`, for [`db::decide_delivery`] to compare.
pub(super) async fn named(sh: &Shared, orb: &OrbDefinition, version: String) -> db::Copy {
    let stamp = stamp(sh, orb).await.unwrap_or_else(|e| {
        tracing::warn!(orb = %orb.id, error = %format!("{e:#}"), "reading what this host has of an orb");
        String::new() // as no row has it
    });
    db::Copy { version, stamp }
}

/// The orb's files, not used since its command `generation`, were stored as `version`.
pub(super) async fn record(
    sh: &Shared,
    orb: &OrbDefinition,
    generation: u64,
    version: String,
) -> Result<()> {
    let stamp = stamp(sh, orb).await?;
    let (id, copy) = (orb.id, db::Copy { version, stamp });
    let is = sh
        .db
        .call(move |c| db::record_copy(c, id, generation, &copy))
        .await?;
    if !is {
        tracing::debug!(orb = %id, "used while it was stored: no copy of that");
    }
    Ok(())
}

/// Tells the coordinator which copies are here: of `orb`, or all of them.
pub(super) async fn report(sh: &Shared, orb: Option<OrbId>) -> Result<()> {
    let copies = sh.db.call(move |c| db::copies(c, orb)).await?;
    let ev = pb::agent_event::Event::Copies(pb::Copies {
        orb_id: orb.map(|o| o.to_string()).unwrap_or_default(),
        copies: copies
            .into_iter()
            .map(|(orb_id, version)| pb::Copy { orb_id, version })
            .collect(),
    });
    sh.send_control_wait(pb::AgentEvent { event: Some(ev) })
        .await;
    Ok(())
}

pub(super) async fn handle(sh: &Arc<Shared>, o: pb::CopyOrder) -> Result<()> {
    if o.controller_epoch < sh.db.call(|c| db::highest_epoch(c)).await? {
        tracing::warn!("ignoring an order from an earlier coordinator");
        return Ok(());
    }
    let orb = o.orb.as_ref().context("no orb");
    let orb = match orb.and_then(|d| Ok(OrbDefinition::try_from(d)?)) {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "ignoring a malformed order about a copy");
            return Ok(());
        }
    };
    let (id, generation) = (orb.id, o.generation);
    let keep = o.keep;
    let order = Box::new(Order {
        orb,
        generation,
        keep,
    });
    executor::enqueue_work(sh, id, executor::Work::Copy(order));
    Ok(())
}

/// On the orb's actor: never beside one of its commands.
pub(super) async fn run(sh: &Arc<Shared>, o: &Order) {
    let id = o.orb.id;
    match give_up(sh, o).await {
        Ok(true) => tracing::info!(orb = %id, "deleted this host's copy of an orb"),
        Ok(false) => {
            tracing::warn!(orb = %id, "told to delete a copy of an orb that this host used since, or that is the last version: kept")
        }
        // Told again.
        Err(e) => {
            tracing::warn!(orb = %id, error = %format!("{e:#}"), "deleting this host's copy of an orb");
            return;
        }
    }
    if let Err(e) = report(sh, Some(id)).await {
        tracing::warn!(orb = %id, error = %format!("{e:#}"), "reading which copies are here");
    }
}

/// Deletes all this host has of the orb, unless it may be more than a copy.
async fn give_up(sh: &Arc<Shared>, o: &Order) -> Result<bool> {
    let (id, generation, keep) = (o.orb.id, o.generation, o.keep.clone());
    // First, so that what a crash leaves half deleted is known as no copy.
    if !sh
        .db
        .call(move |c| db::give_up_copy(c, id, generation, &keep))
        .await?
    {
        return Ok(false);
    }
    crate::crash_point!("agent::copy::given_up");
    let rt = executor::runtime_for(sh, &o.orb).context("no such runtime here")?;
    let until = Instant::now() + DELETE_BUDGET;
    rt.delete(id, &maintenance::context(id, 0, until, until))
        .await?;
    sh.orb_deleted.notify_one();
    super::remeasure(sh);
    Ok(true)
}
