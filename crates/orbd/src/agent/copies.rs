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
use crate::model::{OrbDefinition, OrbState, StableOrbState};
use anyhow::{Context, Result};
use std::time::{Duration, Instant};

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
