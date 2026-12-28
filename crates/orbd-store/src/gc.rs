//! Deletes what no kept version refers to.
//!
//! In this order, which needs no clock: list the objects, then ask (`live`) that no put is
//! running and which versions stay, then read those versions, then delete what was listed
//! and is in none. A put that starts after `live` answered only refers to the versions that
//! stay and writes objects that were not listed. The grace period is an extra on top.

use crate::Object;
use crate::bucket::Bucket;
use crate::crypto::ScopeKeys;
use crate::manifest::{Manifest, VersionRef};
use anyhow::Result;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub deleted: u64,
    pub deleted_bytes: u64,
    /// Unused but younger than the grace period.
    pub young: u64,
    /// Bytes still there.
    pub kept_bytes: u64,
    /// A put was running: nothing was done.
    pub busy: bool,
}

/// One scope. `live` (first polled after the listing) gives None while a put is running in
/// it, else the scope's keys and every version that stays; it must decide both at once. The caller must not know the scope
/// by hearsay: what no version of an unknown scope uses is everything.
pub async fn gc(
    bucket: &Bucket,
    scope: &str,
    grace: Duration,
    live: impl Future<Output = Result<Option<(ScopeKeys, Vec<VersionRef>)>>>,
) -> Result<GcReport> {
    let mut rep = GcReport::default();
    let objects = bucket.list(scope).await?;
    crash_point!("gc::after_list");
    let Some((keys, live)) = live.await? else {
        rep.busy = true;
        rep.kept_bytes = objects.iter().map(|o| o.size).sum();
        return Ok(rep);
    };
    let store: crate::Store = Arc::new(bucket.clone());
    let mut used: HashSet<String> = HashSet::new();
    for v in &live {
        // One that cannot be read stops this scope: its packs are not known.
        let m = Manifest::root(&store, &keys, v).await?;
        used.insert(v.object()?.to_string());
        used.extend(m.packs.iter().map(|p| {
            let (scope, id) = (scope.to_owned(), p.id);
            Object::Pack { scope, id }.to_string()
        }));
    }
    crash_point!("gc::before_delete");
    let now = crate::now_ms();
    for o in objects {
        if used.contains(o.name()) {
            rep.kept_bytes += o.size;
        } else if now.saturating_sub(o.modified_ms) < grace.as_millis() as u64 {
            rep.young += 1;
            rep.kept_bytes += o.size;
        } else {
            bucket.delete(&o).await?;
            rep.deleted += 1;
            rep.deleted_bytes += o.size;
            crash_point!("gc::after_delete");
        }
    }
    Ok(rep)
}
