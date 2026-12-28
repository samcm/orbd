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

#[derive(Debug, Default)]
pub struct GcReport {
    pub deleted: u64,
    pub deleted_bytes: u64,
    /// Unused but younger than the grace period.
    pub young: u64,
    pub young_bytes: u64,
    /// Bytes still there.
    pub kept_bytes: u64,
    /// A put was running: nothing was done.
    pub busy: bool,
    /// A version that stays cannot be read, so its packs are not known: nothing was done.
    pub unreadable: Option<anyhow::Error>,
}

/// One scope. `live` (first polled after the listing) gives None while a put is running in
/// it, else the scope's keys and every version that stays; it must decide both at once.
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
    let mut used: HashSet<Object> = HashSet::new();
    for v in &live {
        let m = match Manifest::root(&store, &keys, v).await {
            Ok(m) => m,
            Err(e) => {
                rep.unreadable = Some(e);
                rep.kept_bytes = objects.iter().map(|o| o.size).sum();
                return Ok(rep);
            }
        };
        used.insert(v.object()?);
        used.extend(m.packs.iter().map(|p| {
            let (scope, id) = (scope.to_owned(), p.id);
            Object::Pack { scope, id }
        }));
    }
    crash_point!("gc::before_delete");
    let now = crate::now_ms();
    for o in objects {
        if used.contains(&o.object) {
            rep.kept_bytes += o.size;
        } else if now.saturating_sub(o.modified_ms) < grace.as_millis() as u64 {
            rep.young += 1;
            rep.young_bytes += o.size;
            rep.kept_bytes += o.size;
        } else {
            bucket.delete(&o.object).await?;
            rep.deleted += 1;
            rep.deleted_bytes += o.size;
            crash_point!("gc::after_delete");
        }
    }
    if rep.kept_bytes == 0 {
        bucket.delete_scope(scope).await?;
    }
    Ok(rep)
}
