//! Handing a stopped orb to another agent, and taking one (see `agent::moves`).
//!
//! An export is the orb's recipe and its files: the disk, or its archive as it is; the
//! memory checkpoint it sleeps on, if the target can restore it; the egress policy it last
//! launched with. Logs stay behind.
//!
//! Host-local claims do not move: the target takes a network index and jail uid of its
//! own. What the guest sees does (addresses, MAC, machine), since a restored guest has it
//! configured. A snapshot also names its disk and vsock by path, so memory moves only
//! between hosts with the same state and run directories, besides the same Firecracker
//! and CPU (`restorable`): all of that is [`FirecrackerRuntime::restore_identity`].
//!
//! ```text
//! <dir>/files/   as received
//! <dir>/orb/     the orb's directory, complete: renamed to <state>/orbs/<orb> to publish
//! ```

use super::{
    Checkpoints, DiskSource, FirecrackerRuntime, MANIFEST, NetAttachment, Observed, VmRecipe,
};
use crate::bundle::{Header, Source};
use crate::model::{MIB, OrbDefinition, OrbId, RuntimeKind, SleepCheckpointRef};
use crate::runtime::vm::fsutil::{
    create_private_dir, fsync_dir, read_json, rename_durable, write_json_atomic,
};
use crate::runtime::vm::{egress, io_err, jail, net};
use crate::runtime::{ArchiveInfo, Export, RuntimeError};
use serde::{Deserialize, Serialize};
use std::path::Path;

const DISK: &str = "disk.raw";
const ARCHIVE: &str = "disk.raw.zst";
const ARCHIVE_META: &str = "archive.json";
const CHECKPOINT: [&str; 3] = ["memory", "vmstate", MANIFEST];
/// JSON files and the VM state are small; larger ones are not what they say.
const MAX_SMALL: u64 = 64 * MIB;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meta {
    recipe: VmRecipe,
}

/// Whether `s` can only be a file name.
fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with('.')
        && !s.contains(|c: char| c == '/' || c == '\\' || c.is_control())
}

/// Judges an export's header: the recipe must be `orb`'s and the files exactly those of a
/// stopped orb, with a checkpoint only if `checkpoint` is expected. Returns the recipe.
pub(super) fn check(
    orb: &OrbDefinition,
    checkpoint: Option<&SleepCheckpointRef>,
    header: &Header,
) -> Result<VmRecipe, String> {
    if header.orb != orb.id || header.runtime != RuntimeKind::Firecracker {
        return Err("the export is of another orb".into());
    }
    let Meta { recipe } = serde_json::from_value(header.meta.clone())
        .map_err(|e| format!("the orb's recipe is not readable: {e}"))?;
    let want = orb.spec.template.resources;
    if recipe.orb != orb.id
        || recipe.vcpus != want.vcpus
        || recipe.memory_bytes != want.memory_bytes
    {
        return Err("the orb's recipe is not its spec's".into());
    }
    let base = match &recipe.source {
        DiskSource::Image { key, .. } => key,
        DiskSource::ProjectSnapshot { key } => &key.0,
    };
    if !is_name(base) || recipe.lineage.as_deref().is_some_and(|l| !is_name(l)) {
        return Err("the orb's recipe names a bad base".into());
    }
    let size = |name: &str| header.files.iter().find(|f| f.name == name).map(|f| f.size);
    match (size(DISK), size(ARCHIVE), size(ARCHIVE_META)) {
        (Some(d), None, None) if d == recipe.disk_bytes => {}
        (None, Some(_), Some(m)) if m <= MAX_SMALL => {}
        _ => return Err("the export has no disk, or a disk of another size".into()),
    }
    let memory = CHECKPOINT.map(size);
    match (checkpoint, memory) {
        (None, [None, None, None]) => {}
        (Some(_), [Some(memory), Some(state), Some(manifest)])
            if memory == recipe.memory_bytes && state <= MAX_SMALL && manifest <= MAX_SMALL => {}
        _ => return Err("the export's memory checkpoint is not the expected one".into()),
    }
    let known = |n: &str| {
        [DISK, ARCHIVE, ARCHIVE_META, egress::POLICY_FILE].contains(&n) || CHECKPOINT.contains(&n)
    };
    if header.files.iter().any(|f| !known(&f.name))
        || size(egress::POLICY_FILE).is_some_and(|s| s > MAX_SMALL)
    {
        return Err("the export has unexpected files".into());
    }
    Ok(recipe)
}

impl FirecrackerRuntime {
    /// Everything another host must share with this one to restore its checkpoints.
    pub(super) fn restore_identity(&self) -> String {
        use sha2::{Digest, Sha256};
        let all =
            serde_json::to_vec(&(&self.firecracker, &self.cpu, &self.state_dir, &self.run_dir))
                .expect("serializes");
        hex::encode(Sha256::digest(all))
    }

    /// [`crate::runtime::Runtime::export`], the caller holding the orb's lock.
    pub(super) async fn export_locked(
        &self,
        orb: OrbId,
        checkpoint: Option<&SleepCheckpointRef>,
    ) -> Result<Export, RuntimeError> {
        // Of an archived disk, the archive moves; a restore of it under way would only
        // race the reads.
        self.cancel_restore(orb).await;
        let found = match self.reconcile(orb).await? {
            Observed::Stopped { checkpoint } => checkpoint,
            other => return Err(RuntimeError::Other(format!("the orb is {other}"))),
        };
        let recipe = self.read_recipe(orb)?;
        let dir = self.orb_paths(orb).dir;
        let mut files = Vec::new();
        let mut add = |name: &str, dir: &Path| {
            files.push(Source {
                name: name.into(),
                path: dir.join(name),
            })
        };
        if dir.join(DISK).is_file() {
            add(DISK, &dir);
        } else if self.archive_info(orb).is_some() {
            add(ARCHIVE, &dir);
            add(ARCHIVE_META, &dir);
        } else {
            return Err(RuntimeError::NotFound("the orb has no disk".into()));
        }
        if dir.join(egress::POLICY_FILE).is_file() {
            add(egress::POLICY_FILE, &dir);
        }
        if let Some(cp) = checkpoint {
            if found != Some(cp.generation) {
                return Err(RuntimeError::CheckpointIncompatible(format!(
                    "checkpoint {} is gone",
                    cp.generation
                )));
            }
            // Not worth sending if this host could not restore it either.
            self.restorable(orb, cp.generation)?;
            let published = self.checkpoints(orb).published(cp.generation);
            for f in CHECKPOINT {
                add(f, &published);
            }
        }
        Ok(Export {
            meta: serde_json::to_value(Meta { recipe })
                .map_err(|e| RuntimeError::Other(e.to_string()))?,
            files,
        })
    }

    /// [`crate::runtime::Runtime::stage_import`].
    pub(super) async fn stage_moved(
        &self,
        orb: &OrbDefinition,
        checkpoint: Option<&SleepCheckpointRef>,
        header: Header,
        dir: &Path,
    ) -> Result<(), RuntimeError> {
        let _lock = self.locks.lock(orb.id).await;
        if self.orb_paths(orb.id).dir.exists() {
            return Err(RuntimeError::Other("the orb exists here already".into()));
        }
        let mut recipe = check(orb, checkpoint, &header).map_err(RuntimeError::Other)?;
        let (from, to) = (dir.join("files"), dir.join("orb"));
        for d in [&to, &to.join("logs"), &to.join("checkpoints")] {
            create_private_dir(d).map_err(io_err)?;
        }
        let take =
            |name: &str, to: &Path| std::fs::rename(from.join(name), to.join(name)).map_err(io_err);
        if from.join(DISK).is_file() {
            take(DISK, &to)?;
        } else {
            let mut info: ArchiveInfo = read_json(&from.join(ARCHIVE_META))
                .map_err(io_err)?
                .ok_or_else(|| RuntimeError::NotFound(ARCHIVE_META.into()))?;
            let size = std::fs::metadata(from.join(ARCHIVE)).map_err(io_err)?.len();
            if info.disk_bytes != recipe.disk_bytes || info.compressed_bytes != size {
                return Err(RuntimeError::Other(
                    "the orb's archive is not of its disk".into(),
                ));
            }
            // It decides how much room is kept for restores here.
            info.allocated_bytes = info.allocated_bytes.min(info.disk_bytes);
            take(ARCHIVE, &to)?;
            write_json_atomic(&to.join(ARCHIVE_META), &info).map_err(io_err)?;
        }
        let policy = from.join(egress::POLICY_FILE);
        let policy = match policy.is_file() {
            true => Some(std::fs::read(&policy).map_err(io_err)?),
            false => None,
        };
        if let Some(p) = &policy {
            egress::import_applied(p, &to).map_err(RuntimeError::Other)?;
        }
        if let Some(cp) = checkpoint {
            let cps = Checkpoints::new(orb.id, to.join("checkpoints"), self.trash());
            let published = cps.published(cp.generation);
            create_private_dir(&published).map_err(io_err)?;
            for f in CHECKPOINT {
                take(f, &published)?;
            }
            let m = self.restorable_in(&published, &recipe)?;
            if m.orb != orb.id || m.generation != cp.generation {
                return Err(RuntimeError::CheckpointIncompatible(
                    "it is another checkpoint's".into(),
                ));
            }
            fsync_dir(&published).map_err(io_err)?;
            fsync_dir(&to.join("checkpoints")).map_err(io_err)?;
        }
        let ids = self.jail_ids(orb.id)?;
        let restricted =
            orb.egress_policy().is_some() || recipe.net.is_restricted() || policy.is_some();
        let (id, state, source) = (orb.id, self.state_dir.clone(), recipe.net.clone());
        recipe.net = tokio::task::spawn_blocking(move || {
            NetAttachment::moved(id, &state, &source, ids, restricted)
        })
        .await
        .map_err(|e| RuntimeError::Other(e.to_string()))?
        .map_err(|e| RuntimeError::Other(format!("network: {e}")))?;
        // This host must be able to boot it.
        self.machine(&recipe)?;
        write_json_atomic(&to.join("vm.json"), &recipe).map_err(io_err)?;
        fsync_dir(&to).map_err(io_err)?;
        fsync_dir(dir).map_err(io_err)
    }

    /// [`crate::runtime::Runtime::publish_import`], the caller holding the orb's lock.
    pub(super) fn publish_moved(&self, orb: OrbId, dir: &Path) -> Result<(), RuntimeError> {
        let (staged, dest) = (dir.join("orb"), self.orb_paths(orb).dir);
        match (staged.is_dir(), dest.is_dir()) {
            (true, false) => rename_durable(&staged, &dest).map_err(io_err),
            // Renamed by an earlier call; its fsync may not have happened.
            (false, true) => fsync_dir(&self.state_dir.join("orbs")).map_err(io_err),
            (true, true) => Err(RuntimeError::Other("the orb exists here already".into())),
            (false, false) => Err(RuntimeError::NotFound("nothing staged".into())),
        }
    }

    /// [`crate::runtime::Runtime::discard_import`], the caller holding the orb's lock.
    pub(super) async fn discard_moved(&self, orb: OrbId) -> Result<(), RuntimeError> {
        if self.orb_paths(orb).dir.exists() {
            // Its claims are the orb's.
            return Ok(());
        }
        let state = self.state_dir.clone();
        tokio::task::spawn_blocking(move || {
            net::release(orb, &state);
            jail::release(&state, orb);
        })
        .await
        .map_err(|e| RuntimeError::Other(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::FileEntry;
    use crate::model::*;

    const DISK_BYTES: u64 = 1 << 30;

    fn orb() -> OrbDefinition {
        let spec = OrbSpec {
            template: SpecTemplate {
                target: ExecutionTarget::Fleet {
                    runtime: RuntimeKind::Firecracker,
                },
                resources: Resources {
                    vcpus: 2,
                    memory_bytes: 512 * MIB,
                    disk_bytes: DISK_BYTES,
                },
                pause_policy: PausePolicy::DiskOnly,
                requirements: CapabilityRequirements {
                    release_compute_when_paused: true,
                    nested_kvm: NestedKvmRequirement::NotRequired,
                    project_snapshots: SnapshotRequirement::NotRequired,
                    arch: Arch::Amd64,
                    egress: None,
                },
            },
            initial_disk: InitialDiskSource::Image {
                image_ref: "example.invalid/a".into(),
            },
        };
        OrbDefinition {
            id: OrbId(uuid::Uuid::from_u128(7)),
            identity: OrbIdentity {
                amp_endpoint: AmpEndpointId::new("amp"),
                amp_orb_id: AmpOrbId::new("amp-1"),
            },
            offering_id: OfferingId::new("o"),
            spec_digest: spec.digest(),
            spec,
            egress: None,
        }
    }

    fn header(
        orb: &OrbDefinition,
        edit: impl Fn(&mut serde_json::Value),
        files: &[(&str, u64)],
    ) -> Header {
        let mut meta = serde_json::json!({"recipe": {
            "orb": orb.id,
            "vcpus": 2,
            "memory_bytes": 512 * MIB,
            "disk_bytes": DISK_BYTES,
            "source": {"kind": "image", "image_ref": "i", "key": "abc", "manifest_digest": "d"},
            "net": NetAttachment::user(orb.id, Default::default()),
            "created_unix_ms": 1,
        }});
        edit(&mut meta["recipe"]);
        Header {
            orb: orb.id,
            runtime: RuntimeKind::Firecracker,
            meta,
            files: files
                .iter()
                .map(|(n, size)| FileEntry {
                    name: (*n).into(),
                    size: *size,
                })
                .collect(),
        }
    }

    /// Only a whole orb of the expected shape is let in.
    #[test]
    fn headers_are_checked() {
        let orb = orb();
        let cp = SleepCheckpointRef { generation: 3 };
        let disk = ("disk.raw", DISK_BYTES);
        let memory = [
            disk,
            ("memory", 512 * MIB),
            ("vmstate", 9),
            ("manifest.json", 9),
        ];
        let ok = |files: &[(&str, u64)], cp| check(&orb, cp, &header(&orb, |_| {}, files)).is_ok();
        assert!(ok(&[disk], None));
        assert!(ok(&[disk, ("egress.json", 9)], None));
        assert!(ok(&[("disk.raw.zst", 5), ("archive.json", 9)], None));
        assert!(ok(&memory, Some(&cp)));
        assert!(!ok(&memory, None), "a checkpoint nobody expects");
        assert!(!ok(&[disk], Some(&cp)), "no checkpoint");
        assert!(!ok(&memory[..3], Some(&cp)), "part of a checkpoint");
        assert!(!ok(&[], None));
        assert!(!ok(&[("disk.raw", 5)], None), "another size");
        assert!(!ok(&[disk, ("disk.raw.zst", 5), ("archive.json", 9)], None));
        assert!(!ok(&[disk, ("vm.json", 5)], None));
        assert!(!ok(&[disk, ("consumed", 0)], None));
        assert!(!ok(&[disk, ("egress.json", u64::MAX / 4)], None));

        let refused = |edit: &dyn Fn(&mut serde_json::Value)| {
            check(&orb, None, &header(&orb, edit, &[disk])).is_err()
        };
        assert!(!refused(&|_| {}));
        assert!(refused(&|r| r["orb"] = serde_json::json!(uuid::Uuid::nil())));
        assert!(refused(&|r| r["vcpus"] = 4.into()));
        assert!(refused(&|r| r["memory_bytes"] = 1.into()));
        assert!(refused(&|r| r["source"]["key"] = "../../images/x".into()));
        assert!(refused(&|r| r["lineage"] = "/etc".into()));
        assert!(refused(&|r| r["net"] = serde_json::Value::Null));
        let mut other = header(&orb, |_| {}, &[disk]);
        other.orb = OrbId(uuid::Uuid::nil());
        assert!(check(&orb, None, &other).is_err());
    }

    /// The guest's addresses come from the source, but only ones orbd gives.
    #[test]
    fn foreign_network_attachments_are_refused() {
        let state = tempfile::tempdir().unwrap();
        let id = OrbId(uuid::Uuid::from_u128(7));
        let mut tap = NetAttachment::user(id, Default::default());
        let refused = |net: &NetAttachment| {
            let e = NetAttachment::moved(id, state.path(), net, None, false).unwrap_err();
            assert!(!state.path().join("net").exists(), "{e}");
            e
        };
        refused(&tap);
        tap.backend = net::NetBackend::Tap {
            netns: format!("orbd-{id}"),
            index: 4,
        };
        let edits: [fn(&mut NetAttachment); 6] = [
            |n| n.mac = "02:00:00:00:00:01".into(),
            |n| n.ipv4_cidr = "169.254.0.15/24".into(),
            |n| n.ipv4_cidr = "10.0.2.16/24".into(),
            |n| n.ipv4_cidr = "10.0.2.15/24; reboot".into(),
            |n| n.ipv4_gateway = "10.0.2.3".into(),
            |n| n.mtu = 9000,
        ];
        for edit in edits {
            let mut bad = tap.clone();
            edit(&mut bad);
            refused(&bad);
        }
    }
}
