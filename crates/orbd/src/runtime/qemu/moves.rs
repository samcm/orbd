//! Handing a stopped orb to another agent, and taking one (see `agent::moves`). Linux only:
//! macOS orbs are on QEMU's own network.
//!
//! An export is the orb's recipe, its overlay `disk.qcow2`, a copy `base.raw` of the base the
//! overlay reads through to, and the memory checkpoint it sleeps on, if the target can restore
//! it. The base goes along because the target need not have it, and one of the same name need
//! not be the same bytes. It is the orb's own from then on, in its directory: shared with no
//! other orb, and gone with it.
//!
//! The target trusts neither the recipe's shape ([`check`]) nor the overlay's header, which
//! names the files QEMU opens (`disktools::adopt_qcow2`), nor a checkpoint's machine: that must
//! be the one this host would boot the orb with. It does trust the source with what the guest
//! is: its disk, memory and device state, which QEMU reads in the orb's jail.

use super::{BaseDisk, BaseSource, CHECKPOINT_MARGIN, CheckpointManifest, Observed};
use super::{QemuRuntime, VmRecipe};
use crate::bundle::{Header, Source};
use crate::model::{MIB, OperationId, OrbDefinition, OrbId, RuntimeKind, SleepCheckpointRef};
use crate::runtime::vm::checkpoints::{Checkpoints, MANIFEST};
use crate::runtime::vm::fsutil::{create_private_dir, fsync_dir, read_json, write_json_atomic};
use crate::runtime::vm::moves::{self, is_name};
use crate::runtime::vm::{disktools, egress, io_err, jail};
use crate::runtime::{Export, OpContext, RuntimeError};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::{Duration, Instant};

const DISK: &str = "disk.qcow2";
/// The base of an orb that was moved, in its own directory.
const BASE: &str = "base.raw";
const MEMORY: &str = "memory";
/// JSON files are small; larger ones are not what they say.
const MAX_SMALL: u64 = 64 * MIB;
/// Rewriting the overlay's header takes no time.
const TOOL_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meta {
    recipe: VmRecipe,
}

/// Whether `base` is in the directory of the orb it belongs to, not one that orbs share.
pub(super) fn is_own(base: &Path) -> bool {
    base.file_name().is_some_and(|f| f == BASE)
        && (base.parent().and_then(Path::parent)).is_some_and(|d| d.ends_with("orbs"))
}

/// Judges an export's header: the recipe must be `orb`'s and the files exactly those of a
/// stopped orb, with a checkpoint only if `checkpoint` is expected. Returns the recipe.
pub(super) fn check(
    orb: &OrbDefinition,
    checkpoint: Option<&SleepCheckpointRef>,
    header: &Header,
) -> Result<VmRecipe, String> {
    if header.orb != orb.id || header.runtime != RuntimeKind::Qemu {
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
    // A disk may be bigger than the spec's (its base was), not as big as the source likes.
    if recipe.disk_bytes > crate::model::max_disk(want) || recipe.base.size > recipe.disk_bytes {
        return Err("the orb's disk is far bigger than its spec's".into());
    }
    let named = match serde_json::from_str(&recipe.base.source) {
        Ok(BaseSource::Image { key, .. }) => is_name(&key),
        Ok(BaseSource::ProjectSnapshot { key }) => is_name(&key.0),
        Err(_) => false,
    };
    if !named || recipe.lineage.as_deref().is_some_and(|l| !is_name(l)) {
        return Err("the orb's recipe names a bad base".into());
    }
    let size = |name: &str| header.files.iter().find(|f| f.name == name).map(|f| f.size);
    // An overlay's tables are a small part of it.
    let most = recipe.disk_bytes + recipe.disk_bytes / 256 + 64 * MIB;
    if size(DISK).is_none_or(|s| s > most) || size(BASE) != Some(recipe.base.size) {
        return Err("the export has no disk, or a disk of another size".into());
    }
    match (checkpoint, size(MEMORY), size(MANIFEST)) {
        (None, None, None) => {}
        (Some(_), Some(memory), Some(manifest))
            if memory <= recipe.memory_bytes + CHECKPOINT_MARGIN && manifest <= MAX_SMALL => {}
        _ => return Err("the export's memory checkpoint is not the expected one".into()),
    }
    let known = [DISK, BASE, MEMORY, MANIFEST, egress::POLICY_FILE];
    if header
        .files
        .iter()
        .any(|f| !known.contains(&f.name.as_str()))
        || size(egress::POLICY_FILE).is_some_and(|s| s > MAX_SMALL)
    {
        return Err("the export has unexpected files".into());
    }
    Ok(recipe)
}

fn other(e: impl ToString) -> RuntimeError {
    RuntimeError::Other(e.to_string())
}

fn incompatible(why: &str) -> RuntimeError {
    RuntimeError::CheckpointIncompatible(why.into())
}

impl QemuRuntime {
    /// Everything another host must share with this one to restore its checkpoints; empty if
    /// that is not known. Not the directories: no part of a checkpoint names them.
    pub(super) fn restore_identity(&self) -> String {
        use sha2::{Digest, Sha256};
        let Ok(kernel) = super::file_digest(&self.config.kernel, "kernel") else {
            return String::new();
        };
        let all = serde_json::to_vec(&(
            (&self.qemu, &self.cpu, &self.machine),
            orbd_vm::process::restore_host(),
            (&self.config.kernel, kernel),
            self.nested_kvm && !self.config.refuse_nested_kvm,
        ))
        .expect("serializes");
        hex::encode(Sha256::digest(all))
    }

    /// Whether the orb's disk is there with all it reads through to.
    pub(super) fn has_whole_disk(&self, orb: OrbId) -> bool {
        std::fs::symlink_metadata(self.orb_paths(orb).disk)
            .is_ok_and(|m| m.is_file() && m.len() > 0)
            && (self.read_recipe(orb)).is_ok_and(|r| self.verify_base(&r).is_ok())
    }

    /// [`crate::runtime::Runtime::export`], the caller holding the orb's lock.
    pub(super) async fn export_locked(
        &self,
        orb: OrbId,
        checkpoint: Option<&SleepCheckpointRef>,
    ) -> Result<Export, RuntimeError> {
        let found = match self.reconcile(orb).await? {
            Observed::Stopped { checkpoint } => checkpoint,
            o => return Err(other(format!("the orb is {o}"))),
        };
        let recipe = self.read_recipe(orb)?;
        self.verify_base(&recipe)?;
        let paths = self.orb_paths(orb);
        let mut files = vec![(DISK, paths.disk), (BASE, recipe.base.path.clone())];
        let policy = paths.dir.join(egress::POLICY_FILE);
        if policy.is_file() {
            files.push((egress::POLICY_FILE, policy));
        }
        if let Some(cp) = checkpoint {
            if found != Some(cp.generation) {
                return Err(incompatible(&format!(
                    "checkpoint {} is gone",
                    cp.generation
                )));
            }
            // Not worth sending if this host could not restore it either.
            self.restorable(orb, cp.generation)?;
            let published = self.checkpoints(orb).published(cp.generation);
            files.extend([MEMORY, MANIFEST].map(|f| (f, published.join(f))));
        }
        Ok(Export {
            meta: serde_json::to_value(Meta { recipe }).map_err(other)?,
            files: files
                .into_iter()
                .map(|(name, path)| Source {
                    name: name.into(),
                    path,
                })
                .collect(),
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
        let _lock = self.lock(orb.id).await;
        let paths = self.orb_paths(orb.id);
        if paths.dir.exists() {
            return Err(other("the orb exists here already"));
        }
        let mut recipe = check(orb, checkpoint, &header).map_err(RuntimeError::Other)?;
        let (from, to) = (dir.join("files"), dir.join("orb"));
        for d in [&to, &to.join("logs"), &to.join("checkpoints")] {
            create_private_dir(d).map_err(io_err)?;
        }
        let take =
            |name: &str, to: &Path| std::fs::rename(from.join(name), to.join(name)).map_err(io_err);
        take(DISK, &to)?;
        take(BASE, &to)?;
        // Read by the orb's jailed QEMU, written by nobody.
        jail::shared_input(&to.join(BASE), true).map_err(io_err)?;
        let theirs = recipe.base.clone();
        let source: BaseSource = serde_json::from_str(&theirs.source).map_err(other)?;
        recipe.base = BaseDisk {
            path: paths.dir.join(BASE),
            ..BaseDisk::of(&to.join(BASE), &source).map_err(io_err)?
        };
        let ids = self.jail_ids(orb.id)?;
        disktools::adopt_qcow2(
            &disktools::DiskTools::new(self.jail.as_ref().zip(ids)),
            &tool_context(),
            &self.config.qemu_img,
            &to.join(DISK),
            &recipe.base.path,
            recipe.disk_bytes,
        )
        .await?;
        let policy = moves::take_policy(orb, &from, &to)?;
        recipe.net = moves::take_net(orb, &self.state_dir, &recipe.net, ids, policy).await?;
        self.check_net(&recipe.net)?;
        // This host must be able to boot it.
        let nested = crate::runtime::needs_nested_kvm(orb)
            && self.nested_kvm
            && !self.config.refuse_nested_kvm;
        let launch = self.boot_config(&recipe, nested)?;
        if let Some(cp) = checkpoint {
            let cps = Checkpoints::new(orb.id, to.join("checkpoints"), self.trash());
            let published = cps.published(cp.generation);
            create_private_dir(&published).map_err(io_err)?;
            take(MEMORY, &published)?;
            let mut m: CheckpointManifest = read_json(&from.join(MANIFEST))
                .map_err(io_err)?
                .ok_or_else(|| incompatible("manifest missing"))?;
            if m.orb != orb.id || m.generation != cp.generation || m.base != theirs {
                return Err(incompatible("it is another checkpoint's"));
            }
            // Its arguments are QEMU's command line here.
            if m.launch != launch {
                return Err(incompatible(
                    "it was saved with another machine than this host gives the orb",
                ));
            }
            if m.migration.multifd_channels != self.migration.multifd_channels {
                return Err(incompatible("it was saved in another format"));
            }
            m.base = recipe.base.clone();
            m.migration = self.migration;
            self.check_compatible(&m, &recipe, &published.join(MEMORY))?;
            write_json_atomic(&published.join(MANIFEST), &m).map_err(io_err)?;
            fsync_dir(&published).map_err(io_err)?;
            fsync_dir(&to.join("checkpoints")).map_err(io_err)?;
        }
        write_json_atomic(&to.join("vm.json"), &recipe).map_err(io_err)?;
        fsync_dir(&to).map_err(io_err)?;
        fsync_dir(dir).map_err(io_err)
    }
}

/// For a tool run outside any command.
fn tool_context() -> OpContext {
    let until = Instant::now() + TOOL_TIMEOUT;
    OpContext {
        operation_id: OperationId::generate(),
        generation: 0,
        work_deadline: until,
        cleanup_deadline: until,
        cancel: Default::default(),
        log: tokio::sync::mpsc::channel(1).0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::FileEntry;
    use crate::model::*;
    use crate::runtime::vm::net::NetAttachment;

    const DISK_BYTES: u64 = 1 << 30;
    const BASE_BYTES: u64 = 256 * MIB;
    const MEMORY_BYTES: u64 = 512 * MIB;

    fn orb() -> OrbDefinition {
        let spec = OrbSpec {
            template: SpecTemplate {
                target: ExecutionTarget::Fleet {
                    runtime: RuntimeKind::Qemu,
                },
                resources: Resources {
                    vcpus: 2,
                    memory_bytes: MEMORY_BYTES,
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

    /// Only a whole orb of the expected shape is let in.
    #[test]
    fn headers_are_checked() {
        let orb = orb();
        let source =
            |key: &str| serde_json::json!({"kind": "project_snapshot", "key": key}).to_string();
        let judge = |edit: &dyn Fn(&mut serde_json::Value), files: &[(&str, u64)], cp| {
            let mut recipe = serde_json::json!({
                "orb": orb.id,
                "vcpus": 2,
                "memory_bytes": MEMORY_BYTES,
                "disk_bytes": DISK_BYTES,
                "base": {"source": source("abc"), "path": "/s/projects/abc/disk.raw",
                    "size": BASE_BYTES, "inode": 1, "mtime_ns": 1},
                "net": NetAttachment::user(orb.id, Default::default()),
                "created_unix_ms": 1,
            });
            edit(&mut recipe);
            let files = files.iter().map(|(n, size)| FileEntry {
                name: (*n).into(),
                size: *size,
            });
            let header = Header {
                orb: orb.id,
                runtime: RuntimeKind::Qemu,
                meta: serde_json::json!({"recipe": recipe}),
                files: files.collect(),
            };
            check(&orb, cp, &header).is_ok()
        };
        let cp = SleepCheckpointRef { generation: 3 };
        let (disk, base) = (("disk.qcow2", 9), ("base.raw", BASE_BYTES));
        let memory = [
            disk,
            base,
            ("memory", MEMORY_BYTES + MIB),
            ("manifest.json", 9),
        ];
        let ok = |files: &[(&str, u64)], cp| judge(&|_| {}, files, cp);
        assert!(ok(&[disk, base], None));
        assert!(ok(&[disk, base, ("egress.json", 9)], None));
        assert!(ok(&memory, Some(&cp)));
        assert!(!ok(&memory, None), "a checkpoint nobody expects");
        assert!(!ok(&[disk, base], Some(&cp)), "no checkpoint");
        assert!(!ok(&memory[..3], Some(&cp)), "part of a checkpoint");
        let huge = [
            disk,
            base,
            ("memory", 2 * MEMORY_BYTES),
            ("manifest.json", 9),
        ];
        assert!(!ok(&huge, Some(&cp)), "more memory than it has");
        assert!(!ok(&[disk], None), "no base");
        assert!(!ok(&[base], None));
        assert!(!ok(&[disk, ("base.raw", 5)], None), "another size");
        assert!(!ok(&[("disk.qcow2", 2 * DISK_BYTES), base], None));
        assert!(!ok(&[disk, base, ("vm.json", 5)], None));

        let refused = |edit: &dyn Fn(&mut serde_json::Value)| !judge(edit, &[disk, base], None);
        assert!(!refused(&|_| {}));
        assert!(refused(&|r| r["orb"] = serde_json::json!(uuid::Uuid::nil())));
        assert!(refused(&|r| r["vcpus"] = 4.into()));
        assert!(refused(&|r| r["disk_bytes"] = (5 * DISK_BYTES).into()));
        assert!(
            refused(&|r| r["disk_bytes"] = MIB.into()),
            "a base beyond it"
        );
        assert!(refused(
            &|r| r["base"]["source"] = source("../../images/x").into()
        ));
        assert!(refused(&|r| r["base"]["source"] = "{}".into()));
        assert!(refused(&|r| r["lineage"] = "/etc".into()));
        assert!(refused(&|r| r["net"] = serde_json::Value::Null));
    }

    #[test]
    fn an_orbs_own_base_is_told_from_shared_ones() {
        assert!(is_own(Path::new("/s/orbs/7/base.raw")));
        for shared in [
            "/s/projects/orbs/disk.raw",
            "/s/images/7/base.raw",
            "/base.raw",
        ] {
            assert!(!is_own(Path::new(shared)), "{shared}");
        }
    }
}
