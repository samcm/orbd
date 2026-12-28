//! What the VM runtimes share in handing an orb to another agent and taking one
//! (`agent::moves`): the network it keeps, its egress policy, and putting its directory in
//! place or away.

use super::fsutil::{fsync_dir, remove_via_trash, rename_durable};
use super::jail::{self, Ids};
use super::net::{self, NetAttachment};
use super::{egress, io_err};
use crate::model::{OrbDefinition, OrbId};
use crate::runtime::RuntimeError;
use orbd_vm::process::{CpuIdentity, VmmIdentity};
use std::path::{Path, PathBuf};

/// Whether `s` can only be a file name.
pub fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with('.')
        && !s.contains(|c: char| c == '/' || c == '\\' || c.is_control())
}

/// The parts of a [`RestoreIdentity`](crate::model::RestoreIdentity) that are the VMM's.
pub fn vmm_parts(name: &str, vmm: &VmmIdentity, cpu: &CpuIdentity) -> Vec<(String, String)> {
    vec![
        (name.into(), vmm.version.clone()),
        (format!("{name} binary"), vmm.sha256.clone()),
        (format!("{name} path"), vmm.path.display().to_string()),
        ("CPU".into(), cpu.model.clone()),
        ("CPU flags".into(), cpu.flags_sha256.clone()),
    ]
}

/// Takes the egress policy the orb last launched with, if `from` (what was received) has one,
/// into its directory `to`. Whether it had one.
pub fn take_policy(orb: &OrbDefinition, from: &Path, to: &Path) -> Result<bool, RuntimeError> {
    let policy = from.join(egress::POLICY_FILE);
    if !policy.is_file() {
        return Ok(false);
    }
    let policy = std::fs::read(&policy).map_err(io_err)?;
    let spec = orb.spec.template.requirements.egress.as_ref();
    egress::import_applied(&policy, spec, to).map_err(RuntimeError::Other)?;
    Ok(true)
}

/// Claims a network of this host for an orb that had `net` on another; restricted if it was,
/// is to be, or came with a `policy`.
pub async fn take_net(
    orb: &OrbDefinition,
    state_dir: &Path,
    net: &NetAttachment,
    ids: Option<Ids>,
    policy: bool,
) -> Result<NetAttachment, RuntimeError> {
    let restricted = orb.egress_policy().is_some() || net.is_restricted() || policy;
    let (id, state, net) = (orb.id, state_dir.to_owned(), net.clone());
    tokio::task::spawn_blocking(move || NetAttachment::moved(id, &state, &net, ids, restricted))
        .await
        .map_err(|e| RuntimeError::Other(e.to_string()))?
        .map_err(|e| RuntimeError::Other(format!("network: {e}")))
}

/// Puts the orb's complete directory `staged` in its place `dest`; again after a crash too.
pub fn publish(staged: &Path, dest: &Path) -> Result<(), RuntimeError> {
    match (staged.is_dir(), dest.is_dir()) {
        (true, false) => rename_durable(staged, dest).map_err(io_err),
        // Renamed by an earlier call; its fsync may not have happened.
        (false, true) => fsync_dir(dest.parent().unwrap_or(dest)).map_err(io_err),
        (true, true) => Err(RuntimeError::Other("the orb exists here already".into())),
        (false, false) => Err(RuntimeError::NotFound("nothing staged".into())),
    }
}

/// Removes an orb's directory for good. Ok only if no copy is left, in the trash neither.
fn remove_copy(dir: &Path, trash: &Path, orb: OrbId) -> std::io::Result<()> {
    remove_via_trash(dir, trash)?;
    super::purge_trashed(trash, orb)
}

/// Gives up what was claimed for an orb that never became one here, and its directory `dir`
/// only if the import put it there (`placed`).
pub async fn discard(
    orb: OrbId,
    state_dir: &Path,
    dir: PathBuf,
    trash: PathBuf,
    placed: bool,
) -> Result<(), RuntimeError> {
    if !placed && dir.exists() {
        // Not the import's, and the claims are its own.
        return Ok(());
    }
    let state = state_dir.to_owned();
    tokio::task::spawn_blocking(move || {
        if placed {
            remove_copy(&dir, &trash, orb)?;
        }
        net::release(orb, &state);
        jail::release(&state, orb);
        Ok(())
    })
    .await
    .map_err(|e| RuntimeError::Other(e.to_string()))?
    .map_err(io_err)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Publishing is one rename, and can be repeated after a crash anywhere.
    #[test]
    fn a_staged_orb_is_published_once() {
        let d = tempfile::tempdir().unwrap();
        let (staged, dest) = (d.path().join("moves/orb"), d.path().join("orbs/7"));
        std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
        let nothing = publish(&staged, &dest).unwrap_err();
        assert!(matches!(nothing, RuntimeError::NotFound(_)), "{nothing}");
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::write(staged.join("disk.raw"), "disk").unwrap();
        publish(&staged, &dest).unwrap();
        assert!(!staged.exists());
        publish(&staged, &dest).unwrap();
        assert_eq!(std::fs::read(dest.join("disk.raw")).unwrap(), b"disk");
        // Never over an orb that is there.
        std::fs::create_dir_all(&staged).unwrap();
        assert!(publish(&staged, &dest).is_err());
        assert_eq!(std::fs::read(dest.join("disk.raw")).unwrap(), b"disk");
    }

    /// A copy is gone only when nothing of it is left, an earlier try's trash included.
    #[test]
    fn a_copy_is_removed_from_the_trash_too() {
        let d = tempfile::tempdir().unwrap();
        let (orb, other) = (
            OrbId(uuid::Uuid::from_u128(7)),
            OrbId(uuid::Uuid::from_u128(8)),
        );
        let trash = d.path().join("trash");
        let dir = d.path().join("orbs").join(orb.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        // Renamed there by a deletion that then failed.
        let earlier = trash.join(format!("{orb}-0123"));
        let others = trash.join(format!("{other}-0123"));
        for t in [&earlier, &others] {
            std::fs::create_dir_all(t).unwrap();
        }
        remove_copy(&dir, &trash, orb).unwrap();
        assert!(!dir.exists() && !earlier.exists() && others.exists());
        remove_copy(&dir, &trash, orb).unwrap();
    }
}
