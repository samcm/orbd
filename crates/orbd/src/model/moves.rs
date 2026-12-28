//! Moving an orb from one agent to another: the steps the coordinator orders and the
//! agents' answers. `coordinator::moves` describes how they make a move.

use super::{
    CommandFailure, MoveId, OrbDefinition, OrbId, OrbState, Resources, SleepCheckpointRef,
};

/// What an agent says about its part in moves, per runtime.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MoveSupport {
    /// Version of the exported orb ([`crate::bundle::VERSION`]); both agents need the same.
    pub format: u32,
    /// Hosts with equal, non-empty identities can restore each other's memory
    /// checkpoints.
    pub restore_identity: String,
    /// What it is made of, to say how two hosts differ. Empty from an older agent.
    pub restore_parts: Vec<(String, String)>,
    /// It takes [`Action::Resume`](super::Action::Resume): what a running orb's move ends with.
    pub resume: bool,
}

/// What two hosts must share to restore each other's memory checkpoints.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestoreIdentity {
    /// Equal between two such hosts; empty: this one cannot say what it is.
    pub hash: String,
    pub parts: Vec<(String, String)>,
}

impl RestoreIdentity {
    /// Of `parts`; `whole` unless some of them are not known.
    pub fn of(parts: Vec<(String, String)>, whole: bool) -> Self {
        use sha2::{Digest, Sha256};
        let all = serde_json::to_vec(&parts).expect("serializes");
        Self {
            hash: match whole {
                true => hex::encode(Sha256::digest(all)),
                false => String::new(),
            },
            parts,
        }
    }
}

impl MoveSupport {
    /// Whether a host like this can restore the memory checkpoints of one like `other`.
    pub fn restores(&self, other: &Self) -> bool {
        !self.restore_identity.is_empty() && self.restore_identity == other.restore_identity
    }

    /// Why the host `to` (`other`) cannot restore the memory saved on `from` (this one).
    pub fn differences(&self, from: &str, other: &Self, to: &str) -> String {
        // Digests and lists are long: their beginning tells them apart.
        let short = |v: &str| match v.chars().count() > 64 {
            true => v.chars().take(16).chain(['…']).collect(),
            false => v.to_owned(),
        };
        let part = |m: &Self, name: &str| {
            let found = m.restore_parts.iter().find(|(n, _)| n == name);
            found.map(|(_, v)| v.clone())
        };
        let differ: Vec<String> = self
            .restore_parts
            .iter()
            .filter(|p| !other.restore_parts.contains(p))
            .filter_map(|(name, _)| {
                let (a, b) = (part(self, name)?, part(other, name)?);
                let (a, b) = match short(&a) == short(&b) {
                    true => (a, b),
                    false => (short(&a), short(&b)),
                };
                Some(format!("{name}: {a} on {from}, {b} on {to}"))
            })
            .collect();
        if !differ.is_empty() {
            return differ.join("; ");
        }
        for (m, name) in [(self, from), (other, to)] {
            if m.restore_identity.is_empty() && !m.restore_parts.is_empty() {
                return format!("{name} does not say which CPU or kernel it has");
            }
        }
        format!("another CPU, kernel, VMM, directory layout or version of orbd than {from}")
    }
}

/// One step ordered from an agent. Each may arrive again until it is answered.
#[derive(Clone, Debug)]
pub struct MoveOrder {
    pub id: MoveId,
    pub orb: OrbId,
    /// Only with the steps that need it ([`MoveStepKind::needs_definition`]): the others
    /// may go to an agent that is no party to the move.
    pub definition: Option<OrbDefinition>,
    pub step: MoveStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveStep {
    /// Target: would it take the orb, about `bytes` big, with `spare` bytes of room
    /// besides to wake it, and its `memory`? Changes nothing.
    Check {
        bytes: u64,
        spare: u64,
        memory: bool,
    },
    /// Source: durably stop taking commands for the orb, whose last command was
    /// `generation` and which is stopped, asleep on `checkpoint` if given. `memory`: that
    /// checkpoint is to be sent. `to`: the target's name.
    Fence {
        generation: u64,
        checkpoint: Option<SleepCheckpointRef>,
        memory: bool,
        to: String,
    },
    /// Source: send the orb. Answered only if that fails.
    Export,
    /// Target: fetch the orb and keep it, durably but not yet as an orb of its own.
    Import(Import),
    /// Target: make what was imported the orb.
    Activate,
    /// Source: the orb lives elsewhere, delete this copy. `leftover`: also one that was
    /// never fenced, since an operator says so; the agent the orb is on.
    Release { leftover: Option<String> },
    /// Target: the move was given up, delete what was imported.
    Discard,
    /// Source: the move was given up, take commands for the orb again.
    Unfence,
    /// Either: what does it hold of the orb? Changes nothing.
    Query,
}

/// What the target needs to know of an orb besides its contents.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Import {
    /// Only commands above it may run on the target.
    pub generation: u64,
    /// The checkpoint that comes with it; without one the orb arrives stopped.
    pub checkpoint: Option<SleepCheckpointRef>,
    pub next_checkpoint: u64,
    /// The most bytes to write.
    pub bytes: u64,
    /// Room needed besides, to unpack and wake the orb.
    #[serde(default)]
    pub spare: u64,
    /// The source's name.
    #[serde(default)]
    pub from: String,
}

/// The most disk an orb of `r` may arrive with: a base image or project snapshot may be
/// bigger than the orb type's disk, which such an orb then keeps, but not without limit.
pub fn max_disk(r: Resources) -> u64 {
    r.disk_bytes.saturating_mul(4)
}

/// The most bytes an export of an orb of `r` may hold: disk, memory and small files.
pub fn max_export(r: Resources) -> u64 {
    max_disk(r)
        .saturating_add(r.memory_bytes)
        .saturating_add(super::GIB)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveStepKind {
    Check,
    Fence,
    Export,
    Import,
    Activate,
    Release,
    Discard,
    Unfence,
    Query,
}

impl MoveStepKind {
    pub fn needs_definition(self) -> bool {
        matches!(self, Self::Check | Self::Fence | Self::Import)
    }
}

impl MoveStep {
    pub fn kind(&self) -> MoveStepKind {
        match self {
            Self::Check { .. } => MoveStepKind::Check,
            Self::Fence { .. } => MoveStepKind::Fence,
            Self::Export => MoveStepKind::Export,
            Self::Import(_) => MoveStepKind::Import,
            Self::Activate => MoveStepKind::Activate,
            Self::Release { .. } => MoveStepKind::Release,
            Self::Discard => MoveStepKind::Discard,
            Self::Unfence => MoveStepKind::Unfence,
            Self::Query => MoveStepKind::Query,
        }
    }
}

/// An agent's answer to a [`MoveOrder`]: the step is done, or why not. Agents also send
/// one, as to a query, for each orb they had a part in moving when they connect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveReport {
    pub id: MoveId,
    pub orb: OrbId,
    pub step: MoveStepKind,
    pub result: Result<Fenced, CommandFailure>,
    /// With every answer to a query, and with refusals.
    pub held: Option<Held>,
}

/// What an agent holds of an orb, going by its last part in a move of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    pub holding: Holding,
    /// The move that says so, if one does, and the other agent in it.
    pub move_id: Option<MoveId>,
    pub peer: String,
    /// The last command the agent took for the orb, and the state it recorded.
    pub generation: u64,
    pub state: Option<OrbState>,
    /// Whether the orb came there by the move it was asked about.
    pub took: bool,
    /// Whether it threw away what it got by that move.
    pub dropped: bool,
    /// It looked at its files too, for this answer.
    pub checked: bool,
    /// When the orb last did something there; 0 if not known.
    pub last_used_ms: u64,
}

impl Held {
    pub fn new(holding: Holding) -> Self {
        Self {
            holding,
            move_id: None,
            peer: String::new(),
            generation: 0,
            state: None,
            took: false,
            dropped: false,
            checked: false,
            last_used_ms: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holding {
    Nothing,
    /// The orb, to start when told to.
    Orb,
    /// Deleted on command, after it had the orb.
    Deleted,
    /// A copy it does not start, as the source of the move.
    Fenced,
    /// Part of a copy, as the target.
    Partial,
    /// A complete copy that is not an orb yet.
    Staged,
    /// Nothing: the orb went to `peer`.
    Released,
    /// Files that its records do not explain.
    Unclear,
    /// A record of the orb, but not its disk.
    NoDisk,
}

/// What a fenced source says of the orb (zero in the answers to other steps).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Fenced {
    pub next_checkpoint: u64,
    /// The most bytes its export holds.
    pub bytes: u64,
    /// What an archived disk in it takes at most once unpacked.
    #[serde(default)]
    pub unpacked: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_differs_between_two_hosts_is_named() {
        let host = |kernel: &str, flags: &str, whole| {
            let parts = [
                ("CPU", "A CPU"),
                ("host kernel", kernel),
                ("CPU flags", flags),
            ];
            let parts = parts.map(|(n, v)| (n.to_owned(), v.to_owned())).to_vec();
            let i = RestoreIdentity::of(parts, whole);
            MoveSupport {
                restore_identity: i.hash,
                restore_parts: i.parts,
                ..Default::default()
            }
        };
        let (long, longer) = ("a".repeat(64), "b".repeat(65));
        let a = host("7.3.9", &long, true);
        assert!(a.restores(&host("7.3.9", &long, true)));
        let b = host("7.4.1", &long, true);
        assert!(!a.restores(&b));
        assert_eq!(
            a.differences("agent-a", &b, "agent-b"),
            "host kernel: 7.3.9 on agent-a, 7.4.1 on agent-b"
        );
        let c = host("7.4.1", &longer, true);
        let all = a.differences("a", &c, "c");
        assert!(
            all.contains("host kernel: ") && all.contains("; CPU flags: "),
            "{all}"
        );
        assert!(all.contains("bbbbbbbbbbbbbbbb… on c"), "{all}");
        // One that does not know what it is restores nothing, not even its like's.
        let blank = host("7.3.9", &long, false);
        assert!(!blank.restores(&blank.clone()) && !a.restores(&blank));
        let why = a.differences("a", &blank, "blank");
        assert_eq!(why, "blank does not say which CPU or kernel it has");
        // An older agent says only that.
        let old = MoveSupport {
            restore_identity: "x".into(),
            ..Default::default()
        };
        let why = a.differences("a", &old, "old");
        assert!(why.contains("another CPU, kernel"), "{why}");
        assert!(
            old.differences("old", &a, "a")
                .contains("another CPU, kernel")
        );
    }
}
