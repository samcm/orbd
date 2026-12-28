//! Moving an orb from one agent to another: the steps the coordinator orders and the
//! agents' answers. `coordinator::moves` describes how they make a move.

use super::{CommandFailure, MoveId, OrbDefinition, OrbId, SleepCheckpointRef};

/// What an agent says about its part in moves, per runtime.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MoveSupport {
    /// Version of the exported orb ([`crate::bundle::VERSION`]); both agents need the same.
    pub format: u32,
    /// Hosts with equal, non-empty identities can restore each other's memory
    /// checkpoints.
    pub restore_identity: String,
}

/// One step ordered from an agent. Each may arrive again until it is answered.
#[derive(Clone, Debug)]
pub struct MoveOrder {
    pub id: MoveId,
    pub orb: OrbDefinition,
    pub step: MoveStep,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveStep {
    /// Target: would it take the orb, about `bytes` big? Changes nothing.
    Check { bytes: u64 },
    /// Source: durably stop taking commands for the orb, whose last command was
    /// `generation` and which is stopped, asleep on `checkpoint` if given. `memory`: that
    /// checkpoint is to be sent.
    Fence {
        generation: u64,
        checkpoint: Option<SleepCheckpointRef>,
        memory: bool,
    },
    /// Source: send the orb. Answered only if that fails.
    Export,
    /// Target: fetch the orb and keep it, durably but not yet as an orb of its own.
    Import(Import),
    /// Target: make what was imported the orb.
    Activate,
    /// Source: the orb lives elsewhere, delete this copy.
    Release,
    /// Target: the move was given up, delete what was imported.
    Discard,
    /// Source: the move was given up, take commands for the orb again.
    Unfence,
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
}

impl MoveStep {
    pub fn kind(&self) -> MoveStepKind {
        match self {
            Self::Check { .. } => MoveStepKind::Check,
            Self::Fence { .. } => MoveStepKind::Fence,
            Self::Export => MoveStepKind::Export,
            Self::Import(_) => MoveStepKind::Import,
            Self::Activate => MoveStepKind::Activate,
            Self::Release => MoveStepKind::Release,
            Self::Discard => MoveStepKind::Discard,
            Self::Unfence => MoveStepKind::Unfence,
        }
    }
}

/// An agent's answer to a [`MoveOrder`]: the step is done, or why not. Agents also send
/// one for each move they still hold something of when they connect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveReport {
    pub id: MoveId,
    pub orb: OrbId,
    pub step: MoveStepKind,
    pub result: Result<Fenced, CommandFailure>,
}

/// What a fenced source says of the orb (zero in the answers to other steps).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Fenced {
    pub next_checkpoint: u64,
    /// The most bytes its export holds.
    pub bytes: u64,
}
