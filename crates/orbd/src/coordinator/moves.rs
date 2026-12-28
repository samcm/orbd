//! Moving a stopped orb to another agent (`orbd orb move`).
//!
//! At any time exactly one agent may start the orb: the one its row in `orbs` names as
//! its location, and that one only while no move holds the orb. A move goes:
//!
//! ```text
//!  check      ask the target whether it would take the orb; nothing is recorded
//!  fencing    FENCE the source: it durably refuses commands for the orb from here on
//!  copying    the source sends the orb, the target keeps it aside, checked and durable
//!  committed  one transaction names the target as the orb's location; the target then
//!             makes what it holds the orb (ACTIVATE)
//!  releasing  the target has the orb and may start it; the source deletes its copy
//! ```
//!
//! Until `committed` every failure goes to `aborting`: the source keeps the orb, and may
//! start it again once it has lifted its fence (UNFENCE). From `committed` on the move
//! only goes forward, and the source keeps its fenced copy until the target says it has
//! the orb. The one way back is a target that is removed, or answers ACTIVATE that it
//! has nothing of the orb: it never ran there, so the source's copy is still the orb.
//!
//! Both agents and this process may stop at any point. The phases are rows in `moves`;
//! what an agent holds is in its own database (`agent::moves`), and it says so when it
//! connects. Orders are repeated until answered. A coordinator that restarts gives up
//! moves that were not committed and finishes the others.
//!
//! A job for the orb while it moves never fails because of the move and never waits for
//! the copy: before the commit it cancels the move and runs at the source, after it it
//! waits for ACTIVATE (no data moves any more) and runs at the target.
//!
//! [`Core::start_move`] is the whole interface: the `orbd orb move` command calls it, and
//! anything else that wants an orb elsewhere can. Of the two agents, only `fencing` and
//! `copying` need both.
//!
//! Crash points: `coordinator::move::fencing`, `::copying`, `::staged`, `::committed`,
//! `::activated`, `::aborting`, `::ending`.

use super::core::{Core, Step, current_egress, gib, refuse, state_label};
use super::store;
use super::types::*;
use crate::backend::{Availability, ComputeBackend, MoveHost, PlacementRequest};
use crate::model::*;
use anyhow::{Result, bail};
use orbd_proto::control::v1 as pb;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tonic::Status as GrpcStatus;

/// Moves checking, fencing or copying at once: their data all passes through here.
const MAX_MOVES: usize = 4;
/// How long the target may take to say whether it would take an orb.
const CHECK_TIMEOUT: Duration = Duration::from_secs(20);
/// How long the source may take to fence, writing a sleep held in RAM included.
const FENCE_TIMEOUT: Duration = Duration::from_secs(900);
/// How long a copy may go without any data passing (at its end the target writes
/// everything out and checks it).
const COPY_STALLED: Duration = Duration::from_secs(300);
/// An order without an answer, or answered with a failure, is repeated after this,
/// doubling up to [`RESEND_MAX`].
const RESEND: Duration = Duration::from_secs(15);
const RESEND_MAX: Duration = Duration::from_secs(600);

pub type MoveReply = oneshot::Sender<std::result::Result<String, GrpcStatus>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Fencing,
    Copying,
    Committed,
    Releasing,
    Aborting,
}

const PHASES: [(Phase, &str); 5] = [
    (Phase::Fencing, "fencing"),
    (Phase::Copying, "copying"),
    (Phase::Committed, "committed"),
    (Phase::Releasing, "releasing"),
    (Phase::Aborting, "aborting"),
];

impl Phase {
    fn as_str(self) -> &'static str {
        PHASES.iter().find(|(p, _)| *p == self).expect("listed").1
    }

    /// Whether another agent may hold a complete copy, or the source a fence: no command
    /// for the orb goes out.
    fn holds(self) -> bool {
        self != Self::Releasing
    }
}

/// A row of `moves`.
#[derive(Clone, Debug)]
pub struct MoveRow {
    pub id: MoveId,
    pub orb: OrbId,
    pub source: Location,
    pub target: Location,
    pub phase: Phase,
}

/// What this process knows of a move besides its row.
pub(super) struct Live {
    amp_orb_id: AmpOrbId,
    target: Location,
    /// The checkpoint moves too.
    memory: bool,
    /// It may be left behind if it cannot.
    lose_processes: bool,
    /// Still asking the target: there is no row yet.
    checking: bool,
    /// When this phase began, or data last passed.
    since: Instant,
    bytes: u64,
    /// The last order, when it went out, and how long to wait for its answer.
    sent: Option<Instant>,
    wait: Duration,
    reply: Option<MoveReply>,
}

fn name(l: &Location) -> String {
    match l {
        Location::Fleet { agent_id, .. } => agent_id.to_string(),
        Location::External { backend_id, .. } => backend_id.to_string(),
    }
}

/// Everything a move needs, checked.
struct Vetted {
    orb: OrbRecord,
    target: Location,
    memory: bool,
    /// What the target will have to write, as last measured.
    bytes: u64,
}

fn asleep_on(state: &OrbState) -> Option<SleepCheckpointRef> {
    match state {
        OrbState::Known {
            state: StableOrbState::Sleeping { checkpoint },
        } => Some(checkpoint.clone()),
        _ => None,
    }
}

impl Core {
    /// Moves one orb to the agent `to`, answering `reply` once it is there, was refused,
    /// or stays where it is. `lose_processes`: also without its memory checkpoint, if the
    /// target cannot restore it.
    pub(super) async fn start_move(
        &mut self,
        amp_orb_id: AmpOrbId,
        to: AgentId,
        lose_processes: bool,
        reply: MoveReply,
    ) -> Result<()> {
        let v = match self.vet_move(&amp_orb_id, &to, lose_processes).await? {
            Ok(v) => v,
            Err(status) => {
                let _ = reply.send(Err(status));
                return Ok(());
            }
        };
        let id = MoveId::generate();
        self.moves.insert(
            id,
            Live {
                amp_orb_id,
                target: v.target.clone(),
                memory: v.memory,
                lose_processes,
                checking: true,
                since: Instant::now(),
                bytes: 0,
                sent: None,
                wait: RESEND,
                reply: Some(reply),
            },
        );
        self.order(id, &v.orb, &v.target, MoveStep::Check { bytes: v.bytes });
        Ok(())
    }

    /// Checks everything the coordinator can see. Changes nothing; asked before the
    /// target is and again once it agreed.
    async fn vet_move(
        &self,
        amp_orb_id: &AmpOrbId,
        to: &AgentId,
        lose_processes: bool,
    ) -> Result<std::result::Result<Vetted, GrpcStatus>> {
        let no = |m: String| Ok(Err(GrpcStatus::failed_precondition(m)));
        let endpoints = self.endpoints();
        let id = amp_orb_id.clone();
        let found = self
            .db
            .call(move |c| {
                let mut out = Vec::new();
                for ep in &endpoints {
                    let Some(o) = store::get_orb_by_identity(c, ep.as_str(), id.as_str())? else {
                        continue;
                    };
                    let busy = store::open_command(c, o.id)?.is_some()
                        || !store::queued_for(c, ep.as_str(), id.as_str())?.is_empty();
                    let deleting = store::is_tombstoned(c, o.id)?;
                    let moving = holding_move(c, o.id)?;
                    out.push((o, busy, deleting, moving));
                }
                Ok(out)
            })
            .await?;
        let (orb, busy, deleting, moving) = match <[_; 1]>::try_from(found) {
            Ok([one]) => one,
            Err(v) if v.is_empty() => {
                return Ok(Err(GrpcStatus::not_found(format!("no orb {amp_orb_id}"))));
            }
            Err(v) => {
                return no(format!(
                    "{amp_orb_id} names orbs under {} Amp endpoints",
                    v.len()
                ));
            }
        };
        let state = &orb.observation.state;
        if deleting {
            return no(format!("{amp_orb_id} is being deleted"));
        }
        if let Some(m) = moving {
            return no(match m.phase {
                Phase::Aborting => format!(
                    "a move of {amp_orb_id} was given up and {} has not confirmed it yet",
                    name(&m.source)
                ),
                _ => format!("{amp_orb_id} is already moving to {}", name(&m.target)),
            });
        }
        if busy {
            return no(format!("{amp_orb_id} has a job running or queued"));
        }
        let Location::Fleet {
            backend_id,
            agent_id: from,
        } = &orb.location
        else {
            return no(format!(
                "{amp_orb_id} runs on {}, not on an agent",
                name(&orb.location)
            ));
        };
        match state {
            OrbState::Known {
                state: StableOrbState::Sleeping { .. } | StableOrbState::DiskOnlyStopped { .. },
            } => {}
            OrbState::Known {
                state: StableOrbState::Running,
            } => {
                return no(format!(
                    "{amp_orb_id} is running: only a paused orb can be moved (`orbd orb pause`)"
                ));
            }
            _ => {
                return no(format!(
                    "{amp_orb_id} is {}: only an orb that is asleep or stopped can be moved",
                    state_label(state)
                ));
            }
        }
        if from == to {
            return no(format!("{amp_orb_id} is on {to} already"));
        }
        let target = Location::Fleet {
            backend_id: backend_id.clone(),
            agent_id: to.clone(),
        };
        let Some(backend) = self.backends.get(backend_id).cloned() else {
            bail!("backend {backend_id} not configured");
        };
        let template = &orb.spec.template;
        let runtime = match &template.target {
            ExecutionTarget::Fleet { runtime } => runtime.as_str(),
            ExecutionTarget::Provider { .. } => "provider",
        };
        let source = backend
            .move_host(&orb.location, &template.target)
            .unwrap_or_default();
        let Some(host) = backend
            .move_host(&target, &template.target)
            .filter(|h| !h.removed)
        else {
            return Ok(Err(GrpcStatus::not_found(format!("no agent {to}"))));
        };
        for (agent, h) in [(from, &source), (to, &host)] {
            if !h.connected {
                return Ok(Err(GrpcStatus::unavailable(format!(
                    "{agent} is not connected"
                ))));
            }
        }
        // Both agents say what they can move; one that is older, or whose runtime cannot,
        // says nothing.
        let (Some(a), Some(b)) = (&source.support, &host.support) else {
            let which = if source.support.is_none() { from } else { to };
            return no(format!(
                "{which} cannot move {runtime} orbs: it does not run them, its orbd is too \
                 old, or orbs of that runtime cannot be moved (only firecracker ones can)"
            ));
        };
        if a.format != b.format {
            return no(format!(
                "{from} and {to} run versions of orbd that move orbs differently: upgrade the \
                 older one"
            ));
        }
        let request = PlacementRequest {
            target: template.target.clone(),
            resources: template.resources,
            existing: Some(target.clone()),
            project_snapshot: None,
        };
        let cand = self
            .candidates(&backend, request)
            .await
            .and_then(|v| v.into_iter().find(|c| c.location == target));
        let Some(cand) = cand else {
            return Ok(Err(GrpcStatus::unavailable(format!(
                "{to} is not available"
            ))));
        };
        if cand.availability != Availability::Available {
            return Ok(Err(GrpcStatus::unavailable(format!(
                "{to} is shutting down"
            ))));
        }
        let mismatches = cand.capabilities.check(template);
        if !mismatches.is_empty() {
            let list: Vec<String> = mismatches.iter().map(|m| m.to_string()).collect();
            return no(format!("{to} cannot run the orb: {}", list.join("; ")));
        }
        let (need, cap) = (template.resources, cand.capacity_ceiling);
        if need.vcpus > cap.vcpus || need.memory_bytes > cap.memory_bytes {
            return no(format!(
                "{to} is too small for the orb ({} vCPUs, {} memory)",
                need.vcpus,
                gib(need.memory_bytes)
            ));
        }
        let asleep = asleep_on(state).is_some();
        let memory =
            asleep && !a.restore_identity.is_empty() && a.restore_identity == b.restore_identity;
        if asleep && !memory && !lose_processes {
            return no(format!(
                "{amp_orb_id} is asleep with its processes in memory, which {to} cannot restore \
                 (another CPU, VMM or directory layout than {from}): moving it loses them, and it \
                 boots from its disk on its next wake. Pass --lose-processes to move it anyway"
            ));
        }
        let used = backend
            .orb_disk(&orb.location)
            .and_then(|d| d.get(&orb.id).copied())
            .unwrap_or_default();
        let bytes = match memory {
            true => used.allocated_bytes,
            false => used.allocated_bytes.saturating_sub(used.checkpoint_bytes),
        };
        let held = self.pool_used(&cand, None).await?.held.disk_bytes;
        let room = cand.disk.map(|d| {
            d.free_bytes
                .saturating_sub(d.reserve_bytes)
                .saturating_sub(held)
        });
        match room {
            None => {
                return Ok(Err(GrpcStatus::unavailable(format!(
                    "{to} has not reported its disk yet"
                ))));
            }
            Some(room) if room < bytes => {
                return no(format!(
                    "{to} has no room for the orb's disk: it takes {}, {} are free",
                    gib(bytes),
                    gib(room)
                ));
            }
            Some(_) => {}
        }
        if self.moves_in_flight() >= MAX_MOVES {
            return Ok(Err(GrpcStatus::unavailable(format!(
                "{MAX_MOVES} orbs are being moved already: try again later"
            ))));
        }
        Ok(Ok(Vetted {
            orb,
            target,
            memory,
            bytes,
        }))
    }

    /// Moves of this process that still wait for a check, fence or copy (they have
    /// someone, or something, waiting; committed ones move no data).
    fn moves_in_flight(&self) -> usize {
        self.moves
            .values()
            .filter(|l| l.checking || l.reply.is_some())
            .count()
    }

    /// Sends one step to `to`. Failures only mean that it is sent again later.
    fn order(&mut self, id: MoveId, orb: &OrbRecord, to: &Location, step: MoveStep) {
        let Some(backend) = self.backends.get(to.backend_id()) else {
            return;
        };
        let kind = step.kind();
        let order = MoveOrder {
            id,
            orb: self.definition(orb),
            step,
        };
        if let Err(e) = backend.move_order(to, order) {
            tracing::debug!(move_id = %id, orb = %orb.id, ?kind, error = %e, "move order not sent; will retry");
        }
        if let Some(l) = self.moves.get_mut(&id) {
            l.sent = Some(Instant::now());
        }
    }

    pub(super) fn definition(&self, orb: &OrbRecord) -> OrbDefinition {
        OrbDefinition {
            id: orb.id,
            identity: orb.identity.clone(),
            offering_id: orb.offering_id.clone(),
            spec: orb.spec.clone(),
            spec_digest: orb.spec_digest.clone(),
            egress: current_egress(&self.offerings, orb),
        }
    }

    fn host(&self, at: &Location, orb: &OrbRecord) -> MoveHost {
        self.backends
            .get(at.backend_id())
            .and_then(|b| b.move_host(at, &orb.spec.template.target))
            .unwrap_or_default()
    }

    fn backend_of(&self, at: &Location) -> Option<Arc<dyn ComputeBackend>> {
        self.backends.get(at.backend_id()).cloned()
    }

    async fn load(&self, id: MoveId) -> Result<Option<(MoveRow, OrbRecord)>> {
        self.db
            .call(move |c| {
                let Some(m) = get_move(c, id)? else {
                    return Ok(None);
                };
                Ok(store::get_orb(c, m.orb)?.map(|o| (m, o)))
            })
            .await
    }

    /// After a restart: no transfer of the last process goes on, so moves that were not
    /// committed are given up. Orders go out as the agents connect.
    pub(super) async fn recover_moves(&mut self) -> Result<()> {
        for m in self.db.call(|c| all_moves(c)).await? {
            tracing::info!(move_id = %m.id, orb = %m.orb, phase = m.phase.as_str(), from = %name(&m.source), to = %name(&m.target), "a move is not finished");
            if matches!(m.phase, Phase::Fencing | Phase::Copying) {
                let id = m.id;
                self.db
                    .call(move |c| advance(c, id, m.phase, Phase::Aborting))
                    .await?;
            }
        }
        Ok(())
    }

    // ---- answers ----------------------------------------------------------------------

    pub(super) async fn move_reported(&mut self, from: Location, r: MoveReport) -> Result<()> {
        if self.moves.get(&r.id).is_some_and(|l| l.checking) {
            return match r.step {
                MoveStepKind::Check => self.checked(r, &from).await,
                _ => Ok(()),
            };
        }
        let Some((m, orb)) = self.load(r.id).await? else {
            return self.unknown_move(from, r).await;
        };
        if let (Err(f), Some(l)) = (&r.result, self.moves.get_mut(&r.id)) {
            tracing::info!(move_id = %m.id, orb = %orb.id, host = %name(&from), step = ?r.step, error = %f.message, "a step of a move failed");
            l.wait = (l.wait * 2).min(RESEND_MAX);
        }
        let (at_source, at_target) = (from == m.source, from == m.target);
        match (m.phase, r.step, r.result) {
            (Phase::Fencing, MoveStepKind::Fence, Ok(f)) if at_source => {
                self.fenced(m, orb, f).await
            }
            (Phase::Fencing, MoveStepKind::Fence, Err(f)) if at_source => {
                // Nothing is fenced. The checkpoint may be one this host itself could not
                // restore: then it is no loss, if losing processes is all right.
                let checkpoint = asleep_on(&orb.observation.state);
                if f.code == FailureCode::CheckpointIncompatible
                    && let Some(l) = self.moves.get_mut(&m.id)
                    && l.memory
                {
                    if l.lose_processes {
                        l.memory = false;
                        let fence = MoveStep::Fence {
                            generation: orb.last_issued_generation,
                            checkpoint,
                            memory: false,
                        };
                        self.order(m.id, &orb, &m.source, fence);
                        return Ok(());
                    }
                    let why = format!(
                        "{} (--lose-processes moves it without its memory)",
                        f.message
                    );
                    return self.abort_move(&m, &why).await;
                }
                self.abort_move(&m, &f.message).await
            }
            (Phase::Copying, MoveStepKind::Export, Err(f)) if at_source => {
                let why = format!("{}: {}", name(&m.source), f.message);
                self.abort_move(&m, &why).await
            }
            (Phase::Copying, MoveStepKind::Import, Ok(_)) if at_target => {
                self.commit_move(m, orb).await
            }
            (Phase::Copying, MoveStepKind::Import, Err(f)) if at_target => {
                let why = format!("{}: {}", name(&m.target), f.message);
                self.abort_move(&m, &why).await
            }
            // It was away when the move was given up, or its import just ended for that.
            (Phase::Aborting, MoveStepKind::Import, _) if at_target => {
                self.order(m.id, &orb, &m.target, MoveStep::Discard);
                Ok(())
            }
            (Phase::Committed, MoveStepKind::Activate, Ok(_)) if at_target => {
                self.activated(m, orb).await
            }
            // Only this answer, not any failure, means that the target has nothing.
            (Phase::Committed, MoveStepKind::Activate, Err(f))
                if at_target && f.code == FailureCode::OrbDeleted =>
            {
                self.revert_move(m, &f.message).await
            }
            (Phase::Aborting, MoveStepKind::Unfence, Ok(_))
            | (Phase::Releasing, MoveStepKind::Release, Ok(_))
                if at_source =>
            {
                self.end_move(m).await
            }
            _ => Ok(()),
        }
    }

    /// The target would take the orb, or not. If so the move becomes durable and the
    /// source is told to let go of the orb.
    async fn checked(&mut self, r: MoveReport, from: &Location) -> Result<()> {
        let Some(l) = self.moves.get(&r.id).filter(|l| l.target == *from) else {
            return Ok(());
        };
        let Location::Fleet { agent_id: to, .. } = l.target.clone() else {
            return Ok(());
        };
        if let Err(f) = r.result {
            let m = format!("{to} does not take the orb: {}", f.message);
            self.answer(r.id, Err(GrpcStatus::failed_precondition(m)));
            return Ok(());
        }
        let (amp, lose) = (l.amp_orb_id.clone(), l.lose_processes);
        // Not counted against itself.
        let reply = self.moves.remove(&r.id).and_then(|l| l.reply);
        let v = match self.vet_move(&amp, &to, lose).await? {
            Ok(v) => v,
            Err(status) => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(status));
                }
                return Ok(());
            }
        };
        let id = r.id;
        let live = Live {
            amp_orb_id: amp,
            target: v.target.clone(),
            memory: v.memory,
            lose_processes: lose,
            checking: false,
            since: Instant::now(),
            bytes: 0,
            sent: None,
            wait: RESEND,
            reply,
        };
        self.moves.insert(id, live);
        let (orb, target) = (v.orb.id, v.target.clone());
        let now = unix_ms_now();
        if let Err(e) = self
            .db
            .call(move |c| insert_move(c, id, orb, &target, now))
            .await
        {
            self.moves.remove(&id); // answers the caller
            return Err(e);
        }
        crate::crash_point!("coordinator::move::fencing");
        tracing::info!(move_id = %id, orb = %v.orb.id, from = %name(&v.orb.location), to = %to, memory = v.memory, "moving an orb");
        let fence = MoveStep::Fence {
            generation: v.orb.last_issued_generation,
            checkpoint: asleep_on(&v.orb.observation.state),
            memory: v.memory,
        };
        let source = v.orb.location.clone();
        self.order(id, &v.orb, &source, fence);
        Ok(())
    }

    async fn fenced(&mut self, m: MoveRow, orb: OrbRecord, f: Fenced) -> Result<()> {
        // A row without `Live` is one of another process, given up at the start.
        let Some(memory) = self.moves.get(&m.id).map(|l| l.memory) else {
            return self.abort_move(&m, "the coordinator restarted").await;
        };
        let Some(backend) = self.backend_of(&m.source) else {
            return Ok(());
        };
        let id = m.id;
        self.db
            .call(move |c| advance(c, id, Phase::Fencing, Phase::Copying))
            .await?;
        crate::crash_point!("coordinator::move::copying");
        if let Some(l) = self.moves.get_mut(&id) {
            l.since = Instant::now();
        }
        if let Err(e) = backend.open_transfer(id, &m.source, &m.target) {
            let m = MoveRow {
                phase: Phase::Copying,
                ..m
            };
            return self.abort_move(&m, &e.to_string()).await;
        }
        let import = Import {
            generation: orb.last_issued_generation,
            checkpoint: asleep_on(&orb.observation.state).filter(|_| memory),
            next_checkpoint: f.next_checkpoint,
            bytes: f.bytes,
        };
        self.order(id, &orb, &m.target, MoveStep::Import(import));
        self.order(id, &orb, &m.source, MoveStep::Export);
        Ok(())
    }

    /// The target has all of the orb: it becomes its location.
    async fn commit_move(&mut self, m: MoveRow, orb: OrbRecord) -> Result<()> {
        let Some(memory) = self.moves.get(&m.id).map(|l| l.memory) else {
            return self.abort_move(&m, "the coordinator restarted").await;
        };
        crate::crash_point!("coordinator::move::staged");
        let (id, generation) = (m.id, orb.last_issued_generation);
        let moved = self
            .db
            .call(move |c| commit(c, id, generation, memory))
            .await?;
        if !moved {
            return self.abort_move(&m, "the orb was used meanwhile").await;
        }
        crate::crash_point!("coordinator::move::committed");
        if let Some(b) = self.backend_of(&m.source) {
            b.close_transfer(id);
        }
        tracing::info!(move_id = %id, orb = %orb.id, to = %name(&m.target), "orb moved: its new host is told");
        self.order(id, &orb, &m.target, MoveStep::Activate);
        Ok(())
    }

    /// The target has made it its orb: jobs for it go there, and the source's copy goes.
    async fn activated(&mut self, m: MoveRow, orb: OrbRecord) -> Result<()> {
        let id = m.id;
        self.db
            .call(move |c| advance(c, id, Phase::Committed, Phase::Releasing))
            .await?;
        crate::crash_point!("coordinator::move::activated");
        metrics::counter!("orbd_moves_total", "result" => "moved").increment(1);
        let how = match (
            self.moves.get(&id).map(|l| l.memory),
            asleep_on(&orb.observation.state),
        ) {
            (Some(true), _) | (None, Some(_)) => "with its memory",
            _ => "without memory: it boots from its disk on its next wake",
        };
        let message = format!("from {} to {}, {how}", name(&m.source), name(&m.target));
        self.answer(id, Ok(message));
        self.order(id, &orb, &m.source, MoveStep::Release);
        self.evaluate_orb(&orb).await;
        Ok(())
    }

    /// Gives a move up before its commit: the orb stays at the source, which may start it
    /// once it has lifted its fence.
    pub(super) async fn abort_move(&mut self, m: &MoveRow, why: &str) -> Result<()> {
        let (id, phase) = (m.id, m.phase);
        if !matches!(phase, Phase::Fencing | Phase::Copying) {
            return Ok(());
        }
        self.db
            .call(move |c| advance(c, id, phase, Phase::Aborting))
            .await?;
        crate::crash_point!("coordinator::move::aborting");
        metrics::counter!("orbd_moves_total", "result" => "aborted").increment(1);
        tracing::warn!(move_id = %id, orb = %m.orb, reason = %why, "move given up; the orb stays on its host");
        if let Some(b) = self.backend_of(&m.source) {
            b.close_transfer(id);
        }
        let status = GrpcStatus::aborted(format!("the orb stays on {}: {why}", name(&m.source)));
        self.answer(id, Err(status));
        if let Some((m, orb)) = self.load(id).await? {
            // Sent once: a target that is away says what it still holds when it is back
            // (`unknown_move`).
            if phase == Phase::Copying {
                self.order(id, &orb, &m.target, MoveStep::Discard);
            }
            self.drive_move(&m, &orb).await?;
        }
        Ok(())
    }

    /// After the commit, the target turned out to have nothing of the orb and never to
    /// have run it: it goes back to the source, which still has it.
    async fn revert_move(&mut self, m: MoveRow, why: &str) -> Result<()> {
        tracing::error!(move_id = %m.id, orb = %m.orb, target = %name(&m.target), reason = %why, "a moved orb is not on its new host; going back to the copy on its old one");
        metrics::counter!("orbd_moves_total", "result" => "reverted").increment(1);
        let id = m.id;
        self.db.call(move |c| revert(c, id)).await?;
        let status = GrpcStatus::aborted(format!(
            "the orb stays on {}: {}: {why}",
            name(&m.source),
            name(&m.target)
        ));
        self.answer(id, Err(status));
        if let Some((m, orb)) = self.load(id).await? {
            self.drive_move(&m, &orb).await?;
        }
        Ok(())
    }

    /// The source has answered last: nothing is left to do.
    async fn end_move(&mut self, m: MoveRow) -> Result<()> {
        crate::crash_point!("coordinator::move::ending");
        let (id, orb) = (m.id, m.orb);
        let orb = self
            .db
            .call(move |c| {
                delete_move(c, id)?;
                store::get_orb(c, orb)
            })
            .await?;
        self.moves.remove(&id);
        if let Some(orb) = orb {
            self.evaluate_orb(&orb).await;
        }
        Ok(())
    }

    /// An agent holds something of a move that is over. What it says it holds is only
    /// ever let go of if the orb is recorded where the other copy of it is.
    async fn unknown_move(&mut self, from: Location, r: MoveReport) -> Result<()> {
        let id = r.orb;
        let Some(orb) = self.db.call(move |c| store::get_orb(c, id)).await? else {
            tracing::warn!(move_id = %r.id, orb = %r.orb, host = %name(&from), "a host holds a move of an orb that is not known here; leaving it alone");
            return Ok(());
        };
        let here = orb.location == from;
        let step = match (r.step, &r.result) {
            (MoveStepKind::Fence, Ok(_)) if here => MoveStep::Unfence,
            (MoveStepKind::Import, _) if !here => MoveStep::Discard,
            (MoveStepKind::Fence, Ok(_)) | (MoveStepKind::Import, _) => {
                tracing::error!(move_id = %r.id, orb = %r.orb, host = %name(&from), location = %name(&orb.location), step = ?r.step, "a host holds a copy of an orb for a move that is not known here; leaving it alone");
                return Ok(());
            }
            _ => return Ok(()),
        };
        self.order(r.id, &orb, &from, step);
        Ok(())
    }

    // ---- driving ----------------------------------------------------------------------

    /// Orders what is due next in a phase that waits for one answer.
    async fn drive_move(&mut self, m: &MoveRow, orb: &OrbRecord) -> Result<()> {
        let (at, step) = match m.phase {
            Phase::Fencing | Phase::Copying => return Ok(()),
            Phase::Aborting => (&m.source, MoveStep::Unfence),
            Phase::Committed => (&m.target, MoveStep::Activate),
            Phase::Releasing => (&m.source, MoveStep::Release),
        };
        let host = self.host(at, orb);
        if host.removed {
            return match m.phase {
                Phase::Committed => self.revert_move_boxed(m.clone(), "it was removed").await,
                // Its copy, or its fence, went with it.
                _ => self.end_move(m.clone()).await,
            };
        }
        if !host.connected {
            return Ok(());
        }
        if host.support.is_none() {
            // Its orbd was downgraded, or its runtime is not there. Such an agent knows no
            // fence, and one that does lifts it once it reports it (`unknown_move`). It
            // must not be asked to run an orb it has not activated, though, and its copy
            // stays until it can delete it.
            return match m.phase {
                Phase::Aborting => self.end_move(m.clone()).await,
                _ => Ok(()),
            };
        }
        let at = at.clone();
        self.order(m.id, orb, &at, step);
        Ok(())
    }

    fn revert_move_boxed<'a>(
        &'a mut self,
        m: MoveRow,
        why: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(self.revert_move(m, why))
    }

    /// A host connected, went away, started to shut down or was removed. A copy does not
    /// outlive either agent's session; every other phase goes on once the agent it waits
    /// for is back.
    pub(super) async fn moves_host_changed(&mut self, at: &Location) -> Result<()> {
        let checks: Vec<MoveId> = self
            .moves
            .iter()
            .filter(|(_, l)| l.checking && l.target == *at)
            .map(|(id, _)| *id)
            .collect();
        for id in checks {
            let m = format!("{} disconnected", name(at));
            self.answer(id, Err(GrpcStatus::unavailable(m)));
        }
        for m in self.db.call(|c| all_moves(c)).await? {
            if m.source != *at && m.target != *at {
                continue;
            }
            match m.phase {
                Phase::Fencing | Phase::Copying => {
                    let why = format!("{} disconnected, restarted or is stopping", name(at));
                    self.abort_move(&m, &why).await?;
                }
                _ => {
                    if let Some((m, orb)) = self.load(m.id).await? {
                        self.drive_move(&m, &orb).await?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn tick_moves(&mut self) -> Result<()> {
        let late: Vec<MoveId> = self
            .moves
            .iter()
            .filter(|(_, l)| l.checking && l.since.elapsed() > CHECK_TIMEOUT)
            .map(|(id, _)| *id)
            .collect();
        for id in late {
            let m = "the target did not answer in time";
            self.answer(id, Err(GrpcStatus::unavailable(m)));
        }
        for m in self.db.call(|c| all_moves(c)).await? {
            let bytes = self
                .backend_of(&m.source)
                .map(|b| b.transfer_bytes(m.id))
                .unwrap_or(0);
            let Some(l) = self.moves.get_mut(&m.id) else {
                // Of an earlier process: from here on it is repeated like the others.
                let l = Live {
                    amp_orb_id: AmpOrbId::new(String::new()),
                    target: m.target.clone(),
                    memory: false,
                    lose_processes: false,
                    checking: false,
                    since: Instant::now(),
                    bytes: 0,
                    sent: None,
                    wait: RESEND,
                    reply: None,
                };
                self.moves.insert(m.id, l);
                continue;
            };
            if bytes > l.bytes {
                l.bytes = bytes;
                l.since = Instant::now();
            }
            let limit = match m.phase {
                Phase::Fencing => FENCE_TIMEOUT,
                Phase::Copying => COPY_STALLED,
                _ => {
                    if l.sent.is_none_or(|t| t.elapsed() >= l.wait)
                        && let Some((m, orb)) = self.load(m.id).await?
                    {
                        self.drive_move(&m, &orb).await?;
                    }
                    continue;
                }
            };
            if l.since.elapsed() > limit {
                let why = format!("nothing happened for {} s", limit.as_secs());
                self.abort_move(&m, &why).await?;
            }
        }
        Ok(())
    }

    /// Answers whoever asked for the move; a check without a row ends with it.
    fn answer(&mut self, id: MoveId, result: std::result::Result<String, GrpcStatus>) {
        let Some(l) = self.moves.get_mut(&id) else {
            return;
        };
        if let Some(reply) = l.reply.take() {
            let _ = reply.send(result);
        }
        if l.checking {
            self.moves.remove(&id);
        }
    }

    // ---- jobs for a moving orb --------------------------------------------------------

    /// What `head` does while its orb moves; None if it does not, or `head` does not
    /// mind. See the module docs.
    pub(super) async fn job_while_moving(&mut self, head: &Req) -> Result<Option<Step>> {
        // The orb is stopped: a plain pause has nothing to do.
        if matches!(head.action, ReqAction::Pause { snapshot_id: None }) {
            return Ok(None);
        }
        let (ep, aid) = (head.amp_endpoint.clone(), head.amp_orb_id.clone());
        let found = self
            .db
            .call(
                move |c| match store::get_orb_by_identity(c, ep.as_str(), aid.as_str())? {
                    Some(o) => Ok(holding_move(c, o.id)?.map(|m| (m, o))),
                    None => Ok(None),
                },
            )
            .await?;
        let Some((m, orb)) = found else {
            return Ok(None);
        };
        // An operator's job for the orb this one replaced: it will leave this one alone.
        if store::meant_for_another(head.fingerprint.as_deref(), orb.id) {
            return Ok(None);
        }
        let waits_for = match m.phase {
            Phase::Fencing | Phase::Copying => {
                self.send_event(
                    head.invocation_id,
                    pb::DispatchEvent {
                        event: Some(pb::dispatch_event::Event::Progress(pb::DispatchProgress {
                            operation_id: String::new(),
                            phase: "moving".into(),
                            message: "cancelling a move of the orb to another host".into(),
                        })),
                    },
                );
                Box::pin(self.abort_move(&m, "a job for it arrived")).await?;
                &m.source
            }
            Phase::Aborting => &m.source,
            Phase::Committed | Phase::Releasing => &m.target,
        };
        let id = m.id;
        if self.db.call(move |c| get_move(c, id)).await?.is_none() {
            // It ended at once (its source knows no fence), which started what is queued.
            return Ok(Some(Step::Finished));
        }
        let host = self.host(waits_for, &orb);
        if host.connected && host.support.is_some() {
            return Ok(Some(Step::Waiting));
        }
        // As for any orb whose host is away. Never `start`: the host could be back by the
        // time a command is sent, without the orb yet.
        let r = refuse(
            FailureCode::BackendUnavailable,
            format!(
                "the orb's host {} is unavailable, and a move of the orb is not finished",
                name(waits_for)
            ),
        );
        if matches!(head.action, ReqAction::Spawn { .. })
            && let Some(step) = self.hold(head, Some(&orb), Some(r.clone())).await?
        {
            return Ok(Some(step));
        }
        Ok(Some(self.finish_refused(head, Some(&orb), r).await?))
    }

    /// Boxed: jobs end moves, and the end of a move starts jobs.
    fn evaluate_orb<'a>(&'a mut self, orb: &OrbRecord) -> futures::future::BoxFuture<'a, ()> {
        let (ep, amp) = (
            orb.identity.amp_endpoint.to_string(),
            orb.identity.amp_orb_id.to_string(),
        );
        Box::pin(async move { self.evaluate(&ep, &amp).await })
    }
}

// --- store ---------------------------------------------------------------------------

const COLS: &str = "id, orb_id, source_json, target_json, phase";

fn move_row(r: &Row) -> rusqlite::Result<MoveRow> {
    let bad = |i: usize, e: String| {
        rusqlite::Error::FromSqlConversionFailure(i, rusqlite::types::Type::Text, e.into())
    };
    let text = |i: usize| r.get::<_, String>(i);
    let location = |i: usize| serde_json::from_str(&text(i)?).map_err(|e| bad(i, e.to_string()));
    let phase = text(4)?;
    Ok(MoveRow {
        id: MoveId::parse(&text(0)?).map_err(|e| bad(0, e.to_string()))?,
        orb: OrbId::parse(&text(1)?).map_err(|e| bad(1, e.to_string()))?,
        source: location(2)?,
        target: location(3)?,
        phase: PHASES
            .iter()
            .find(|(_, n)| *n == phase)
            .ok_or_else(|| bad(4, format!("phase {phase}")))?
            .0,
    })
}

fn get_move(c: &Connection, id: MoveId) -> Result<Option<MoveRow>> {
    Ok(c.query_row(
        &format!("SELECT {COLS} FROM moves WHERE id = ?1"),
        [id.to_string()],
        move_row,
    )
    .optional()?)
}

fn all_moves(c: &Connection) -> Result<Vec<MoveRow>> {
    let mut st = c.prepare_cached(&format!("SELECT {COLS} FROM moves ORDER BY created_ms"))?;
    Ok(st
        .query_map([], move_row)?
        .collect::<rusqlite::Result<_>>()?)
}

/// The move that keeps commands from `orb`, if any.
pub fn holding_move(c: &Connection, orb: OrbId) -> Result<Option<MoveRow>> {
    Ok(c.query_row(
        &format!("SELECT {COLS} FROM moves WHERE orb_id = ?1 AND phase <> 'releasing'"),
        [orb.to_string()],
        move_row,
    )
    .optional()?)
}

/// Where each orb on its way is going (for operators).
pub fn moving_to(c: &Connection) -> Result<std::collections::HashMap<OrbId, String>> {
    Ok(all_moves(c)?
        .into_iter()
        .filter(|m| m.phase.holds() && m.phase != Phase::Aborting)
        .map(|m| (m.orb, name(&m.target)))
        .collect())
}

fn insert_move(
    c: &mut Connection,
    id: MoveId,
    orb: OrbId,
    target: &Location,
    now: u64,
) -> Result<()> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if store::open_command(&tx, orb)?.is_some() {
        bail!("orb {orb} has an open command");
    }
    // The location as text, for the trigger that compares it.
    let n = tx.execute(
        "INSERT INTO moves(id, orb_id, source_json, target_json, phase, observation_json,
            created_ms)
         SELECT ?1, id, location_json, ?3, 'fencing', observation_json, ?4
         FROM orbs WHERE id = ?2 AND retired_ms IS NULL",
        params![
            id.to_string(),
            orb.to_string(),
            serde_json::to_string(target)?,
            now as i64
        ],
    )?;
    if n != 1 {
        bail!("orb {orb} is gone");
    }
    tx.commit()?;
    Ok(())
}

fn advance(c: &Connection, id: MoveId, from: Phase, to: Phase) -> Result<()> {
    let n = c.execute(
        "UPDATE moves SET phase = ?3 WHERE id = ?1 AND phase = ?2",
        params![id.to_string(), from.as_str(), to.as_str()],
    )?;
    if n != 1 {
        bail!("move {id} is no longer {}", from.as_str());
    }
    Ok(())
}

fn delete_move(c: &Connection, id: MoveId) -> Result<()> {
    c.execute(
        "DELETE FROM moves WHERE id = ?1 AND phase IN ('releasing', 'aborting')",
        [id.to_string()],
    )?;
    Ok(())
}

/// Makes the target the orb's location: with the move's phase, the state the orb is in
/// there and its reservation's pool, in one transaction. False, changing nothing, if
/// the orb is not as it was when the move began.
fn commit(c: &mut Connection, id: MoveId, generation: u64, memory: bool) -> Result<bool> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(m) = get_move(&tx, id)?.filter(|m| m.phase == Phase::Copying) else {
        bail!("move {id} is no longer copying");
    };
    let Some(orb) = store::get_orb(&tx, m.orb)? else {
        bail!("orb {} is gone", m.orb);
    };
    let stopped = matches!(
        orb.observation.state,
        OrbState::Known {
            state: StableOrbState::Sleeping { .. } | StableOrbState::DiskOnlyStopped { .. }
        }
    );
    if orb.location != m.source
        || orb.last_issued_generation != generation
        || !stopped
        || memory && asleep_on(&orb.observation.state).is_none()
        || store::open_command(&tx, m.orb)?.is_some()
        || store::is_tombstoned(&tx, m.orb)?
    {
        return Ok(false);
    }
    advance(&tx, id, Phase::Copying, Phase::Committed)?;
    let mut observation = orb.observation;
    if !memory && asleep_on(&observation.state).is_some() {
        observation.state = OrbState::known(StableOrbState::DiskOnlyStopped {
            reason: "moved to another host without its memory checkpoint; processes lost".into(),
        });
    }
    relocate(&tx, id, "target_json", &m.target)?;
    tx.execute(
        "UPDATE orbs SET observation_json = ?2 WHERE id = ?1",
        params![m.orb.to_string(), serde_json::to_string(&observation)?],
    )?;
    tx.commit()?;
    Ok(true)
}

/// Undoes [`commit`].
fn revert(c: &mut Connection, id: MoveId) -> Result<()> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(m) = get_move(&tx, id)? else {
        bail!("move {id} is gone");
    };
    if store::open_command(&tx, m.orb)?.is_some() {
        bail!("orb {} has an open command", m.orb);
    }
    advance(&tx, id, Phase::Committed, Phase::Aborting)?;
    relocate(&tx, id, "source_json", &m.source)?;
    tx.execute(
        "UPDATE orbs SET observation_json =
            (SELECT observation_json FROM moves WHERE id = ?1)
         WHERE id = (SELECT orb_id FROM moves WHERE id = ?1)",
        [id.to_string()],
    )?;
    tx.commit()?;
    Ok(())
}

/// Sets the orb's location to the move's `column` (which is `to`), and moves its
/// reservation there: a stopped orb's, which holds nothing but counts it.
fn relocate(c: &Connection, id: MoveId, column: &str, to: &Location) -> Result<()> {
    c.execute(
        &format!(
            "UPDATE orbs SET location_json = (SELECT {column} FROM moves WHERE id = ?1)
             WHERE id = (SELECT orb_id FROM moves WHERE id = ?1)"
        ),
        [id.to_string()],
    )?;
    // An agent's capacity pool is named after it.
    c.execute(
        "UPDATE reservations SET backend_id = ?2, pool = ?3
         WHERE orb_id = (SELECT orb_id FROM moves WHERE id = ?1)",
        params![id.to_string(), to.backend_id().as_str(), name(to)],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::db::test_connection;

    fn at(agent: &str) -> Location {
        Location::Fleet {
            backend_id: BackendId::new("fleet"),
            agent_id: AgentId::new(agent),
        }
    }

    /// A stopped orb on `a`, asleep on checkpoint 3, whose last command was the 5th.
    fn orb(c: &Connection) -> OrbId {
        let id = OrbId::generate();
        let spec = OrbSpec {
            template: SpecTemplate {
                target: ExecutionTarget::Fleet {
                    runtime: RuntimeKind::Fake,
                },
                resources: Resources::default(),
                requirements: CapabilityRequirements {
                    release_compute_when_paused: true,
                    nested_kvm: NestedKvmRequirement::NotRequired,
                    project_snapshots: SnapshotRequirement::NotRequired,
                    arch: Arch::Amd64,
                    egress: None,
                },
                pause_policy: PausePolicy::DiskOnly,
            },
            initial_disk: InitialDiskSource::Image {
                image_ref: "i".into(),
            },
        };
        let asleep = VersionedObservation {
            state: OrbState::known(StableOrbState::Sleeping {
                checkpoint: SleepCheckpointRef { generation: 3 },
            }),
            generation: 5,
            observed_at_unix_ms: 77,
        };
        c.execute(
            "INSERT INTO orbs VALUES (?1, 'amp', 'amp-1', 'o', ?2, 'd', ?3, 5, ?4, 5, 1, NULL)",
            params![
                id.to_string(),
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&at("a")).unwrap(),
                serde_json::to_string(&asleep).unwrap()
            ],
        )
        .unwrap();
        c.execute(
            "INSERT INTO reservations VALUES (?1, 'fleet', 'a', 0, 0, 0, 'stopped')",
            [id.to_string()],
        )
        .unwrap();
        id
    }

    fn copying(c: &mut Connection, orb: OrbId) -> MoveId {
        let id = MoveId::generate();
        insert_move(c, id, orb, &at("b"), 1).unwrap();
        advance(c, id, Phase::Fencing, Phase::Copying).unwrap();
        id
    }

    fn pool(c: &Connection) -> String {
        c.query_row("SELECT pool FROM reservations", [], |r| r.get(0))
            .unwrap()
    }

    /// The location changes with the commit and only with it, in any way SQL could ask.
    #[test]
    fn only_a_committed_move_changes_the_location() {
        let mut c = test_connection();
        let o = orb(&c);
        let relocate = |c: &Connection, to: &str| {
            c.execute(
                "UPDATE orbs SET location_json = ?1",
                [serde_json::to_string(&at(to)).unwrap()],
            )
        };
        assert!(relocate(&c, "b").is_err());
        let id = copying(&mut c, o);
        assert!(relocate(&c, "b").is_err(), "not committed yet");
        assert!(commit(&mut c, id, 5, true).unwrap());
        let now = store::get_orb(&c, o).unwrap().unwrap();
        assert_eq!((now.location, pool(&c).as_str()), (at("b"), "b"));
        assert_eq!(asleep_on(&now.observation.state).unwrap().generation, 3);
        assert_eq!(now.observation.observed_at_unix_ms, 77);
        assert!(relocate(&c, "a").is_err(), "no way back but `revert`");
        assert!(relocate(&c, "c").is_err());
        assert!(commit(&mut c, id, 5, true).is_err(), "twice");
        // The target's side is done: the location stays, a further move may start.
        assert!(holding_move(&c, o).unwrap().is_some());
        advance(&c, id, Phase::Committed, Phase::Releasing).unwrap();
        assert!(holding_move(&c, o).unwrap().is_none());
        assert!(revert(&mut c, id).is_err());
        copying(&mut c, o);
        assert!(
            insert_move(&mut c, MoveId::generate(), o, &at("c"), 1).is_err(),
            "one move at a time"
        );
        // Specs stay immutable.
        assert!(c.execute("UPDATE orbs SET spec_digest = 'x'", []).is_err());
    }

    #[test]
    fn a_reverted_move_restores_what_was() {
        let mut c = test_connection();
        let o = orb(&c);
        let before = store::get_orb(&c, o).unwrap().unwrap();
        let id = copying(&mut c, o);
        assert!(commit(&mut c, id, 5, false).unwrap());
        let moved = store::get_orb(&c, o).unwrap().unwrap();
        assert!(matches!(
            moved.observation.state.last_known(),
            StableOrbState::DiskOnlyStopped { .. }
        ));
        revert(&mut c, id).unwrap();
        let back = store::get_orb(&c, o).unwrap().unwrap();
        assert_eq!(back.location, before.location);
        assert_eq!(back.observation.state, before.observation.state);
        assert_eq!(pool(&c), "a");
        assert_eq!(get_move(&c, id).unwrap().unwrap().phase, Phase::Aborting);
        delete_move(&c, id).unwrap();
        assert!(holding_move(&c, o).unwrap().is_none());
    }

    /// An orb used since the move began, or being deleted, is not moved.
    #[test]
    fn a_changed_orb_is_not_committed() {
        let mut c = test_connection();
        let o = orb(&c);
        let id = copying(&mut c, o);
        assert!(!commit(&mut c, id, 4, true).unwrap());
        c.execute(
            "INSERT INTO delete_tombstones VALUES ('amp', 'amp-1', ?1, 1)",
            [o.to_string()],
        )
        .unwrap();
        assert!(!commit(&mut c, id, 5, true).unwrap());
        assert_eq!(store::get_orb(&c, o).unwrap().unwrap().location, at("a"));
        assert!(store::idle_orbs(&c, u64::MAX >> 1).unwrap().is_empty());
    }
}
