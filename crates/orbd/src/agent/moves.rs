//! This agent's part in moving orbs to and from other agents. The coordinator runs each
//! move (`coordinator::moves` has the whole protocol) and orders its steps; everything
//! that decides who may start an orb is here and there:
//!
//! * As source, the agent *fences* the orb: a row in its database, written on the orb's
//!   actor once the orb is found stopped as expected, a sleep held in RAM written. From
//!   then on every command for the orb is refused, and the sweeps (archive, checkpoint
//!   age, holds) leave it alone, also after a restart. Only the coordinator lifts a
//!   fence ([`MoveStep::Unfence`]), or has the copy deleted ([`MoveStep::Release`]).
//! * As target, the agent collects the orb in `<state>/moves/<move>/`, where nothing takes
//!   it for an orb, and says so once it is checked and durable. It becomes an orb here,
//!   by a rename and one transaction, only when the coordinator has recorded this agent
//!   as its location and orders [`MoveStep::Activate`]; else it is thrown away
//!   ([`MoveStep::Discard`]).
//!
//! Every step can be ordered again and answers the same. What a crash leaves is
//! consistent: a fence stays, a finished import stays, an unfinished one is removed at the
//! next start. When a session starts the agent tells the coordinator what it holds
//! ([`open_reports`]), which then orders what is left to do.
//!
//! The contents ([`crate::bundle`], from [`crate::runtime::Runtime::export`]) go over a
//! connection of their own, so that they never hold up the session's heartbeats and
//! commands. Any other way of carrying the same bytes could take the place of [`send`]
//! and [`fetch`].
//!
//! Crash points: `agent::move::fenced`, `::part_sent`, `::part_received`, `::received`,
//! `::staged`, `::published`, `::activated`, `::deleted`, `::released`, `::unfenced`,
//! `::discarded`. `agent::move::part_ms=return(<ms>)` slows an export down;
//! `agent::move::damage=return(cut|flip)` damages one of its data records.

use super::db::{self, MovePart, MoveRow, MoveState};
use super::{Shared, executor, maintenance};
use crate::bundle;
use crate::model::{
    CommandFailure, FailureCode, Fenced, Import, InitialDiskSource, MoveId, MoveOrder, MoveReport,
    MoveStep, MoveStepKind, OrbDefinition, OrbId, unix_ms_now,
};
use crate::runtime::{FlushOutcome, Runtime, RuntimeError, RuntimeObservation};
use orbd_proto::control::v1 as pb;
use orbd_proto::control::v1::agent_control_client::AgentControlClient;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

/// How long writing a held sleep or deleting the source's copy may take.
const STEP_BUDGET: Duration = Duration::from_secs(900);
/// Parts of about 1 MiB on their way between the disk and the connection.
const PARTS: usize = 4;

type Answer = Result<Fenced, CommandFailure>;

/// Exports and imports running here, by move.
#[derive(Default)]
pub(crate) struct Transfers(Mutex<HashMap<MoveId, Transfer>>);

struct Transfer {
    cancel: CancellationToken,
    /// Turns true when nothing of it runs any more.
    done: watch::Receiver<bool>,
    /// An import's bytes: at most, and written so far.
    bytes: u64,
    written: Arc<AtomicU64>,
}

impl Transfers {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<MoveId, Transfer>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// What the imports running may still write.
    pub(super) fn disk_in_flight(&self) -> u64 {
        self.lock()
            .values()
            .map(|t| t.bytes.saturating_sub(t.written.load(Ordering::Relaxed)))
            .sum()
    }

    /// Stops the move's transfer, if any, and waits until it is gone.
    async fn stop(&self, id: MoveId) {
        let done = self.lock().get(&id).map(|t| {
            t.cancel.cancel();
            t.done.clone()
        });
        if let Some(mut done) = done {
            let _ = done.wait_for(|d| *d).await;
        }
    }
}

/// Runs `work` as the transfer of the move `id`, unless one runs already. It ends early
/// when cancelled (the token) and when the agent stops.
fn start<F>(
    sh: &Arc<Shared>,
    id: MoveId,
    bytes: u64,
    work: impl FnOnce(CancellationToken, Arc<AtomicU64>) -> F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let mut running = sh.transfers.lock();
    if running.contains_key(&id) {
        return;
    }
    let (tx, done) = watch::channel(false);
    let cancel = sh.draining.child_token();
    let written = Arc::new(AtomicU64::new(0));
    running.insert(
        id,
        Transfer {
            cancel: cancel.clone(),
            done,
            bytes,
            written: written.clone(),
        },
    );
    drop(running);
    // Dropped however the work ends, a panic included.
    struct End(Arc<Shared>, MoveId, watch::Sender<bool>);
    impl Drop for End {
        fn drop(&mut self) {
            self.0.transfers.lock().remove(&self.1);
            let _ = self.2.send(true);
        }
    }
    let end = End(sh.clone(), id, tx);
    let work = work(cancel, written);
    sh.tasks.spawn(async move {
        let _end = end;
        work.await;
    });
}

fn refuse<T>(code: FailureCode, message: impl Into<String>) -> Result<T, CommandFailure> {
    Err(CommandFailure {
        code,
        message: message.into(),
    })
}

fn failed(e: impl std::fmt::Display) -> CommandFailure {
    CommandFailure {
        code: FailureCode::BackendFailure,
        message: e.to_string(),
    }
}

fn runtime_failure(e: RuntimeError) -> CommandFailure {
    CommandFailure {
        code: match &e {
            RuntimeError::InsufficientDisk(_) => FailureCode::InsufficientDisk,
            RuntimeError::CheckpointIncompatible(_) => FailureCode::CheckpointIncompatible,
            RuntimeError::Unsupported(_) => FailureCode::UnsupportedCapability,
            _ => FailureCode::BackendFailure,
        },
        message: e.to_string(),
    }
}

fn report(sh: &Shared, id: MoveId, orb: OrbId, step: MoveStepKind, result: Answer) {
    if let Err(f) = &result {
        tracing::warn!(move_id = %id, %orb, ?step, error = %f.message, "move step failed");
    }
    let r = MoveReport {
        id,
        orb,
        step,
        result,
    };
    sh.send_control(pb::AgentEvent {
        event: Some(pb::agent_event::Event::Move((&r).into())),
    });
}

/// What this agent still holds for moves, as answers to the last step it did.
pub(super) async fn open_reports(sh: &Shared) -> anyhow::Result<()> {
    for m in sh.db.call(|c| db::open_moves(c)).await? {
        let (step, result) = match (m.state, &m.part) {
            (MoveState::Fenced, MovePart::Source { fenced, .. }) => {
                (MoveStepKind::Fence, Ok(*fenced))
            }
            (MoveState::Staged, _) => (MoveStepKind::Import, Ok(Fenced::default())),
            (MoveState::Failed, _) => (
                MoveStepKind::Import,
                Err(failed("the agent restarted or could not fetch the orb")),
            ),
            _ => continue,
        };
        report(sh, m.id, m.orb.id, step, result);
    }
    Ok(())
}

fn dir(sh: &Shared, id: MoveId) -> PathBuf {
    sh.config.agent.state_dir.join("moves").join(id.to_string())
}

async fn remove_dir(path: PathBuf) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || orbd_vm::fsutil::remove(&path))
        .await
        .map_err(std::io::Error::other)?
}

/// At startup, before any order: what an interrupted import left goes; so does what
/// belongs to no open move.
pub(super) async fn recover(sh: &Arc<Shared>) -> anyhow::Result<()> {
    let open = sh.db.call(|c| db::open_moves(c)).await?;
    for m in &open {
        if m.state == MoveState::Receiving {
            abandon(sh, &m.orb, m.id).await;
        }
    }
    let keep: Vec<String> = open.iter().map(|m| m.id.to_string()).collect();
    for e in std::fs::read_dir(sh.config.agent.state_dir.join("moves"))
        .into_iter()
        .flatten()
        .flatten()
    {
        if !keep.contains(&e.file_name().to_string_lossy().into_owned()) {
            let _ = remove_dir(e.path()).await;
        }
    }
    if !open.is_empty() {
        tracing::info!(moves = open.len(), "moves of orbs are not finished");
    }
    Ok(())
}

/// An import that did not work out: nothing of it stays but its row, until the
/// coordinator gives the move up too.
async fn abandon(sh: &Shared, orb: &OrbDefinition, id: MoveId) {
    if let Some(rt) = executor::runtime_for(sh, orb)
        && let Err(e) = rt.discard_import(orb.id).await
    {
        tracing::warn!(move_id = %id, orb = %orb.id, error = %e, "releasing what a failed import claimed");
    }
    if let Err(e) = remove_dir(dir(sh, id)).await {
        tracing::warn!(move_id = %id, orb = %orb.id, error = %e, "removing a failed import");
    }
    if let Err(e) = sh
        .db
        .call(move |c| db::advance_move(c, id, MoveState::Receiving, MoveState::Failed))
        .await
    {
        tracing::error!(move_id = %id, error = %e, "recording a failed import");
    }
}

/// Handles an order from the session. Steps that change who may use the orb run on its
/// actor, one after the other and never beside its commands; the transfers run on their
/// own.
pub(super) async fn handle(sh: &Arc<Shared>, m: pb::MoveOrder) -> anyhow::Result<()> {
    let highest = sh.db.call(|c| db::highest_epoch(c)).await?;
    if m.controller_epoch < highest {
        tracing::warn!("ignoring a move ordered by an earlier coordinator");
        return Ok(());
    }
    let o = match MoveOrder::try_from(&m) {
        Ok(o) if o.orb.spec.digest() == o.orb.spec_digest => o,
        Ok(_) => {
            tracing::warn!(move_id = %m.move_id, "ignoring a move order: bad spec digest");
            return Ok(());
        }
        Err(e) => {
            tracing::warn!(move_id = %m.move_id, error = %e, "ignoring a malformed move order");
            return Ok(());
        }
    };
    match &o.step {
        MoveStep::Check { bytes } => {
            let (sh, bytes) = (sh.clone(), *bytes);
            tokio::spawn(async move {
                let r = would_take(&sh, &o.orb, bytes).await;
                let r = r.map(|_| Fenced::default());
                report(&sh, o.id, o.orb.id, MoveStepKind::Check, r);
            });
        }
        MoveStep::Export => start_export(sh, &o).await?,
        MoveStep::Import(i) => start_import(sh, &o, i.clone()).await?,
        MoveStep::Fence { .. }
        | MoveStep::Activate
        | MoveStep::Release
        | MoveStep::Discard
        | MoveStep::Unfence => {
            executor::enqueue_work(sh, o.orb.id, executor::Work::Move(Box::new(o)));
        }
    }
    Ok(())
}

/// Runs a step on the orb's actor and answers it.
pub(super) async fn run(sh: &Arc<Shared>, o: &MoveOrder) {
    let r = match &o.step {
        MoveStep::Fence { .. } => fence(sh, o).await,
        MoveStep::Unfence => unfence(sh, o).await,
        MoveStep::Release => release(sh, o).await,
        MoveStep::Activate => activate(sh, o).await,
        MoveStep::Discard => discard(sh, o).await,
        MoveStep::Check { .. } | MoveStep::Export | MoveStep::Import(_) => return,
    };
    report(sh, o.id, o.orb.id, o.step.kind(), r);
}

async fn row(sh: &Shared, id: MoveId) -> Result<Option<MoveRow>, CommandFailure> {
    sh.db
        .call(move |c| db::get_move(c, id))
        .await
        .map_err(failed)
}

fn over<T>(state: MoveState) -> Result<T, CommandFailure> {
    refuse(
        FailureCode::OperationConflict,
        format!("the move is at {state:?} here"),
    )
}

// --- source -------------------------------------------------------------------

async fn fence(sh: &Arc<Shared>, o: &MoveOrder) -> Answer {
    let MoveStep::Fence {
        generation,
        checkpoint,
        memory,
    } = &o.step
    else {
        return refuse(FailureCode::InvalidRequest, "not a fence");
    };
    if let Some(m) = row(sh, o.id).await? {
        return match (m.state, m.part) {
            (MoveState::Fenced, MovePart::Source { fenced, .. }) => Ok(fenced),
            (s, _) => over(s),
        };
    }
    if sh.draining.is_cancelled() {
        return refuse(FailureCode::BackendUnavailable, "the agent is stopping");
    }
    let id = o.orb.id;
    let rt = mover(sh, &o.orb)?;
    let until = Instant::now() + STEP_BUDGET;
    let ctx = maintenance::context(id, *generation, until, until);
    // Written even if it is not to be sent: the orb must be able to go back to it. A
    // write that fails leaves the sleep held and the orb here.
    if super::hold::is_held(&*rt, id) {
        match rt.flush_held(&o.orb, &ctx).await {
            Ok(FlushOutcome::Written | FlushOutcome::NotHeld) => {}
            Ok(FlushOutcome::Lost) => {
                let observed = rt.inspect(id).await;
                let _ = executor::record_lost_sleep(sh, id, &observed).await;
                return refuse(
                    FailureCode::CheckpointFailed,
                    "the orb's VM, asleep in RAM, is gone",
                );
            }
            Err(e) => {
                return refuse(
                    runtime_failure(e).code,
                    "the orb sleeps in RAM and its memory could not be written to disk",
                );
            }
        }
    }
    match rt.inspect(id).await {
        Ok(RuntimeObservation::Stopped { checkpoint: found }) if found == *checkpoint => {}
        Ok(o @ RuntimeObservation::Stopped { .. }) => {
            let _ = executor::record_lost_sleep(sh, id, &Ok(o)).await;
            return refuse(
                FailureCode::CheckpointIncompatible,
                "the orb's memory checkpoint is not the one it went to sleep on",
            );
        }
        Ok(o) => {
            return refuse(
                FailureCode::OperationConflict,
                format!("the orb is not stopped ({o:?})"),
            );
        }
        Err(e) => return Err(runtime_failure(e)),
    }
    let send = checkpoint.clone().filter(|_| *memory);
    let export = rt
        .export(&o.orb, send.as_ref(), &ctx)
        .await
        .map_err(runtime_failure)?;
    let bytes = tokio::task::spawn_blocking(move || bundle::data_bytes(&export.files))
        .await
        .map_err(failed)?
        .map_err(failed)?;
    let (mid, orb, generation, asleep_on) = (o.id, o.orb.clone(), *generation, checkpoint.clone());
    let fenced = sh
        .db
        .call(move |c| {
            let fenced = Fenced {
                next_checkpoint: match db::get_orb(c, orb.id)? {
                    Some(_) => db::next_checkpoint(c, orb.id)?,
                    None => 0,
                },
                bytes,
            };
            let part = MovePart::Source {
                checkpoint: send,
                fenced,
            };
            let r = db::fence_orb(
                c,
                mid,
                &orb,
                generation,
                asleep_on.as_ref(),
                &part,
                unix_ms_now(),
            )?;
            Ok(r.map(|()| fenced))
        })
        .await
        .map_err(failed)?;
    crate::crash_point!("agent::move::fenced");
    match fenced {
        Ok(f) => {
            tracing::info!(move_id = %o.id, orb = %id, bytes, "orb fenced to be moved to another agent");
            Ok(f)
        }
        Err(why) => refuse(FailureCode::OperationConflict, why),
    }
}

async fn unfence(sh: &Arc<Shared>, o: &MoveOrder) -> Answer {
    sh.transfers.stop(o.id).await;
    let (id, orb) = (o.id, o.orb.clone());
    match row(sh, id).await?.map(|m| m.state) {
        Some(MoveState::Fenced) => {
            sh.db
                .call(move |c| db::advance_move(c, id, MoveState::Fenced, MoveState::Unfenced))
                .await
                .map_err(failed)?;
            tracing::info!(move_id = %id, orb = %o.orb.id, "move given up: the orb stays on this agent");
        }
        Some(MoveState::Unfenced) => {}
        Some(s) => return over(s),
        None => sh
            .db
            .call(move |c| db::close_unknown_move(c, id, &orb, MoveState::Unfenced, unix_ms_now()))
            .await
            .map_err(failed)?,
    }
    crate::crash_point!("agent::move::unfenced");
    Ok(Fenced::default())
}

async fn release(sh: &Arc<Shared>, o: &MoveOrder) -> Answer {
    sh.transfers.stop(o.id).await;
    let (id, orb) = (o.id, o.orb.id);
    match row(sh, id).await?.map(|m| m.state) {
        Some(MoveState::Fenced) => {}
        Some(MoveState::Released) => return Ok(Fenced::default()),
        Some(s) => return over(s),
        None => {
            let here = sh
                .db
                .call(move |c| db::get_orb(c, orb))
                .await
                .map_err(failed)?;
            return match here {
                Some(r) if !r.is_deleted() => refuse(
                    FailureCode::OperationConflict,
                    "the orb is here and was never fenced: not deleting it",
                ),
                _ => Ok(Fenced::default()),
            };
        }
    }
    let rt = mover(sh, &o.orb)?;
    let until = Instant::now() + STEP_BUDGET;
    let ctx = maintenance::context(orb, 0, until, until);
    rt.delete(orb, &ctx).await.map_err(runtime_failure)?;
    crate::crash_point!("agent::move::deleted");
    sh.db
        .call(move |c| db::release_orb(c, id, orb))
        .await
        .map_err(failed)?;
    crate::crash_point!("agent::move::released");
    tracing::info!(move_id = %id, %orb, "orb moved to another agent; its copy here is deleted");
    sh.orb_deleted.notify_one();
    remeasure(sh);
    Ok(Fenced::default())
}

async fn start_export(sh: &Arc<Shared>, o: &MoveOrder) -> anyhow::Result<()> {
    let id = o.id;
    let m = sh.db.call(move |c| db::get_move(c, id)).await?;
    let Some(MoveRow {
        state: MoveState::Fenced,
        orb,
        part: MovePart::Source { checkpoint, .. },
        ..
    }) = m
    else {
        let r = refuse(FailureCode::OperationConflict, "the orb is not fenced");
        report(sh, id, o.orb.id, MoveStepKind::Export, r);
        return Ok(());
    };
    let sh2 = sh.clone();
    start(sh, id, 0, |cancel, _| async move {
        let sh = sh2;
        let export = async {
            let rt = mover(&sh, &orb)?;
            let until = Instant::now() + STEP_BUDGET;
            let ctx = maintenance::context(orb.id, 0, until, until);
            let export = rt
                .export(&orb, checkpoint.as_ref(), &ctx)
                .await
                .map_err(runtime_failure)?;
            send(&sh, id, &orb, rt.capabilities().kind, export, &cancel).await
        };
        let r = tokio::select! {
            r = export => r,
            _ = cancel.cancelled() => return,
        };
        match r {
            Ok(()) => tracing::info!(move_id = %id, orb = %orb.id, "orb sent"),
            Err(f) => report(&sh, id, orb.id, MoveStepKind::Export, Err(f)),
        }
    });
    Ok(())
}

/// Sends an export to the coordinator, as fast as it takes it.
async fn send(
    sh: &Shared,
    id: MoveId,
    orb: &OrbDefinition,
    kind: crate::model::RuntimeKind,
    export: crate::runtime::Export,
    cancel: &CancellationToken,
) -> Result<(), CommandFailure> {
    let channel = sh.identity.mtls_channel().await.map_err(failed)?;
    let (tx, rx) = mpsc::channel::<pb::OrbPart>(PARTS);
    let (orb, cancel) = (orb.id, cancel.clone());
    let writer = tokio::task::spawn_blocking(move || {
        let mut move_id = id.to_string();
        bundle::write(orb, kind, export.meta, &export.files, |data| {
            let part = pb::OrbPart {
                move_id: std::mem::take(&mut move_id),
                data: damaged(data)?,
            };
            if cancel.is_cancelled() || tx.blocking_send(part).is_err() {
                return Err(std::io::Error::other("the transfer was cut off"));
            }
            crate::crash_point!("agent::move::part_sent");
            Ok(())
        })
    });
    let sent = AgentControlClient::new(channel)
        .send_orb(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await;
    // Its own error says more than the broken stream it causes.
    match writer.await.map_err(failed)? {
        Err(e) if sent.is_ok() => {
            refuse(FailureCode::BackendFailure, format!("reading the orb: {e}"))
        }
        _ => sent.map(|_| ()).map_err(|s| failed(s.message())),
    }
}

/// Test hooks on an export's parts (see the module docs).
#[cfg(feature = "failpoints")]
fn damaged(mut data: Vec<u8>) -> std::io::Result<Vec<u8>> {
    if let Some(ms) = fail::eval("agent::move::part_ms", |a| {
        a.and_then(|a| a.parse::<u64>().ok())
    })
    .flatten()
    {
        std::thread::sleep(Duration::from_millis(ms));
    }
    if !bundle::is_data(&data) {
        return Ok(data);
    }
    let damage = fail::eval("agent::move::damage", |a| a).flatten();
    match damage.as_deref() {
        Some("cut") => Err(std::io::Error::other("cut")),
        Some("flip") => {
            let last = data.len() - 1;
            data[last] ^= 1;
            Ok(data)
        }
        _ => Ok(data),
    }
}

#[cfg(not(feature = "failpoints"))]
fn damaged(data: Vec<u8>) -> std::io::Result<Vec<u8>> {
    Ok(data)
}

// --- target -------------------------------------------------------------------

/// The orb's runtime, if it takes part in moves.
fn mover(sh: &Shared, orb: &OrbDefinition) -> Result<Arc<dyn Runtime>, CommandFailure> {
    match executor::runtime_for(sh, orb).filter(|r| r.moves().is_some()) {
        Some(rt) => Ok(rt),
        None => refuse(
            FailureCode::UnsupportedCapability,
            "this agent does not run the orb's runtime, or cannot move its orbs",
        ),
    }
}

/// Whether this agent would take `orb`, writing `bytes`: everything the coordinator
/// cannot see. Its runtime, if so.
async fn would_take(
    sh: &Shared,
    orb: &OrbDefinition,
    bytes: u64,
) -> Result<Arc<dyn Runtime>, CommandFailure> {
    if sh.draining.is_cancelled() {
        return refuse(FailureCode::BackendUnavailable, "the agent is stopping");
    }
    let rt = mover(sh, orb)?;
    if let Some(why) = super::session::refused_by_policy(
        &sh.config.agent,
        &rt.capabilities(),
        &crate::model::Action::Spawn,
        orb,
    ) {
        return refuse(FailureCode::UnsupportedCapability, why);
    }
    let (InitialDiskSource::Image { image_ref }
    | InitialDiskSource::ProjectSnapshot { image_ref, .. }) = &orb.spec.initial_disk;
    if let Err(e) = sh.config.agent.image_allow.check(image_ref) {
        return refuse(FailureCode::UnsupportedCapability, e);
    }
    let need = orb.spec.template.resources;
    if need.vcpus > sh.capacity.vcpus || need.memory_bytes > sh.capacity.memory_bytes {
        return refuse(
            FailureCode::InsufficientMemory,
            "the orb is bigger than this agent's capacity",
        );
    }
    let room = sh.disk_room().saturating_sub(sh.disk_reserve);
    if room < bytes {
        return refuse(
            FailureCode::InsufficientDisk,
            format!(
                "the orb takes {} MiB, {} MiB are free above the agent's reserve",
                bytes >> 20,
                room >> 20
            ),
        );
    }
    match rt.inspect(orb.id).await {
        Ok(RuntimeObservation::Absent) => {}
        Ok(_) => {
            return refuse(
                FailureCode::OperationConflict,
                "the agent still has a copy of the orb",
            );
        }
        Err(e) => return Err(runtime_failure(e)),
    }
    // What arrives becomes an orb by a rename.
    let state = &sh.config.agent.state_dir;
    let moves = state.join("moves");
    orbd_vm::fsutil::create_private_dir(&moves).map_err(failed)?;
    use std::os::unix::fs::MetadataExt;
    let dev = |p: &Path| std::fs::metadata(p).ok().map(|m| m.dev());
    let orbs = dev(&state.join("orbs"));
    if orbs.is_some() && orbs != dev(&moves) {
        return refuse(
            FailureCode::UnsupportedCapability,
            "orbs/ and moves/ in its state directory are on different filesystems",
        );
    }
    Ok(rt)
}

async fn start_import(sh: &Arc<Shared>, o: &MoveOrder, import: Import) -> anyhow::Result<()> {
    let (id, orb) = (o.id, o.orb.clone());
    if let Some(m) = sh.db.call(move |c| db::get_move(c, id)).await? {
        let r = match m.state {
            MoveState::Receiving => return Ok(()),
            MoveState::Staged => Ok(Fenced::default()),
            s => over(s),
        };
        report(sh, id, orb.id, MoveStepKind::Import, r);
        return Ok(());
    }
    let rt = match would_take(sh, &orb, import.bytes).await {
        Ok(rt) => rt,
        Err(f) => {
            report(sh, id, orb.id, MoveStepKind::Import, Err(f));
            return Ok(());
        }
    };
    let (d, i) = (orb.clone(), import.clone());
    if let Err(why) = sh
        .db
        .call(move |c| db::begin_import(c, id, &d, &i, unix_ms_now()))
        .await?
    {
        let r = refuse(FailureCode::OperationConflict, why);
        report(sh, id, orb.id, MoveStepKind::Import, r);
        return Ok(());
    }
    let (sh2, bytes) = (sh.clone(), import.bytes);
    start(sh, id, bytes, |cancel, written| async move {
        let sh = sh2;
        // Never dropped halfway: nothing of it may write to the directory afterwards.
        let r = receive(&sh, &rt, id, &orb, &import, &written, &cancel).await;
        if r.is_err() {
            abandon(&sh, &orb, id).await;
        }
        report(
            &sh,
            id,
            orb.id,
            MoveStepKind::Import,
            r.map(|()| Fenced::default()),
        );
    });
    Ok(())
}

/// Fetches, checks and stages the orb; Ok once all of it, and that it is, is durable.
async fn receive(
    sh: &Shared,
    rt: &Arc<dyn Runtime>,
    id: MoveId,
    orb: &OrbDefinition,
    import: &Import,
    written: &Arc<AtomicU64>,
    cancel: &CancellationToken,
) -> Result<(), CommandFailure> {
    let dir = dir(sh, id);
    let files = dir.join("files");
    orbd_vm::fsutil::create_private_dir(&dir).map_err(failed)?;
    orbd_vm::fsutil::create_private_dir(&files).map_err(failed)?;
    let started = Instant::now();
    let header = fetch(sh, rt, id, orb, import, files, written, cancel).await?;
    crate::crash_point!("agent::move::received");
    rt.stage_import(orb, import.checkpoint.as_ref(), header, &dir)
        .await
        .map_err(runtime_failure)?;
    if cancel.is_cancelled() {
        return refuse(FailureCode::Cancelled, "cancelled");
    }
    let staged = sh
        .db
        .call(move |c| db::advance_move(c, id, MoveState::Receiving, MoveState::Staged))
        .await
        .map_err(failed)?;
    if !staged {
        return refuse(FailureCode::OperationConflict, "the move is over here");
    }
    crate::crash_point!("agent::move::staged");
    tracing::info!(
        move_id = %id,
        orb = %orb.id,
        bytes = written.load(Ordering::Relaxed),
        secs = started.elapsed().as_secs(),
        "orb received from another agent"
    );
    Ok(())
}

/// Reads the stream the coordinator passes on into `files`.
#[allow(clippy::too_many_arguments)]
async fn fetch(
    sh: &Shared,
    rt: &Arc<dyn Runtime>,
    id: MoveId,
    orb: &OrbDefinition,
    import: &Import,
    files: PathBuf,
    written: &Arc<AtomicU64>,
    cancel: &CancellationToken,
) -> Result<bundle::Header, CommandFailure> {
    let connect = async {
        let channel = sh.identity.mtls_channel().await.map_err(failed)?;
        AgentControlClient::new(channel)
            .fetch_orb(pb::FetchOrbRequest {
                move_id: id.to_string(),
            })
            .await
            .map_err(|s| failed(s.message()))
    };
    let mut parts = tokio::select! {
        r = connect => r?.into_inner(),
        _ = cancel.cancelled() => return refuse(FailureCode::Cancelled, "cancelled"),
    };
    let (tx, rx) = mpsc::channel::<Vec<u8>>(PARTS);
    let (rt, orb, import, written) = (rt.clone(), orb.clone(), import.clone(), written.clone());
    let reader = tokio::task::spawn_blocking(move || {
        let mut from = Parts {
            rx,
            data: Vec::new(),
            at: 0,
        };
        bundle::read(&mut from, &files, import.bytes, &written, |h| {
            rt.check_import(&orb, import.checkpoint.as_ref(), h)
        })
    });
    let passed = async {
        while let Some(p) = parts.message().await? {
            if tx.send(p.data).await.is_err() {
                break; // the reader gave up; it says why
            }
            crate::crash_point!("agent::move::part_received");
        }
        Ok::<_, tonic::Status>(())
    };
    let passed = tokio::select! {
        r = passed => r,
        _ = cancel.cancelled() => Err(tonic::Status::cancelled("cancelled")),
    };
    // Always waited for, so that nothing writes to `files` after this.
    drop(tx);
    let read = reader.await.map_err(failed)?;
    match (passed, read) {
        (Err(s), _) => refuse(
            FailureCode::BackendFailure,
            format!("receiving the orb: {}", s.message()),
        ),
        (Ok(()), Err(e)) => refuse(
            FailureCode::BackendFailure,
            format!("receiving the orb: {e}"),
        ),
        (Ok(()), Ok(h)) => Ok(h),
    }
}

/// The parts of a stream as one reader, for a blocking thread.
struct Parts {
    rx: mpsc::Receiver<Vec<u8>>,
    data: Vec<u8>,
    at: usize,
}

impl std::io::Read for Parts {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.at == self.data.len() {
            match self.rx.blocking_recv() {
                Some(d) => (self.data, self.at) = (d, 0),
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.data.len() - self.at);
        buf[..n].copy_from_slice(&self.data[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

async fn activate(sh: &Arc<Shared>, o: &MoveOrder) -> Answer {
    let id = o.id;
    let gone = || {
        refuse(
            FailureCode::OrbDeleted,
            "this agent has nothing of the moved orb",
        )
    };
    let Some(m) = row(sh, id).await? else {
        return gone();
    };
    let import = match (m.state, &m.part) {
        (MoveState::Staged, MovePart::Target(i)) => i.clone(),
        (MoveState::Active, _) => return Ok(Fenced::default()),
        (MoveState::Failed | MoveState::Discarded, _) => return gone(),
        (s, _) => return over(s),
    };
    let rt = mover(sh, &m.orb)?;
    match rt.publish_import(m.orb.id, &dir(sh, id)).await {
        Ok(()) => {}
        Err(RuntimeError::NotFound(_)) => return gone(),
        Err(e) => return Err(runtime_failure(e)),
    }
    crate::crash_point!("agent::move::published");
    let (r, now) = (m.clone(), unix_ms_now());
    sh.db
        .call(move |c| db::activate_import(c, &r, &import, now))
        .await
        .map_err(failed)?;
    crate::crash_point!("agent::move::activated");
    tracing::info!(move_id = %id, orb = %m.orb.id, "orb moved here from another agent");
    let _ = remove_dir(dir(sh, id)).await;
    remeasure(sh);
    Ok(Fenced::default())
}

async fn discard(sh: &Arc<Shared>, o: &MoveOrder) -> Answer {
    sh.transfers.stop(o.id).await;
    let (id, orb) = (o.id, o.orb.clone());
    match row(sh, id).await?.map(|m| m.state) {
        Some(s @ (MoveState::Receiving | MoveState::Failed | MoveState::Staged)) => {
            // First, so that it can never be activated half removed.
            sh.db
                .call(move |c| db::advance_move(c, id, s, MoveState::Discarded))
                .await
                .map_err(failed)?;
        }
        Some(MoveState::Discarded) => {}
        Some(s) => return over(s),
        None => sh
            .db
            .call(move |c| db::close_unknown_move(c, id, &orb, MoveState::Discarded, unix_ms_now()))
            .await
            .map_err(failed)?,
    }
    crate::crash_point!("agent::move::discarded");
    abandon(sh, &o.orb, id).await;
    Ok(Fenced::default())
}

/// The next heartbeats say what the disk holds now, without waiting a minute.
fn remeasure(sh: &Arc<Shared>) {
    let sh = sh.clone();
    tokio::spawn(async move { super::measure_disk(&sh).await });
}
