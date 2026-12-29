//! Moving an orb that runs (`orbd orb move --running`): it is put to sleep, moved with its
//! memory like any sleeping orb (`super::moves`), and woken. Its processes stand still for
//! as long as that takes.
//!
//! ```text
//!  pausing  an ordinary pause job puts it to sleep, once both hosts would take it
//!  moving   the move, if nothing came up meanwhile
//!  waking   a resume job wakes it where it is now: on the target, or, if the move did not
//!           come about, where it was
//! ```
//!
//! Both jobs go through the orb's queue, so all that holds for jobs of a moving orb holds for
//! them. A row in `running_moves` says that the orb ran and is to run again. It outlives this
//! process, which on its next start moves nothing any more, but wakes the orb. Until then
//! room to run the orb is kept on both hosts, against any other orb.
//!
//! A job of anyone else's takes over, and the row goes: a spawn wakes the orb by itself, and
//! whoever pauses or deletes it does not want it to run ([`superseded`], [`Core::let_sleep`]).
//!
//! Nor is it woken if someone else may have decided about it unseen: an orbd that knows no such
//! moves ran in between, or the orb had other commands ([`drop_stale`]).
//!
//! The orb is only ever woken from its memory. If that is lost, it stays stopped until its next
//! spawn: a booted guest needs what only Amp's spawn brings.
//!
//! Crash points: `coordinator::running::recorded`, `::paused`, `::waking`, `::queued`.

use super::core::{Core, state_label};
use super::moves::{How, MoveReply, Vetted, name};
use super::store::{self, CmdHistory};
use super::types::*;
use crate::model::*;
use anyhow::Result;
use orbd_proto::control::v1 as pb;
use rusqlite::{Connection, OptionalExtension, Row, params};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tonic::Status as GrpcStatus;

/// A wake that is refused, or fails, is tried again after this, doubling up to [`RETRY_MAX`].
const RETRY: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(60);
/// After this, of which its host was there for one try at least, the orb is left asleep, to
/// wake with its next message.
const GIVE_UP: Duration = Duration::from_secs(30 * 60);
/// Feature `failpoints`: `coordinator::running::give_up=return(MS)` gives up sooner.
fn give_up() -> Duration {
    fail::fail_point!("coordinator::running::give_up", |ms| Duration::from_millis(
        ms.and_then(|v| v.parse().ok()).unwrap_or(0)
    ));
    GIVE_UP
}
/// A host that is away for this long is not waited for any more. The orb's next message wakes
/// it, should the host come back.
const ABSENT: Duration = Duration::from_secs(24 * 3600);
/// Feature `failpoints`: `coordinator::running::absent=return(MS)`, as above.
fn absent() -> Duration {
    fail::fail_point!("coordinator::running::absent", |ms| Duration::from_millis(
        ms.and_then(|v| v.parse().ok()).unwrap_or(0)
    ));
    ABSENT
}
/// Whoever asked hears how the move went this long after it, though the orb does not run yet.
const ANSWER_WITHIN: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Pausing,
    Moving,
    Waking,
}

const PHASES: [(Phase, &str); 3] = [
    (Phase::Pausing, "pausing"),
    (Phase::Moving, "moving"),
    (Phase::Waking, "waking"),
];

impl Phase {
    fn as_str(self) -> &'static str {
        PHASES.iter().find(|(p, _)| *p == self).expect("listed").1
    }
}

/// A row of `running_moves`.
#[derive(Clone, Debug)]
pub(super) struct RunningRow {
    pub(super) orb: OrbId,
    phase: Phase,
    /// The agents, which name the pools.
    from: String,
    to: String,
    job: Option<InvocationId>,
    created_ms: u64,
    phase_ms: u64,
    generation: u64,
}

/// What this process knows of it besides the row.
pub(super) struct Running {
    amp_orb_id: AmpOrbId,
    to: AgentId,
    /// Why the orb is woken without having been moved.
    stay: Option<String>,
    /// The move's own answer, until it has come.
    moving: Option<oneshot::Receiver<Answer>>,
    outcome: Option<Answer>,
    /// What to say while the move takes long: it is committed, and its target has not taken the
    /// orb yet.
    interim: Option<String>,
    /// When the outcome came, or before it the first `interim`.
    since: Instant,
    /// When it was last tried to wake it, since its host is there, and how long to wait before
    /// the next time.
    tried: Option<Instant>,
    wait: Duration,
    error: Option<String>,
    reply: Option<MoveReply>,
    /// When this process began to look after it.
    began: Instant,
}

type Answer = std::result::Result<String, GrpcStatus>;

/// In what an operator hears of an orb that ran before its move and does not run now: whether
/// it moved, as one of the three below.
pub const NOT_RUNNING: &str = "orbd-not-running";
pub const MOVED: &str = "moved";
pub const MOVING: &str = "moving";
pub const NOT_MOVED: &str = "not moved";

impl Running {
    fn new(amp_orb_id: AmpOrbId, to: AgentId, reply: Option<MoveReply>) -> Self {
        Self {
            amp_orb_id,
            to,
            stay: None,
            moving: None,
            outcome: None,
            interim: None,
            since: Instant::now(),
            tried: None,
            wait: RETRY,
            error: None,
            reply,
            began: Instant::now(),
        }
    }

    /// Whether its move is still to begin: it has a place among those that go on at once.
    pub(super) fn to_go(&self) -> bool {
        self.stay.is_none() && self.moving.is_none() && self.outcome.is_none()
    }

    fn set(&mut self, outcome: Answer) {
        (self.outcome, self.moving, self.since) = (Some(outcome), None, Instant::now());
    }

    /// It will not be moved, for `why`: said to whoever asked once it runs again, or if that
    /// takes long.
    fn stay(&mut self, at: &str, why: &str) {
        self.stay = Some(why.into());
        let m = format!("the orb stays on {at}: {why}");
        self.set(Err(GrpcStatus::aborted(m)));
    }

    /// Takes the move's answer, if it has come.
    fn hear(&mut self) {
        use oneshot::error::TryRecvError;
        match self.moving.as_mut().map(|rx| rx.try_recv()) {
            None | Some(Err(TryRecvError::Empty)) => {}
            Some(Ok(answer)) => self.set(answer),
            Some(Err(TryRecvError::Closed)) => self.set(Err(GrpcStatus::unknown(
                "the move failed; `orbd orb show` says where the orb is",
            ))),
        }
    }

    /// The move goes on, but waits for its target.
    pub(super) fn waits(&mut self, message: String) {
        if self.interim.replace(message).is_none() {
            self.since = Instant::now();
        }
    }

    /// The move is over, and the orb is on `at`: it may have gone back since the move said
    /// that it was done.
    fn is_on(&mut self, at: &str) {
        if at != self.to.as_str() && matches!(self.outcome, Some(Ok(_))) {
            let m = format!("the orb had moved to {}, and is on {at} again", self.to);
            self.outcome = Some(Err(GrpcStatus::aborted(m)));
        }
    }

    /// `then`: what became of the orb. `fine`: it runs.
    fn answer(&mut self, then: &str, fine: bool) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        // Kept: it tells a move that is over from one that can be cancelled.
        let (moved, outcome) = match (self.outcome.clone(), &self.interim) {
            (Some(Ok(m)), _) => (MOVED, Ok(m)),
            (Some(Err(s)), _) => (NOT_MOVED, Err(s)),
            (None, Some(m)) => (MOVING, Ok(m.clone())),
            (None, None) => (NOT_MOVED, Err(GrpcStatus::aborted("the orb was not moved"))),
        };
        let mut status = match outcome {
            Ok(m) if fine => {
                let _ = reply.send(Ok(format!("{m}{then}")));
                return;
            }
            Ok(m) => GrpcStatus::aborted(format!("{m}{then}")),
            Err(s) => GrpcStatus::new(s.code(), format!("{}{then}", s.message())),
        };
        if !fine {
            let moved = tonic::metadata::MetadataValue::from_static(moved);
            status.metadata_mut().insert(NOT_RUNNING, moved);
        }
        let _ = reply.send(Err(status));
    }

    /// Why it does not run yet, for whoever waited long enough.
    fn answer_late(&mut self) {
        let news = self.outcome.is_some() || self.interim.is_some();
        if !news || self.since.elapsed() < ANSWER_WITHIN {
            return;
        }
        let why = match &self.error {
            Some(e) => format!(" ({e})"),
            None => String::new(),
        };
        self.answer(
            &format!(
            ". It ran before and does not run again yet{why}; orbd goes on trying, and its next \
             message wakes it too"
            ),
            false,
        );
    }

    /// For operators, while no move holds the orb.
    pub(super) fn show(&self, r: &RunningRow, v: &mut pb::OrbMove) {
        let phase = match r.phase {
            Phase::Waking => Phase::Waking,
            Phase::Pausing | Phase::Moving => Phase::Pausing,
        };
        v.phase = phase.as_str().into();
        (v.from, v.to) = (r.from.clone(), r.to.clone());
        (v.bytes, v.total_bytes, v.began_unix_ms) = (0, 0, r.created_ms);
        v.last_error = self.error.clone().unwrap_or_default();
        v.next_try_unix_ms = match self.tried {
            Some(t) if self.error.is_some() => {
                unix_ms_now() + self.wait.saturating_sub(t.elapsed()).as_millis() as u64
            }
            _ => 0,
        };
    }
}

impl Core {
    /// The target would take the running orb `v`: puts it to sleep, to be moved then.
    pub(super) async fn pause_to_move(
        &mut self,
        v: Vetted,
        amp_orb_id: AmpOrbId,
        to: AgentId,
        reply: Option<MoveReply>,
    ) -> Result<()> {
        let (orb, job, now) = (v.orb, InvocationId::generate(), unix_ms_now());
        let row = RunningRow {
            orb: orb.id,
            phase: Phase::Pausing,
            from: name(&orb.location),
            to: name(&v.target),
            job: Some(job),
            created_ms: now,
            phase_ms: now,
            generation: orb.last_issued_generation,
        };
        let epoch = self.epoch;
        let backend = orb.location.backend_id().clone();
        let room = super::core::demand(&self.policy, &orb.spec.template);
        self.db
            .call(move |c| insert(c, &row, &backend, room, epoch))
            .await?;
        self.running
            .insert(orb.id, Running::new(amp_orb_id, to.clone(), reply));
        crate::crash_point!("coordinator::running::recorded");
        tracing::info!(orb = %orb.id, from = %name(&orb.location), to = %to, "putting a running orb to sleep to move it");
        let (action, by) = (
            ReqAction::Pause {
                snapshot_id: None,
                keep_running: true,
            },
            store::by_operator(orb.id),
        );
        self.queue_job(job, &orb, action, by, now, None).await
    }

    /// After a restart. Nobody waits for the moves of the last process any more.
    pub(super) async fn recover_running(&mut self) -> Result<()> {
        let epoch = self.epoch;
        let dropped = self.db.call(move |c| drop_stale(c, epoch)).await?;
        if dropped > 0 {
            tracing::warn!(
                orbs = dropped,
                "an orbd that cannot move running orbs ran in between: the orbs it found asleep on the way stay so until their next message"
            );
        }
        for r in self.db.call(|c| all(c)).await? {
            tracing::info!(orb = %r.orb, phase = r.phase.as_str(), "an orb ran before it was to be moved: it is woken again");
            let mut live = Running::new(AmpOrbId::new(String::new()), AgentId::new(r.to), None);
            live.stay = Some("the coordinator restarted".into());
            self.running.insert(r.orb, live);
            self.stays_put(r.orb).await?;
        }
        Ok(())
    }

    /// `orb` will not go to the target any more, unless it did already: no room is kept there.
    pub(super) async fn stays_put(&mut self, orb: OrbId) -> Result<()> {
        if self.running.contains_key(&orb) {
            self.db.call(move |c| keep_one(c, orb)).await?;
        }
        Ok(())
    }

    /// Whether an orb that ran is still to run on a host that is there: the hosts stay awake
    /// for it.
    pub(super) async fn running_waits(&self) -> Result<bool> {
        for id in self.running.keys().copied() {
            let orb = self.db.call(move |c| store::get_orb(c, id)).await?;
            if orb.is_some_and(|o| self.move_host(&o.location, &o).connected) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Every second.
    pub(super) async fn tick_running(&mut self) {
        for id in self.running.keys().copied().collect::<Vec<_>>() {
            self.drive_running(id).await;
        }
    }

    /// Does what is next for `orb`, if it is one that ran. Boxed: jobs lead here, and this to
    /// jobs.
    pub(super) fn drive_running(&mut self, orb: OrbId) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            while self.running.contains_key(&orb) {
                match self.step_running(orb).await {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(e) => {
                        tracing::error!(%orb, error = %format!("{e:#}"), "an orb that was to be moved cannot go on");
                        return;
                    }
                }
            }
        })
    }

    /// True if there may be more to do at once.
    async fn step_running(&mut self, id: OrbId) -> Result<bool> {
        let (row, orb, tomb, busy, holds, job, last) = self
            .db
            .call(move |c| {
                let row = get(c, id)?;
                let job = row.as_ref().and_then(|r| r.job);
                let orb = store::get_orb(c, id)?;
                let queued = match &orb {
                    Some(o) => {
                        let i = &o.identity;
                        store::queued_for(c, i.amp_endpoint.as_str(), i.amp_orb_id.as_str())?
                    }
                    None => Vec::new(),
                };
                Ok((
                    row,
                    orb,
                    store::is_tombstoned(c, id)?,
                    store::open_command(c, id)?.is_some() || !queued.is_empty(),
                    super::moves::holding_move(c, id)?.is_some(),
                    match job {
                        Some(j) => store::get_request(c, j)?.and_then(|r| r.result),
                        None => None,
                    },
                    store::orb_commands(c, id, 1)?.pop(),
                ))
            })
            .await?;
        let Some(live) = self.running.get_mut(&id) else {
            return Ok(false);
        };
        live.hear();
        let Some(row) = row else {
            // Another job took over. The move, if one goes on, has yet to say how it went, and
            // then the job.
            if live.moving.is_none() && live.outcome.is_none() {
                live.set(Err(GrpcStatus::aborted("the orb was not moved")));
            }
            let over = live.outcome.is_some() && (!busy || live.reply.is_none());
            let late = live.outcome.is_some() || live.interim.is_some();
            if over || late && live.since.elapsed() >= ANSWER_WITHIN {
                let (then, runs) = match orb.filter(|_| !tomb) {
                    _ if busy => (" and is not done yet".into(), false),
                    None => (", and it was deleted".into(), false),
                    Some(o) => {
                        let at = name(&o.location);
                        live.is_on(&at);
                        match &o.observation.state {
                            OrbState::Known {
                                state: StableOrbState::Running,
                            } => (format!(", and it runs on {at}"), true),
                            s => (format!(", and it is {} on {at}", state_label(s)), false),
                        }
                    }
                };
                let then = format!("; another job for it came first{then}");
                if !over {
                    live.answer(&then, runs);
                } else if let Some(mut live) = self.running.remove(&id) {
                    self.show_moves().await;
                    live.answer(&then, runs);
                }
            }
            return Ok(false);
        };
        let Some(orb) = orb.filter(|_| !tomb) else {
            return self.end_running(&row, "; it was deleted", false).await;
        };
        if row.generation != orb.last_issued_generation {
            return self.outdated(id).await;
        }
        let checking = self
            .moves
            .values()
            .any(|l| l.checking && l.amp_orb_id == live.amp_orb_id);
        let failed = job.filter(|r| r.status != Status::Succeeded);
        if busy || holds || checking {
            live.answer_late();
            // Its host went away while it put the orb to sleep, and says how that went when it
            // is back. It is too late to move it then.
            if let (Phase::Pausing, None, Some(f)) = (row.phase, &live.stay, failed) {
                let why = format!("it was not put to sleep in time ({})", f.message);
                live.stay(&name(&orb.location), &why);
                self.stays_put(id).await?;
            }
            return Ok(false);
        }
        live.is_on(&name(&orb.location));
        match (&orb.observation.state, row.phase) {
            (
                OrbState::Known {
                    state: StableOrbState::Running,
                },
                phase,
            ) => {
                if phase == Phase::Pausing {
                    let why = failed.map_or("it is running".into(), |f| f.message);
                    let m = format!("it could not be put to sleep: {why}");
                    live.set(Err(GrpcStatus::aborted(m)));
                }
                let mut then = match live.outcome {
                    Some(Ok(_)) if phase == Phase::Waking => format!(
                        "; it runs there again, {} s after it was put to sleep",
                        unix_ms_now().saturating_sub(row.created_ms) / 1000
                    ),
                    _ => format!("; it runs on {}", name(&orb.location)),
                };
                // Of the command: its outcome may have come after the job was given up.
                if let Some(CmdHistory {
                    action: Action::Resume,
                    outcome: Some(o),
                    ..
                }) = last
                    && let Ok(ActionResult::Spawned {
                        warning: Some(w), ..
                    }) = o.result
                {
                    then += &format!(". But {}", plain(&w));
                }
                self.end_running(&row, &then, true).await
            }
            (
                OrbState::Known {
                    state: StableOrbState::Sleeping { .. },
                },
                Phase::Pausing,
            ) if live.stay.is_none() => {
                let (amp, to) = (live.amp_orb_id.clone(), live.to.clone());
                let (reply, answer) = oneshot::channel();
                self.db
                    .call(move |c| enter(c, id, Phase::Moving, None))
                    .await?;
                crate::crash_point!("coordinator::running::paused");
                live.moving = Some(answer);
                let how = How {
                    paused: true,
                    ..How::default()
                };
                self.start_move(amp, to, how, reply).await?;
                Ok(true)
            }
            (
                OrbState::Known {
                    state: StableOrbState::Sleeping { .. },
                },
                Phase::Pausing | Phase::Moving,
            ) => {
                let at = name(&orb.location);
                if live.outcome.is_none() {
                    let why = live.stay.take();
                    live.stay(&at, why.as_deref().unwrap_or("the move did not begin"));
                }
                self.db
                    .call(move |c| enter(c, id, Phase::Waking, Some(&at)))
                    .await?;
                crate::crash_point!("coordinator::running::waking");
                Ok(true)
            }
            (
                OrbState::Known {
                    state: StableOrbState::Sleeping { .. },
                },
                Phase::Waking,
            ) => self.wake_running(&row, &orb, failed).await,
            // Its memory is gone, or it is not known what became of it.
            (state, _) => {
                let label = state_label(state);
                let why = failed.map(|f| format!(" ({})", f.message));
                tracing::error!(orb = %id, state = %label, why = ?why, "an orb that ran before it was to be moved cannot go on");
                metrics::counter!("orbd_running_moves_total", "result" => "not_woken").increment(1);
                let next = match state {
                    OrbState::Known { .. } => {
                        "its processes are lost, and its next message starts it"
                    }
                    OrbState::Faulted { .. } => "`orbd orb show` says why",
                };
                let then = format!(
                    ". It is {label} on {}{}: {next}",
                    name(&orb.location),
                    why.unwrap_or_default()
                );
                self.end_running(&row, &then, false).await
            }
        }
    }

    /// Queues the job that wakes it, when that is due.
    async fn wake_running(
        &mut self,
        row: &RunningRow,
        orb: &OrbRecord,
        failed: Option<StoredResult>,
    ) -> Result<bool> {
        let (at, host) = (name(&orb.location), self.move_host(&orb.location, orb));
        let (id, held) = (orb.id, self.hosts_held());
        // Unless a move is left by which it may go back to where it was.
        if host.removed
            && self
                .db
                .call(move |c| Ok(super::moves::moves_of(c, id)?.is_empty()))
                .await?
        {
            tracing::error!(orb = %id, host = %at, "an orb that ran before it was to be moved was on a host that was removed");
            metrics::counter!("orbd_running_moves_total", "result" => "not_woken").increment(1);
            let then =
                format!(". It was asleep on {at}, which was removed: no job for it works any more");
            return self.end_running(row, &then, false).await;
        }
        let Some(live) = self.running.get_mut(&orb.id) else {
            return Ok(false);
        };
        let code = |r: &StoredResult| Some(r.outcome.as_ref()?.result.as_ref().err()?.code);
        let hopeless = matches!(
            failed.as_ref().and_then(code),
            Some(FailureCode::CheckpointIncompatible | FailureCode::UnsupportedCapability)
        );
        if failed.as_ref().and_then(code) == Some(FailureCode::StaleGeneration) {
            return self.outdated(orb.id).await;
        }
        if let Some(f) = failed {
            live.error = Some(f.message);
        }
        if host.connected && !host.support.as_ref().is_some_and(|s| s.resume) {
            live.error = Some(format!("{at} runs an orbd that cannot wake it"));
        } else if !host.connected {
            live.error = Some(format!("{at} is not connected"));
        }
        let able = host.connected && host.support.as_ref().is_some_and(|s| s.resume);
        if !host.connected {
            (live.tried, live.wait) = (None, RETRY);
        }
        let waited = Duration::from_millis(unix_ms_now().saturating_sub(row.phase_ms));
        let tried = host.connected && !held && (live.tried.is_some() || !able);
        let late = tried && waited.min(live.began.elapsed()) > give_up();
        // Over restarts, but each gives the host time to connect.
        let gone = !host.connected && waited > absent() && live.began.elapsed() > give_up();
        if hopeless || late || gone {
            let why = live.error.clone().unwrap_or_default();
            tracing::error!(orb = %orb.id, host = %at, error = %why, "an orb that ran before it was to be moved could not be woken");
            metrics::counter!("orbd_running_moves_total", "result" => "not_woken").increment(1);
            let next = match hopeless {
                // Every wake there fails like this one.
                true => {
                    "it is asleep there with its memory, and its messages fail too, until it is \
                     moved to an agent that can load that (`orbd orb move`)"
                }
                false => "its next message wakes it",
            };
            let then = format!(". It ran before and could not be woken on {at} ({why}): {next}");
            return self.end_running(row, &then, false).await;
        }
        live.answer_late();
        if !able || held || live.tried.is_some_and(|t| t.elapsed() < live.wait) {
            return Ok(false);
        }
        if live.tried.replace(Instant::now()).is_some() {
            live.wait = (live.wait * 2).min(RETRY_MAX);
        }
        let job = InvocationId::generate();
        self.db.call(move |c| set_job(c, id, job)).await?;
        let by = store::by_operator(id);
        self.queue_job(job, orb, ReqAction::Resume, by, unix_ms_now(), None)
            .await?;
        crate::crash_point!("coordinator::running::queued");
        Ok(true)
    }

    /// Its agent took other commands for the orb since: this database was put back. What they
    /// left it as is as it should be.
    async fn outdated(&mut self, id: OrbId) -> Result<bool> {
        tracing::warn!(orb = %id, "an orb that ran before it was to be moved has had other commands since: it is not woken");
        self.db.call(move |c| delete(c, id)).await?;
        Ok(true)
    }

    /// The orb runs, or never will by this (see [`Running::answer`]).
    async fn end_running(&mut self, row: &RunningRow, then: &str, fine: bool) -> Result<bool> {
        let id = row.orb;
        self.db.call(move |c| delete(c, id)).await?;
        if let Some(mut live) = self.running.remove(&id) {
            tracing::info!(orb = %id, outcome = ?live.outcome.as_ref().map(|o| o.is_ok()), "the move of a running orb is over{then}");
            self.show_moves().await;
            live.answer(then, fine);
        }
        Ok(false)
    }

    /// `orbd orb move --cancel` before the move itself has begun, or once it is over and the
    /// orb is to be woken (unless `!waking`): what to say.
    pub(super) async fn cancel_running(
        &mut self,
        orb: &OrbRecord,
        waking: bool,
    ) -> Result<Option<Answer>> {
        let from = name(&orb.location);
        let Some(live) = self.running.get_mut(&orb.id) else {
            return Ok(None);
        };
        if live.stay.is_some() || live.outcome.is_some() {
            return match waking {
                true => self.leave_asleep(orb).await,
                false => Ok(None),
            };
        }
        live.stay(&from, "an operator cancelled the move");
        let amp = live.amp_orb_id.clone();
        self.end_check(&amp, GrpcStatus::aborted("an operator cancelled the move"));
        self.stays_put(orb.id).await?;
        Ok(Some(Ok(format!(
            "cancelled; the orb stays on {from} and runs on"
        ))))
    }

    /// An operator does not want an orb woken any more that was moved, or was not.
    async fn leave_asleep(&mut self, orb: &OrbRecord) -> Result<Option<Answer>> {
        let (id, i) = (orb.id, orb.identity.clone());
        let (row, busy) = self
            .db
            .call(move |c| {
                let (ep, amp) = (i.amp_endpoint.as_str(), i.amp_orb_id.as_str());
                let queued = !store::queued_for(c, ep, amp)?.is_empty();
                Ok((get(c, id)?, store::open_command(c, id)?.is_some() || queued))
            })
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let at = name(&orb.location);
        if busy || row.phase != Phase::Waking {
            return Ok(Some(Err(GrpcStatus::failed_precondition(format!(
                "the move is over, and the orb is being woken on {at} right now (`orbd orb show`)"
            )))));
        }
        let then = format!(
            ". It ran before, and an operator gave up waking it: it stays asleep on {at} until its \
             next message"
        );
        self.end_running(&row, &then, false).await?;
        Ok(Some(Ok(format!(
            "the orb is not woken any more: it stays asleep on {at}, with its memory, until its \
             next message"
        ))))
    }

    /// Whether the orb is only still to be woken: its move is over.
    pub(super) fn only_to_wake(&self, orb: OrbId) -> bool {
        self.running
            .get(&orb)
            .is_some_and(|l| l.outcome.is_some() || l.stay.is_some())
    }

    /// Someone else's pause `job` found the orb asleep: it is not woken after its move.
    pub(super) async fn let_sleep(&mut self, orb: OrbId, job: InvocationId) -> Result<()> {
        self.db.call(move |c| superseded(c, orb, job)).await
    }
}

// --- store ---------------------------------------------------------------------------

const COLS: &str = "orb_id, phase, from_pool, to_pool, job, created_ms, phase_ms, generation";

fn row(r: &Row) -> rusqlite::Result<RunningRow> {
    let bad = |i: usize, e: String| {
        rusqlite::Error::FromSqlConversionFailure(i, rusqlite::types::Type::Text, e.into())
    };
    let phase: String = r.get(1)?;
    Ok(RunningRow {
        orb: OrbId::parse(&r.get::<_, String>(0)?).map_err(|e| bad(0, e.to_string()))?,
        phase: PHASES
            .iter()
            .find(|(_, n)| *n == phase)
            .ok_or_else(|| bad(1, format!("phase {phase}")))?
            .0,
        from: r.get(2)?,
        to: r.get(3)?,
        job: InvocationId::parse(&r.get::<_, String>(4)?).ok(),
        created_ms: r.get::<_, i64>(5)? as u64,
        phase_ms: r.get::<_, i64>(6)? as u64,
        generation: r.get::<_, i64>(7)? as u64,
    })
}

pub(super) fn all(c: &Connection) -> Result<Vec<RunningRow>> {
    let mut st = c.prepare_cached(&format!("SELECT {COLS} FROM running_moves"))?;
    Ok(st.query_map([], row)?.collect::<rusqlite::Result<_>>()?)
}

fn get(c: &Connection, orb: OrbId) -> Result<Option<RunningRow>> {
    let sql = format!("SELECT {COLS} FROM running_moves WHERE orb_id = ?1");
    Ok(c.query_row(&sql, [orb.to_string()], row).optional()?)
}

fn insert(
    c: &Connection,
    r: &RunningRow,
    backend: &BackendId,
    room: Resources,
    epoch: u64,
) -> Result<()> {
    c.execute(
        "INSERT INTO running_moves(orb_id, phase, backend_id, from_pool, to_pool, vcpus,
            memory_bytes, disk_bytes, job, created_ms, phase_ms, generation, epoch)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            r.orb.to_string(),
            r.phase.as_str(),
            backend.as_str(),
            r.from,
            r.to,
            room.vcpus as i64,
            room.memory_bytes as i64,
            room.disk_bytes as i64,
            r.job.map(|j| j.to_string()).unwrap_or_default(),
            r.created_ms as i64,
            r.phase_ms as i64,
            r.generation as i64,
            epoch as i64,
        ],
    )?;
    Ok(())
}

/// Drops the rows that an orbd without this table was started over. It wakes no orb for them,
/// and a pause of Amp's, which finds the orb asleep, leaves no trace.
fn drop_stale(c: &Connection, epoch: u64) -> Result<usize> {
    Ok(c.execute(
        "DELETE FROM running_moves WHERE epoch <> ?1",
        [epoch as i64],
    )?)
}

/// Room is kept only where the orb is, unless it is on its way for good.
fn keep_one(c: &Connection, orb: OrbId) -> Result<()> {
    let committed = super::moves::holding_move(c, orb)?
        .is_some_and(|m| m.phase == super::moves::Phase::Committed);
    if let Some(o) = store::get_orb(c, orb)?.filter(|_| !committed) {
        c.execute(
            "UPDATE running_moves SET from_pool = ?2, to_pool = ?2 WHERE orb_id = ?1",
            params![orb.to_string(), name(&o.location)],
        )?;
    }
    Ok(())
}

/// `at`: room is kept there only from now on.
fn enter(c: &Connection, orb: OrbId, phase: Phase, at: Option<&str>) -> Result<()> {
    c.execute(
        "UPDATE running_moves SET phase = ?2, phase_ms = ?3, job = '',
            from_pool = COALESCE(?4, from_pool), to_pool = COALESCE(?4, to_pool)
         WHERE orb_id = ?1",
        params![orb.to_string(), phase.as_str(), unix_ms_now() as i64, at],
    )?;
    Ok(())
}

fn set_job(c: &Connection, orb: OrbId, job: InvocationId) -> Result<()> {
    c.execute(
        "UPDATE running_moves SET job = ?2 WHERE orb_id = ?1",
        params![orb.to_string(), job.to_string()],
    )?;
    Ok(())
}

fn delete(c: &Connection, orb: OrbId) -> Result<()> {
    c.execute(
        "DELETE FROM running_moves WHERE orb_id = ?1",
        [orb.to_string()],
    )?;
    Ok(())
}

/// `job` gives the orb its command `generation`.
pub(super) fn commanded(
    c: &Connection,
    orb: OrbId,
    job: InvocationId,
    generation: u64,
) -> Result<()> {
    superseded(c, orb, job)?;
    c.execute(
        "UPDATE running_moves SET generation = ?2 WHERE orb_id = ?1",
        params![orb.to_string(), generation as i64],
    )?;
    Ok(())
}

/// `job` is about to decide what the orb does: unless it is the move's own, that is over.
fn superseded(c: &Connection, orb: OrbId, job: InvocationId) -> Result<()> {
    c.execute(
        "DELETE FROM running_moves WHERE orb_id = ?1 AND job <> ?2",
        params![orb.to_string(), job.to_string()],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::db::test_connection;

    /// Room to run the orb is kept on both hosts from the start to the end, and never twice.
    #[test]
    fn room_is_kept_once_on_each_host() {
        let c = test_connection();
        c.pragma_update(None, "foreign_keys", "OFF").unwrap();
        let (orb, job) = (OrbId::generate(), InvocationId::generate());
        let room = Resources {
            vcpus: 2,
            memory_bytes: 8 * GIB,
            disk_bytes: 9 * GIB,
        };
        let row = RunningRow {
            orb,
            phase: Phase::Pausing,
            from: "a".into(),
            to: "b".into(),
            job: Some(job),
            created_ms: 1,
            phase_ms: 1,
            generation: 1,
        };
        let reserved = |pool: &str, kind: &str| {
            let size = if kind == "running" {
                room
            } else {
                Resources::default()
            };
            c.execute(
                "INSERT OR REPLACE INTO reservations VALUES (?1, 'fleet', ?2, ?3, ?4, ?5, ?6)",
                params![
                    orb.to_string(),
                    pool,
                    size.vcpus as i64,
                    size.memory_bytes as i64,
                    size.disk_bytes as i64,
                    kind
                ],
            )
            .unwrap();
        };
        // What a pool holds for others to see, how many run there and how many it has.
        let held = |pool: &str| {
            let u = store::pool_used(&c, "fleet", pool, None).unwrap();
            assert!(u.held == room || u.held == Resources::default(), "{u:?}");
            (u.held == room, u.running, u.orbs)
        };
        reserved("a", "running");
        insert(&c, &row, &BackendId::new("fleet"), room, 1).unwrap();
        assert_eq!((held("a"), held("b")), ((true, 1, 1), (true, 0, 0)));
        reserved("a", "stopped");
        enter(&c, orb, Phase::Moving, None).unwrap();
        assert_eq!((held("a"), held("b")), ((true, 0, 1), (true, 0, 0)));
        reserved("b", "stopped");
        assert_eq!((held("a"), held("b")), ((true, 0, 0), (true, 0, 1)));
        enter(&c, orb, Phase::Waking, Some("b")).unwrap();
        assert_eq!((held("a"), held("b")), ((false, 0, 0), (true, 0, 1)));
        // Not against itself.
        let own = store::pool_used(&c, "fleet", "b", Some(orb)).unwrap();
        assert_eq!(own.held, Resources::default());
        set_job(&c, orb, job).unwrap();
        reserved("b", "running");
        assert_eq!(held("b"), (true, 1, 1));
        assert_eq!(store::pools(&c, "fleet").unwrap().len(), 1);

        superseded(&c, orb, job).unwrap();
        assert!(get(&c, orb).unwrap().is_some(), "its own job");
        superseded(&c, orb, InvocationId::generate()).unwrap();
        assert!(get(&c, orb).unwrap().is_none());
    }
}
