//! Moving an orb by itself when its host has no room to wake it (`auto_move:`).
//!
//! It starts with a spawn of an orb that sleeps or is stopped, which admission refuses for
//! want of memory, vCPUs or disk on the orb's host, or which its agent refused for that a
//! moment ago. The job then stays queued while the orb moves, by [`Core::start_move`] and
//! with everything that promises, to a host with room, and wakes there. Nothing here changes
//! where an orb is, or uses what only an operator may ask for (`--force`, `--old-copy`).
//!
//! * A move costs a copy, so it is not made for room that is about to be free: a pause or
//!   delete under way on the host that makes enough of it is waited for ([`SETTLE`]), and a
//!   copy is given up once the host has room again.
//! * The job waits only as long as it can still wake the orb after the copy. If the copy will
//!   take longer, the job is refused, saying so, and the copy goes on without it: the next
//!   message finds the orb where it can run. Giving the copy up with the job would start it
//!   again with every message, and never end it.
//! * Memory is left behind only with `always`.
//! * The room the orb needs is held on its new host, from the choice of that host until the
//!   orb wakes there ([`Core::pool_used`] counts it), so two orbs are not sent after the same
//!   room. A host that keeps the room for its own orbs' wakes is preferred, as for new orbs.
//! * At most [`AT_ONCE`] at a time; not again within [`COOLDOWN`] of the last move of the
//!   orb, nor to a host where one just failed.
//!
//! What is here is not durable. After a restart the job is still queued, the unfinished move
//! is settled as any other, and all of this begins again.

use super::core::{Core, Msg, Step, describe, gib, plus, room_score};
use super::moves::{MAX_MOVES, MoveRow, name};
use super::store::{self, CreatePlan};
use super::types::*;
use crate::backend::{Availability, ComputeBackend, PlacementCandidate, PlacementRequest};
use crate::config::coordinator::AutoMove;
use crate::model::*;
use anyhow::Result;
use orbd_proto::control::v1 as pb;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Moves for want of room at once. Fewer than [`MAX_MOVES`]: they share the network, a job
/// waits for each, and an operator's still find a place.
const AT_ONCE: usize = 2;
/// How long a job waits for its turn.
const TURN: Duration = Duration::from_secs(60);
/// How long a job waits for a pause or delete that is making room on its host.
const SETTLE: Duration = Duration::from_secs(30);
/// What is left of a job's time for the wake itself after the copy.
const WAKE: Duration = Duration::from_secs(45);
/// How long an orb moved by itself stays, whatever room there is; and how long a host where
/// that failed is left out for it.
const COOLDOWN: Duration = Duration::from_secs(600);
/// Moves of one orb begun per [`COOLDOWN`], however they ended.
const BEGUN: usize = 3;
/// A move that fails this soon has cost little, and what stopped it may be over in a moment:
/// the host is tried once more, after [`AGAIN`].
const QUICK: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_secs(3);
/// How long the word of an orb's agent counts that it has no room for it, though the
/// coordinator finds some: longer than whoever got that answer takes to try again.
const REFUSED: Duration = Duration::from_secs(300);
/// How long the room is kept on the new host for an orb that no job wakes yet.
const KEPT: Duration = Duration::from_secs(120);
/// A copy expected to take longer than this is left to an operator.
const LONGEST: Duration = Duration::from_secs(1800);
/// Bytes on disk moved per second, all steps included, as long as nothing was measured. An
/// agent sends at most 80 MiB/s by default, compressed.
const RATE: f64 = (64 * MIB) as f64;
/// Smaller ones say more about the steps around the copy than about the network.
const MEASURED: u64 = 256 * MIB;
/// How often a waiting job hears how far the copy is.
const TELL_EVERY: Duration = Duration::from_secs(15);
/// How long operators are shown a move that ended.
const SHOWN: Duration = Duration::from_secs(24 * 3600);

/// The last automatic move of each orb, for operators.
pub type Views = Arc<std::sync::Mutex<HashMap<OrbId, pb::AutoMove>>>;

type Refusal = CommandFailure;

#[derive(Default)]
pub(super) struct AutoMoves {
    when: AutoMove,
    exclude: HashSet<AgentId>,
    /// Under way, from the choice of the host until [`Msg::AutoMoved`].
    runs: HashMap<OrbId, Run>,
    holds: HashMap<OrbId, Hold>,
    wants: HashMap<InvocationId, Want>,
    past: HashMap<OrbId, Vec<Past>>,
    /// Orbs whose agent had no room for them though the coordinator found some.
    refused: HashMap<OrbId, (Location, Instant, Refusal)>,
    /// Bytes per second between two hosts, and between any.
    rates: HashMap<(Location, Location), f64>,
    rate: Option<f64>,
    views: Views,
}

struct Run {
    from: Location,
    to: Location,
    bytes: u64,
    since: Instant,
    /// The orb's agent had no room for it though the coordinator finds some: that holds for
    /// as long as the copy takes.
    refused: Option<Refusal>,
    /// Why it was given up, other than for something its hosts did.
    cancelled: Option<End>,
}

/// Room kept on a host for an orb on its way there.
struct Hold {
    at: Location,
    room: Resources,
    /// None while the orb moves.
    until: Option<Instant>,
}

/// A job that found no room on its orb's host.
struct Want {
    since: Instant,
    told: Option<Instant>,
    /// Whether it can wait for the copy has been judged.
    waits: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Moved,
    Failed,
    /// The orb's host had room again, or another job came.
    Unneeded,
    Operator,
}

struct Past {
    to: Location,
    begun: Instant,
    /// When and how it ended.
    end: Option<(Instant, End)>,
}

fn for_room(code: FailureCode) -> bool {
    matches!(
        code,
        FailureCode::InsufficientMemory
            | FailureCode::InsufficientDisk
            | FailureCode::QuotaExceeded
    )
}

fn at_rest(orb: &OrbRecord) -> bool {
    matches!(
        orb.observation.state,
        OrbState::Known {
            state: StableOrbState::Sleeping { .. } | StableOrbState::DiskOnlyStopped { .. }
        }
    )
}

fn agent(l: &Location) -> Option<&AgentId> {
    match l {
        Location::Fleet { agent_id, .. } => Some(agent_id),
        Location::External { .. } => None,
    }
}

/// "40 s", "7 min".
fn about(d: Duration) -> String {
    match d.as_secs() {
        s @ 0..90 => format!("{} s", s.max(1)),
        s => format!("{} min", s.div_ceil(60)),
    }
}

fn left(head: &Req) -> Duration {
    Duration::from_millis(head.work_deadline_ms.saturating_sub(unix_ms_now()))
}

impl AutoMoves {
    pub fn new(when: AutoMove, exclude: Vec<AgentId>) -> Self {
        if when != AutoMove::Never {
            tracing::info!(?when, ?exclude, "orbs move by themselves for want of room");
        }
        Self {
            when,
            exclude: exclude.into_iter().collect(),
            ..Self::default()
        }
    }

    pub fn views(&self) -> Views {
        self.views.clone()
    }

    fn view(&self, orb: OrbId, f: impl FnOnce(&mut pb::AutoMove)) {
        let mut v = self.views.lock().unwrap_or_else(|e| e.into_inner());
        let old = unix_ms_now().saturating_sub(SHOWN.as_millis() as u64);
        v.retain(|id, m| *id == orb || m.state == "moving" || m.began_unix_ms > old);
        f(v.entry(orb).or_default());
    }

    /// What is kept at `at` for orbs on their way there, other than `except`.
    pub fn held(&self, at: &Location, except: Option<OrbId>) -> Resources {
        self.holds
            .iter()
            .filter(|(id, h)| h.at == *at && Some(**id) != except)
            .filter(|(_, h)| h.until.is_none_or(|t| Instant::now() < t))
            .fold(Resources::default(), |sum, (_, h)| plus(sum, h.room))
    }

    /// The orb gets a command: from now on its reservation counts, and a host that is still
    /// being asked whether it would take it need not.
    pub fn used(&mut self, orb: OrbId) {
        self.holds.remove(&orb);
        self.cancelled(orb, false);
    }

    /// A move of `orb` is given up, for no fault of its hosts.
    pub fn cancelled(&mut self, orb: OrbId, by_operator: bool) {
        if let Some(r) = self.runs.get_mut(&orb) {
            r.cancelled = Some(match by_operator {
                true => End::Operator,
                false => End::Unneeded,
            });
        }
    }

    /// Notes whether the agent of `orb` had no room for it: the coordinator, which sent the
    /// spawn, found that it had.
    pub fn spawn_ended(&mut self, cmd: &CmdRow, orb: &OrbRecord, outcome: &CommandOutcome) {
        if cmd.action != Action::Spawn || self.when == AutoMove::Never {
            return;
        }
        self.refused.retain(|_, (_, at, _)| at.elapsed() < REFUSED);
        match &outcome.result {
            Err(f) if for_room(f.code) => {
                let refused = (orb.location.clone(), Instant::now(), f.clone());
                self.refused.insert(orb.id, refused);
            }
            _ => {
                self.refused.remove(&orb.id);
            }
        }
    }

    fn refused_by_agent(&self, orb: &OrbRecord) -> Option<Refusal> {
        self.refused
            .get(&orb.id)
            .filter(|(l, at, _)| *l == orb.location && at.elapsed() < REFUSED)
            .map(|(_, _, r)| r.clone())
    }

    /// How long moving `bytes` takes from its start to its commit, next to `others`.
    fn takes(&self, from: &Location, to: &Location, bytes: u64, others: usize) -> Duration {
        // Feature `failpoints`: how many seconds it is expected to take.
        fail::fail_point!("coordinator::auto_move::takes", |s| Duration::from_secs(
            s.and_then(|s| s.parse().ok()).unwrap_or(0)
        ));
        let measured = self.rates.get(&(from.clone(), to.clone())).copied();
        let rate = measured.or(self.rate).unwrap_or(RATE).max(1.0);
        Duration::from_secs_f64(bytes as f64 * (others + 1) as f64 / rate)
    }

    fn measure(&mut self, r: &Run) {
        if r.bytes < MEASURED {
            return;
        }
        let new = r.bytes as f64 / r.since.elapsed().as_secs_f64().max(0.1);
        let mix = |old: f64| (old + new) / 2.0;
        self.rate = Some(self.rate.map_or(new, mix));
        self.rates
            .entry((r.from.clone(), r.to.clone()))
            .and_modify(|old| *old = mix(*old))
            .or_insert(new);
    }

    /// Why `orb` is not moved by itself now, for what happened to it lately.
    fn stays(&mut self, orb: OrbId) -> Option<String> {
        let past = self.past.get_mut(&orb)?;
        past.retain(|p| p.begun.elapsed() < COOLDOWN || p.recent());
        let ended = |e: End| past.iter().rev().find(|p| p.ended(e));
        if let Some(p) = ended(End::Moved) {
            let ago = p.end.map_or(Duration::ZERO, |(t, _)| t.elapsed());
            return Some(format!("it was moved by itself {} ago", about(ago)));
        }
        if ended(End::Operator).is_some() {
            return Some("an operator cancelled its last move".into());
        }
        let begun = past.iter().filter(|p| p.begun.elapsed() < COOLDOWN).count();
        (begun >= BEGUN).then(|| format!("{begun} moves of it were given up lately"))
    }

    /// Whether `at` is left out for `orb`, as moves there failed lately.
    fn failed_at(&self, orb: OrbId, at: &Location) -> bool {
        let past = self.past.get(&orb).into_iter().flatten();
        let mut failed = past.filter(|p| p.to == *at && p.ended(End::Failed));
        match (failed.next(), failed.next()) {
            (Some(one), None) => !one.quick(),
            (first, _) => first.is_some(),
        }
    }

    /// Whether the last move of `orb` just failed, and so soon that its host may be tried
    /// again in a moment.
    fn just_failed(&self, orb: OrbId) -> bool {
        let last = self.past.get(&orb).and_then(|p| p.last());
        last.is_some_and(|p| {
            p.ended(End::Failed)
                && p.end.is_some_and(|(t, _)| t.elapsed() < AGAIN)
                && !self.failed_at(orb, &p.to)
        })
    }
}

impl Past {
    fn recent(&self) -> bool {
        self.end.is_none_or(|(t, _)| t.elapsed() < COOLDOWN)
    }

    fn quick(&self) -> bool {
        self.end.is_some_and(|(t, _)| t - self.begun < QUICK)
    }

    fn ended(&self, how: End) -> bool {
        self.recent() && self.end.is_some_and(|(_, e)| e == how)
    }
}

/// A host an orb could move to.
struct Choice {
    to: Location,
    bytes: u64,
    room: Resources,
    /// Its processes survive, it leaves the host's own orbs room to wake, and what is left.
    rank: (bool, bool, u64),
}

struct NoHost {
    why: String,
    /// One of them only has to throw away what it got of the orb before.
    soon: bool,
}

impl Core {
    async fn host_of(
        &self,
        orb: &OrbRecord,
        at: &Location,
    ) -> Option<(Arc<dyn ComputeBackend>, PlacementCandidate)> {
        let backend = self.backend_of(at)?;
        let request = PlacementRequest {
            target: orb.spec.template.target.clone(),
            resources: orb.spec.template.resources,
            existing: Some(at.clone()),
            project_snapshot: None,
        };
        let cands = self.candidates(&backend, request).await?;
        let there =
            |c: &PlacementCandidate| c.location == *at && c.availability == Availability::Available;
        let cand = cands.into_iter().find(there)?;
        Some((backend, cand))
    }

    /// `planned`: what became of a spawn of `orb` on its host. None if the job waits for the
    /// orb to move, or for room; otherwise what the job does, a refusal saying why the orb was
    /// not moved.
    pub(super) async fn move_for_room(
        &mut self,
        head: &Req,
        orb: &OrbRecord,
        planned: std::result::Result<CreatePlan, Refusal>,
    ) -> Result<Option<std::result::Result<CreatePlan, Refusal>>> {
        if self.auto.when == AutoMove::Never || !at_rest(orb) {
            return Ok(Some(planned));
        }
        let refusal = match &planned {
            Err(r) if for_room(r.code) => r.clone(),
            Err(_) => return Ok(Some(planned)),
            Ok(_) => match self.auto.refused_by_agent(orb) {
                Some(r) => r,
                None => {
                    self.auto.wants.remove(&head.invocation_id);
                    return Ok(Some(planned));
                }
            },
        };
        let why = match self.seek_room(head, orb, &refusal).await? {
            None => return Ok(None),
            Some(why) => why,
        };
        self.auto.wants.remove(&head.invocation_id);
        // The agent may have room by now: it is asked again.
        Ok(Some(planned.map_err(|mut r| {
            metrics::counter!("orbd_auto_moves_total", "result" => "not_moved").increment(1);
            r.message = format!(
                "{}. The orb was not moved to another host: {why}",
                r.message
            );
            r
        })))
    }

    /// Has the job `head` wait (None), for the orb to move or for room; or why it does not.
    async fn seek_room(
        &mut self,
        head: &Req,
        orb: &OrbRecord,
        refusal: &Refusal,
    ) -> Result<Option<String>> {
        // The new host is asked whether it takes the orb.
        if self.auto.runs.contains_key(&orb.id) {
            return Ok(None);
        }
        let from = name(&orb.location);
        if agent(&orb.location).is_none_or(|a| self.auto.exclude.contains(a)) {
            return Ok(Some(format!("{from} is left out (auto_move_exclude)")));
        }
        if let Some(why) = self.auto.stays(orb.id) {
            return Ok(Some(why));
        }
        let want = |since| Want {
            since,
            told: None,
            waits: false,
        };
        self.auto
            .wants
            .retain(|_, w| w.since.elapsed() < JobBudget::STANDARD.dispatch);
        let inv = head.invocation_id;
        let wants = &mut self.auto.wants;
        let waited = wants
            .entry(inv)
            .or_insert_with(|| want(Instant::now()))
            .since
            .elapsed();
        let can_wait = left(head) > WAKE;
        if waited < SETTLE && can_wait && self.room_soon(orb).await? {
            let what = format!("{from} has no room for the orb yet: waiting for a pause there");
            self.tell_job(inv, what);
            return Ok(None);
        }
        if self.auto.runs.len() >= AT_ONCE || self.moves_in_flight() >= MAX_MOVES {
            if waited < TURN && can_wait {
                let what = format!("{from} has no room for the orb: waiting for other moves");
                self.tell_job(inv, what);
                return Ok(None);
            }
            return Ok(Some("other orbs are being moved: try again later".into()));
        }
        if can_wait && self.auto.just_failed(orb.id) {
            return Ok(None);
        }
        let c = match self.choose_host(orb).await? {
            Ok(c) => c,
            Err(no) if no.soon && waited < SETTLE && can_wait => return Ok(None),
            Err(no) => return Ok(Some(no.why)),
        };
        let Some(to) = agent(&c.to).cloned() else {
            return Ok(Some("no other agent runs it".into()));
        };
        let takes = self
            .auto
            .takes(&orb.location, &c.to, c.bytes, self.moves_in_flight());
        if takes > LONGEST {
            return Ok(Some(format!(
                "copying its {} to {to} would take about {}",
                gib(c.bytes),
                about(takes)
            )));
        }
        tracing::info!(orb = %orb.id, amp_orb_id = %orb.identity.amp_orb_id, %from, %to, bytes = c.bytes, takes_secs = takes.as_secs(), reason = %refusal.message, "no room to wake an orb on its host: moving it");
        metrics::counter!("orbd_auto_moves_total", "result" => "begun").increment(1);
        self.auto.view(orb.id, |v| {
            *v = pb::AutoMove {
                from: from.clone(),
                to: to.to_string(),
                reason: refusal.message.clone(),
                began_unix_ms: unix_ms_now(),
                state: "moving".into(),
                error: String::new(),
            }
        });
        let run = Run {
            from: orb.location.clone(),
            to: c.to.clone(),
            bytes: c.bytes,
            since: Instant::now(),
            refused: self.auto.refused_by_agent(orb),
            cancelled: None,
        };
        self.auto.runs.insert(orb.id, run);
        let hold = Hold {
            at: c.to.clone(),
            room: c.room,
            until: None,
        };
        self.auto.holds.insert(orb.id, hold);
        self.auto.past.entry(orb.id).or_default().push(Past {
            to: c.to,
            begun: Instant::now(),
            end: None,
        });
        self.send_progress(
            inv,
            format!(
                "{from} has no room for the orb ({}): moving it to {to}, about {}",
                refusal.message,
                about(takes)
            ),
        );
        let (reply, answer) =
            tokio::sync::oneshot::channel::<std::result::Result<String, tonic::Status>>();
        let (core, id) = (self.self_tx.clone(), orb.id);
        tokio::spawn(async move {
            let result = match answer.await {
                Ok(r) => r.map_err(|s| s.message().to_owned()),
                Err(_) => Err("the move ended without an answer".into()),
            };
            let _ = core.send(Msg::AutoMoved { orb: id, result }).await;
        });
        let lose = self.auto.when == AutoMove::Always;
        let amp = orb.identity.amp_orb_id.clone();
        self.start_move(amp, to, lose, true, reply).await?;
        Ok(None)
    }

    /// A line for the job, at most every [`TELL_EVERY`].
    fn tell_job(&mut self, inv: InvocationId, line: String) {
        let Some(w) = self.auto.wants.get_mut(&inv) else {
            return;
        };
        if w.told.is_none_or(|t| t.elapsed() >= TELL_EVERY) {
            w.told = Some(Instant::now());
            self.send_progress(inv, line);
        }
    }

    /// Whether the pauses and deletes under way on the orb's host free the room it needs.
    async fn room_soon(&self, orb: &OrbRecord) -> Result<bool> {
        let at = orb.location.clone();
        let ending = self
            .db
            .call(move |c| {
                let open = store::open_commands(c)?;
                let ends = |a: &Action| !matches!(a, Action::Spawn);
                Ok(open
                    .into_iter()
                    .filter(|(cmd, o)| ends(&cmd.action) && o.location == at)
                    .filter(|(_, o)| *o.observation.state.last_known() == StableOrbState::Running)
                    .fold(Resources::default(), |sum, (_, o)| {
                        plus(sum, o.spec.template.resources)
                    }))
            })
            .await?;
        if ending == Resources::default() {
            return Ok(false);
        }
        let Some((backend, mut cand)) = self.host_of(orb, &orb.location).await else {
            return Ok(false);
        };
        if let Some(m) = &mut cand.memory {
            m.available_bytes = m.available_bytes.saturating_add(ending.memory_bytes);
        }
        let short = self.wake_shortfalls(&backend, &cand, orb, ending).await?;
        Ok(short.is_empty())
    }

    /// The best host to move `orb` to, or why there is none.
    async fn choose_host(&self, orb: &OrbRecord) -> Result<std::result::Result<Choice, NoHost>> {
        let mut soon = false;
        let Some(backend) = self.backend_of(&orb.location) else {
            let why = "its backend is not configured".into();
            return Ok(Err(NoHost { why, soon }));
        };
        let lose = self.auto.when == AutoMove::Always;
        let (mut best, mut no) = (None::<Choice>, Vec::new());
        for (at, host) in backend.move_hosts(&orb.spec.template.target) {
            let Some(to) = agent(&at).filter(|_| at != orb.location && !host.removed) else {
                continue;
            };
            if self.auto.exclude.contains(to) {
                no.push(format!("{to} is left out (auto_move_exclude)"));
                continue;
            }
            if self.auto.failed_at(orb.id, &at) {
                no.push(format!("moving it to {to} failed lately"));
                continue;
            }
            let v = match self
                .vet_move(&orb.identity.amp_orb_id, to, lose, true)
                .await?
            {
                Ok(v) => v,
                Err(status) => {
                    soon |= self.has_part(orb.id, &at);
                    no.push(status.message().to_owned());
                    continue;
                }
            };
            let Some((_, cand)) = self.host_of(orb, &at).await else {
                no.push(format!("{to} is not available"));
                continue;
            };
            if cand.overflow {
                no.push(format!("{to} takes no orbs that others can run (overflow)"));
                continue;
            }
            let room = self.demand(&orb.spec.template);
            let mut used = self.pool_used(&cand, Some(orb.id)).await?;
            let short = super::core::shortfalls(&cand, &used, room);
            if !short.is_empty() {
                no.push(format!("{to} has no room either ({})", describe(&short)));
                continue;
            }
            let wakes = self.wake_room(&backend, &cand).await?;
            let leaves = super::core::shortfalls(&cand, &used, plus(room, wakes)).is_empty();
            if leaves {
                used.held = plus(used.held, wakes);
            }
            let c = Choice {
                to: at.clone(),
                bytes: v.estimate,
                room,
                rank: (v.memory, leaves, room_score(&cand, &used)),
            };
            if best.as_ref().is_none_or(|b| c.rank > b.rank) {
                best = Some(c);
            }
        }
        Ok(best.ok_or_else(|| {
            let why = match no.is_empty() {
                true => "there is no other agent".into(),
                false => no.join("; "),
            };
            NoHost { why, soon }
        }))
    }

    /// The move of `orb` is over, or needs no more of anyone's patience.
    pub(super) async fn auto_moved(
        &mut self,
        orb: OrbId,
        result: std::result::Result<String, String>,
    ) -> Result<()> {
        let Some(run) = self.auto.runs.remove(&orb) else {
            return Ok(());
        };
        let end = match (&result, run.cancelled) {
            (Ok(_), _) => End::Moved,
            (Err(_), Some(why)) => why,
            (Err(_), None) => End::Failed,
        };
        if let Some(p) = self.auto.past.get_mut(&orb).and_then(|p| p.last_mut()) {
            p.end = Some((Instant::now(), end));
        }
        match &result {
            Ok(how) => {
                tracing::info!(%orb, to = %name(&run.to), %how, "an orb was moved for want of room");
                self.auto.measure(&run);
                if let Some(h) = self.auto.holds.get_mut(&orb) {
                    h.until = Some(Instant::now() + KEPT);
                }
            }
            Err(why) => {
                tracing::warn!(%orb, to = %name(&run.to), reason = %why, "an orb without room on its host was not moved");
                self.auto.holds.remove(&orb);
            }
        }
        let label = match end {
            End::Moved => "moved",
            End::Failed => "failed",
            End::Unneeded | End::Operator => "cancelled",
        };
        metrics::counter!("orbd_auto_moves_total", "result" => label).increment(1);
        self.auto.view(orb, |v| match &result {
            Ok(_) => v.state = "moved".into(),
            Err(why) => (v.state, v.error) = ("failed".into(), why.clone()),
        });
        // The next host is tried, or the job is refused.
        if let Some(orb) = self.db.call(move |c| store::get_orb(c, orb)).await? {
            self.evaluate_orb(&orb).await;
        }
        Ok(())
    }

    /// The job `head` came while its orb `m` is copied. While the orb's host has no room for
    /// it, a spawn waits for the copy if it has the time, and is refused if not; the copy goes
    /// on in both cases, also one an operator asked for. None: the move is given up, and the
    /// job runs where the orb is.
    pub(super) async fn job_while_copying(
        &mut self,
        head: &Req,
        orb: &OrbRecord,
        m: &MoveRow,
    ) -> Result<Option<Step>> {
        let short = match head.action {
            ReqAction::Spawn { .. } if self.auto.when != AutoMove::Never => {
                self.short_at_home(orb).await?
            }
            _ => None,
        };
        let Some(short) = short else {
            self.auto.cancelled(orb.id, false);
            return Ok(None);
        };
        let (from, to, inv) = (name(&m.source), name(&m.target), head.invocation_id);
        let since = Duration::from_millis(unix_ms_now().saturating_sub(m.created_ms));
        let run = self.auto.runs.get(&orb.id);
        // Of an operator's move only that it goes on is known.
        let more = run.map(|r| {
            let others = self.moves_in_flight().saturating_sub(1);
            let takes = self.auto.takes(&r.from, &r.to, r.bytes, others);
            takes.saturating_sub(since)
        });
        let want = self.auto.wants.entry(inv).or_insert_with(|| Want {
            since: Instant::now(),
            told: None,
            waits: false,
        });
        let time = left(head);
        // Judged once: a copy slower than expected may still be done in time.
        let too_long = !want.waits && more.is_some_and(|d| d + WAKE > time);
        if too_long || time <= WAKE {
            self.auto.wants.remove(&inv);
            let when = match more.filter(|d| *d > Duration::from_secs(5)) {
                Some(d) => format!("in about {}", about(d)),
                None => "in a few minutes".into(),
            };
            let r = Refusal {
                code: short.code,
                message: format!(
                    "{from} cannot wake the orb ({}). It is being moved to {to}, which takes \
                     longer than this message can wait: send it again {when}",
                    short.message
                ),
            };
            return self.finish_refused(head, Some(orb), r).await.map(Some);
        }
        want.waits = true;
        let (bytes, _) = self
            .backend_of(&m.source)
            .map(|b| b.transfer_progress(m.id))
            .unwrap_or_default();
        self.tell_job(
            inv,
            format!("moving the orb to {to}, {} sent so far", gib(bytes)),
        );
        Ok(Some(Step::Waiting))
    }

    /// Why the orb's host cannot wake it now; None if it can.
    async fn short_at_home(&self, orb: &OrbRecord) -> Result<Option<Refusal>> {
        let run = self.auto.runs.get(&orb.id).and_then(|r| r.refused.clone());
        if let Some(r) = run.or_else(|| self.auto.refused_by_agent(orb)) {
            return Ok(Some(r));
        }
        // Nothing is given up for a host that is away for a moment: if it stays away, the
        // copy fails.
        let Some((backend, cand)) = self.host_of(orb, &orb.location).await else {
            return Ok(Some(Refusal {
                code: FailureCode::BackendUnavailable,
                message: "it is not available".into(),
            }));
        };
        let short = self
            .wake_shortfalls(&backend, &cand, orb, Resources::default())
            .await?;
        Ok(short.first().map(|(code, _)| Refusal {
            code: *code,
            message: describe(&short),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(a: &str) -> Location {
        Location::Fleet {
            backend_id: BackendId::new("fleet"),
            agent_id: AgentId::new(a),
        }
    }

    fn past(to: &str, ago: Duration, end: Option<End>) -> Past {
        let t = Instant::now().checked_sub(ago).unwrap();
        Past {
            to: at(to),
            begun: t,
            end: end.map(|e| (t, e)),
        }
    }

    /// No ping-pong: an orb moved lately stays; a host that failed is left out; both for a
    /// while.
    #[test]
    fn what_happened_lately_counts() {
        let orb = OrbId::generate();
        let (now, old) = (Duration::from_secs(1), COOLDOWN + Duration::from_secs(1));
        let with = |p: Vec<Past>| {
            let mut a = AutoMoves::default();
            a.past.insert(orb, p);
            a
        };
        let stays = |p: Vec<Past>| with(p).stays(orb);
        assert_eq!(AutoMoves::default().stays(orb), None);
        let moved = stays(vec![past("b", now, Some(End::Moved))]).unwrap();
        assert!(moved.contains("moved by itself 1 s ago"), "{moved}");
        assert_eq!(stays(vec![past("b", old, Some(End::Moved))]), None);
        assert!(stays(vec![past("b", now, Some(End::Operator))]).is_some());
        let failed = || past("b", now, Some(End::Failed));
        let slowly = || Past {
            begun: Instant::now().checked_sub(QUICK + now).unwrap(),
            ..failed()
        };
        assert_eq!(stays(vec![slowly()]), None);
        assert!(with(vec![slowly()]).failed_at(orb, &at("b")));
        assert!(!with(vec![slowly()]).just_failed(orb));
        assert!(!with(vec![slowly()]).failed_at(orb, &at("c")));
        // At once: tried a second time, not a third.
        assert!(!with(vec![failed()]).failed_at(orb, &at("b")));
        assert!(with(vec![failed()]).just_failed(orb));
        assert!(with(vec![failed(), failed()]).failed_at(orb, &at("b")));
        assert!(!with(vec![failed(), failed()]).just_failed(orb));
        let unneeded = || past("b", now, Some(End::Unneeded));
        assert!(!with(vec![unneeded()]).failed_at(orb, &at("b")));
        assert_eq!(stays(vec![unneeded(), unneeded()]), None);
        assert!(stays((0..BEGUN).map(|_| unneeded()).collect()).is_some());
    }

    #[test]
    fn room_is_held_until_the_orb_uses_it() {
        let (one, two) = (OrbId::generate(), OrbId::generate());
        let room = Resources {
            vcpus: 2,
            memory_bytes: GIB,
            disk_bytes: GIB,
        };
        let mut a = AutoMoves::default();
        let hold = |until| Hold {
            at: at("b"),
            room,
            until,
        };
        a.holds.insert(one, hold(None));
        a.holds.insert(two, hold(Some(Instant::now() + KEPT)));
        assert_eq!(a.held(&at("b"), None), plus(room, room));
        assert_eq!(a.held(&at("b"), Some(one)), room);
        assert_eq!(a.held(&at("c"), None), Resources::default());
        a.used(one);
        assert_eq!(a.held(&at("b"), None), room);
        a.holds.insert(two, hold(Some(Instant::now())));
        assert_eq!(a.held(&at("b"), None), Resources::default());
    }

    /// Estimates follow what was measured between the two hosts, else anywhere.
    #[test]
    fn copies_are_estimated_by_what_was_measured() {
        let mut a = AutoMoves::default();
        let gib = |a: &AutoMoves, to: &str| a.takes(&at("a"), &at(to), GIB, 0).as_secs();
        assert_eq!(gib(&a, "b"), 16);
        assert_eq!(a.takes(&at("a"), &at("b"), GIB, 1).as_secs(), 32);
        let run = |to: &str, bytes: u64, secs: u64| Run {
            from: at("a"),
            to: at(to),
            bytes,
            since: Instant::now()
                .checked_sub(Duration::from_secs(secs))
                .unwrap(),
            refused: None,
            cancelled: None,
        };
        a.measure(&run("b", MIB, 100));
        assert_eq!(gib(&a, "b"), 16, "too small to tell");
        a.measure(&run("b", GIB, 100));
        assert!((99..=101).contains(&gib(&a, "b")));
        assert!((99..=101).contains(&gib(&a, "c")));
        a.measure(&run("c", GIB, 10));
        assert!((99..=101).contains(&gib(&a, "b")), "its own");
    }
}
