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
//!   again with every message, and never end it. How long it takes is told from the size and
//!   from earlier copies, and after [`JUDGED`] from how fast it goes.
//! * Memory is left behind only with `always`.
//! * The room the orb needs is held on its new host, from the choice of that host until the
//!   orb wakes there ([`Core::pool_used`] counts it), so two orbs are not sent after the same
//!   room. A host that keeps the room for its own orbs' wakes is preferred, as for new orbs.
//! * At most [`AT_ONCE`] at a time; not again within [`COOLDOWN`] of the last move of the
//!   orb, unless it has not run since, nor to a host where one just failed.
//!
//! What is here is not durable. After a restart the job is still queued, the unfinished move
//! is settled as any other, and all of this begins again.

use super::core::{Core, Msg, Step, describe, gib, plus, room_score};
use super::moves::{Copy, MAX_MOVES, MoveRow, all_moves, name};
use super::store::{self, CreatePlan};
use super::types::*;
use crate::backend::{
    Availability, ComputeBackend, MoveHost, PlacementCandidate, PlacementRequest,
};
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
/// Moves of one orb begun per [`COOLDOWN`], other than those that failed.
const BEGUN: usize = 3;
/// A move that fails this soon has cost little, and what stopped it may be over in a moment:
/// the host is tried once more, after [`AGAIN`].
const QUICK: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_secs(3);
/// How long the room that ended a copy is kept for its orb: it wakes as soon as its host has
/// taken it back.
const HOME: Duration = Duration::from_secs(60);
/// How long the word of an orb's agent counts that it has no room for it, though the
/// coordinator finds some: longer than whoever got that answer takes to try again.
const REFUSED: Duration = Duration::from_secs(300);
/// How long the room is kept on the new host for an orb that no job wakes yet: whoever was
/// told to send the message again may take a while.
const KEPT: Duration = COOLDOWN;
/// A copy expected to take longer than this is left to an operator, and one that turns out to
/// is given up: others wait for its place and its room.
const LONGEST: Duration = Duration::from_secs(1800);
/// From when on a copy's own speed says how long it takes.
const JUDGED: Duration = Duration::from_secs(10);
/// How long a copy may be slow before its speed counts against it.
const SLOW_START: Duration = Duration::from_secs(60);
/// Bytes of an orb copied per second as long as nothing was measured. An agent sends at most
/// 80 MiB/s by default, compressed.
const RATE: f64 = (64 * MIB) as f64;
/// What a measured one is taken for at least and at most.
const RATES: (f64, f64) = (MIB as f64, GIB as f64);
/// Copies that sent less say little about the network.
const MEASURED: u64 = 256 * MIB;
/// How long a measured speed counts: what made a copy slow may be over.
const RATE_KEPT: Duration = Duration::from_secs(6 * 3600);
/// How long an orb does not go back by itself to where an operator moved it away from.
const LEFT: Duration = Duration::from_secs(24 * 3600);
/// How long after a pause or delete its host's next report of its room is waited for. Agents
/// send one every 5 s.
const FRESH: Duration = Duration::from_secs(10);
/// How often a waiting job hears how far the copy is.
const TELL_EVERY: Duration = Duration::from_secs(15);
/// How long operators are shown a move that ended.
const SHOWN: Duration = Duration::from_secs(24 * 3600);

/// The last automatic move of each orb, for operators.
pub type Views = Arc<std::sync::Mutex<HashMap<OrbId, pb::AutoMove>>>;

type Refusal = CommandFailure;

/// `auto_move` and `auto_move_exclude`.
#[derive(Clone, Default)]
pub(super) struct Settings {
    pub when: AutoMove,
    pub exclude: HashSet<AgentId>,
}

#[derive(Default)]
pub(super) struct AutoMoves {
    set: Settings,
    /// Under way, from the choice of the host until [`Msg::AutoMoved`].
    runs: HashMap<OrbId, Run>,
    holds: HashMap<OrbId, Hold>,
    wants: HashMap<InvocationId, Want>,
    past: HashMap<OrbId, Vec<Past>>,
    /// Where operators moved orbs away from.
    left: HashMap<OrbId, (Location, Instant)>,
    /// When a pause or delete last ended on a host.
    freed: HashMap<Location, Instant>,
    /// Orbs whose agent had no room for them though the coordinator found some.
    refused: HashMap<OrbId, (Location, Instant, Refusal)>,
    /// Bytes per second between two hosts, and when that was measured.
    rates: HashMap<(Location, Location), (f64, Instant)>,
    views: Views,
}

struct Run {
    to: Location,
    /// Its processes stay behind.
    loses: bool,
    /// The orb's agent had no room for it though the coordinator finds some: that holds for
    /// as long as the copy takes.
    refused: Option<Refusal>,
    /// Why it was given up, other than for something its hosts did.
    cancelled: Option<End>,
}

/// Room kept on a host for an orb on its way there.
struct Hold {
    /// Whose room it is: endpoint and Amp orb id.
    orb: (String, String),
    at: Location,
    room: Resources,
    /// None while the orb moves.
    until: Option<Instant>,
}

/// A job that found no room on its orb's host.
struct Want {
    since: Instant,
    told: Option<Instant>,
}

impl Want {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            told: None,
        }
    }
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
    /// The orb has run since.
    woken: bool,
    /// It was refused for what does not change in a moment.
    definite: bool,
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

fn key(orb: &OrbRecord) -> (String, String) {
    let i = &orb.identity;
    (i.amp_endpoint.to_string(), i.amp_orb_id.to_string())
}

/// "40 s", "7 min".
fn about(d: Duration) -> String {
    match d.as_secs() {
        s @ 0..90 => format!("{} s", s.max(1)),
        s => format!("{} min", s.div_ceil(60)),
    }
}

fn longest() -> Duration {
    // Feature `failpoints`: in seconds.
    fail::fail_point!("coordinator::auto_move::longest", |s| Duration::from_secs(
        s.and_then(|s| s.parse().ok()).unwrap_or(0)
    ));
    LONGEST
}

impl Copy {
    /// How much longer it takes at the speed it had so far; None as long as that says little.
    fn left(&self) -> Option<Duration> {
        let gone = self.since.elapsed();
        if gone < JUDGED || self.read == 0 {
            return None;
        }
        let per_byte = gone.as_secs_f64() / self.read as f64;
        // At most a year, whatever the division says.
        let secs = per_byte * self.total.saturating_sub(self.read) as f64;
        Some(Duration::from_secs_f64(secs.min(3.2e7)))
    }
}

fn left(head: &Req) -> Duration {
    Duration::from_millis(head.work_deadline_ms.saturating_sub(unix_ms_now()))
}

impl Settings {
    /// Whether an orb at `at` may be moved by itself, or one to there.
    pub fn moves(&self, at: &Location) -> bool {
        self.when != AutoMove::Never && agent(at).is_some_and(|a| !self.exclude.contains(a))
    }

    /// What an operator should know about the settings.
    pub fn report(&self, backends: &HashMap<BackendId, Arc<dyn ComputeBackend>>) -> pb::AutoMoves {
        let mut out = pb::AutoMoves {
            setting: match self.when {
                AutoMove::Never => return pb::AutoMoves::default(),
                AutoMove::KeepProcesses => "keep_processes".into(),
                AutoMove::Always => "always".into(),
            },
            ..Default::default()
        };
        let mut known = HashSet::new();
        for runtime in [
            RuntimeKind::Fake,
            RuntimeKind::Docker,
            RuntimeKind::Qemu,
            RuntimeKind::Firecracker,
        ] {
            let target = ExecutionTarget::Fleet { runtime };
            for b in backends.values() {
                let hosts = b.move_hosts(&target);
                known.extend(hosts.iter().filter_map(|(at, _)| agent(at).cloned()));
                if self.when == AutoMove::KeepProcesses {
                    out.alone
                        .extend(self.alone(&hosts).map(|a| pb::AutoMoveAlone {
                            agent_id: a.to_string(),
                            runtime: runtime.as_str().into(),
                        }));
                }
            }
        }
        let unknown = self.exclude.iter().filter(|a| !known.contains(*a));
        out.unknown_excluded = unknown.map(|a| a.to_string()).collect();
        out.unknown_excluded.sort();
        out
    }

    /// The agents among `hosts` whose checkpoints no other can restore. None while an agent
    /// has yet to say what it can.
    fn alone<'a>(
        &self,
        hosts: &'a [(Location, MoveHost)],
    ) -> impl Iterator<Item = &'a AgentId> + use<'a> {
        let hosts: Vec<_> = hosts
            .iter()
            .filter(|(at, h)| self.moves(at) && !h.removed)
            .collect();
        let silent = hosts.iter().any(|(_, h)| h.runs.is_none());
        fn can(h: &MoveHost) -> Option<&MoveSupport> {
            let s = h.support.as_ref();
            s.filter(|s| !s.restore_identity.is_empty())
        }
        let mut alone = Vec::new();
        for (at, h) in hosts.iter().filter(|_| !silent) {
            let Some(own) = can(h) else { continue };
            let mut others = hosts.iter().filter(|(to, o)| to != at && !o.overflow);
            if !others.any(|(_, o)| can(o) == Some(own)) {
                alone.extend(agent(at));
            }
        }
        alone.into_iter()
    }
}

impl AutoMoves {
    pub fn new(set: Settings) -> Self {
        if set.when != AutoMove::Never {
            tracing::info!(when = ?set.when, exclude = ?set.exclude, "orbs move by themselves for want of room");
        }
        Self {
            set,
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

    /// What is kept at `at` for orbs on their way there, other than `except`, that `counts`
    /// (by endpoint and Amp orb id).
    pub fn held(
        &self,
        at: &Location,
        except: Option<OrbId>,
        counts: impl Fn(&(String, String)) -> bool,
    ) -> Resources {
        self.holds
            .iter()
            .filter(|(_, h)| counts(&h.orb))
            .filter(|(id, h)| h.at == *at && Some(**id) != except)
            .filter(|(_, h)| h.until.is_none_or(|t| Instant::now() < t))
            .fold(Resources::default(), |sum, (_, h)| plus(sum, h.room))
    }

    /// Keeps room at home for `orb`, whose copy is given up as there is some: no other copy
    /// is to be given up for the same.
    fn keep_at_home(&mut self, orb: &OrbRecord, room: Resources) {
        let hold = Hold {
            orb: key(orb),
            at: orb.location.clone(),
            room,
            until: Some(Instant::now() + HOME),
        };
        self.holds.insert(orb.id, hold);
    }

    /// The orb gets a command: from now on its reservation counts, and a host that is still
    /// being asked whether it would take it need not.
    pub fn used(&mut self, orb: OrbId) {
        self.holds.remove(&orb);
        self.unneeded(orb);
    }

    /// A move of `orb` is given up, for no fault of its hosts.
    fn unneeded(&mut self, orb: OrbId) {
        if let Some(r) = self.runs.get_mut(&orb) {
            r.cancelled = Some(End::Unneeded);
        }
    }

    /// An operator cancels a move of `orb` to `to`, whoever began it: none begins by itself
    /// for a while.
    pub fn cancelled_by_operator(&mut self, orb: OrbId, to: &Location) {
        if self.set.when == AutoMove::Never {
            return;
        }
        if let Some(r) = self.runs.get_mut(&orb) {
            r.cancelled = Some(End::Operator);
            return;
        }
        self.past.retain(|_, p| p.iter().any(Past::recent));
        let now = Instant::now();
        self.past.entry(orb).or_default().push(Past {
            to: to.clone(),
            begun: now,
            end: Some((now, End::Operator)),
            woken: false,
            definite: true,
        });
    }

    /// An operator moved `orb` from `from` to `to`.
    pub fn moved_by_operator(&mut self, orb: OrbId, from: &Location, to: &Location) {
        self.left
            .retain(|id, (l, at)| at.elapsed() < LEFT && (*id != orb || l != to));
        self.left.insert(orb, (from.clone(), Instant::now()));
    }

    fn left(&self, orb: OrbId, at: &Location) -> bool {
        let l = self.left.get(&orb);
        l.is_some_and(|(l, t)| l == at && t.elapsed() < LEFT)
    }

    /// Notes when a host got room, and whether the agent of `orb` had no room for it: the
    /// coordinator, which sent the spawn, found that it had.
    pub fn command_ended(&mut self, cmd: &CmdRow, orb: &OrbRecord, outcome: &CommandOutcome) {
        if self.set.when == AutoMove::Never {
            return;
        }
        if cmd.action != Action::Spawn {
            self.freed.insert(orb.location.clone(), Instant::now());
            return;
        }
        if outcome.result.is_ok() {
            for p in self.past.get_mut(&orb.id).into_iter().flatten() {
                p.woken = true;
            }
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

    /// How long copying `bytes` between `hosts` takes next to `others`.
    fn takes(&self, hosts: Option<(&Location, &Location)>, bytes: u64, others: usize) -> Duration {
        // Feature `failpoints`: how many seconds it is expected to take.
        fail::fail_point!("coordinator::auto_move::takes", |s| Duration::from_secs(
            s.and_then(|s| s.parse().ok()).unwrap_or(0)
        ));
        let measured = hosts.and_then(|(from, to)| self.rates.get(&(from.clone(), to.clone())));
        let rate = measured.filter(|r| r.1.elapsed() < RATE_KEPT);
        let rate = rate.map_or(RATE, |r| r.0);
        Duration::from_secs_f64(bytes as f64 * (others + 1) as f64 / rate)
    }

    /// Notes how fast `c` went.
    fn measure(&mut self, from: &Location, to: &Location, c: &Copy) {
        if c.sent < MEASURED {
            return;
        }
        // What a disk full of zeros takes says nothing about others.
        let bytes = c.read.min(c.sent.saturating_mul(2)) as f64;
        let new = bytes / c.since.elapsed().as_secs_f64().max(0.1);
        let new = new.clamp(RATES.0, RATES.1);
        let hosts = (from.clone(), to.clone());
        let old = self.rates.get(&hosts);
        let old = old.filter(|r| r.1.elapsed() < RATE_KEPT).map(|r| r.0);
        // It shared the network: alone it is at least as fast.
        if !c.alone && new <= old.unwrap_or(RATE) {
            return;
        }
        // One says only so much: a slow one alone must not end all moves between the two.
        let old = old.unwrap_or(RATE);
        let rate = old * (new / old).sqrt().clamp(0.5, 2.0);
        self.rates.insert(hosts, (rate, Instant::now()));
    }

    /// Why `orb` is not moved by itself now, for what happened to it lately.
    fn stays(&mut self, orb: OrbId) -> Option<String> {
        let past = self.past.get_mut(&orb)?;
        past.retain(|p| p.begun.elapsed() < COOLDOWN || p.recent());
        let ended = |e: End| past.iter().rev().find(|p| p.ended(e));
        // One that has not run since found no room where it went.
        if let Some(p) = ended(End::Moved).filter(|p| p.woken) {
            let ago = p.end.map_or(Duration::ZERO, |(t, _)| t.elapsed());
            return Some(format!("it was moved by itself {} ago", about(ago)));
        }
        if ended(End::Operator).is_some() {
            return Some("an operator cancelled its last move".into());
        }
        // Failed ones count for the host they went to (`failed_at`), so that each has a turn.
        let begun = past
            .iter()
            .filter(|p| p.begun.elapsed() < COOLDOWN && !p.ended(End::Failed))
            .count();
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
        !self.definite && self.end.is_some_and(|(t, _)| t - self.begun < QUICK)
    }

    fn ended(&self, how: End) -> bool {
        self.recent() && self.end.is_some_and(|(_, e)| e == how)
    }
}

/// A host an orb could move to.
struct Choice {
    to: Location,
    bytes: u64,
    takes: Duration,
    loses: bool,
    /// It is not a host that keeps the processes, and one that would is only away for a
    /// moment.
    better_soon: bool,
    room: Resources,
    /// Its processes survive, the job can wait for the copy, it leaves the host's own orbs
    /// room to wake, and what is left.
    rank: (bool, bool, bool, u64),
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
        if self.auto.set.when == AutoMove::Never || !at_rest(orb) || agent(&orb.location).is_none()
        {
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
        // The orb goes in any case, and its delete waits for this job.
        if self.delete_waits(head).await? {
            return Ok(Some(planned));
        }
        let why = match self.seek_room(head, orb, &refusal).await? {
            None => return Ok(None),
            Some(why) => why,
        };
        self.auto.wants.remove(&head.invocation_id);
        tracing::info!(orb = %orb.id, amp_orb_id = %orb.identity.amp_orb_id, at = %name(&orb.location), reason = %refusal.message, %why, "no room to wake an orb on its host, and it is not moved");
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

    async fn delete_waits(&self, head: &Req) -> Result<bool> {
        let (ep, orb) = (head.amp_endpoint.clone(), head.amp_orb_id.clone());
        let queued = self
            .db
            .call(move |c| store::queued_for(c, ep.as_str(), orb.as_str()))
            .await?;
        Ok(queued.iter().any(|r| r.action == ReqAction::Delete))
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
        if !self.auto.set.moves(&orb.location) {
            return Ok(Some(format!("{from} is left out (auto_move_exclude)")));
        }
        if let Some(why) = self.auto.stays(orb.id) {
            return Ok(Some(why));
        }
        self.auto
            .wants
            .retain(|_, w| w.since.elapsed() < JobBudget::STANDARD.dispatch);
        let inv = head.invocation_id;
        let wants = &mut self.auto.wants;
        let waited = wants.entry(inv).or_insert_with(Want::new).since.elapsed();
        let can_wait = left(head) > WAKE;
        if waited < SETTLE && can_wait && self.room_soon(orb).await? {
            let what = format!("{from} has no room for the orb yet: waiting for a pause there");
            self.tell_job(inv, what);
            return Ok(None);
        }
        if waited < TURN && can_wait && self.report_due(&orb.location) {
            return Ok(None);
        }
        if can_wait && self.auto.just_failed(orb.id) {
            return Ok(None);
        }
        let c = match self.choose_host(orb, left(head)).await? {
            Ok(c) if c.better_soon && waited < SETTLE && can_wait => {
                let what = "waiting for an agent that can restore the orb's memory";
                self.tell_job(inv, format!("{from} has no room for the orb: {what}"));
                return Ok(None);
            }
            Ok(c) => c,
            Err(no) if no.soon && waited < SETTLE && can_wait => return Ok(None),
            Err(no) => return Ok(Some(no.why)),
        };
        let Some(to) = agent(&c.to).cloned() else {
            return Ok(Some("no other agent runs it".into()));
        };
        if let Some(turn) = self.turn().await? {
            if waited + turn <= TURN && can_wait {
                let what = format!("{from} has no room for the orb: waiting for other moves");
                self.tell_job(inv, what);
                return Ok(None);
            }
            return Ok(Some(format!(
                "other orbs are being moved: send the message again in about {}",
                about(turn)
            )));
        }
        let takes = c.takes;
        tracing::info!(orb = %orb.id, amp_orb_id = %orb.identity.amp_orb_id, %from, %to, bytes = c.bytes, takes_secs = takes.as_secs(), loses_processes = c.loses, reason = %refusal.message, "no room to wake an orb on its host: moving it");
        metrics::counter!("orbd_auto_moves_total", "result" => "begun").increment(1);
        self.auto.view(orb.id, |v| {
            *v = pb::AutoMove {
                from: from.clone(),
                to: to.to_string(),
                reason: refusal.message.clone(),
                began_unix_ms: unix_ms_now(),
                state: "moving".into(),
                error: String::new(),
                processes_lost: c.loses,
            }
        });
        let run = Run {
            to: c.to.clone(),
            loses: c.loses,
            refused: self.auto.refused_by_agent(orb),
            cancelled: None,
        };
        self.auto.runs.insert(orb.id, run);
        let hold = Hold {
            orb: key(orb),
            at: c.to.clone(),
            room: c.room,
            until: None,
        };
        self.auto.holds.insert(orb.id, hold);
        self.auto.past.entry(orb.id).or_default().push(Past {
            to: c.to,
            begun: Instant::now(),
            end: None,
            woken: false,
            definite: false,
        });
        let lost = match c.loses {
            true => ". Its running processes are lost: it boots from its disk there",
            false => "",
        };
        self.send_progress(
            inv,
            format!(
                "{from} has no room for the orb ({}): moving it to {to}, about {}{lost}",
                refusal.message,
                about(takes)
            ),
        );
        let (reply, answer) =
            tokio::sync::oneshot::channel::<std::result::Result<String, tonic::Status>>();
        let (core, id) = (self.self_tx.clone(), orb.id);
        tokio::spawn(async move {
            let none = |_| Err(tonic::Status::aborted("the move ended without an answer"));
            let result = answer.await.unwrap_or_else(none);
            let _ = core.send(Msg::AutoMoved { orb: id, result }).await;
        });
        let lose = self.auto.set.when == AutoMove::Always;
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

    /// Whether a pause or delete just ended at `at`, whose last report is from before it: the
    /// room it made is not known yet.
    fn report_due(&self, at: &Location) -> bool {
        let freed = self.auto.freed.get(at).filter(|t| t.elapsed() < FRESH);
        let last = self.backend_of(at).and_then(|b| b.last_report(at));
        freed.is_some_and(|f| last.is_none_or(|l| l < *f))
    }

    /// None if a move may begin now; otherwise about when one can.
    async fn turn(&self) -> Result<Option<Duration>> {
        // One that waits for its new host to take the orb over is none of them.
        let busy = self.busy_moves();
        let mine = busy.iter().filter(|(_, auto)| *auto).count();
        if mine < AT_ONCE && busy.len() < MAX_MOVES {
            return Ok(None);
        }
        let rows = self.db.call(|c| all_moves(c)).await?;
        let ends =
            busy.iter()
                .filter(|(_, auto)| *auto || mine < AT_ONCE)
                .map(|(id, _)| match rows.iter().find(|m| m.id == *id) {
                    Some(m) => self.copy_left(m),
                    None => self.auto.takes(None, self.expected(*id), busy.len() - 1),
                });
        Ok(ends.min())
    }

    /// How much longer the move `m`, which is not committed yet, takes.
    fn copy_left(&self, m: &MoveRow) -> Duration {
        let hosts = Some((&m.source, &m.target));
        let others = self.moves_in_flight().saturating_sub(1);
        match self.copy_of(m) {
            Some(c) => c.left().unwrap_or_else(|| {
                let takes = self.auto.takes(hosts, c.total, others);
                takes.saturating_sub(c.since.elapsed())
            }),
            None => self.auto.takes(hosts, self.expected(m.id), others),
        }
    }

    /// Why the automatic move `m` is given up for its speed, if it is.
    pub(super) fn too_slow(&mut self, m: &MoveRow) -> Option<String> {
        self.auto.runs.get(&m.orb)?;
        let c = self.copy_of(m)?;
        let gone = c.since.elapsed();
        let limit = longest();
        // A slow start may be over in a moment; nothing at all by then never ends.
        let all = c.left().map(|left| gone + left);
        if gone < limit.min(SLOW_START) || (gone <= limit && all.is_some_and(|a| a <= limit)) {
            return None;
        }
        self.auto.measure(&m.source, &m.target, &c);
        Some(format!(
            "the copy is too slow: {} of {} in {}",
            gib(c.read),
            gib(c.total),
            about(gone)
        ))
    }

    /// The target of the move `m` has all of the orb, and is its host from now on. `lost`:
    /// without the processes it slept with.
    pub(super) fn copied(&mut self, m: &MoveRow, lost: bool) {
        if let Some(c) = self.copy_of(m) {
            self.auto.measure(&m.source, &m.target, &c);
        }
        if let Some(r) = self.auto.runs.get_mut(&m.orb) {
            r.loses = lost;
            self.auto.view(m.orb, |v| v.processes_lost = lost);
        }
    }

    /// The best host to move `orb` to for a job that has `time` left, or why there is none.
    async fn choose_host(
        &self,
        orb: &OrbRecord,
        time: Duration,
    ) -> Result<std::result::Result<Choice, NoHost>> {
        let (mut soon, mut keeper_soon) = (false, false);
        let Some(backend) = self.backend_of(&orb.location) else {
            let why = "its backend is not configured".into();
            return Ok(Err(NoHost { why, soon }));
        };
        let lose = self.auto.set.when == AutoMove::Always;
        let others = self.moves_in_flight();
        let target = &orb.spec.template.target;
        let own = backend.move_host(&orb.location, target);
        let own = own.and_then(|h| h.support);
        let (mut best, mut no) = (None::<Choice>, Vec::new());
        for (at, host) in backend.move_hosts(target) {
            let Some(to) = agent(&at).filter(|_| at != orb.location && !host.removed) else {
                continue;
            };
            if self.auto.set.exclude.contains(to) {
                no.push(format!("{to} is left out (auto_move_exclude)"));
                continue;
            }
            if self.auto.left(orb.id, &at) {
                no.push(format!("an operator moved it off {to}"));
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
                    let away =
                        !host.connected && backend.host_absence(&at).is_some_and(|d| d < SETTLE);
                    if away || self.has_part(orb.id, &at) {
                        soon = true;
                        // Only one with the same could take the memory.
                        keeper_soon |= own.is_some() && host.support == own;
                    }
                    no.push(status.message().to_owned());
                    continue;
                }
            };
            let hosts = Some((&orb.location, &at));
            let takes = self.auto.takes(hosts, v.estimate, others);
            if takes > longest() {
                no.push(format!(
                    "copying its {} to {to} would take about {}",
                    gib(v.estimate),
                    about(takes)
                ));
                continue;
            }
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
                takes,
                loses: v.loses,
                better_soon: false,
                room,
                rank: (
                    !v.loses,
                    takes + WAKE <= time,
                    leaves,
                    room_score(&cand, &used),
                ),
            };
            if best.as_ref().is_none_or(|b| c.rank > b.rank) {
                best = Some(c);
            }
        }
        if let Some(b) = &mut best {
            b.better_soon = b.loses && keeper_soon;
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
        result: std::result::Result<String, tonic::Status>,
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
            let code = result.as_ref().err().map(|s| s.code());
            p.definite = code == Some(tonic::Code::FailedPrecondition);
        }
        let result = result.map_err(|s| s.message().to_owned());
        match &result {
            Ok(how) => {
                tracing::info!(%orb, to = %name(&run.to), %how, "an orb was moved for want of room");
                if let Some(h) = self.auto.holds.get_mut(&orb).filter(|h| h.at == run.to) {
                    h.until = Some(Instant::now() + KEPT);
                }
            }
            Err(why) => {
                tracing::warn!(%orb, to = %name(&run.to), reason = %why, "an orb without room on its host was not moved");
                // Not the room at home that ended it.
                if self.auto.holds.get(&orb).is_some_and(|h| h.at == run.to) {
                    self.auto.holds.remove(&orb);
                }
            }
        }
        let label = match end {
            End::Moved if run.loses => "moved_processes_lost",
            End::Moved => "moved",
            End::Failed => "failed",
            End::Unneeded | End::Operator => "cancelled",
        };
        metrics::counter!("orbd_auto_moves_total", "result" => label).increment(1);
        self.auto.view(orb, |v| match &result {
            Ok(_) => v.state = "moved".into(),
            Err(why) => {
                let how = match end {
                    End::Unneeded | End::Operator => "cancelled",
                    _ => "failed",
                };
                (v.state, v.error) = (how.into(), why.clone());
            }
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
        let waits = matches!(head.action, ReqAction::Spawn { .. })
            && self.auto.set.when != AutoMove::Never
            && !self.delete_waits(head).await?;
        let short = match waits {
            true => self.short_at_home(orb).await?,
            false => None,
        };
        let Some(short) = short else {
            self.auto.unneeded(orb.id);
            if waits {
                let room = self.demand(&orb.spec.template);
                self.auto.keep_at_home(orb, room);
            }
            return Ok(None);
        };
        let (from, to, inv) = (name(&m.source), name(&m.target), head.invocation_id);
        let more = self.copy_left(m);
        if more + WAKE > left(head) {
            self.auto.wants.remove(&inv);
            tracing::info!(orb = %orb.id, amp_orb_id = %orb.identity.amp_orb_id, %to, left_secs = more.as_secs(), "the copy of an orb outlasts a message for it, which is refused");
            let r = Refusal {
                code: short.code,
                message: format!(
                    "{from} cannot wake the orb ({}). It is being moved to {to}, which takes \
                     longer than this message can wait: send it again in about {}",
                    short.message,
                    about(more.max(JUDGED))
                ),
            };
            return self.finish_refused(head, Some(orb), r).await.map(Some);
        }
        self.auto.wants.entry(inv).or_insert_with(Want::new);
        let far = match self.copy_of(m) {
            Some(c) => format!("{} of {}, ", gib(c.read), gib(c.total)),
            None => String::new(),
        };
        self.tell_job(
            inv,
            format!("moving the orb to {to}: {far}about {} left", about(more)),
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
            woken: true,
            definite: false,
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
        // It never ran there: moving it on is no ping-pong, up to a limit.
        let unused = || Past {
            woken: false,
            ..past("b", now, Some(End::Moved))
        };
        assert_eq!(stays(vec![unused()]), None);
        assert!(stays((0..BEGUN).map(|_| unused()).collect()).is_some());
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
        // Refused for good: not tried again.
        let refused = || Past {
            definite: true,
            ..failed()
        };
        assert!(with(vec![refused()]).failed_at(orb, &at("b")));
        // However many failed, the next host has its turn.
        assert_eq!(stays((0..2 * BEGUN).map(|_| failed()).collect()), None);
        // An operator's cancel of a move they began themselves.
        let mut a = AutoMoves::new(Settings {
            when: AutoMove::Always,
            ..Default::default()
        });
        a.cancelled_by_operator(orb, &at("b"));
        assert!(a.stays(orb).unwrap().contains("operator"));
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
        let whose = |o: &str| (String::new(), o.to_string());
        let hold = |orb, until| Hold {
            orb: whose(orb),
            at: at("b"),
            room,
            until,
        };
        a.holds.insert(one, hold("one", None));
        a.holds
            .insert(two, hold("two", Some(Instant::now() + KEPT)));
        let none = Resources::default();
        let held = |a: &AutoMoves, l, but| a.held(&at(l), but, |_| true);
        assert_eq!(held(&a, "b", None), plus(room, room));
        assert_eq!(held(&a, "b", Some(one)), room);
        assert_eq!(held(&a, "c", None), none);
        let waited = |o: &(String, String)| *o == whose("one");
        assert_eq!(a.held(&at("b"), None, waited), room);
        assert_eq!(a.held(&at("b"), Some(one), waited), none);
        a.used(one);
        assert_eq!(held(&a, "b", None), room);
        a.holds.insert(two, hold("two", Some(Instant::now())));
        assert_eq!(held(&a, "b", None), none);
    }

    /// An orb does not go back by itself to where an operator took it from.
    #[test]
    fn where_an_operator_moved_it_from_is_left_out() {
        let orb = OrbId::generate();
        let mut a = AutoMoves::default();
        a.moved_by_operator(orb, &at("a"), &at("b"));
        assert!(a.left(orb, &at("a")) && !a.left(orb, &at("b")));
        assert!(!a.left(OrbId::generate(), &at("a")));
        // They put it there again.
        a.moved_by_operator(orb, &at("b"), &at("a"));
        assert!(a.left(orb, &at("b")) && !a.left(orb, &at("a")));
    }

    /// A copy that read `read` of 100 GiB, and sent `sent`, within `secs`.
    fn copy(read: u64, sent: u64, secs: u64) -> Copy {
        Copy {
            since: Instant::now()
                .checked_sub(Duration::from_secs(secs))
                .unwrap(),
            read,
            total: 100 * GIB,
            sent,
            alone: true,
        }
    }

    /// Estimates follow what was measured between the two hosts, one step at a time.
    #[test]
    fn copies_are_estimated_by_what_was_measured() {
        let (a, b, c) = (at("a"), at("b"), at("c"));
        let mut m = AutoMoves::default();
        let gib = |m: &AutoMoves, to| m.takes(Some((&a, to)), GIB, 0).as_secs_f64().round();
        assert_eq!(gib(&m, &b), 16.0);
        assert_eq!(m.takes(None, GIB, 1).as_secs(), 32);
        // Quick, for there was nothing to send.
        m.measure(&a, &b, &copy(50 * GIB, MIB, 1));
        assert_eq!(gib(&m, &b), 16.0, "too little to tell");
        // Very slow: half as fast as thought, and only between these two.
        m.measure(&a, &b, &copy(300 * MIB, 300 * MIB, 200));
        assert_eq!((gib(&m, &b), gib(&m, &c)), (32.0, 16.0));
        // Beside others it is slower than alone.
        let shared = Copy {
            alone: false,
            ..copy(GIB, GIB, 1000)
        };
        m.measure(&a, &b, &shared);
        m.measure(&a, &c, &shared);
        assert_eq!((gib(&m, &b), gib(&m, &c)), (32.0, 16.0));
        // It comes to what is measured.
        for _ in 0..20 {
            m.measure(&a, &b, &copy(GIB, GIB, 100));
        }
        assert_eq!(gib(&m, &b), 100.0);
        // Not for ever.
        let long_ago = Instant::now().checked_sub(RATE_KEPT).unwrap();
        m.rates.values_mut().for_each(|r| r.1 = long_ago);
        assert_eq!(gib(&m, &b), 16.0);
        // Mostly zeros, and faster than any network.
        for (sent, secs, want) in [(GIB, 20, 10.0), (90 * GIB, 1, 1.0)] {
            for _ in 0..20 {
                m.measure(&a, &b, &copy(90 * GIB, sent, secs));
            }
            assert_eq!(gib(&m, &b), want);
        }
    }

    #[test]
    fn a_copy_says_how_long_it_takes() {
        assert_eq!(copy(GIB, GIB, 5).left(), None, "too early");
        let left = copy(25 * GIB, GIB, 100).left().unwrap();
        assert_eq!(left.as_secs_f64().round(), 300.0);
        assert_eq!(copy(0, 0, 60).left(), None, "nothing to go by");
        assert_eq!(copy(100 * GIB, GIB, 60).left(), Some(Duration::ZERO));
    }

    /// Agents that `keep_processes` can do nothing for are named, once all have said what
    /// they can.
    #[test]
    fn agents_without_a_partner() {
        let host = |a: &str, id: &str| {
            let support = (!id.is_empty()).then(|| MoveSupport {
                format: 1,
                restore_identity: id.into(),
            });
            let h = MoveHost {
                connected: true,
                runs: Some(true),
                support,
                ..Default::default()
            };
            (at(a), h)
        };
        let set = Settings {
            when: AutoMove::KeepProcesses,
            exclude: [AgentId::new("x")].into(),
        };
        let alone = |hosts: &[(Location, MoveHost)]| -> Vec<String> {
            set.alone(hosts).map(|a| a.to_string()).collect()
        };
        let mut hosts = vec![
            host("a", "1"),
            host("b", "1"),
            host("c", "2"),
            host("d", ""),
        ];
        assert_eq!(alone(&hosts), ["c"]);
        hosts.push(host("x", "2"));
        assert_eq!(alone(&hosts), ["c"], "an excluded one does not help");
        hosts[1].1.overflow = true;
        assert_eq!(alone(&hosts), ["a", "c"], "nor one that takes none");
        hosts[3].1.runs = None;
        assert!(alone(&hosts).is_empty(), "one has not said yet");
    }
}
