//! What agents hold of an orb besides what `orbs` and `moves` say here.
//!
//! Usually nothing. It happens after a move that was given up while its target was away,
//! and when this database is older than the agents': restored from a backup, it may name
//! an agent that gave the orb away, or not know a move that was committed. Agents tell
//! what they hold of every orb they had a part in moving when they connect, and in every
//! refusal ([`Held`]).
//!
//! The rules, which [`trace`] and [`leftover`] only apply:
//!
//! * The agent `orbs` names has the orb unless it says otherwise.
//! * One that says it gave the orb to another agent, or is about to, is believed only
//!   together with that agent: if it has the orb, it becomes the orb's location; if it has
//!   none of it, the fence is lifted. While it cannot be asked nothing changes, jobs for the
//!   orb are refused and `orbd status` says so.
//! * Commands go only to the orb's location, each with a higher generation. So an agent that
//!   has the orb and took a newer command than this database ever issued is where it is, as
//!   is one that took the last command when the recorded agent says that it did not.
//! * A copy anywhere else is deleted only once the orb's own agent, asked just before, says
//!   it has the orb, and only if an agent set it aside for a move. Any other copy is for an
//!   operator to delete.

use super::core::Core;
use super::moves::{self, RESEND, RESEND_MAX, name};
use super::store;
use crate::model::*;
use anyhow::Result;
use orbd_proto::control::v1 as pb;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tonic::Status as GrpcStatus;

/// How long an operator's deletion of a copy may take.
const PURGE_TIMEOUT: Duration = Duration::from_secs(120);

/// Whether an agent can be asked something now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reach {
    Here,
    Away,
    /// For good.
    Removed,
}

/// The next thing to do for an orb.
#[derive(Clone, Debug, PartialEq)]
enum Next {
    Fine,
    /// Send a step (a query, to learn more) of the move to an agent.
    Send(Location, MoveId, MoveStep),
    /// The orb is there.
    Adopt(Location),
    /// Nothing, until something changes.
    Stuck(String),
}

/// An operator's order to delete the copy at an agent.
struct Purge {
    at: Location,
    since: Instant,
    reply: moves::MoveReply,
}

/// What is known of one orb.
pub(super) struct Stray {
    held: HashMap<Location, Held>,
    /// The last order and how long to wait for its answer, as for moves.
    sent: Option<Instant>,
    wait: Duration,
    pub error: Option<String>,
    /// Why nothing can be done.
    pub problem: Option<String>,
    /// Where the orb is is not settled: no command for it goes out.
    pub unsettled: bool,
    /// An operator said to go back to a copy whose target was removed.
    old_copy: bool,
    purge: Option<Purge>,
}

impl Default for Stray {
    fn default() -> Self {
        Self {
            held: HashMap::new(),
            sent: None,
            wait: RESEND,
            error: None,
            problem: None,
            unsettled: false,
            old_copy: false,
            purge: None,
        }
    }
}

/// The agent `peer` of the fleet `at` is in.
fn peer_of(at: &Location, peer: &str) -> Option<Location> {
    match at {
        Location::Fleet { backend_id, .. } if !peer.is_empty() => Some(Location::Fleet {
            backend_id: backend_id.clone(),
            agent_id: AgentId::new(peer),
        }),
        _ => None,
    }
}

/// Whether the orb really is where `orbs` says (`location`), whose last command is `issued`,
/// and if not, what to do. See the module docs.
fn trace(
    location: &Location,
    issued: u64,
    held: &HashMap<Location, Held>,
    reach: &dyn Fn(&Location) -> Reach,
    old_copy: bool,
) -> Next {
    let newest = held
        .iter()
        .filter(|(at, h)| *at != location && h.holding == Holding::Orb && h.generation >= issued)
        .max_by_key(|(at, h)| (h.generation, name(at)));
    let own = held.get(location).filter(|h| h.checked);
    if let Some((_, h)) = newest
        && h.generation == issued
        && own.is_none()
        && reach(location) == Reach::Here
    {
        let id = h.move_id.unwrap_or_else(MoveId::generate);
        return Next::Send(location.clone(), id, MoveStep::Query);
    }
    if let Some((at, h)) =
        newest.filter(|(_, h)| h.generation > own.map_or(issued, |own| own.generation))
    {
        return match (h.checked, reach(at)) {
            (true, _) => Next::Adopt(at.clone()),
            (_, Reach::Here) => {
                let id = h.move_id.unwrap_or_else(MoveId::generate);
                Next::Send(at.clone(), id, MoveStep::Query)
            }
            _ => Next::Stuck(format!(
                "{} has the orb with newer commands than {}, and is not connected",
                name(at),
                name(location)
            )),
        };
    }
    let Some(first) = held.get(location) else {
        return Next::Fine;
    };
    let ask = |at: &Location, id: MoveId, why: &str| match reach(at) {
        Reach::Here => Next::Send(at.clone(), id, MoveStep::Query),
        _ => Next::Stuck(format!(
            "{why}, and {} is not connected to say whether it has the orb",
            name(at)
        )),
    };
    let act = |at: &Location, id: MoveId, step: MoveStep| match reach(at) {
        Reach::Here => Next::Send(at.clone(), id, step),
        _ => Next::Stuck(format!("{} is not connected", name(at))),
    };
    // What it said before it last connected, or what is only concluded here, may be old.
    if !first.checked
        && !matches!(first.holding, Holding::Orb | Holding::Deleted)
        && reach(location) == Reach::Here
    {
        let id = first.move_id.unwrap_or_else(MoveId::generate);
        return Next::Send(location.clone(), id, MoveStep::Query);
    }
    let (Some(mut id), Some(mut to)) = (first.move_id, peer_of(location, &first.peer)) else {
        return match first.holding {
            Holding::Orb | Holding::Deleted => Next::Fine,
            _ => Next::Stuck(format!(
                "{} does not have the orb, and does not say where it went",
                name(location)
            )),
        };
    };
    match first.holding {
        Holding::Orb | Holding::Deleted => return Next::Fine,
        Holding::Fenced | Holding::Released => {}
        Holding::Partial => return act(location, id, MoveStep::Discard),
        // Complete, but not told that it is the orb. It is, unless the agent it came from
        // had it again since.
        Holding::Staged => {
            return match (held.get(&to), reach(&to)) {
                (_, Reach::Removed) => act(location, id, MoveStep::Activate),
                (Some(h), _) if h.checked && h.holding == Holding::Orb => Next::Adopt(to),
                (Some(h), _) if h.checked => act(location, id, MoveStep::Activate),
                _ => ask(
                    &to,
                    id,
                    &format!("{} has an unfinished copy", name(location)),
                ),
            };
        }
        Holding::Nothing | Holding::Unclear => {
            return Next::Stuck(format!(
                "{} is recorded to have the orb and says it does not",
                name(location)
            ));
        }
    }
    // From agent to agent as far as the orb went. Each has an open or finished part as
    // source, so none comes twice but by a contradiction.
    let mut at = location.clone();
    let mut gone = first.holding == Holding::Released;
    for _ in 0..=held.len() {
        let said = format!(
            "{} {} the orb to {}",
            name(&at),
            if gone { "moved" } else { "was moving" },
            name(&to)
        );
        let answered = |h: &&Held| h.checked && [h.move_id, h.about].contains(&Some(id));
        let Some(h) = held.get(&to).filter(answered) else {
            return match reach(&to) {
                Reach::Removed if gone => {
                    Next::Stuck(format!("{said}, which was removed: the orb is lost"))
                }
                Reach::Removed if old_copy => act(&at, id, MoveStep::Unfence),
                Reach::Removed => Next::Stuck(format!(
                    "{said}, which was removed: whether it ran there since is not known. \
                     `orbd orb move <orb> --cancel --old-copy` goes back to the copy on {}",
                    name(&at)
                )),
                _ => ask(&to, id, &said),
            };
        };
        let same = h.move_id == Some(id);
        match h.holding {
            Holding::Orb | Holding::Deleted if same || h.took => {
                return Next::Adopt(to);
            }
            Holding::Staged if same && gone => return act(&to, id, MoveStep::Activate),
            Holding::Staged | Holding::Partial if same => {
                return act(&to, id, MoveStep::Discard);
            }
            Holding::Fenced | Holding::Released if h.took => {
                let (Some(next), Some(peer)) = (h.move_id, peer_of(&to, &h.peer)) else {
                    break;
                };
                gone = h.holding == Holding::Released;
                (at, id, to) = (to, next, peer);
            }
            // It gave the orb away since, and is getting it back from an agent that has yet
            // to say so.
            Holding::Partial | Holding::Staged if h.took => {
                let from = peer_of(&to, &h.peer);
                let asked = |l: &Location| held.get(l).is_some_and(|h| h.checked);
                let (Some(l), Some(id)) = (from.filter(|l| !asked(l)), h.move_id) else {
                    break;
                };
                let since = format!("{said}, which gave it on to {}", name(&l));
                return ask(&l, id, &since);
            }
            // What it says is of an earlier move: of this one it has nothing.
            Holding::Nothing | Holding::Fenced | Holding::Released if gone => {
                return Next::Stuck(format!("{said}, which has nothing of it: the orb is lost"));
            }
            Holding::Nothing | Holding::Fenced | Holding::Released => {
                return act(&at, id, MoveStep::Unfence);
            }
            _ => break,
        }
    }
    Next::Stuck(format!(
        "{} says it moved the orb, and what {} says does not agree",
        name(&at),
        name(&to)
    ))
}

/// What to do about copies outside `location`, whose agent has the orb as far as is known, and
/// from which no move is under way. `keep`: agents whose copy an unfinished move takes care of.
fn leftover(
    location: &Location,
    held: &HashMap<Location, Held>,
    reach: &dyn Fn(&Location) -> Reach,
    keep: &[Location],
) -> Next {
    let mut copies: Vec<_> = held
        .iter()
        .filter(|(at, _)| *at != location && !keep.contains(at))
        .collect();
    copies.sort_by_key(|(at, _)| name(at));
    for (at, h) in copies {
        let Some(id) = h.move_id.filter(|_| reach(at) == Reach::Here) else {
            continue;
        };
        match h.holding {
            Holding::Partial | Holding::Staged => {
                return Next::Send(at.clone(), id, MoveStep::Discard);
            }
            Holding::Fenced => match confirmed(location, held, h.generation) {
                Some(true) => {
                    return Next::Send(at.clone(), id, MoveStep::Release { leftover: None });
                }
                None if reach(location) == Reach::Here => {
                    return Next::Send(location.clone(), id, MoveStep::Query);
                }
                _ => {}
            },
            _ => {}
        }
    }
    Next::Fine
}

/// Whether `location` has said, asked for this, that it has the orb, at least as recent as
/// `generation` (or deleted it on command). None: not asked.
fn confirmed(location: &Location, held: &HashMap<Location, Held>, generation: u64) -> Option<bool> {
    let h = held.get(location).filter(|h| h.checked)?;
    Some(h.has_orb() && h.generation >= generation)
}

impl Held {
    /// The orb is there whole, or was until it was deleted on command.
    pub(super) fn has_orb(&self) -> bool {
        matches!(
            self.holding,
            Holding::Orb | Holding::Deleted | Holding::Fenced
        )
    }
}

impl Core {
    fn reach(&self, at: &Location, orb: &OrbRecord) -> Reach {
        let h = self.move_host(at, orb);
        match (h.removed, h.connected && h.support.is_some()) {
            (true, _) => Reach::Removed,
            (_, true) => Reach::Here,
            _ => Reach::Away,
        }
    }

    /// An agent said what it holds of an orb, or answered a step sent from here.
    pub(super) async fn stray_reported(&mut self, from: Location, r: MoveReport) -> Result<()> {
        let id = r.orb;
        let s = self.strays.entry(id).or_default();
        match (&r.result, r.held) {
            (Ok(_), Some(h)) => {
                let h = Held {
                    about: Some(r.id),
                    ..h
                };
                s.held.insert(from.clone(), h);
                (s.sent, s.wait) = (None, RESEND);
            }
            (Ok(_), None) => {
                // A late answer about one move says nothing of another.
                let over = |h: &Held| h.move_id == Some(r.id) || r.step == MoveStepKind::Release;
                if s.held.get(&from).is_some_and(over) {
                    s.held.remove(&from);
                }
                (s.sent, s.wait, s.error) = (None, RESEND, None);
                if r.step == MoveStepKind::Release
                    && let Some(p) = s.purge.take_if(|p| p.at == from)
                {
                    let m = format!("the copy on {} is deleted", name(&from));
                    let _ = p.reply.send(Ok(m));
                }
            }
            (Err(f), h) => {
                s.error = Some(format!("{}: {}", name(&from), f.message));
                s.wait = (s.wait * 2).min(RESEND_MAX);
                if let Some(p) = s.purge.take_if(|p| p.at == from) {
                    let m = format!("{}: {}", name(&from), f.message);
                    let _ = p.reply.send(Err(GrpcStatus::failed_precondition(m)));
                }
                if let Some(h) = h {
                    let news = s.held.get(&from).is_none_or(|o| o.holding != h.holding);
                    s.held.insert(from.clone(), h);
                    if news {
                        s.sent = None;
                    }
                }
            }
        }
        self.resolve_stray(id).await
    }

    /// The move `id` is over at `at`: what `at` said of it before is no longer so.
    pub(super) fn stray_over(&mut self, orb: OrbId, at: &Location, id: MoveId) {
        if let Some(s) = self.strays.get_mut(&orb)
            && s.held.get(at).is_some_and(|h| h.move_id == Some(id))
        {
            s.held.remove(at);
        }
    }

    /// Records that `at` holds something of an orb which it did not report itself.
    pub(super) fn note_stray(
        &mut self,
        orb: OrbId,
        at: &Location,
        holding: Holding,
        id: MoveId,
        peer: String,
    ) {
        let held = Held {
            holding,
            move_id: Some(id),
            peer,
            generation: 0,
            state: None,
            took: false,
            about: None,
            checked: false,
        };
        let s = self.strays.entry(orb).or_default();
        s.held.insert(at.clone(), held);
        s.sent = None;
    }

    /// `at` lists `orb` among those it has: it may not be the orb's location, or be ahead of
    /// this database.
    pub(super) async fn copy_reported(
        &mut self,
        at: &Location,
        orb: OrbId,
        generation: u64,
        state: &OrbState,
    ) -> Result<()> {
        let known = self
            .db
            .call(move |c| {
                let Some(o) = store::get_orb(c, orb)? else {
                    return Ok(None);
                };
                Ok(Some((o, moves::parties(c, orb)?)))
            })
            .await?;
        let Some((rec, parties)) = known else {
            return Ok(());
        };
        let h = Held {
            holding: Holding::Orb,
            move_id: None,
            peer: String::new(),
            generation,
            state: Some(state.clone()),
            took: false,
            about: None,
            checked: false,
        };
        if rec.location == *at {
            return self.catch_up(&rec, &h).await;
        }
        let none = matches!(
            state.last_known(),
            StableOrbState::Deleted | StableOrbState::Uncreated
        );
        if none || parties.contains(at) {
            return Ok(());
        }
        // What it holds for a move it says itself, more exactly.
        let s = self.strays.entry(orb).or_default();
        s.held.entry(at.clone()).or_insert(h);
        Ok(())
    }

    /// Does what is next for one orb (see the module docs), and forgets it once nothing is.
    pub(super) async fn resolve_stray(&mut self, id: OrbId) -> Result<()> {
        // Each round either sends something, or adopts a location, which only goes forward.
        for _ in 0..8 {
            let found = self
                .db
                .call(move |c| {
                    let Some(orb) = store::get_orb(c, id)? else {
                        return Ok(None);
                    };
                    Ok(Some((orb, moves::moves_of(c, id)?)))
                })
                .await?;
            let Some((orb, rows)) = found else {
                if self.strays.remove(&id).is_some() {
                    tracing::warn!(orb = %id, "an agent holds an orb that is not known here; leaving it alone");
                }
                return Ok(());
            };
            let Some(s) = self.strays.get(&id) else {
                return Ok(());
            };
            let reach = |at: &Location| self.reach(at, &orb);
            let holding = rows.iter().find(|m| m.phase.holds());
            let mut next = match holding {
                Some(_) => Next::Fine, // its own answers say what is next
                None => trace(
                    &orb.location,
                    orb.last_issued_generation,
                    &s.held,
                    &reach,
                    s.old_copy,
                ),
            };
            let (unsettled, held_up) = (next != Next::Fine, holding.is_some());
            if next == Next::Fine {
                // An orb deleted, or used, since this database's backup.
                if let Some(h) = s.held.get(&orb.location).cloned()
                    && holding.is_none()
                {
                    self.catch_up(&orb, &h).await?;
                }
                let s = &self.strays[&id];
                let keep: Vec<Location> = rows
                    .iter()
                    .filter(|m| m.phase == moves::Phase::Releasing)
                    .map(|m| m.source.clone())
                    .collect();
                next = match holding {
                    None => leftover(&orb.location, &s.held, &reach, &keep),
                    // The source keeps the orb; what the target got can go at once.
                    Some(m) if m.phase == moves::Phase::Aborting => {
                        let keep = [keep.as_slice(), std::slice::from_ref(&m.source)].concat();
                        leftover(&orb.location, &s.held, &reach, &keep)
                    }
                    Some(_) => Next::Fine,
                };
                if let (Next::Fine, Some(p)) = (&next, &s.purge) {
                    let step = MoveStep::Release {
                        leftover: Some(name(&orb.location)),
                    };
                    let g = s.held.get(&p.at).map_or(0, |h| h.generation);
                    next = match confirmed(&orb.location, &s.held, g) {
                        Some(true) => Next::Send(p.at.clone(), MoveId::generate(), step),
                        Some(false) => {
                            let m = format!(
                                "{} does not say that it has the orb: the copy may be the only one",
                                name(&orb.location)
                            );
                            let p = self.strays.get_mut(&id).and_then(|s| s.purge.take());
                            if let Some(p) = p {
                                let _ = p.reply.send(Err(GrpcStatus::failed_precondition(m)));
                            }
                            continue;
                        }
                        None => {
                            Next::Send(orb.location.clone(), MoveId::generate(), MoveStep::Query)
                        }
                    };
                }
            }
            let here = orb.location.clone();
            let s = self.strays.get_mut(&id).expect("checked above");
            let problem = match &next {
                Next::Stuck(why) => Some(why.clone()),
                _ => None,
            };
            let changed = (s.unsettled, &s.problem) != (unsettled, &problem);
            if let (true, Some(why)) = (changed, &problem) {
                tracing::error!(orb = %id, location = %name(&here), problem = %why, "where an orb is is not certain; it gets no commands");
            }
            (s.unsettled, s.problem) = (unsettled, problem);
            match next {
                Next::Send(at, mid, step) => {
                    if s.sent.is_none_or(|t| t.elapsed() >= s.wait) {
                        s.sent = Some(Instant::now());
                        tracing::info!(orb = %id, move_id = %mid, host = %name(&at), step = ?step.kind(), "settling what is left of a move");
                        self.order(mid, &orb, &at, step);
                    }
                }
                Next::Adopt(to) => {
                    let h = s.held.get(&to).cloned();
                    let Some(h) = h else { return Ok(()) };
                    tracing::warn!(orb = %id, recorded = %name(&here), location = %name(&to), "an orb is on another agent than recorded here (is this database an old one?); following it");
                    let at = to.clone();
                    self.db
                        .call(move |c| {
                            let now = unix_ms_now();
                            moves::adopt(c, id, &at, h.generation, h.state.as_ref(), now)
                        })
                        .await?;
                    continue;
                }
                Next::Stuck(_) => {}
                Next::Fine => {
                    // What the orb's agent says of another move counts once this one ends.
                    let later = held_up
                        && s.held
                            .get(&here)
                            .is_some_and(|h| !matches!(h.holding, Holding::Orb | Holding::Deleted));
                    let done = !later
                        && !s.held.iter().any(|(at, h)| {
                            *at != here
                                && matches!(
                                    h.holding,
                                    Holding::Orb
                                        | Holding::Fenced
                                        | Holding::Partial
                                        | Holding::Staged
                                        | Holding::Unclear
                                )
                        });
                    s.old_copy = false;
                    if done {
                        self.strays.remove(&id);
                    }
                }
            }
            if changed {
                self.evaluate_orb(&orb).await;
            }
            return Ok(());
        }
        Ok(())
    }

    /// The orb's own agent has taken commands for it that this database does not know.
    pub(super) async fn catch_up(&self, orb: &OrbRecord, h: &Held) -> Result<()> {
        if h.generation <= orb.last_issued_generation {
            return Ok(());
        }
        let (id, at, h) = (orb.id, orb.location.clone(), h.clone());
        tracing::warn!(orb = %id, recorded = orb.last_issued_generation, generation = h.generation, "an orb's agent is ahead of this database");
        self.db
            .call(move |c| moves::adopt(c, id, &at, h.generation, h.state.as_ref(), unix_ms_now()))
            .await
    }

    /// An agent connected, went away or was removed: what it said may no longer hold.
    pub(super) async fn strays_host_changed(&mut self, at: &Location) {
        let host = self.backends.get(at.backend_id()).cloned();
        let ids: Vec<OrbId> = self.strays.keys().copied().collect();
        for id in ids {
            let orb = self.db.call(move |c| store::get_orb(c, id)).await;
            let connected = match &orb {
                Ok(Some(o)) => host
                    .as_ref()
                    .and_then(|b| b.move_host(at, &o.spec.template.target))
                    .is_some_and(|h| h.connected),
                _ => false,
            };
            if let Some(s) = self.strays.get_mut(&id) {
                match (connected, s.held.get_mut(at)) {
                    (true, Some(h)) => h.checked = false,
                    (false, _) => {
                        s.held.remove(at);
                    }
                    _ => {}
                }
                (s.sent, s.wait) = (None, RESEND);
            }
            if let Err(e) = self.resolve_stray(id).await {
                tracing::error!(orb = %id, error = %format!("{e:#}"), "settling what is left of a move");
            }
        }
    }

    pub(super) async fn tick_strays(&mut self) {
        let mut due = Vec::new();
        for (id, s) in &mut self.strays {
            if let Some(p) = s.purge.take_if(|p| p.since.elapsed() > PURGE_TIMEOUT) {
                let m = format!("{} did not confirm in time that it deleted it", name(&p.at));
                let _ = p.reply.send(Err(GrpcStatus::unavailable(m)));
            }
            if s.sent.is_none_or(|t| t.elapsed() >= s.wait) {
                due.push(*id);
            }
        }
        for id in due {
            if let Err(e) = self.resolve_stray(id).await {
                tracing::error!(orb = %id, error = %format!("{e:#}"), "settling what is left of a move");
                if let Some(s) = self.strays.get_mut(&id) {
                    s.error = Some(format!("{e:#}"));
                    (s.sent, s.wait) = (Some(Instant::now()), (s.wait * 2).min(RESEND_MAX));
                }
            }
        }
    }

    /// `orbd orb delete-copy`: deletes what `at` has of an orb that is elsewhere.
    pub(super) async fn delete_copy(
        &mut self,
        orb: OrbRecord,
        at: AgentId,
        reply: oneshot::Sender<std::result::Result<String, GrpcStatus>>,
    ) -> Result<()> {
        let no = |m: String| GrpcStatus::failed_precondition(m);
        let refused = match peer_of(&orb.location, at.as_str()) {
            None => Some(no("the orb is on no agent".into())),
            Some(l) if l == orb.location => Some(no(format!(
                "the orb is on {at}: that is no copy (`orbd orb delete` deletes the orb)"
            ))),
            Some(l) => [&l, &orb.location]
                .into_iter()
                .find(|l| self.reach(l, &orb) != Reach::Here)
                .map(|l| GrpcStatus::unavailable(format!("{} is not connected", name(l))))
                .or_else(|| {
                    let s = self.strays.get(&orb.id);
                    match s {
                        Some(s) if s.unsettled => Some(no(format!(
                            "where the orb is is not certain: {}",
                            s.problem.as_deref().unwrap_or("its agents are being asked")
                        ))),
                        Some(s) if s.purge.is_some() => Some(no("already asked to".into())),
                        _ => None,
                    }
                }),
        };
        if let Some(status) = refused {
            let _ = reply.send(Err(status));
            return Ok(());
        }
        let id = orb.id;
        if self
            .db
            .call(move |c| moves::holding_move(c, id))
            .await?
            .is_some()
        {
            let _ = reply.send(Err(no("the orb is being moved".into())));
            return Ok(());
        }
        let s = self.strays.entry(id).or_default();
        if let Some(h) = s.held.get_mut(&orb.location) {
            h.checked = false; // asked again, now
        }
        s.sent = None;
        s.purge = peer_of(&orb.location, at.as_str()).map(|at| Purge {
            at,
            since: Instant::now(),
            reply,
        });
        self.resolve_stray(id).await
    }

    /// An operator chose the copy whose target is gone.
    pub(super) async fn take_old_copy(&mut self, id: OrbId) -> Result<bool> {
        let Some(s) = self.strays.get_mut(&id).filter(|s| s.unsettled) else {
            return Ok(false);
        };
        s.old_copy = true;
        s.sent = None;
        self.resolve_stray(id).await?;
        Ok(self.strays.get(&id).is_none_or(|s| s.problem.is_none()))
    }

    /// The copies of an orb outside its location, for operators.
    pub(super) fn copies(s: &Stray, location: &Location) -> Vec<pb::OrbCopy> {
        let mut out: Vec<_> = s
            .held
            .iter()
            .filter(|(at, _)| *at != location)
            .filter_map(|(at, h)| {
                let what = match h.holding {
                    Holding::Orb => "a copy no move left there",
                    Holding::Fenced => "a copy set aside for a move",
                    Holding::Partial => "part of a copy",
                    Holding::Staged => "a copy that was never used",
                    Holding::Unclear => "files that do not fit its records",
                    Holding::Nothing | Holding::Deleted | Holding::Released => return None,
                };
                Some(pb::OrbCopy {
                    agent_id: name(at),
                    what: what.into(),
                    stray: h.holding == Holding::Orb,
                })
            })
            .collect();
        out.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Holding::*;

    fn at(agent: &str) -> Location {
        Location::Fleet {
            backend_id: BackendId::new("fleet"),
            agent_id: AgentId::new(agent),
        }
    }

    fn m(n: u128) -> MoveId {
        MoveId(uuid::Uuid::from_u128(n))
    }

    /// (agent, what it holds, by which move, with whom), as answers to queries.
    fn held(all: &[(&str, Holding, u128, &str)]) -> HashMap<Location, Held> {
        all.iter()
            .map(|(a, holding, id, peer)| {
                // About the move that was to bring it there.
                let by = all.iter().find(|b| b.3 == *a);
                let asked = by.map(|b| m(b.2));
                let h = Held {
                    holding: *holding,
                    move_id: (*id > 0).then(|| m(*id)),
                    peer: (*peer).into(),
                    generation: 5,
                    state: None,
                    took: true,
                    about: asked,
                    checked: true,
                };
                (at(a), h)
            })
            .collect()
    }

    fn next(all: &[(&str, Holding, u128, &str)]) -> Next {
        trace(&at("a"), 5, &held(all), &|_| Reach::Here, false)
    }

    fn send(to: &str, id: u128, step: MoveStep) -> Next {
        Next::Send(at(to), m(id), step)
    }

    fn stuck(n: Next) -> bool {
        matches!(n, Next::Stuck(_))
    }

    /// The agent recorded here moved the orb on: it is followed only to an agent that has it.
    #[test]
    fn an_orb_is_followed_to_where_it_went() {
        assert_eq!(next(&[]), Next::Fine);
        assert_eq!(next(&[("a", Orb, 1, "x")]), Next::Fine);
        assert_eq!(
            next(&[("a", Released, 1, "b")]),
            send("b", 1, MoveStep::Query)
        );
        for gone in [Fenced, Released] {
            let n = next(&[("a", gone, 1, "b"), ("b", Orb, 1, "a")]);
            assert_eq!(n, Next::Adopt(at("b")));
            // Through b to c, which has not been asked yet.
            let n = next(&[("a", gone, 1, "b"), ("b", Released, 2, "c")]);
            assert_eq!(n, send("c", 2, MoveStep::Query));
            let n = next(&[
                ("a", gone, 1, "b"),
                ("b", Released, 2, "c"),
                ("c", Orb, 2, "b"),
            ]);
            assert_eq!(n, Next::Adopt(at("c")));
        }
        assert!(stuck(next(&[
            ("a", Released, 1, "b"),
            ("b", Nothing, 0, "")
        ])));
        assert_eq!(
            next(&[("a", Released, 1, "b"), ("b", Staged, 1, "a")]),
            send("b", 1, MoveStep::Activate),
            "b was set back to before it was told"
        );
        // In a circle, by agents that contradict each other.
        assert!(stuck(next(&[
            ("a", Released, 1, "b"),
            ("b", Released, 2, "a")
        ])));
    }

    /// A fence is lifted only once the target says it has nothing.
    #[test]
    fn a_fence_stays_until_the_target_has_nothing() {
        let fenced = ("a", Fenced, 1, "b");
        assert_eq!(next(&[fenced]), send("b", 1, MoveStep::Query));
        assert_eq!(
            next(&[fenced, ("b", Nothing, 0, "")]),
            send("a", 1, MoveStep::Unfence)
        );
        for part in [Partial, Staged] {
            assert_eq!(
                next(&[fenced, ("b", part, 1, "a")]),
                send("b", 1, MoveStep::Discard)
            );
        }
        assert!(stuck(next(&[fenced, ("b", Unclear, 0, "")])));
        // What b did with the orb before says nothing about this move: it was thrown away.
        for before in [Fenced, Released] {
            let mut h = held(&[("a", Fenced, 2, "b"), ("b", before, 1, "a")]);
            h.get_mut(&at("b")).unwrap().took = false;
            let n = trace(&at("a"), 5, &h, &|_| Reach::Here, false);
            assert_eq!(n, send("a", 2, MoveStep::Unfence));
            // An answer about another move does not count.
            h.get_mut(&at("b")).unwrap().about = Some(m(9));
            let n = trace(&at("a"), 5, &h, &|_| Reach::Here, false);
            assert_eq!(n, send("b", 2, MoveStep::Query));
        }
        // What this agent said is old: b had the orb, gave it back, and is getting it again.
        let mut h = held(&[("a", Fenced, 1, "b"), ("b", Partial, 3, "a")]);
        h.get_mut(&at("b")).unwrap().about = Some(m(1));
        h.get_mut(&at("a")).unwrap().checked = false;
        let n = trace(&at("a"), 5, &h, &|_| Reach::Here, false);
        assert_eq!(n, send("a", 1, MoveStep::Query));
        let away = |l: &Location| {
            if *l == at("a") {
                Reach::Away
            } else {
                Reach::Here
            }
        };
        assert!(stuck(trace(&at("a"), 5, &h, &away, false)));
        // An orb there that did not come by this move.
        let mut h = held(&[fenced, ("b", Orb, 0, "")]);
        h.get_mut(&at("b")).unwrap().took = false;
        assert!(stuck(trace(&at("a"), 5, &h, &|_| Reach::Here, false)));
        // Not from its records alone.
        let mut h = held(&[fenced, ("b", Nothing, 0, "")]);
        h.get_mut(&at("b")).unwrap().checked = false;
        let n = trace(&at("a"), 5, &h, &|_| Reach::Here, false);
        assert_eq!(n, send("b", 1, MoveStep::Query));
        for (reach, old_copy, free) in [
            (Reach::Away, false, false),
            (Reach::Away, true, false),
            (Reach::Removed, false, false),
            (Reach::Removed, true, true),
        ] {
            let r = |l: &Location| if *l == at("b") { reach } else { Reach::Here };
            let n = trace(&at("a"), 5, &held(&[fenced]), &r, old_copy);
            assert_eq!(
                n == send("a", 1, MoveStep::Unfence),
                free,
                "{reach:?}: {n:?}"
            );
        }
        // Gone for good is gone, whatever an operator says.
        let r = |l: &Location| {
            if *l == at("b") {
                Reach::Removed
            } else {
                Reach::Here
            }
        };
        assert!(stuck(trace(
            &at("a"),
            5,
            &held(&[("a", Released, 1, "b")]),
            &r,
            true
        )));
    }

    /// The recorded agent has a complete copy it was never told to use.
    #[test]
    fn a_staged_orb_is_used_unless_its_source_has_the_orb() {
        let staged = ("a", Staged, 1, "b");
        assert_eq!(next(&[staged]), send("b", 1, MoveStep::Query));
        for h in [Fenced, Released, Nothing] {
            assert_eq!(
                next(&[staged, ("b", h, 1, "a")]),
                send("a", 1, MoveStep::Activate)
            );
        }
        assert_eq!(next(&[staged, ("b", Orb, 0, "")]), Next::Adopt(at("b")));
    }

    /// Neither this database nor the old agent remembers the move, both being restored: the
    /// new agent's commands show that it is where the orb went.
    #[test]
    fn newer_commands_show_where_the_orb_is() {
        let here = |issued, held: &[_]| {
            let mut h = super::tests::held(held);
            if let Some(a) = h.get_mut(&at("a")) {
                a.generation = 3;
            }
            trace(&at("a"), issued, &h, &|_| Reach::Here, false)
        };
        let (a, b) = (("a", Orb, 0, ""), ("b", Orb, 1, "a")); // at generations 3 and 5
        assert_eq!(here(4, &[b]), Next::Adopt(at("b")));
        assert_eq!(here(4, &[a, b]), Next::Adopt(at("b")));
        // The last command: the recorded agent is asked whether it had it.
        assert!(matches!(here(5, &[b]), Next::Send(l, _, MoveStep::Query) if l == at("a")));
        assert_eq!(here(5, &[a, b]), Next::Adopt(at("b")));
        // Older: a copy.
        assert_eq!(here(6, &[b]), Next::Fine);
        assert_eq!(here(4, &[("b", Staged, 1, "a")]), Next::Fine);
    }

    /// Copies go only when the orb's agent has just said that it has the orb.
    #[test]
    fn copies_are_deleted_only_against_a_confirmation() {
        let release = MoveStep::Release { leftover: None };
        let run = |all: &[(&str, Holding, u128, &str)]| {
            leftover(&at("a"), &held(all), &|_| Reach::Here, &[])
        };
        let copy = ("b", Fenced, 1, "a");
        assert_eq!(run(&[copy]), send("a", 1, MoveStep::Query));
        assert_eq!(run(&[copy, ("a", Orb, 1, "b")]), send("b", 1, release));
        assert_eq!(run(&[copy, ("a", Nothing, 0, "")]), Next::Fine);
        assert_eq!(run(&[copy, ("a", Unclear, 0, "")]), Next::Fine);
        let mut h = held(&[copy, ("a", Orb, 1, "b")]);
        h.get_mut(&at("a")).unwrap().generation = 4;
        let n = leftover(&at("a"), &h, &|_| Reach::Here, &[]);
        assert_eq!(n, Next::Fine, "the copy is newer");
        let keep = [at("b")];
        let n = leftover(&at("a"), &held(&[copy]), &|_| Reach::Here, &keep);
        assert_eq!(n, Next::Fine);
        // Nobody says how this one came to be there.
        assert_eq!(run(&[("b", Orb, 0, ""), ("a", Orb, 1, "b")]), Next::Fine);
        for part in [Partial, Staged] {
            let part = ("b", part, 2, "a");
            assert_eq!(run(&[part]), send("b", 2, MoveStep::Discard));
        }
    }
}
