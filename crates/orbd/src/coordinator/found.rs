//! Orbs that an agent has and this database does not know: it is a new coordinator's, or an
//! older copy.
//!
//! One that the backup store places on that agent is taken over by itself, unless the store
//! knows of a use that the agent does not ([`doubt`]). Any other takes an operator's word
//! (`orbd orb locate <orb> --on <agent>`): the agent may have an old copy, and which orbs it has
//! is all it is trusted with. So does what the agent itself calls a copy of what is stored: another
//! may have woken the orb since. Until then, and while the store has a backup of a thread's orb
//! that no agent reported, a spawn for the thread is refused: a new orb would hide the one it
//! has.
//!
//! Nor does a new coordinator make any new orb until an operator says that all hosts are back
//! ([`store::hosts_unconfirmed`]): an orb without a backup is not known before its host is.

use super::core::{Core, Msg, demand};
use super::moves::{self, name};
use super::store;
use crate::backend::ObservedOrb;
use crate::backend::fleet::backup;
use crate::backend::fleet::backup::{At, Known, Said, Told};
use crate::model::*;
use anyhow::Result;
use orbd_proto::control::v1 as pb;
use rusqlite::TransactionBehavior;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tonic::Status as GrpcStatus;

pub type Views = Arc<Mutex<Vec<pb::UnknownOrb>>>;

/// What an agent said of an orb that is not known here.
#[derive(Clone, Debug)]
pub(super) struct Unknown {
    pub generation: u64,
    pub state: OrbState,
    /// It only saved the orb for its restart.
    pub saved: bool,
    /// It says that this is only a copy, of this version.
    pub copy: Option<OrbVersion>,
    pub definition: Option<OrbDefinition>,
    /// It set the orb aside to move there, and that agent may have it by now.
    pub aside: Option<String>,
}

/// Why what `at` has may be older than the orb, by its own word and what the store says.
fn doubt(k: Option<&Known>, at: &Location, u: &Unknown) -> Option<String> {
    if let Some(peer) = &u.aside {
        return Some(format!("it was moving to {peer}, which may have it"));
    }
    let k = k?;
    if k.deleted {
        return Some("the backup store says that the orb was deleted".into());
    }
    if let (Some(copy), Some(last)) = (&u.copy, &k.stored) {
        return match (copy == last, k.used_after) {
            (true, None) => None,
            (true, _) => Some("the orb was used after that was stored".into()),
            _ => Some("the backup store has another state of the orb".into()),
        };
    }
    if k.stored.is_some() && u.generation > k.generation {
        return None; // it was started there from the store, which has yet to hear of it
    }
    if k.home != name(at) {
        return Some(match &*k.home {
            "" if k.stored.is_some() => "an operator had the orb restored after that".into(),
            "" => "what the backup store says of where the orb is cannot be read".into(),
            home => format!("the backup store says that the orb is on {home}"),
        });
    }
    if k.used_after.is_some_and(|g| u.generation <= g) {
        return Some("the orb was used after what that agent knows of".into());
    }
    (u.generation < k.orb.observation.generation)
        .then(|| "the orb's last backup is newer than that".into())
}

/// What `--force` does where the store cannot be told of an orb's place first.
pub(super) const SAID_LATER: &str = ". Try again; --force goes ahead, and the store hears of it \
     later: if this coordinator is lost before, a new one may take an old copy elsewhere for the orb";

impl Core {
    /// Has the store say that `orb` is at `at`, then sends `next` what came of it. The
    /// coordinator does not wait for it.
    pub(super) fn say_first(
        &self,
        orb: OrbId,
        generation: u64,
        at: At,
        next: impl FnOnce(Said) -> Msg + Send + 'static,
    ) {
        let (backups, tx) = (self.backups.clone(), self.self_tx.clone());
        tokio::spawn(async move {
            let said = match backups {
                Some(b) => b.will_be(orb, generation, at).await,
                None => Ok(Told::default()),
            };
            let _ = tx.send(next(said)).await;
        });
    }

    /// The agents other than `at` that say they have the orb, and may have it as it is.
    fn others(&self, at: &Location, id: OrbId, k: Option<&Known>) -> Vec<String> {
        let all = self.unknown_orbs.iter();
        let others = all.filter(|((l, o), u)| *o == id && l != at && doubt(k, l, u).is_none());
        others.map(|((l, _), _)| name(l)).collect()
    }

    /// The thread's orbs among those that are not known here.
    fn unknown_of<'a>(
        &'a self,
        amp: &AmpOrbId,
        known: &HashMap<OrbId, Known>,
    ) -> Vec<(&'a Location, OrbId, &'a Unknown)> {
        let all = self.unknown_orbs.iter();
        let ours = all.filter(|((_, id), u)| {
            let said = |d: &OrbDefinition| d.identity.amp_orb_id == *amp;
            known.contains_key(id) || u.definition.as_ref().is_some_and(said)
        });
        ours.map(|((at, id), u)| (at, *id, u)).collect()
    }

    /// Whether `agent` says that it has an orb of the thread which is not known here.
    pub(super) async fn has_unknown(&self, amp: &AmpOrbId, agent: &AgentId) -> Result<bool> {
        let thread = amp.as_str().to_owned();
        let known = move |c: &mut _| backup::unknown(c, Some(&thread));
        let known = self.db.call(known).await?;
        let mut found = self.unknown_of(amp, &known).into_iter();
        Ok(found.any(|(at, ..)| name(at) == agent.as_str()))
    }

    /// Takes over the orbs that the store's records place where they are, and tells the
    /// operators' API of the others.
    pub(super) async fn take_over_found(&mut self) -> Result<()> {
        if self.unknown_orbs.is_empty() {
            self.unknown_views
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
            return Ok(());
        }
        let known = self.db.call(|c| backup::unknown(c, None)).await?;
        let mut due = Vec::new();
        for ((at, id), u) in &self.unknown_orbs {
            let Some(k) = known.get(id) else { continue };
            let sure = doubt(Some(k), at, u).is_none() && self.others(at, *id, Some(k)).is_empty();
            if !u.saved && u.copy.is_none() && sure {
                due.push((at.clone(), k.orb.clone()));
            }
        }
        for (at, orb) in due {
            if let Err(why) = self.take_over(&at, orb).await? {
                tracing::debug!(%why, "an orb is not taken over");
            }
        }
        let left = self.unknown_orbs.iter().map(|((at, id), u)| {
            let said = u.definition.as_ref().map(|d| &d.identity);
            let amp = known.get(id).map(|k| &k.orb.identity).or(said);
            pb::UnknownOrb {
                agent_id: name(at),
                orb_id: id.to_string(),
                amp_orb_id: amp.map_or_else(String::new, |i| i.amp_orb_id.to_string()),
            }
        });
        let mut left: Vec<_> = left.collect();
        left.sort_by(|a, b| (&a.agent_id, &a.amp_orb_id).cmp(&(&b.agent_id, &b.amp_orb_id)));
        *self.unknown_views.lock().unwrap_or_else(|e| e.into_inner()) = left;
        Ok(())
    }

    /// Records `orb` as what `at` says it is there.
    async fn take_over(
        &mut self,
        at: &Location,
        mut orb: OrbRecord,
    ) -> Result<std::result::Result<(), String>> {
        let (id, amp) = (orb.id, orb.identity.amp_orb_id.clone());
        let Some(u) = self.unknown_orbs.get(&(at.clone(), id)).cloned() else {
            return Ok(Err(format!("{} does not say that it has it", name(at))));
        };
        let Some(said) = moves::sane_generation(orb.last_issued_generation, u.generation) else {
            return Ok(Err("it took far more commands than were ever issued".into()));
        };
        let now = unix_ms_now();
        orb.last_issued_generation = orb.last_issued_generation.max(said);
        let was = &orb.observation;
        if orb.location != *at || was.generation != said || was.state != u.state {
            orb.observation = VersionedObservation {
                state: u.state,
                generation: said,
                observed_at_unix_ms: now,
            };
        }
        orb.location = match &u.copy {
            Some(v) => Location::Stored {
                backend_id: at.backend_id().clone(),
                version: v.clone(),
            },
            None => at.clone(),
        };
        let (copy, from) = (u.copy.clone(), at.clone());
        let need = demand(&self.policy, &orb.spec.template);
        let taken = self
            .db
            .call(move |c| {
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let i = &orb.identity;
                let (ep, amp) = (i.amp_endpoint.as_str(), i.amp_orb_id.as_str());
                if let Some(o) = store::get_orb_by_identity(&tx, ep, amp)? {
                    if !matches!(o.observation.state.last_known(), StableOrbState::Deleted) {
                        return Ok(Err(format!(
                            "the thread has another orb by now, {} on {}. If that one is not \
                             needed, `orbd orb delete --force {amp}` it first",
                            o.id,
                            name(&o.location)
                        )));
                    }
                    store::retire_orb(&tx, o.id)?;
                }
                store::insert_found_orb(&tx, &orb, now)?;
                if let Some(v) = &copy {
                    super::stored::add_copy(&tx, orb.id, &from, v)?;
                }
                if *orb.observation.state.last_known() == StableOrbState::Running {
                    store::reserve_running(&tx, orb.id, need)?;
                }
                if copy.is_none() {
                    backup::used_elsewhere(&tx, orb.id, said, now)?;
                }
                tx.commit()?;
                Ok(Ok(()))
            })
            .await?;
        if taken.is_ok() {
            tracing::warn!(orb = %id, amp_orb_id = %amp, agent = %name(at), "took over an orb that this database did not know");
            // What others have of it is a copy.
            let mut copies = Vec::new();
            self.unknown_orbs.retain(|(l, o), u| {
                if *o == id && l != at {
                    copies.push((
                        l.clone(),
                        ObservedOrb {
                            id,
                            generation: u.generation,
                            state: u.state.clone(),
                            saved: u.saved,
                            copy: u.copy.clone(),
                        },
                    ));
                }
                *o != id
            });
            for (l, o) in copies {
                self.copy_reported(&l, &o).await?;
            }
        }
        Ok(taken)
    }

    /// An operator says that `agent` has the thread's orb, which is not known here.
    pub(super) async fn locate_found(
        &mut self,
        amp: &AmpOrbId,
        agent: &AgentId,
        force: bool,
        said: Option<Said>,
        reply: moves::MoveReply,
    ) -> Result<()> {
        let no = |reply: moves::MoveReply, why| {
            let _ = reply.send(Err(GrpcStatus::failed_precondition(why)));
            Ok(())
        };
        let thread = amp.as_str().to_owned();
        let known = self
            .db
            .call(move |c| backup::unknown(c, Some(&thread)))
            .await?;
        let mut found = Vec::new();
        for (at, id, u) in self.unknown_of(amp, &known) {
            if name(at) != agent.as_str() {
                continue;
            }
            let k = known.get(&id);
            let others = self.others(at, id, k).join(", ");
            let why = match others.is_empty() {
                true => doubt(k, at, u),
                false => Some(format!("{others} has it too, by what is said there")),
            };
            if let Some(why) = why.filter(|_| !force) {
                let why = format!(
                    "{agent} may have an old copy: {why}. Connect every host that may have the \
                     orb first; --force takes the one on {agent}"
                );
                return no(reply, why);
            }
            let there = match &u.copy {
                Some(v) => At::Store(v.clone()),
                None => At::Agent(agent.to_string()),
            };
            if let Some(k) = k {
                found.push((at.clone(), k.orb.clone(), u.generation, there));
            } else if let Some(d) = &u.definition {
                let orb = OrbRecord {
                    id: d.id,
                    identity: d.identity.clone(),
                    offering_id: d.offering_id.clone(),
                    spec: d.spec.clone(),
                    spec_digest: d.spec_digest.clone(),
                    location: at.clone(),
                    last_issued_generation: 0,
                    observation: VersionedObservation {
                        state: u.state.clone(),
                        generation: 0,
                        observed_at_unix_ms: 0,
                    },
                };
                found.push((at.clone(), orb, u.generation, there));
            }
        }
        let Some((at, orb, generation, there)) = found.pop().filter(|_| found.is_empty()) else {
            let why = match found.is_empty() {
                true => format!("no orb {amp}: {agent} does not say that it has one either"),
                false => format!("{agent} has several orbs of {amp}"),
            };
            return no(reply, why);
        };
        match &said {
            // The store hears of it first, and then this is asked again.
            None => {
                let (amp_orb_id, agent) = (amp.clone(), agent.clone());
                self.say_first(orb.id, generation, there, move |said| Msg::Copy {
                    amp_orb_id,
                    agent,
                    delete: false,
                    force,
                    said: Some(said),
                    reply,
                });
                return Ok(());
            }
            Some(Err(why)) if !force => return no(reply, why.clone() + SAID_LATER),
            Some(_) => {}
        }
        let (id, told) = (orb.id, matches!(said, Some(Ok(_))));
        let taken = self.take_over(&at, orb).await?;
        if !told && taken.is_ok() {
            self.db.call(move |c| backup::overrule(c, id)).await?;
        }
        let taken = taken.map(|()| format!("{amp} is on {agent}: taken over from there"));
        let _ = reply.send(taken.map_err(GrpcStatus::failed_precondition));
        Ok(())
    }

    /// The orb that the thread has somewhere, though this database knows none, and the way to
    /// it.
    pub(super) async fn found_of(&self, amp: &AmpOrbId) -> Result<Option<String>> {
        let thread = amp.as_str().to_owned();
        let (known, unconfirmed) = self
            .db
            .call(move |c| {
                let known = backup::unknown(c, Some(&thread))?;
                Ok((known, store::hosts_unconfirmed(c)?.is_some()))
            })
            .await?;
        let mut found = Vec::new();
        for (at, id, u) in self.unknown_of(amp, &known) {
            let k = known.get(&id);
            if !k.is_some_and(|k| k.deleted) {
                found.push((doubt(k, at, u), u.copy.is_some(), name(at)));
            }
        }
        // First those that may well be the orb.
        found.sort();
        match found.into_iter().next() {
            Some((None, true, at)) => {
                return Ok(Some(format!(
                    "{at} has this thread's orb as it was once stored. If no other agent has used \
                     it since, `orbd orb locate {amp} --on {at}` takes it over"
                )));
            }
            Some((None, false, at)) => {
                return Ok(Some(format!(
                    "{at} has an orb of this thread, which this coordinator does not know: \
                     `orbd orb locate {amp} --on {at}` takes it over"
                )));
            }
            Some((Some(why), _, at)) => {
                return Ok(Some(format!(
                    "{at} has an orb of this thread, but it may be an old copy: {why}. Connect \
                     every host that may have the orb; `orbd orb locate {amp} --on <agent>` takes \
                     one over"
                )));
            }
            None => {}
        }
        if let Some(k) = known.values().find(|k| !k.deleted) {
            let ago = crate::cli::age(unix_ms_now().saturating_sub(k.rest_ms));
            return Ok(Some(format!(
                "the thread's orb was on {}, which does not say now that it has it. Connect that \
                 agent, or bring the orb back from its backup, made {ago} ago (`orbd orb restore \
                 {amp} --to <agent>`), or let the thread start over (`orbd orb delete --force \
                 {amp}`)",
                if k.home.is_empty() {
                    "an agent whose name cannot be read"
                } else {
                    &k.home
                }
            )));
        }
        let Some(b) = self.backups.as_ref().filter(|b| b.is_configured()) else {
            return Ok(None);
        };
        Ok(unconfirmed.then(|| match b.is_ready() {
            false => "this coordinator is new, and has yet to read in the backup store which orbs \
                 there are (see `orbd status`)"
                .into(),
            true => "this coordinator is new, and the thread may have an orb on a host that is \
                 not back yet: there are no new orbs until an operator says that all are \
                 (`orbd agent confirm-hosts`)"
                .into(),
        }))
    }

    /// For an operator who named an orb that is not known here.
    pub(super) async fn no_orb(&self, amp: &AmpOrbId) -> Result<String> {
        if let Some(o) = self.given_up(amp).await?.first() {
            let left = super::core::left_on(o.location.backend_id());
            return Ok(format!("{amp} was given up or deleted already. {left}"));
        }
        let found = self.found_of(amp).await?;
        Ok(format!("no orb {amp}") + &found.map_or_else(String::new, |f| format!(": {f}")))
    }

    /// The thread lets go of the orb that only the store knows of: it counts as deleted, there
    /// too.
    pub(super) async fn forget_found(&mut self, amp: &AmpOrbId) -> Result<bool> {
        let (thread, now) = (amp.as_str().to_owned(), unix_ms_now());
        self.db
            .call(move |c| {
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let mut any = false;
                for (_, k) in backup::unknown(&tx, Some(&thread))? {
                    let mut orb = k.orb;
                    orb.observation.state = OrbState::known(StableOrbState::Deleted);
                    orb.observation.observed_at_unix_ms = now;
                    if !k.deleted {
                        store::insert_found_orb(&tx, &orb, now)?;
                        store::retire_orb(&tx, orb.id)?;
                        any = true;
                    }
                }
                tx.commit()?;
                Ok(any)
            })
            .await
    }
}
