//! Orbs that an agent has and this database does not know: it is a new coordinator's, or an
//! older copy.
//!
//! One whose last record in the backup store names that agent is taken over by itself. Any
//! other takes an operator's word (`orbd orb locate <orb> --on <agent>`): the agent may have
//! an old copy, and which orbs it has is all it is trusted with. Until then, and while the
//! store has a backup of a thread's orb that no agent reported, a spawn for the thread is
//! refused: a new orb would hide the one it has.

use super::core::{Core, demand};
use super::moves::{self, name};
use super::store;
use crate::backend::fleet::backup;
use crate::model::*;
use anyhow::Result;
use rusqlite::TransactionBehavior;

/// What an agent said of an orb that is not known here.
#[derive(Clone, Debug)]
pub(super) struct Unknown {
    pub generation: u64,
    pub state: OrbState,
    /// It only saved the orb for its restart.
    pub saved: bool,
    pub definition: Option<OrbDefinition>,
}

impl Core {
    /// Takes over the orbs that the store's records place where they are.
    pub(super) async fn take_over_found(&mut self) -> Result<()> {
        if self.unknown_orbs.is_empty() {
            return Ok(());
        }
        let known = self.db.call(|c| backup::unknown(c, None)).await?;
        let mut due = Vec::new();
        for ((at, id), u) in &self.unknown_orbs {
            let Some(k) = known.get(id) else { continue };
            let alone = self.unknown_orbs.keys().filter(|(_, o)| o == id).count() == 1;
            let old = u.generation < k.orb.observation.generation;
            if k.orb.location == *at && !k.deleted && !u.saved && alone && !old {
                due.push((at.clone(), k.orb.clone()));
            }
        }
        for (at, orb) in due {
            if let Err(why) = self.take_over(&at, orb).await? {
                tracing::debug!(%why, "an orb is not taken over");
            }
        }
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
        orb.location = at.clone();
        let need = demand(&self.policy, &orb.spec.template);
        let taken = self
            .db
            .call(move |c| {
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let i = &orb.identity;
                let (ep, amp) = (i.amp_endpoint.as_str(), i.amp_orb_id.as_str());
                if let Some(o) = store::get_orb_by_identity(&tx, ep, amp)? {
                    if !matches!(o.observation.state.last_known(), StableOrbState::Deleted) {
                        return Ok(Err(format!("the thread has another orb, {}", o.id)));
                    }
                    store::retire_orb(&tx, o.id)?;
                }
                store::insert_found_orb(&tx, &orb, now)?;
                if *orb.observation.state.last_known() == StableOrbState::Running {
                    store::reserve_running(&tx, orb.id, need)?;
                }
                backup::used_elsewhere(&tx, orb.id, said, now)?;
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
                    copies.push((l.clone(), u.clone()));
                }
                *o != id
            });
            for (l, u) in copies {
                self.copy_reported(&l, id, u.generation, &u.state, u.saved)
                    .await?;
            }
        }
        Ok(taken)
    }

    /// An operator says that `agent` has the thread's orb, which is not known here.
    pub(super) async fn locate_found(
        &mut self,
        amp: &AmpOrbId,
        agent: &AgentId,
    ) -> Result<std::result::Result<String, String>> {
        let thread = amp.as_str().to_owned();
        let known = self
            .db
            .call(move |c| backup::unknown(c, Some(&thread)))
            .await?;
        let mut found = Vec::new();
        for ((at, id), u) in &self.unknown_orbs {
            if name(at) != agent.as_str() {
                continue;
            }
            let d = u.definition.as_ref();
            if let Some(k) = known.get(id) {
                found.push((at.clone(), k.orb.clone()));
            } else if let Some(d) = d.filter(|d| d.identity.amp_orb_id == *amp) {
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
                found.push((at.clone(), orb));
            }
        }
        let Some((at, orb)) = found.pop().filter(|_| found.is_empty()) else {
            return Ok(Err(match found.is_empty() {
                true => format!("no orb {amp}: {agent} does not say that it has one either"),
                false => format!("{agent} has several orbs of {amp}"),
            }));
        };
        let taken = self.take_over(&at, orb).await?;
        Ok(taken.map(|()| format!("{amp} is on {agent}: taken over from there")))
    }

    /// The orb that the thread has somewhere, though this database knows none, and the way to
    /// it.
    pub(super) async fn found_of(&self, amp: &AmpOrbId) -> Result<Option<String>> {
        let thread = amp.as_str().to_owned();
        let (known, blank) = self
            .db
            .call(move |c| Ok((backup::unknown(c, Some(&thread))?, store::is_blank(c)?)))
            .await?;
        for ((at, id), u) in &self.unknown_orbs {
            let of_it = |d: &OrbDefinition| d.identity.amp_orb_id == *amp;
            let ours = known.contains_key(id) || u.definition.as_ref().is_some_and(of_it);
            if ours && !known.get(id).is_some_and(|k| k.deleted) {
                let at = name(at);
                return Ok(Some(format!(
                    "{at} has an orb of this thread, which this coordinator does not know: \
                     `orbd orb locate {amp} --on {at}` takes it over"
                )));
            }
        }
        if let Some(k) = known.values().find(|k| !k.deleted) {
            let ago = crate::cli::age(unix_ms_now().saturating_sub(k.rest_ms));
            return Ok(Some(format!(
                "the thread's orb was on {}, which does not say now that it has it. Connect that \
                 agent, or bring the orb back from its backup, made {ago} ago (`orbd orb restore \
                 {amp} --to <agent>`), or let the thread start over (`orbd orb delete --force \
                 {amp}`)",
                name(&k.orb.location)
            )));
        }
        let reads = self.backups.as_ref().is_some_and(|b| !b.is_ready());
        Ok((blank && reads).then(|| {
            "this coordinator is new, and has yet to read in the backup store which orbs there \
             are (see `orbd status`)"
                .into()
        }))
    }

    /// For an operator who named an orb that is not known here.
    pub(super) async fn no_orb(&self, amp: &AmpOrbId) -> Result<String> {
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
