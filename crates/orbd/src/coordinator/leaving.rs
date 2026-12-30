//! An orb that is to get off an agent that an operator empties (`orbd agent drain`). One that runs
//! is moved as by `orbd orb move`. One at rest only has to be in
//! the store: from there it wakes elsewhere by itself. Nothing is recorded: the command asks for
//! one orb after the other, and again after a restart.

use super::core::Core;
use super::errand::{at_rest, runs};
use super::hosts::{OrbReply, name};
use super::pull::{Latest, asleep};
use super::turns::Host;
use crate::backend::fleet::backup::Handle;
use crate::model::*;
use anyhow::Result;
use tonic::Status as GrpcStatus;

/// What became of it, empty if that takes a while yet; or why it stays.
type Left = std::result::Result<String, String>;

impl Core {
    /// `lose_processes`: also if no other agent can restore its programs. Its files are never lost.
    pub(super) async fn leave(
        &mut self,
        id: AmpOrbId,
        from: AgentId,
        lose_processes: bool,
        reply: OrbReply,
    ) -> Result<()> {
        let orb = match self.orb_named(&id).await? {
            Ok(orb) => orb,
            Err(status) => {
                let _ = reply.send(Err(status));
                return Ok(());
            }
        };
        let from = Location::Fleet {
            backend_id: orb.location.backend_id().clone(),
            agent_id: from,
        };
        let store = self.backups.clone().filter(|b| b.is_configured());
        let target = &orb.spec.template.target;
        let settles = self.settling() && self.may_come(orb.location.backend_id(), target);
        let left = if let Some(store) = store {
            if settles || self.errands.contains_key(&orb.id) {
                Ok(String::new())
            } else if let Some(v) = orb.location.stored() {
                self.wakes_without(&orb, v, &from, &store, lose_processes)
                    .await?
            } else if orb.location != from {
                Ok(format!("it is on {}", name(&orb.location)))
            } else if runs(&orb) {
                match self.elsewhere(&orb, lose_processes).await? {
                    Ok((to, other_pool)) => {
                        let go = self.start_errand(orb, to, lose_processes, other_pool, reply);
                        return go.await;
                    }
                    Err(why) => Err(why),
                }
            } else if at_rest(&orb) {
                match self.latest(&orb).await? {
                    Latest::Yes => store.hurry(&orb).map_or(Ok(String::new()), Err),
                    Latest::Asked => Ok(String::new()),
                    Latest::No(r) => Err(r.message),
                }
            } else {
                Err("it is faulted: `orbd orb show` says why".into())
            }
        } else {
            Err(
                "orbs leave an agent only through the store, and this coordinator has none \
                 (docs/store.md)"
                    .into(),
            )
        };
        let _ = reply.send(left.map_err(GrpcStatus::failed_precondition));
        Ok(())
    }

    /// Where `orb`, which runs, goes from its agent, and whether that is in the pool that its own
    /// overflows into: with its programs if it can, as if it woke from the store.
    async fn elsewhere(
        &self,
        orb: &OrbRecord,
        lose_processes: bool,
    ) -> Result<std::result::Result<(AgentId, bool), String>> {
        let (at, source) = (name(&orb.location), self.orb_host(&orb.location, orb));
        let Some(its) = source.store else {
            let why = format!("{at} does without the store: {}", source.refused);
            return Ok(Err(why));
        };
        let own = self.belongs(orb, source.pool);
        let over = self.overflow_of(orb, own.as_ref());
        let all = self.backend_of(&orb.location);
        let mut all = all.map_or(vec![], |b| b.orb_hosts(&orb.spec.template.target));
        all.retain(|(at, h)| {
            let fits = h.store.as_ref().is_some_and(|s| s.needs == its.needs);
            fits && h.connected && *at != orb.location && self.closed(at).is_none()
        });
        let mut why = "none is there that could go on with its programs".to_owned();
        for keeps in [true, false] {
            for (guest, pool) in [(false, &own), (true, &over)] {
                let these = all.iter().filter(|(_, h)| {
                    let same = h.store.as_ref().is_some_and(|s| s.memory == its.memory);
                    pool.is_some() && h.pool == *pool && same == keeps
                });
                let these: Vec<_> = these.map(|(at, _)| at.clone()).collect();
                if these.is_empty() {
                    continue;
                }
                if !keeps && !lose_processes {
                    why += ". Without its programs it may fit elsewhere: --lose-processes accepts that";
                    break;
                }
                let bytes = self.bytes_to_move(orb, keeps);
                let room = self.room_to_fetch(orb, these, bytes, pool.clone(), guest);
                match room.await? {
                    Ok(at) => return Ok(Ok((AgentId::new(name(&at)), guest))),
                    Err(r) => why = r.message,
                }
            }
        }
        // Said of the agent that is emptied, too.
        if let Some(c) = self.closed(&orb.location) {
            why = why.replace(&format!("; {}", c.refusal(&at)), "");
        }
        Ok(Err(format!("no other agent can take it: {why}")))
    }

    /// Whether `orb`, stored as `v`, can wake as it is without the agent `from`.
    async fn wakes_without(
        &self,
        orb: &OrbRecord,
        v: &OrbVersion,
        from: &Location,
        store: &Handle,
        lose_processes: bool,
    ) -> Result<Left> {
        store.no_hurry(orb.id);
        let s = match store.stored(orb.id, v).await {
            Ok(s) => s,
            Err(e) => return Ok(Err(format!("{e:#}"))),
        };
        let hosts = self.hosts_for(orb, Some(&s), v).await?;
        let (its, others): (Vec<_>, Vec<_>) = hosts.iter().partition(|h| h.at == *from);
        let programs = asleep(orb) && s.memory.is_some();
        Ok(wakes(
            its.iter().any(|h| h.keeps),
            &others,
            programs && !s.record.synced,
            lose_processes,
        ))
    }
}

/// `here`: the agent that is emptied could wake it as it is. `unsynced`: only its memory is sure to
/// have all of its files.
fn wakes(here: bool, others: &[&Host], unsynced: bool, lose_processes: bool) -> Left {
    let stored = "it is in the store";
    if !here || others.iter().any(|h| h.able()) {
        return Ok(stored.into());
    }
    let boots = others.iter().any(|h| h.fetches && !h.keeps);
    Err(match (boots, unsynced) {
        (false, _) => format!("{stored}, but no other agent can run it now"),
        (true, true) => format!(
            "{stored}, but no other agent can restore its memory, which may hold files that its \
             disk lacks: let it wake and sleep again first"
        ),
        (true, false) if lose_processes => {
            return Ok(format!(
                "{stored}, and boots from its disk on its next wake"
            ));
        }
        (true, false) => format!(
            "{stored}, but no other agent can restore its programs. --lose-processes gives them \
             up: it then boots from its disk on its next wake"
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::super::turns::Is;
    use super::*;

    #[test]
    fn who_wakes_without_an_agent() {
        let host = |keeps, open: bool| Host {
            at: Location::Fleet {
                backend_id: BackendId::new("fleet"),
                agent_id: AgentId::new("other"),
            },
            is: match open {
                true => Is::Open,
                false => Is::No(String::new()),
            },
            guest: false,
            keeps,
            fetches: open,
            copy: false,
            fetched: false,
            named: false,
        };
        let (able, lossy, away) = (host(true, true), host(false, true), host(true, false));
        let left = |others: &[&Host], unsynced, lose| wakes(true, others, unsynced, lose);
        assert!(left(&[&lossy, &able], true, false).is_ok());
        // Its programs only on the operator's word, its files never.
        let why = |l: Left| l.unwrap_err();
        assert!(why(left(&[&lossy, &away], false, false)).contains("--lose-processes"));
        assert!(left(&[&lossy], false, true).unwrap().contains("boots"));
        assert!(why(left(&[&lossy], true, true)).contains("files"));
        for lose in [false, true] {
            assert!(why(left(&[&away], false, lose)).contains("no other agent can run it"));
        }
        // The agent could not wake it as it is either.
        assert!(wakes(false, &[&lossy], true, false).is_ok());
    }
}
