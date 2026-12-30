//! `orbd agent drain`: asks the coordinator for one orb after the other to get off an agent
//! (`coordinator::leaving`). It keeps nothing: run again, it goes on.

use super::orbs::{fetch, progress};
use super::status::close;
use super::{CliError, Exit, orbs_client};
use orbd_proto::control::v1 as pb;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

const TICK: Duration = Duration::from_secs(1);

async fn orbs(socket: &Path) -> Result<Vec<pb::OrbInfo>, CliError> {
    let next = "run it again once the coordinator is there: it goes on";
    Ok(fetch(socket).await.map_err(|e| e.hint(next))?.orbs)
}

/// What became of `ask`'s orb, empty if that takes a while yet; or why it stays.
async fn leave(
    socket: &Path,
    ask: pb::LeaveAgentRequest,
) -> Result<Result<String, String>, CliError> {
    let r = orbs_client(socket).await?.leave_agent(ask).await;
    if r.is_err() {
        // That says nothing of the orb if the coordinator is gone.
        orbs(socket).await?;
    }
    let r = r.map(|r| r.into_inner().message);
    Ok(r.map_err(|s| s.message().to_owned()))
}

pub async fn drain(socket: &Path, id: &str, lose_processes: bool) -> Result<String, CliError> {
    static STOP: AtomicBool = AtomicBool::new(false);
    tokio::spawn(async {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("stops after the present move; Ctrl-C again: now, and the move goes on");
        STOP.store(true, SeqCst);
        let _ = tokio::signal::ctrl_c().await;
        std::process::exit(130);
    });
    let ask = |o: &pb::OrbInfo| pb::LeaveAgentRequest {
        amp_orb_id: o.amp_orb_id.clone(),
        agent_id: id.into(),
        lose_processes,
    };
    let mut last = String::new();
    let mut say = |m: String| {
        if m != last {
            println!("{m}");
            last = m;
        }
    };
    print!("{}", close(socket, id).await?.1);
    let mut stays = BTreeMap::new();
    while !STOP.load(SeqCst) {
        let orbs = orbs(socket).await?;
        let here = orbs.iter().filter(|o| o.agent_id == id);
        let here = here.filter(|o| !stays.contains_key(&o.amp_orb_id));
        let (run, rest): (Vec<_>, Vec<_>) = here.partition(|o| o.state == "running");
        let (mut waits, mut refused) = (Vec::new(), Vec::new());
        for o in rest {
            match &*o.state {
                "asleep" | "stopped" => match leave(socket, ask(o)).await? {
                    Ok(_) => waits.push(o),
                    Err(why) => refused.push((o, why)),
                },
                _ if o.open_command.is_some() => waits.push(o),
                _ => {} // what is said of it at the end is enough
            }
        }
        // One may be on its way already, from before this was run again.
        let moving = orbs.iter().find(|o| o.r#move.is_some());
        if !(run.is_empty() && waits.is_empty() && moving.is_none()) {
            let mut m = format!("{} to be moved, {} to be stored", run.len(), waits.len());
            if let Some(o) = waits.iter().find(|o| o.no_backup.starts_with("failing")) {
                m += &format!("; {}: {}", o.amp_orb_id, o.no_backup);
            }
            say(m);
        } else if refused.is_empty() {
            break;
        }
        if let (None, Some(o)) = (moving, run.first()) {
            let left = tokio::select! {
                r = leave(socket, ask(o)) => r?,
                () = progress(socket, &o.amp_orb_id) => unreachable!("it never ends"),
            };
            match left {
                Ok(m) if m.is_empty() => tokio::time::sleep(TICK).await,
                Ok(m) => say(format!("{}: {m}", o.amp_orb_id)),
                Err(why) => refused.push((o, why)),
            }
        } else {
            tokio::time::sleep(TICK).await;
        }
        for (o, why) in refused {
            say(format!("{} stays", o.amp_orb_id));
            stays.insert(o.amp_orb_id.clone(), why);
        }
    }

    // By what decides whether it may be removed.
    let (r, _) = close(socket, id).await?;
    let mut lines = Vec::new();
    for l in r.held.into_iter().chain(r.moves) {
        let amp = l.split(": ").next().unwrap_or_default();
        let why = stays.get(amp).map(|why| format!("{amp}: {why}"));
        lines.push(why.unwrap_or(l));
    }
    if !r.unknown.is_empty() {
        lines.push(format!("there may be more: {}", r.unknown));
    }
    if STOP.load(SeqCst) {
        lines.push(format!("stopped: `orbd agent drain {id}` goes on"));
    } else {
        // Those in the store that would not wake as they are without it.
        for o in orbs(socket).await?.iter().filter(|o| o.stored) {
            let mut left = leave(socket, ask(o)).await?;
            while left.as_ref().is_ok_and(String::is_empty) {
                tokio::time::sleep(TICK).await;
                left = leave(socket, ask(o)).await?;
            }
            lines.extend(left.err().map(|why| format!("{}: {why}", o.amp_orb_id)));
        }
    }
    if lines.is_empty() {
        return Ok(format!("{id} is empty: it can be switched off\n"));
    }
    println!("left on {id}, or in need of it:\n  {}", lines.join("\n  "));
    let m = format!("{id} is not empty: do not switch it off for good");
    Err(CliError::new(Exit::Failed, m))
}
