//! `auto_move:`: an orb that gets a message while its agent is full moves to one with room,
//! and wakes there within the job. Whatever fails, exactly one agent has it.

use super::*;

const C: &str = "agent-c";
const SLOW: &str = "agent::move::part_ms=return(300)";

fn configure(c: &Cluster, yaml: &str) {
    let path = c.root().join("coordinator.yaml");
    let old = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{yaml}\n{old}")).unwrap();
}

/// amp-1 asleep on agent-a, whose room for one orb amp-2 has; the others of `c` have
/// room for as many as it was made for.
fn full_a(mut c: Cluster, auto_move: &str, a: &str, others: &[(&str, &str)]) -> Cluster {
    if !auto_move.is_empty() {
        configure(&c, &format!("auto_move: {auto_move}"));
    }
    c.start_coordinator("");
    c.start_agent_with(A, a, &ROOM_FOR_ONE);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "spawn amp-2");
    for (id, points) in others {
        c.start_agent(id, points);
    }
    c.wait_connected(1 + others.len());
    c
}

const ROOM_FOR_ONE: [(&str, &str); 2] = [
    ("ORBD_CAPACITY_VCPUS", "2"),
    ("ORBD_CAPACITY_MEMORY_MIB", "2048"),
];

fn two(auto_move: &str, a: &str, b: &str) -> Cluster {
    full_a(Cluster::new(&[A, B], 1), auto_move, a, &[(B, b)])
}

/// amp-1 runs on `agent`, and only there, with what it had.
fn assert_runs_on(c: &Cluster, agent: &str, restores: u64, payload: Option<&str>, what: &str) {
    let id = c.orb_id("amp-1");
    assert_eq!(agent_of(c), agent, "[{what}]");
    let s = c.fake_orb(agent, "amp-1");
    assert!(s.running, "[{what}]");
    let n = (s.counters.restores, s.counters.disk_creates);
    assert_eq!(n, (restores, 1), "[{what}] (restores, disks created)");
    if let Some(want) = payload {
        let got = digest(&payload_file(&state_dir(c, agent), id));
        assert_eq!(got, want, "[{what}] the disk's contents");
    }
    for other in [A, B, C].iter().filter(|a| **a != agent) {
        let there = load_orb_state(&state_dir(c, other), id).unwrap();
        assert!(there.is_none_or(|s| !s.disk), "[{what}] also on {other}");
    }
}

fn payload(c: &Cluster) -> String {
    digest(&payload_file(&state_dir(c, A), c.orb_id("amp-1")))
}

fn count(c: &Cluster, result: &str) -> u64 {
    let name = format!("orbd_auto_moves_total{{result=\"{result}\"}} ");
    let m = c.metrics().unwrap();
    let line = m.lines().find_map(|l| l.strip_prefix(name.as_str()));
    line.map_or(0, |v| v.parse().unwrap())
}

#[test]
fn a_wake_without_room_moves_the_orb() {
    let c = two("keep_processes", "", "");
    give_payload(&c, 5);
    let want = payload(&c);
    let j = c.dispatch("spawn", "amp-1", &[]);
    assert_ok(&j, "spawn");
    assert!(j.stderr.contains("moving it to agent-b"), "{}", j.stderr);
    settle(&c, "moved");
    assert_runs_on(&c, B, 1, Some(&want), "moved");
    assert_eq!((count(&c, "begun"), count(&c, "moved")), (1, 1));

    let show = c.admin(&["orb", "show", "amp-1", "--json"]).stdout;
    let v: serde_json::Value = serde_json::from_str(&show).unwrap();
    let m = &v["auto_move"];
    assert_eq!(
        (&m["state"], &m["from"], &m["to"]),
        (&"moved".into(), &A.into(), &B.into()),
        "{show}"
    );
    assert!(m["reason"].as_str().unwrap().contains("memory: needs"));
    let status = c.admin(&["status"]).stdout;
    let line = "amp-1: automatic move from agent-a to agent-b";
    assert!(status.contains(line), "{status}");

    // It is an ordinary orb there.
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_runs_on(&c, B, 2, Some(&want), "again");
}

/// Everything that keeps an orb where it is, said to whoever wrote the message.
#[test]
fn an_orb_that_cannot_move_stays() {
    let fake = |extra: &str| {
        format!(
            "runtime:\n  fake:\n    memory_preserving_sleep: true\n{extra}\n    \
             disk: {{ free_gib: 1000, total_gib: 2000 }}\n"
        )
    };
    let cases = [
        ("", "", "off"),
        ("never", "", "off"),
        (
            "keep_processes\nauto_move_exclude: [agent-b]",
            "",
            "agent-b is left out",
        ),
        (
            "keep_processes\nauto_move_exclude: [agent-a]",
            "",
            "agent-a is left out",
        ),
        (
            "always",
            "    no_moves: true",
            "agent-b cannot move fake orbs",
        ),
        ("always", "    arch: arm64", "arm64"),
        (
            "keep_processes",
            "    restore_identity: another-cpu",
            "loses them",
        ),
        ("always", "overflow", "overflow"),
        ("always", "full", "agent-b has no room either"),
    ];
    each(&cases, |(mode, b, why)| {
        let mut c = Cluster::new(&[A, B], 1);
        let special = ["overflow", "full"].contains(b);
        if !b.is_empty() && !special {
            c.set_agent_yaml(B, &fake(b));
        }
        let mut c = full_a(c, mode, "", &[]);
        match *b {
            "overflow" => c.start_agent_with_env(B, &[("ORBD_OVERFLOW", "true")]),
            _ => c.start_agent(B, ""),
        }
        c.wait_connected(2);
        if *b == "full" {
            assert_ok(&c.dispatch("spawn", "amp-3", &[]), "spawn amp-3");
        }
        let j = c.dispatch("spawn", "amp-1", &[]);
        assert_ne!(j.code, 0, "[{mode} {b}]");
        assert!(j.stderr.contains("lacks capacity"), "{}", j.stderr);
        match *why {
            "off" => assert!(!j.stderr.contains("not moved"), "{}", j.stderr),
            why => assert!(j.stderr.contains(why), "[{mode} {b}] {}", j.stderr),
        }
        assert!(moves(&c).is_empty());
        assert_eq!(count(&c, "begun"), 0, "[{mode} {b}]");
        assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause amp-2");
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "room again");
        assert_runs_on(&c, A, 1, None, why);
    });
}

#[test]
fn processes_are_lost_only_with_always() {
    let mut c = Cluster::new(&[A, B], 1);
    c.set_agent_yaml(B, OTHER_CPU);
    let c = full_a(c, "always", "", &[(B, "")]);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    settle(&c, "disk only");
    assert_runs_on(&c, B, 0, None, "disk only");
}

/// Of two agents with room, the one that keeps the processes: with `always` too. Once moved,
/// the orb stays for a while, though its new agent is full in turn.
#[test]
fn the_best_agent_gets_the_orb_and_keeps_it() {
    each(&[(B, C), (C, B)], |(other_cpu, best)| {
        let mut c = Cluster::new(&[A, B, C], 1);
        c.set_agent_yaml(other_cpu, OTHER_CPU);
        let c = full_a(c, "always", "", &[(B, ""), (C, "")]);
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
        settle(&c, best);
        assert_runs_on(&c, best, 1, None, best);

        assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
        assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause amp-2");
        for o in ["amp-3", "amp-4", "amp-5"] {
            assert_ok(&c.dispatch("spawn", o, &[]), o);
        }
        assert_ok(&c.dispatch("delete", "amp-2", &[]), "delete amp-2");
        for o in ["amp-3", "amp-4", "amp-5"] {
            let there = load_orb_state(&state_dir(&c, best), c.orb_id(o)).unwrap();
            if there.is_none() {
                assert_ok(&c.dispatch("delete", o, &[]), o);
            }
        }
        let j = c.dispatch("spawn", "amp-1", &[]);
        assert_ne!(j.code, 0);
        assert!(j.stderr.contains("it was moved by itself"), "{}", j.stderr);
        assert_eq!(count(&c, "begun"), 1);
    });
}

/// Two orbs want the room of agent-b: it is one's, and the other is told so at once. With
/// room for both, both go.
#[test]
fn two_wakes_at_once_do_not_share_room() {
    each(&[1, 2], |room| {
        let mut c = Cluster::new(&[A, B], *room);
        configure(&c, "auto_move: keep_processes");
        c.start_coordinator("");
        c.start_agent_with(A, SLOW, &ROOM_FOR_ONE);
        c.wait_connected(1);
        for o in ["amp-1", "amp-3"] {
            assert_ok(&c.dispatch("spawn", o, &[]), "spawn");
            assert_ok(&c.dispatch("pause", o, &[]), "pause");
        }
        assert_ok(&c.dispatch("spawn", "amp-2", &[]), "spawn amp-2");
        c.start_agent(B, "");
        c.wait_connected(2);
        let jobs = ["amp-1", "amp-3"].map(|o| c.dispatch_bg("spawn", o, &[]));
        let jobs = jobs.map(|j| j.join().unwrap());
        let ok = jobs.iter().filter(|j| j.code == 0).count() as u64;
        assert_eq!(ok, *room, "{}\n{}", jobs[0].stderr, jobs[1].stderr);
        for j in jobs.iter().filter(|j| j.code != 0) {
            assert!(j.stderr.contains("agent-b has no room"), "{}", j.stderr);
        }
        let on_b = c.fake_orbs(B).iter().filter(|o| o.running).count() as u64;
        assert_eq!(on_b, *room);
        settle(&c, "both");
    });
}

/// Neither may an orb created meanwhile take the room.
#[test]
fn a_new_orb_does_not_take_the_room() {
    let c = two("keep_processes", SLOW, "");
    give_payload(&c, 10);
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    let new = c.dispatch("spawn", "amp-9", &[]);
    assert_ne!(new.code, 0);
    assert!(
        new.stderr.contains("no host has capacity"),
        "{}",
        new.stderr
    );
    assert_ok(&job.join().unwrap(), "spawn");
    settle(&c, "kept");
    assert_runs_on(&c, B, 1, None, "kept");
}

/// Messages that come during the copy wait for it as the first does; a delete is done where
/// the orb went.
#[test]
fn jobs_during_the_copy_do_not_cancel_it() {
    let c = two("keep_processes", SLOW, "");
    give_payload(&c, 10);
    let id = c.orb_id("amp-1");
    let first = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    let second = c.dispatch_bg("spawn", "amp-1", &[("AMP_THREAD_ID", "T-other")]);
    std::thread::sleep(Duration::from_millis(500));
    let delete = c.dispatch_bg("delete", "amp-1", &[]);
    for (job, what) in [(first, "first"), (second, "second"), (delete, "delete")] {
        assert_ok(&job.join().unwrap(), what);
    }
    settle(&c, "deleted");
    assert_eq!((count(&c, "begun"), count(&c, "moved")), (1, 1));
    assert!(holders(&c, id).is_empty());
}

/// The agent chosen first is lost during the copy: the orb goes to the next one.
#[test]
fn a_target_lost_during_the_copy_is_replaced() {
    let c = Cluster::new(&[A, B, C], 1);
    let mut c = full_a(c, "keep_processes", SLOW, &[(B, ""), (C, "")]);
    give_payload(&c, 20);
    let want = payload(&c);
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    let show = c.admin(&["orb", "show", "amp-1", "--json"]).stdout;
    let v: serde_json::Value = serde_json::from_str(&show).unwrap();
    assert_eq!(v["auto_move"]["state"], "moving", "{show}");
    let (lost, next) = match v["moving_to"].as_str().unwrap() {
        B => (B, C),
        C => (C, B),
        other => panic!("{other}"),
    };
    c.kill_agent(lost);
    let job = job.join().unwrap();
    assert_ok(&job, "spawn");
    c.start_agent(lost, "");
    c.wait_connected(3);
    settle(&c, "next");
    wait_until(Duration::from_secs(30), "nothing to be left", || {
        let id = c.orb_id("amp-1");
        load_orb_state(&state_dir(&c, lost), id).unwrap().is_none()
    });
    assert_runs_on(&c, next, 1, Some(&want), "next");
    assert_eq!((count(&c, "begun"), count(&c, "failed")), (2, 1));
}

/// Without another one, the job says why, and the orb is as it was.
#[test]
fn a_move_that_fails_leaves_the_orb() {
    let c = two("keep_processes", "", "fake::stage_import=2*return");
    give_payload(&c, 5);
    let want = payload(&c);
    let why = "moving it to agent-b failed lately";
    // Tried twice for the first message, then left for a while, though it would work now.
    for _ in 0..2 {
        let job = c.dispatch("spawn", "amp-1", &[]);
        assert_ne!(job.code, 0);
        assert!(job.stderr.contains(why), "{}", job.stderr);
        assert_eq!((count(&c, "begun"), count(&c, "failed")), (2, 2));
        settle(&c, "failed");
    }
    assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause amp-2");
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "room again");
    assert_runs_on(&c, A, 1, Some(&want), "failed");
}

/// The only other agent is lost during the copy, and back for the next message.
#[test]
fn a_target_lost_and_back_gets_the_orb_later() {
    let mut c = two("keep_processes", SLOW, "");
    give_payload(&c, 20);
    let want = payload(&c);
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    c.kill_agent(B);
    let job = job.join().unwrap();
    assert_ne!(job.code, 0);
    assert!(job.stderr.contains("not moved"), "{}", job.stderr);
    c.start_agent(B, "");
    c.wait_connected(2);
    settle(&c, "lost");
    assert_eq!(holders(&c, c.orb_id("amp-1")), [A]);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "the next message");
    settle(&c, "back");
    assert_runs_on(&c, B, 1, Some(&want), "back");
}

/// The coordinator stops at every step of it: the job, still waiting, gets its orb.
#[test]
fn a_coordinator_crash_at_each_step_of_an_automatic_move() {
    let cases = [
        ("", "coordinator::move::fencing=return"),
        ("", "coordinator::move::copying=return"),
        ("", "coordinator::move::staged=return"),
        (
            "agent::move::damage=1*return(cut)",
            "coordinator::move::aborting=return",
        ),
        (
            "agent::move::damage=1*return(cut)",
            "coordinator::move::ending=return",
        ),
        ("", "coordinator::move::committed=return"),
        ("", "coordinator::move::activated=return"),
        // The wake itself, on the new agent.
        ("", "coordinator::command_committed=return"),
    ];
    each(&cases, |(a, points)| {
        let mut c = two("keep_processes", a, "");
        give_payload(&c, 5);
        let want = payload(&c);
        c.kill_coordinator();
        c.start_coordinator(points);
        c.wait_connected(2);
        let job = c.dispatch_bg("spawn", "amp-1", &[]);
        c.wait_coordinator_crash(CRASH);
        c.start_coordinator("");
        c.wait_connected(2);
        let job = job.join().unwrap();
        println!("[{points}] exit {}: {}", job.code, job.stderr);
        settle(&c, points);
        // One that asks before both agents have connected again is refused, not lost.
        if job.code != 0 {
            assert!(!c.fake_orb(A, "amp-1").running, "[{points}]");
            assert_ok(&c.dispatch("spawn", "amp-1", &[]), points);
            settle(&c, points);
        }
        assert_runs_on(&c, B, 1, Some(&want), points);
    });
}

/// A copy that will not be done in time goes on without the job: the next message finds the
/// orb where it can run, instead of beginning again.
#[test]
fn a_long_copy_goes_on_without_the_job() {
    let mut c = Cluster::new(&[A, B], 1);
    configure(&c, "auto_move: keep_processes");
    c.start_coordinator("coordinator::auto_move::takes=return(900)");
    c.start_agent_with(A, SLOW, &ROOM_FOR_ONE);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "spawn amp-2");
    c.start_agent(B, "");
    c.wait_connected(2);
    give_payload(&c, 40);
    for _ in 0..2 {
        let j = c.dispatch("spawn", "amp-1", &[]);
        assert_ne!(j.code, 0);
        let why = "being moved to agent-b, which takes longer than this message can wait: send \
                   it again in about 15 min";
        assert!(j.stderr.contains(why), "{}", j.stderr);
        assert_eq!(moves(&c)[0].1, "copying");
    }
    settle(&c, "without a job");
    assert_eq!((count(&c, "begun"), count(&c, "moved")), (1, 1));
    // Its room is kept for the message to come.
    assert_ne!(c.dispatch("spawn", "amp-9", &[]).code, 0);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "the next message");
    assert_runs_on(&c, B, 1, None, "without a job");
}

/// One that would take very long is not begun.
#[test]
fn a_very_long_copy_is_left_to_an_operator() {
    let mut c = two("keep_processes", "", "");
    c.kill_coordinator();
    c.start_coordinator("coordinator::auto_move::takes=return(3600)");
    c.wait_connected(2);
    let j = c.dispatch("spawn", "amp-1", &[]);
    assert_ne!(j.code, 0);
    assert!(j.stderr.contains("would take about 60 min"), "{}", j.stderr);
    assert_eq!(count(&c, "begun"), 0);
}

/// Room at home, before or during the copy, is better than a move.
#[test]
fn room_at_home_ends_the_move() {
    let c = two("keep_processes", SLOW, "");
    give_payload(&c, 40);
    let want = payload(&c);
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause amp-2");
    assert_ok(&job.join().unwrap(), "spawn");
    settle(&c, "home");
    assert_runs_on(&c, A, 1, Some(&want), "home");
    assert_eq!((count(&c, "cancelled"), count(&c, "failed")), (1, 0));
}

#[test]
fn a_pause_under_way_is_waited_for() {
    let slow = "fake::checkpoint_and_stop::delay=1*off->return(4000)";
    let c = two("keep_processes", slow, "");
    let pause = c.dispatch_bg("pause", "amp-2", &[]);
    c.wait_open_command("amp-2");
    let j = c.dispatch("spawn", "amp-1", &[]);
    assert_ok(&j, "spawn");
    assert!(j.stderr.contains("waiting for a pause"), "{}", j.stderr);
    assert_ok(&pause.join().unwrap(), "pause amp-2");
    assert_runs_on(&c, A, 1, None, "waited");
    assert_eq!(count(&c, "begun"), 0);
}

/// The coordinator finds room that the agent does not have: its next message moves the orb.
#[test]
fn an_orb_its_agent_refused_moves_with_the_next_message() {
    let mut c = Cluster::new(&[A, B], 4);
    configure(&c, "auto_move: keep_processes");
    let c = {
        c.start_coordinator("");
        c.start_agent(A, "agent::admit=1*off->return");
        c.wait_connected(1);
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
        assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
        c.start_agent(B, "");
        c.wait_connected(2);
        c
    };
    let refused = c.dispatch("spawn", "amp-1", &[]);
    assert_ne!(refused.code, 0);
    assert!(refused.stderr.contains("injected"), "{}", refused.stderr);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "the next message");
    settle(&c, "refused");
    assert_runs_on(&c, B, 1, None, "refused");
}

/// Also once it is committed, while its new agent does not take it over.
#[test]
fn an_operator_takes_the_orb_back() {
    let c = two("keep_processes", "", "fake::publish_import=return");
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "committed");
    let cancel = c.admin(&["orb", "move", "amp-1", "--cancel"]);
    assert_ok(&cancel, "cancel");
    let job = job.join().unwrap();
    assert_ne!(job.code, 0);
    let why = "an operator cancelled its last move";
    assert!(job.stderr.contains(why), "{}", job.stderr);
    settle(&c, "taken back");
    assert_eq!(holders(&c, c.orb_id("amp-1")), [A]);
    assert_eq!((count(&c, "moved"), count(&c, "cancelled")), (0, 1));
    assert_ok(&c.dispatch("pause", "amp-2", &[]), "pause amp-2");
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "room again");
    assert_runs_on(&c, A, 1, None, "taken back");
}

#[test]
fn an_operator_ends_it() {
    let c = two("keep_processes", SLOW, "");
    give_payload(&c, 40);
    let job = c.dispatch_bg("spawn", "amp-1", &[]);
    wait_phase(&c, "copying");
    let cancel = c.admin(&["orb", "move", "amp-1", "--cancel"]);
    assert_ok(&cancel, "cancel");
    let job = job.join().unwrap();
    assert_ne!(job.code, 0);
    let why = "an operator cancelled its last move";
    assert!(job.stderr.contains(why), "{}", job.stderr);
    settle(&c, "cancelled");
    assert_eq!(holders(&c, c.orb_id("amp-1")), [A]);
    assert_eq!(count(&c, "begun"), 1);
    // The operator may still move it, and a message that finds no room at home waits.
    let moved = move_bg(&c, B);
    wait_phase(&c, "copying");
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "during an operator's");
    assert_ok(&moved.join().unwrap(), "move");
    settle(&c, "moved");
    assert_runs_on(&c, B, 1, None, "moved");
}
