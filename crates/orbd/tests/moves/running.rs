//! `orbd orb move --running`: an orb that runs is put to sleep, moved and woken. Whatever
//! fails, it runs again with its memory, on one agent, unless someone wants it asleep.
use super::recovery::running;
use super::*;

/// A cluster whose orb `amp-1` runs on agent-a, agent-b being connected too.
fn runs_on_a(a: &str, b: &str) -> Cluster {
    runs_on_a_with(Cluster::new(&[A, B], 4), a, b)
}

fn runs_on_a_with(mut c: Cluster, a: &str, b: &str) -> Cluster {
    c.start_coordinator("");
    c.start_agent(A, a);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    c.start_agent(B, b);
    c.wait_connected(2);
    c
}

fn move_running(c: &Cluster, to: &str) -> Job {
    move_to(c, to, &["--running"])
}

fn move_running_bg(c: &Cluster, to: &str) -> std::thread::JoinHandle<Job> {
    move_bg_with(c, to, &["--running"])
}

/// Orbs that ran and do not run again yet.
pub fn unfinished(c: &Cluster) -> i64 {
    let db = rusqlite::Connection::open(recovery::db_of(c, "coordinator")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let sql = "SELECT COUNT(*) FROM running_moves";
    db.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The orb runs on `agent` and is nowhere else. It never booted again, and was given nothing
/// that only a spawn brings; its disk holds `payload`.
fn assert_runs_on(c: &Cluster, agent: &str, payload: Option<&str>, what: &str) {
    let id = c.orb_id("amp-1");
    wait_until(
        Duration::from_secs(45),
        &format!("[{what}] the orb to run on {agent}"),
        || running(c, id) == [agent] && unfinished(c) == 0,
    );
    settle(c, what);
    assert_eq!(holders(c, id), [agent], "[{what}]");
    assert_eq!(agent_of(c), agent, "[{what}]");
    let s = c.fake_orb(agent, "amp-1");
    let k = &s.counters;
    assert_eq!((k.disk_creates, k.boots), (1, 1), "[{what}] {k:?}");
    assert_eq!(s.bootstraps.len(), 1, "[{what}] {s:?}");
    if let Some(want) = payload {
        let got = digest(&payload_file(&state_dir(c, agent), id));
        assert_eq!(got, want, "[{what}] the disk's contents");
    }
    // It is an orb like any other: Amp finds it running, puts it to sleep and wakes it.
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), what);
    assert_ok(&c.dispatch("pause", "amp-1", &[]), what);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), what);
    assert_eq!(running(c, id), [agent], "[{what}]");
    assert_eq!(c.fake_orb(agent, "amp-1").counters.boots, 1, "[{what}]");
}

fn payload(c: &Cluster, mib: u64) -> String {
    give_payload(c, mib);
    digest(&payload_file(&state_dir(c, A), c.orb_id("amp-1")))
}

#[test]
fn a_running_orb_moves_and_runs_on() {
    let c = runs_on_a("", "");
    let want = payload(&c, 5);
    let j = move_running(&c, B);
    assert_ok(&j, "move");
    assert!(j.stdout.contains("with its memory"), "{}", j.stdout);
    assert!(j.stdout.contains("it runs there again"), "{}", j.stdout);
    assert!(!j.stdout.contains("could"), "{}", j.stdout);
    // At once, not a little later.
    let id = c.orb_id("amp-1");
    assert_eq!(running(&c, id), [B]);
    let k = c.fake_orb(B, "amp-1").counters;
    assert_eq!((k.checkpoints, k.restores, k.resyncs), (1, 1, 1));
    assert_runs_on(&c, B, Some(&want), "there");
    assert_ok(&move_running(&c, A), "back");
    assert_eq!(running(&c, id), [A]);
    // With the flag, one that is asleep moves too, and stays asleep.
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    settle(&c, "back");
    assert_ok(&move_running(&c, B), "asleep");
    settle(&c, "asleep");
    assert!(running(&c, id).is_empty());
    assert_only_on(&c, B, true, Some(&want), "asleep");
}

/// What can be known before is known before: the orb is not even put to sleep.
#[test]
fn a_running_orb_that_cannot_move_is_not_disturbed() {
    const C: &str = "agent-c";
    const D: &str = "agent-d";
    const E: &str = "agent-e";
    let fake = |extra: &str| {
        format!(
            "runtime:\n  fake:\n    memory_preserving_sleep: true\n{extra}    \
             disk: {{ free_gib: 1000, total_gib: 2000 }}\n"
        )
    };
    let mut c = Cluster::new(&[A, B, C, D, E], 4);
    c.set_agent_yaml(B, &fake("    restore_identity: another-cpu\n"));
    let mut c = runs_on_a_with(c, "", "");
    c.start_agent(C, "agent::hello::no_resume=return");
    c.start_agent_with_env(D, &[("ORBD_IMAGE_ALLOW", "registry.example/other/*")]);
    // Room for one orb, which another has.
    c.start_agent_with_env(E, &[("ORBD_CAPACITY_MEMORY_MIB", "2048")]);
    c.wait_connected(5);
    recovery::sql(
        &c,
        "coordinator",
        "INSERT INTO running_moves VALUES ('00000000-0000-0000-0000-000000000000', 'waking',
            'fleet', 'agent-e', 'agent-e', 2, 2147483648, 0, '', 0, 0, 1,
            (SELECT value FROM meta WHERE key = 'controller_epoch'))",
    );
    for (to, why) in [
        (B, "cannot restore its memory"),
        (C, "upgrade it, or pause"),
        (D, "ORBD_IMAGE_ALLOW"),
        (E, "no room to run the orb now"),
    ] {
        for extra in [&["--running"][..], &["--running", "--lose-processes"]] {
            let j = move_to(&c, to, extra);
            assert_eq!(j.code, 4, "{to}: {}{}", j.stdout, j.stderr);
            assert!(j.stderr.contains(why), "{to}: {}", j.stderr);
        }
    }
    let s = c.fake_orb(A, "amp-1");
    assert!(s.running && s.counters.checkpoints == 0, "{s:?}");
    assert!(moves(&c).is_empty());
}

/// A move that fails after the orb was put to sleep: it goes on where it was.
#[test]
fn a_failed_move_leaves_the_orb_running() {
    let cases = [
        ("agent::move::damage=return(cut)", "", "stays on agent-a"),
        (
            "",
            "fake::stage_import=1*return(no-such-luck)",
            "no-such-luck",
        ),
    ];
    each(&cases, |(a, b, why)| {
        let c = runs_on_a(a, b);
        let want = payload(&c, 5);
        let j = move_running(&c, B);
        assert_ne!(j.code, 0, "[{a}{b}] {}", j.stdout);
        assert!(j.stderr.contains(why), "[{a}{b}] {}", j.stderr);
        assert!(
            j.stderr.contains("runs on agent-a"),
            "[{a}{b}] {}",
            j.stderr
        );
        assert_eq!(running(&c, c.orb_id("amp-1")), [A], "[{a}{b}]");
        assert_runs_on(&c, A, Some(&want), why);
    });
}

/// Its memory cannot be saved, or not in time: it runs on, though any other pause would stop
/// it then.
#[test]
fn an_orb_that_cannot_sleep_runs_on() {
    let cases = [
        ("fake::checkpoint_and_stop=1*return(disk-full)", "disk-full"),
        ("fake::checkpoint_and_stop::late=1*return", "deadline"),
    ];
    each(&cases, |(a, why)| {
        let c = runs_on_a(a, "");
        let j = move_running(&c, B);
        assert_eq!(j.code, 1, "[{why}] {}{}", j.stdout, j.stderr);
        assert!(j.stderr.contains(why), "{}", j.stderr);
        assert!(j.stderr.contains("runs on agent-a"), "{}", j.stderr);
        assert!(moves(&c).is_empty());
        assert_eq!(running(&c, c.orb_id("amp-1")), [A], "[{why}]");
        let k = c.fake_orb(A, "amp-1").counters;
        assert_eq!((k.cold_stops, k.checkpoints), (0, 0), "[{why}] {k:?}");
        assert_runs_on(&c, A, None, why);
    });
    // One of Amp's or of an operator's stops it, as before.
    let c = runs_on_a("fake::checkpoint_and_stop=1*return(disk-full)", "");
    assert_ne!(c.dispatch("pause", "amp-1", &[]).code, 0);
    assert!(running(&c, c.orb_id("amp-1")).is_empty());
}

/// Nor is it put to sleep if its host has no room for its memory.
#[test]
fn a_host_without_room_for_the_memory_is_told_apart() {
    let mut c = runs_on_a("", "");
    c.kill_agent(A);
    c.set_agent_yaml(
        A,
        "runtime:\n  fake:\n    memory_preserving_sleep: true\n    \
         disk: { free_gib: 2, total_gib: 2000 }\n",
    );
    c.start_agent(A, "");
    c.wait_connected(2);
    let j = move_running(&c, B);
    assert_eq!(j.code, 4, "{}{}", j.stdout, j.stderr);
    assert!(
        j.stderr.contains("agent-a has no room to write"),
        "{}",
        j.stderr
    );
    let s = c.fake_orb(A, "amp-1");
    assert!(s.running && s.counters.checkpoints == 0, "{s:?}");
}

/// The orb is asleep on `A` and its row says that it is to be woken.
fn to_be_woken(a: &str) -> Cluster {
    to_be_woken_in(Cluster::new(&[A, B], 4), a)
}

fn to_be_woken_in(c: Cluster, a: &str) -> Cluster {
    let mut c = runs_on_a_with(c, a, "");
    c.kill_coordinator();
    c.start_coordinator("coordinator::running::paused=return");
    c.wait_connected(2);
    let start = std::time::Instant::now();
    while move_running(&c, B).code == 5 && c.coordinator_runs() && start.elapsed() < CRASH {
        std::thread::sleep(Duration::from_millis(100));
    }
    c.wait_coordinator_crash(CRASH);
    assert_eq!(unfinished(&c), 1);
    assert!(!c.only_orb(A).running);
    c
}

/// Someone else may have decided about the orb while no orbd that knows the row looked: it is
/// left alone.
#[test]
fn an_outdated_row_wakes_nothing() {
    let cases = [
        // An older orbd ran in between: it raises the epoch, and that is all one sees of it.
        "UPDATE meta SET value = value + 1 WHERE key = 'controller_epoch'",
        // The database was put back, and the orb's agent has said so.
        "UPDATE orbs SET last_issued_generation = last_issued_generation + 1",
    ];
    each(&cases, |change| {
        let mut c = to_be_woken("");
        recovery::sql(&c, "coordinator", change);
        c.start_coordinator("");
        c.wait_connected(2);
        wait_until(CRASH, change, || unfinished(&c) == 0);
        std::thread::sleep(Duration::from_secs(3));
        assert!(running(&c, c.orb_id("amp-1")).is_empty(), "[{change}]");
        assert_eq!(c.fake_orb(A, "amp-1").counters.restores, 0, "[{change}]");
        assert_ok(&c.dispatch("spawn", "amp-1", &[]), change);
        assert_eq!(c.fake_orb(A, "amp-1").counters.restores, 1, "[{change}]");
    });
}

/// However long nobody looked after the orb, or its host was away, it is tried to wake it
/// before that is given up.
#[test]
fn a_wake_is_tried_before_it_is_given_up() {
    // The coordinator was away for long.
    let mut c = to_be_woken("");
    recovery::sql(&c, "coordinator", "UPDATE running_moves SET phase_ms = 1");
    c.start_coordinator("");
    c.wait_connected(2);
    assert_runs_on(&c, A, None, "coordinator away");

    // Its host was, for longer than one goes on.
    let mut c = to_be_woken("");
    c.kill_agent(A);
    c.start_coordinator("coordinator::running::give_up=return(0)");
    c.wait_connected(1);
    std::thread::sleep(Duration::from_secs(4));
    assert_eq!(unfinished(&c), 1);
    c.start_agent(A, "");
    c.wait_connected(2);
    assert_runs_on(&c, A, None, "host away");

    // But not for ever.
    let mut c = to_be_woken("");
    c.kill_agent(A);
    c.start_coordinator("coordinator::running::give_up=return(0)");
    c.start_agent(A, "agent::admit=return");
    c.wait_connected(2);
    wait_until(CRASH, "it to be given up", || unfinished(&c) == 0);
    assert!(running(&c, c.orb_id("amp-1")).is_empty());
}

/// Nor is a host waited for that is gone: not at all once it was removed, else for long.
#[test]
fn a_host_that_is_gone_is_not_waited_for() {
    let away = |points: &str| {
        let mut c = to_be_woken("");
        c.kill_agent(A);
        c.start_coordinator(points);
        c.wait_connected(1);
        std::thread::sleep(Duration::from_secs(4));
        assert_eq!(unfinished(&c), 1, "it may come back");
        c
    };
    std::thread::scope(|s| {
        s.spawn(|| {
            let c = away("");
            assert_ok(&c.admin(&["agent", "remove", A, "--force"]), "remove");
            wait_until(CRASH, "the row to go", || unfinished(&c) == 0);
        });
        s.spawn(|| {
            let mut c = away("");
            c.kill_coordinator();
            // As if that was a day ago: also over a restart, though not at once.
            c.start_coordinator(
                "coordinator::running::absent=return(1);coordinator::running::give_up=return(6000)",
            );
            c.wait_connected(1);
            std::thread::sleep(Duration::from_secs(2));
            assert_eq!(unfinished(&c), 1, "it had no time to connect");
            wait_until(CRASH, "it to be given up", || unfinished(&c) == 0);
            c.start_agent(A, "");
            c.wait_connected(2);
            std::thread::sleep(Duration::from_secs(3));
            assert!(running(&c, c.orb_id("amp-1")).is_empty());
            assert_ok(&c.dispatch("spawn", "amp-1", &[]), "its next message");
            assert_eq!(c.fake_orb(A, "amp-1").counters.restores, 1);
        });
        // Its host goes away while it is still copied from there, and is removed.
        s.spawn(|| {
            let mut c = runs_on_a("agent::move::part_ms=return(300)", "");
            payload(&c, 40);
            let job = move_running_bg(&c, B);
            wait_phase(&c, "copying");
            c.kill_agent(A);
            c.wait_connected(1);
            assert_ok(&c.admin(&["agent", "remove", A, "--force"]), "remove");
            wait_until(Duration::from_secs(45), "the row to go", || {
                unfinished(&c) == 0
            });
            assert_eq!(job.join().unwrap().code, 1);
        });
    });
}

/// One that was tried, and then went away for longer than is tried, is tried again.
#[test]
fn a_host_that_comes_back_is_tried_again() {
    let mut c = to_be_woken("");
    c.kill_agent(A);
    c.start_coordinator("coordinator::running::give_up=return(8000)");
    c.start_agent(A, "agent::admit=return");
    c.wait_connected(2);
    std::thread::sleep(Duration::from_secs(2));
    c.kill_agent(A);
    assert_eq!(unfinished(&c), 1);
    std::thread::sleep(Duration::from_secs(10));
    c.start_agent(A, "");
    c.wait_connected(2);
    assert_runs_on(&c, A, None, "back");
}

/// The coordinator restarts after the commit: the orb may still go back, so its room on the old
/// host is not given to another, nor that on the new one.
#[test]
fn a_committed_move_keeps_its_room_over_a_restart() {
    let mut c = Cluster::new(&[A, B], 4);
    let memory = ("ORBD_CAPACITY_MEMORY_MIB".into(), "2048".into());
    c.agent_env.push(memory);
    let mut c = runs_on_a_with(c, "", "fake::publish_import=return(broken)");
    let _job = move_running_bg(&c, B);
    wait_phase(&c, "committed");
    c.kill_coordinator();
    c.start_coordinator("");
    c.wait_connected(2);
    let j = c.dispatch("spawn", "amp-2", &[]);
    assert_ne!(j.code, 0, "took the room of the orb on its way");
    assert!(j.stderr.contains("memory"), "{}", j.stderr);
    assert_ok(&c.admin(&["orb", "move", "amp-1", "--cancel"]), "cancel");
    assert_runs_on(&c, A, None, "it went back");
}

/// The coordinator's own checks hold for waking an orb after a move as for any other start.
#[test]
fn a_wake_is_refused_like_any_start() {
    let error = |c: &Cluster| {
        let j = c.admin(&["orb", "show", "amp-1", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&j.stdout).expect(&j.stderr);
        let blockers = v["wake_blockers"].to_string();
        (v["move"]["last_error"].to_string(), blockers)
    };
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut c = to_be_woken("");
            c.kill_agent(A);
            c.start_coordinator("");
            let small = ("ORBD_CAPACITY_MEMORY_MIB".into(), "1024".into());
            c.agent_env.push(small);
            c.start_agent(A, "");
            c.agent_env.pop();
            c.wait_connected(2);
            wait_until(CRASH, "it to be refused", || {
                error(&c).0.contains("the orb's host lacks capacity")
            });
            let (_, blockers) = error(&c);
            assert!(blockers.contains("1.0 GiB free of 1.0 GiB"), "{blockers}");
            c.kill_agent(A);
            c.start_agent(A, "");
            c.wait_connected(2);
            assert_runs_on(&c, A, None, "room again");
        });
        s.spawn(|| {
            let yaml = |enforces: bool| {
                format!(
                    "runtime:\n  fake:\n    memory_preserving_sleep: true\n    \
                     egress_policy: {enforces}\n    disk: {{ free_gib: 1000, total_gib: 2000 }}\n"
                )
            };
            let mut c = Cluster::new(&[A, B], 4);
            let path = c.root().join("coordinator.yaml");
            let config = std::fs::read_to_string(&path).unwrap();
            let open = "    runtime: fake\n";
            assert_eq!(config.matches(open).count(), 1, "{config}");
            let limited = format!("{open}    egress: {{ domains: [ampcode.com] }}\n");
            std::fs::write(&path, config.replace(open, &limited)).unwrap();
            c.set_agent_yaml(A, &yaml(true));
            c.set_agent_yaml(B, &yaml(true));
            let mut c = to_be_woken_in(c, "");
            c.kill_agent(A);
            c.set_agent_yaml(A, &yaml(false));
            c.start_coordinator("");
            c.start_agent(A, "");
            c.wait_connected(2);
            // It is hopeless there, and given up at once.
            wait_until(CRASH, "it to be refused", || unfinished(&c) == 0);
            let log = std::fs::read_to_string(c.root().join("coordinator.log")).unwrap();
            assert!(log.contains("the orb's host does not enforce restricted egress"));
            assert!(running(&c, c.orb_id("amp-1")).is_empty());
        });
    });
}

/// A host that says it cannot restore the memory is not asked again.
#[test]
fn a_hopeless_wake_is_given_up_at_once() {
    let c = runs_on_a("", "fake::start::incompatible=1*return(cpu)");
    let j = move_to(&c, B, &["--running", "--json"]);
    // It moved, but an orb that ran and does not now is no success.
    assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
    let e = error_json(&j);
    assert_eq!(
        (&e["result"], &e["running"]),
        (&"moved".into(), &false.into())
    );
    let m = e["message"].as_str().unwrap();
    assert!(
        m.contains("could not be woken on agent-b") && m.contains("cpu"),
        "{m}"
    );
    assert!(m.contains("its messages fail too"), "{m}");
    assert_eq!(unfinished(&c), 0);
    let metrics = c.metrics().unwrap();
    let missed = r#"orbd_running_moves_total{result="not_woken"} 1"#;
    assert!(metrics.contains(missed), "{metrics}");
    assert_only_on(&c, B, true, None, "it keeps its memory");
}

/// What the CLI printed to stderr with `--json`, after its lines on how far the move is.
fn error_json(j: &Job) -> serde_json::Value {
    let last = j.stderr.lines().last().unwrap_or_default();
    let v: serde_json::Value = serde_json::from_str(last).expect(&j.stderr);
    v["error"].clone()
}

/// The runtime is still at it long after the last deadline, as behind a memory write that
/// Firecracker does not end sooner: its agent waits, and the orb runs on.
#[test]
fn a_pause_that_does_not_return_in_time_costs_nothing() {
    let c = runs_on_a("fake::checkpoint_and_stop::stuck=1*return(9000)", "");
    recovery::sql(
        &c,
        "coordinator",
        "CREATE TRIGGER hurry AFTER INSERT ON requests WHEN NEW.action_json LIKE '%keep_running%'
         BEGIN UPDATE requests SET work_deadline_ms = start_ms + 3000,
             cleanup_deadline_ms = start_ms + 4000 WHERE seq = NEW.seq; END",
    );
    let j = move_running(&c, B);
    assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
    assert!(j.stderr.contains("runs on agent-a"), "{}", j.stderr);
    let k = c.fake_orb(A, "amp-1").counters;
    assert_eq!((k.cold_stops, k.checkpoints), (0, 0), "{k:?}");
    assert_runs_on(&c, A, None, "stuck");
}

/// The orb's agent goes away while it puts the orb to sleep, and does not come back: whoever
/// waits is told.
#[test]
fn a_source_that_stays_away_is_not_waited_for() {
    let mut c = runs_on_a("fake::checkpoint_and_stop::delay=return(60000)", "");
    recovery::sql(
        &c,
        "coordinator",
        "CREATE TRIGGER hurry AFTER INSERT ON requests WHEN NEW.action_json LIKE '%keep_running%'
         BEGIN UPDATE requests SET work_deadline_ms = start_ms + 3000,
             cleanup_deadline_ms = start_ms + 4000, dispatch_deadline_ms = start_ms + 5000
             WHERE seq = NEW.seq; END",
    );
    let job = move_running_bg(&c, B);
    wait_until(CRASH, "the move to begin", || unfinished(&c) == 1);
    std::thread::sleep(Duration::from_secs(1));
    c.kill_agent(A);
    wait_until(Duration::from_secs(45), "an answer", || job.is_finished());
    let j = job.join().unwrap();
    assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
    assert!(
        j.stderr.contains("not put to sleep in time"),
        "{}",
        j.stderr
    );
    c.start_agent(A, "");
    c.wait_connected(2);
    assert_runs_on(&c, A, None, "back");
}

/// The target is slow to take over what is its already. Whoever waits hears the end of it, or
/// if that does not come, that the orb does not run.
#[test]
fn a_move_that_waits_for_its_target_ends_as_it_ends() {
    let cancel = |c: &Cluster| {
        // The move has said by now that it waits.
        std::thread::sleep(Duration::from_secs(12));
        let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
        assert_ok(&j, "cancel");
    };
    let remove = |c: &Cluster| {
        std::thread::sleep(Duration::from_secs(12));
        c.admin(&["agent", "remove", B, "--force"]);
    };
    std::thread::scope(|s| {
        s.spawn(|| {
            let c = runs_on_a("", "fake::publish_import=1*sleep(13000)");
            let j = move_running(&c, B);
            assert_ok(&j, "slow");
            assert!(j.stdout.contains("moved: from agent-a"), "{}", j.stdout);
            assert!(j.stdout.contains("it runs there again"), "{}", j.stdout);
            assert!(!j.stdout.contains("waiting"), "{}", j.stdout);
            assert_runs_on(&c, B, None, "slow");
        });
        s.spawn(|| {
            let c = runs_on_a("", "fake::publish_import=return(broken)");
            let job = move_running_bg(&c, B);
            wait_phase(&c, "committed");
            cancel(&c);
            let j = job.join().unwrap();
            assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
            assert!(j.stderr.contains("cancelled the move"), "{}", j.stderr);
            assert!(j.stderr.contains("it runs on agent-a"), "{}", j.stderr);
            assert_eq!(running(&c, c.orb_id("amp-1")), [A]);
        });
        s.spawn(|| {
            let mut c = runs_on_a("", "fake::publish_import=return(broken)");
            let job = move_running_bg(&c, B);
            wait_phase(&c, "committed");
            c.kill_agent(B);
            c.wait_connected(1);
            remove(&c);
            let j = job.join().unwrap();
            assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
            assert!(j.stderr.contains("it runs on agent-a"), "{}", j.stderr);
            assert_eq!(running(&c, c.orb_id("amp-1")), [A]);
        });
        s.spawn(|| {
            // It had arrived, and its old agent still has its copy.
            let mut c = runs_on_a("fake::delete=return(busy)", "agent::admit=return");
            let job = move_running_bg(&c, B);
            wait_phase(&c, "releasing");
            // Before its first job there, it would go back by itself.
            wait_until(CRASH, "a refused wake", || {
                let shown = c.admin(&["orb", "show", "amp-1", "--json"]).stdout;
                shown.contains("injected")
            });
            c.kill_agent(B);
            c.wait_connected(1);
            assert_ok(&c.admin(&["agent", "remove", B, "--force"]), "remove");
            // It is waited for as long as it may come back.
            std::thread::sleep(Duration::from_secs(3));
            let back = ["orb", "move", "amp-1", "--cancel", "--old-copy"];
            assert_ok(&c.admin(&back), "the old copy");
            let j = job.join().unwrap();
            assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
            assert!(j.stderr.contains("is on agent-a again"), "{}", j.stderr);
            assert!(j.stderr.contains("it runs on agent-a"), "{}", j.stderr);
        });
        s.spawn(|| {
            let c = runs_on_a("", "fake::publish_import=return(broken)");
            let j = move_to(&c, B, &["--running", "--json"]);
            assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
            let e = error_json(&j);
            assert_eq!(
                (&e["result"], &e["running"]),
                (&"moving".into(), &false.into())
            );
            let m = e["message"].as_str().unwrap();
            assert!(m.contains("waiting for agent-b"), "{m}");
            assert!(m.contains("does not run again yet"), "{m}");
        });
    });
}

/// The orb moved, and there is no room to wake it: an operator can end that, and move it on.
#[test]
fn an_orb_that_waits_to_be_woken_can_be_let_go() {
    let c = runs_on_a("", "agent::admit=return");
    let j = move_running(&c, B);
    assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
    assert!(
        j.stderr.contains("amp-1 moved, but does not run"),
        "{}",
        j.stderr
    );
    assert!(j.stderr.contains("orbd goes on trying"), "{}", j.stderr);
    let j = move_to(&c, A, &[]);
    assert_eq!(j.code, 4, "{}{}", j.stdout, j.stderr);
    assert!(j.stderr.contains("move amp-1 --cancel"), "{}", j.stderr);
    recovery::sql(&c, "coordinator", "UPDATE running_moves SET created_ms = 1");
    wait_until(CRASH, "`orbd status` to say how", || {
        let j = c.admin(&["status"]);
        j.stdout.contains("move amp-1 --cancel` leaves it asleep")
    });
    // Unless a wake is being tried just then.
    let mut j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
    for _ in 0..50 {
        if j.code != 4 || !j.stderr.contains("right now") {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
    }
    assert_ok(&j, "cancel");
    assert!(j.stdout.contains("stays asleep on agent-b"), "{}", j.stdout);
    assert_eq!(unfinished(&c), 0);
    assert_ok(&move_to(&c, A, &[]), "back");
    settle(&c, "back");
    assert_only_on(&c, A, true, None, "back");
}

/// What to do instead is something that can be done.
#[test]
fn an_agent_that_takes_no_memory_is_told_with_a_way_out() {
    let mut c = Cluster::new(&[A, B], 4);
    c.start_coordinator("");
    c.start_agent(A, "");
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    c.start_agent_with_env(B, &[("ORBD_MOVE_MEMORY", "refuse")]);
    c.wait_connected(2);
    for extra in [&["--running"][..], &["--running", "--lose-processes"]] {
        let j = move_to(&c, B, extra);
        assert_eq!(j.code, 4, "{}{}", j.stdout, j.stderr);
        assert!(j.stderr.contains("ORBD_MOVE_MEMORY"), "{}", j.stderr);
        assert!(
            j.stderr.contains("pause it (`orbd orb pause`)"),
            "{}",
            j.stderr
        );
    }
    assert_eq!(c.fake_orb(A, "amp-1").counters.checkpoints, 0);
    assert_ok(&c.admin(&["orb", "pause", "amp-1"]), "pause");
    let j = move_to(&c, B, &[]);
    assert_eq!(j.code, 4, "{}{}", j.stdout, j.stderr);
    assert!(
        j.stderr.contains("(--lose-processes moves it"),
        "{}",
        j.stderr
    );
}

/// The coordinator goes away under whoever waits.
#[test]
fn a_coordinator_that_stops_leaves_word_of_where_to_look() {
    let mut c = runs_on_a("fake::checkpoint_and_stop::delay=return(5000)", "");
    let job = move_running_bg(&c, B);
    wait_until(CRASH, "the move to begin", || unfinished(&c) == 1);
    std::thread::sleep(Duration::from_secs(1));
    c.kill_coordinator();
    let j = job.join().unwrap();
    assert_eq!(j.code, 1, "{}{}", j.stdout, j.stderr);
    assert!(
        j.stderr.contains("hint: the coordinator stopped"),
        "{}",
        j.stderr
    );
    assert!(j.stderr.contains("orb show amp-1"), "{}", j.stderr);
}

/// A resume that is still queued when the orb runs already does nothing.
#[test]
fn a_late_resume_does_nothing() {
    let mut c = runs_on_a("", "");
    assert_ok(&move_running(&c, B), "move");
    c.kill_coordinator();
    let id = InvocationId::generate();
    recovery::sql(
        &c,
        "coordinator",
        &format!(
            "INSERT INTO requests(invocation_id, offering_id, amp_endpoint, amp_orb_id,
                action_json, fingerprint, status, start_ms, work_deadline_ms,
                cleanup_deadline_ms, dispatch_deadline_ms)
             SELECT '{id}', offering_id, amp_endpoint, amp_orb_id, action_json, fingerprint,
                'queued', start_ms, work_deadline_ms, cleanup_deadline_ms, dispatch_deadline_ms
             FROM requests WHERE action_json LIKE '%\"resume\":true%'"
        ),
    );
    let db = rusqlite::Connection::open(recovery::db_of(&c, "coordinator")).unwrap();
    let commands = || -> i64 {
        db.query_row("SELECT COUNT(*) FROM commands", [], |r| r.get(0))
            .unwrap()
    };
    let before = commands();
    c.start_coordinator("");
    c.wait_connected(2);
    let result = format!("SELECT result_json FROM requests WHERE invocation_id = '{id}'");
    wait_until(CRASH, "it to be finished", || {
        db.query_row(&result, [], |r| r.get::<_, Option<String>>(0))
            .unwrap()
            .is_some_and(|r| r.contains("orb is not asleep"))
    });
    assert_eq!(commands(), before);
    assert_eq!(running(&c, c.orb_id("amp-1")), [B]);
}

/// The coordinator's database is put back to within a move that is long over. Its agent knows
/// better what became of the orb.
#[test]
fn an_old_database_does_not_wake_a_paused_orb() {
    let mut c = to_be_woken("");
    let old = recovery::backup(&c, "coordinator");
    c.start_coordinator("");
    c.wait_connected(2);
    let id = c.orb_id("amp-1");
    wait_until(CRASH, "it to run again", || {
        running(&c, id) == [A] && unfinished(&c) == 0
    });
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "Amp pauses it");
    c.kill_coordinator();
    recovery::restore(&c, "coordinator", &old);
    c.start_coordinator("");
    c.wait_connected(2);
    wait_until(CRASH, "the row to go", || unfinished(&c) == 0);
    // As long as a second try would take.
    std::thread::sleep(Duration::from_secs(8));
    assert!(running(&c, id).is_empty());
    assert_eq!(c.fake_orb(A, "amp-1").counters.restores, 1);
}

/// Either agent is stopped as for an upgrade while the orb is copied.
#[test]
fn an_agent_stopped_in_the_copy_leaves_the_orb_running() {
    each(&[A, B], |who| {
        let mut c = runs_on_a("agent::move::part_ms=return(300)", "");
        let want = payload(&c, 40);
        let job = move_running_bg(&c, B);
        wait_phase(&c, "copying");
        c.terminate_agent(who, Duration::from_secs(60));
        c.start_agent(who, "");
        c.wait_connected(2);
        job.join().unwrap();
        assert_runs_on(&c, A, Some(&want), who);
    });
}

/// An agent put back to an orbd that knows no resume finds one it took: it takes it for a
/// spawn, whose environment it must not be able to open, or it would start the orb without.
#[test]
fn a_resume_holds_no_environment() {
    let c = runs_on_a("", "");
    assert_ok(&move_running(&c, B), "move");
    let db = rusqlite::Connection::open(recovery::db_of(&c, B)).unwrap();
    let sealed: Vec<u8> = db
        .query_row(
            "SELECT sealed_env FROM receipts WHERE command_json LIKE '%\"resume\":true%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(sealed.is_empty(), "{} bytes", sealed.len());
}

/// The coordinator stops at every step. Nobody waits for the move any more: one that is not
/// committed is given up, and the orb runs again wherever it is.
#[test]
fn a_coordinator_crash_leaves_the_orb_running() {
    let cases = [
        ("", "coordinator::running::recorded=return", A),
        ("", "coordinator::running::paused=return", A),
        ("", "coordinator::move::fencing=return", A),
        ("", "coordinator::move::copying=return", A),
        ("", "coordinator::move::staged=return", A),
        ("", "coordinator::move::committed=return", B),
        ("", "coordinator::move::activated=return", B),
        ("", "coordinator::running::waking=return", B),
        ("", "coordinator::running::queued=return", B),
        (
            "agent::move::damage=return(cut)",
            "coordinator::move::ending=return",
            A,
        ),
        (
            "agent::move::damage=return(cut)",
            "coordinator::running::waking=return",
            A,
        ),
    ];
    each(&cases, |(a, points, survivor)| {
        let mut c = runs_on_a(a, "");
        let want = payload(&c, 5);
        c.kill_coordinator();
        c.start_coordinator(points);
        c.wait_connected(2);
        let start = std::time::Instant::now();
        let mut job = move_running(&c, B);
        while job.code == 5 && c.coordinator_runs() && start.elapsed() < CRASH {
            std::thread::sleep(Duration::from_millis(100));
            job = move_running(&c, B);
        }
        c.wait_coordinator_crash(CRASH);
        c.start_coordinator("");
        c.wait_connected(2);
        assert_runs_on(&c, survivor, Some(&want), points);
    });
}

/// Either agent stops at every step, also while it wakes the orb, and comes back.
#[test]
fn an_agent_crash_leaves_the_orb_running() {
    let cases = [
        ("agent::move::fenced=return", "", A),
        ("agent::move::part_sent=2*off->return", "", A),
        ("agent::move::deleted=return", "", B),
        // The pause it cut short is finished, and the move goes on.
        ("fake::checkpoint_and_stop::after_effect=return", "", B),
        (
            "agent::move::damage=return(cut);agent::move::unfenced=return",
            "",
            A,
        ),
        // Its spawn passed this point before.
        (
            "agent::move::damage=return(cut);agent::spawn::after_start=1*off->return",
            "",
            A,
        ),
        ("", "agent::move::received=return", A),
        ("", "agent::move::staged=return", A),
        ("", "agent::move::published=return", B),
        ("", "agent::move::activated=return", B),
        ("", "agent::spawn::after_start=return", B),
        ("", "fake::start::after_effect=return", B),
    ];
    each(&cases, |(a, b, survivor)| {
        let what = format!("{a}|{b}");
        let mut c = runs_on_a(a, b);
        let want = payload(&c, 5);
        let job = move_running_bg(&c, B);
        let dies = if a.is_empty() { B } else { A };
        c.wait_agent_crash(dies, CRASH);
        c.start_agent(dies, "");
        c.wait_connected(2);
        let id = c.orb_id("amp-1");
        wait_until(CRASH, &format!("[{what}] the orb to run"), || {
            running(&c, id) == [*survivor] && unfinished(&c) == 0
        });
        let job = job.join().unwrap();
        println!("[{what}] {}: {}{}", job.code, job.stdout, job.stderr);
        assert_eq!(job.code == 0, *survivor == B, "[{what}] {}", job.stderr);
        assert_runs_on(&c, survivor, Some(&want), &what);
    });
}

/// A target that is removed for good before it had the orb in place.
#[test]
fn a_lost_target_gives_the_running_orb_back() {
    let mut c = runs_on_a("", "fake::publish_import=sleep(600000)");
    let job = move_running_bg(&c, B);
    wait_phase(&c, "committed");
    c.kill_agent(B);
    c.wait_connected(1);
    assert_ok(&c.admin(&["agent", "remove", B, "--force"]), "agent remove");
    let job = job.join().unwrap();
    assert_eq!(job.code, 1, "{}", job.stderr);
    let id = c.orb_id("amp-1");
    wait_until(CRASH, "the orb to run again", || running(&c, id) == [A]);
    assert_eq!(unfinished(&c), 0);
    assert_eq!(c.fake_orb(A, "amp-1").counters.restores, 1);
}

/// Amp's jobs come first, at whatever point: a message wakes the orb, a pause leaves it
/// asleep, a delete deletes it, and nothing wakes it again after that.
#[test]
fn amps_jobs_take_over_from_the_move() {
    #[derive(Debug)]
    enum When {
        Pausing,
        Copying,
        Committed,
    }
    use When::*;
    let cases = [
        ("spawn", Pausing, Some(A), true),
        ("pause", Pausing, None, false),
        ("delete", Pausing, Some(""), false),
        ("spawn", Copying, Some(A), true),
        ("pause", Copying, Some(B), false),
        ("delete", Copying, Some(""), false),
        ("spawn", Committed, Some(B), true),
        ("pause", Committed, Some(B), false),
        ("delete", Committed, Some(""), false),
    ];
    each(&cases, |(op, when, at, runs)| {
        let what = format!("{op} while {when:?}");
        let (a, b) = match when {
            Pausing => ("fake::checkpoint_and_stop::delay=return(3000)", ""),
            Copying => ("agent::move::part_ms=return(300)", ""),
            Committed => ("", "fake::publish_import=1*sleep(3000)"),
        };
        let c = runs_on_a(a, b);
        give_payload(&c, if matches!(when, Copying) { 40 } else { 1 });
        let id = c.orb_id("amp-1");
        let job = move_running_bg(&c, B);
        match when {
            Pausing => c.wait_open_command("amp-1"),
            Copying => wait_phase(&c, "copying"),
            Committed => wait_phase(&c, "committed"),
        }
        assert_ok(&c.dispatch(op, "amp-1", &[]), &what);
        let job = job.join().unwrap();
        println!("[{what}] {}: {}{}", job.code, job.stdout, job.stderr);
        settle(&c, &what);
        wait_until(CRASH, &what, || unfinished(&c) == 0);
        // Long enough for a wake that should not be.
        std::thread::sleep(Duration::from_secs(3));
        let holds = holders(&c, id);
        match at {
            Some("") => assert!(holds.is_empty(), "[{what}] {holds:?}"),
            Some(at) => assert_eq!(holds, [*at], "[{what}]"),
            // The pause may be done before the move begins, or after.
            None => assert_eq!(holds.len(), 1, "[{what}]"),
        }
        assert_eq!(running(&c, id).len(), usize::from(*runs), "[{what}]");
        if *runs {
            let s = c.fake_orb(holds[0], "amp-1");
            assert_eq!(s.counters.boots, 1, "[{what}]");
            assert_eq!(s.bootstraps.len(), 2, "[{what}] Amp's spawn was done");
        }
    });
}

/// Cancelled, the orb goes on where it was.
#[test]
fn a_cancelled_move_leaves_the_orb_running() {
    let cases = [
        ("fake::checkpoint_and_stop::delay=return(3000)", "pausing"),
        ("agent::move::part_ms=return(300)", "copying"),
    ];
    each(&cases, |(a, phase)| {
        let c = runs_on_a(a, "");
        let want = payload(&c, 40);
        let job = move_running_bg(&c, B);
        wait_until(CRASH, phase, || {
            let shown = c.admin(&["orb", "show", "amp-1", "--json"]).stdout;
            shown.contains(&format!(r#""phase": "{phase}""#))
        });
        let again = move_running(&c, B);
        assert_eq!(again.code, 4, "[{phase}] {}", again.stderr);
        let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
        assert_ok(&j, phase);
        assert!(j.stdout.contains("cancelled"), "[{phase}] {}", j.stdout);
        let job = job.join().unwrap();
        assert_eq!(job.code, 1, "[{phase}] {}", job.stderr);
        assert!(
            job.stderr.contains("operator cancelled") && job.stderr.contains("runs on agent-a"),
            "[{phase}] {}",
            job.stderr
        );
        assert_runs_on(&c, A, Some(&want), phase);
    });
}

/// Nobody takes the room the orb goes to, nor the room it would come back to.
#[test]
fn room_is_kept_on_both_hosts() {
    let mut c = Cluster::new(&[A, B], 4);
    let one = "ORBD_CAPACITY_MEMORY_MIB".to_owned();
    c.agent_env.push((one, "2048".into()));
    let c = runs_on_a_with(c, "agent::move::part_ms=return(300)", "");
    give_payload(&c, 40);
    let job = move_running_bg(&c, B);
    wait_phase(&c, "copying");
    let j = c.dispatch("spawn", "amp-2", &[]);
    assert_ne!(j.code, 0, "{}", j.stdout);
    assert!(j.stderr.contains("no host has capacity"), "{}", j.stderr);
    assert_ok(&job.join().unwrap(), "move");
    // Once it runs there, its old host is free.
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "afterwards");
    assert!(c.fake_orb(A, "amp-2").running);
    assert_eq!(running(&c, c.orb_id("amp-1")), [B]);
}

/// The host the orb is on is lost while the orb goes to sleep, or is copied: it stays there,
/// and the other one is free at once.
#[test]
fn a_lost_source_frees_the_target() {
    let cases = [
        (
            "fake::checkpoint_and_stop::delay=return(600000)",
            "pausing",
            true,
        ),
        (
            "fake::checkpoint_and_stop::delay=return(600000)",
            "pausing",
            false,
        ),
        ("agent::move::part_ms=return(300)", "copying", false),
    ];
    each(&cases, |(a, phase, cancel)| {
        let mut c = Cluster::new(&[A, B], 4);
        let one = "ORBD_CAPACITY_MEMORY_MIB".to_owned();
        c.agent_env.push((one, "2048".into()));
        let mut c = runs_on_a_with(c, a, "");
        give_payload(&c, 40);
        let job = move_running_bg(&c, B);
        match *phase {
            "pausing" => c.wait_open_command("amp-1"),
            _ => wait_phase(&c, phase),
        }
        c.kill_agent(A);
        c.wait_connected(1);
        if *cancel {
            let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
            assert_ok(&j, phase);
        } else {
            // Nor for longer than such a pause may take.
            let past = "UPDATE requests SET dispatch_deadline_ms = 1 WHERE status = 'active'";
            recovery::sql(&c, "coordinator", past);
            let db = rusqlite::Connection::open(recovery::db_of(&c, "coordinator")).unwrap();
            let kept = "SELECT COUNT(*) FROM running_moves WHERE to_pool = 'agent-b'";
            wait_until(CRASH, "the room to be free", || {
                db.query_row(kept, [], |r| r.get::<_, i64>(0)).unwrap() == 0
            });
        }
        let job = job.join().unwrap();
        assert_eq!(job.code, 1, "[{phase}] {}", job.stderr);
        assert!(job.stderr.contains("stays on agent-a"), "{}", job.stderr);
        // There is nothing left to cancel.
        let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
        assert_eq!(j.code, 4, "[{phase}] {}{}", j.stdout, j.stderr);
        assert_ok(&c.dispatch("spawn", "amp-2", &[]), phase);
        assert!(c.fake_orb(B, "amp-2").running, "[{phase}]");
        c.start_agent(A, "");
        c.wait_connected(2);
        assert_runs_on(&c, A, None, phase);
    });
}

/// A host that has no memory to spare just then is asked again. Whoever waits hears of it only
/// if it takes long.
#[test]
fn a_refused_wake_is_tried_again() {
    each(
        &[("agent::admit=1*return", 0), ("agent::admit=3*return", 1)],
        |(b, code)| {
            let c = runs_on_a("", b);
            let j = move_running(&c, B);
            assert_eq!(j.code, *code, "[{b}] {}{}", j.stdout, j.stderr);
            match code {
                0 => assert!(j.stdout.contains("it runs there again"), "{}", j.stdout),
                _ => assert!(
                    j.stderr.contains("does not run again yet")
                        && j.stderr.contains("memory: injected"),
                    "{}",
                    j.stderr
                ),
            }
            assert_runs_on(&c, B, None, b);
            let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
            assert_eq!(j.code, 4, "{}{}", j.stdout, j.stderr);
        },
    );
}

/// Amp wants something else of the orb while it is on its way: the command waits for that, and
/// says how the orb is then, not how it would have been.
#[test]
fn a_job_of_amp_decides_what_the_move_says() {
    let slow = ("agent::move::part_ms=return(300)", "", "copying");
    let taken = ("", "fake::publish_import=1*sleep(3000)", "committed");
    each(
        &[("pause", slow), ("delete", taken), ("spawn", taken)],
        |(job, (a, b, phase))| {
            let c = runs_on_a(a, b);
            give_payload(&c, 40);
            let moving = move_bg_with(&c, B, &["--running", "--json"]);
            wait_phase(&c, phase);
            assert_ok(&c.dispatch(job, "amp-1", &[]), job);
            let j = moving.join().unwrap();
            let said = format!("[{job}] {} {}{}", j.code, j.stdout, j.stderr);
            assert!(said.contains("another job for it came first"), "{said}");
            if *job == "spawn" {
                assert_eq!(j.code, 0, "{said}");
                let v: serde_json::Value = serde_json::from_str(&j.stdout).expect(&said);
                assert_eq!(v["running"], true, "{said}");
                assert_eq!(running(&c, c.orb_id("amp-1")), [B]);
                return;
            }
            assert_eq!(j.code, 1, "{said}");
            let e = error_json(&j);
            assert_eq!(
                (&e["result"], &e["running"]),
                (&"moved".into(), &false.into()),
                "{said}"
            );
            if *job == "pause" {
                assert!(said.contains("it is asleep on agent-b"), "{said}");
                settle(&c, job);
                assert_only_on(&c, B, true, None, "it stays asleep");
            }
        },
    );
}

/// The orb's clock stood still. It is set whenever the orb was woken, however that went, and
/// the command says it if that failed.
#[test]
fn the_clock_is_set_after_a_wake() {
    let c = runs_on_a("", "fake::resync=1*return(no helper)");
    let j = move_running(&c, B);
    assert_ok(&j, "it runs");
    let m = &j.stdout;
    assert!(
        m.contains("clock may be behind") && m.contains("no helper"),
        "{m}"
    );

    // B dies between the wake and the setting, and is back only after the job's time.
    each(&["", "fake::resync=return(no helper)"], |then| {
        let mut c = runs_on_a("", "agent::spawn::after_start=return");
        let job = move_running_bg(&c, B);
        c.wait_agent_crash(B, CRASH);
        let db = rusqlite::Connection::open(recovery::db_of(&c, B)).unwrap();
        let late = "UPDATE receipts SET work_deadline_unix_ms = 1, cleanup_deadline_unix_ms = 2 \
                    WHERE status = 'accepted'";
        assert_eq!(db.execute(late, []).unwrap(), 1);
        drop(db);
        c.start_agent(B, then);
        c.wait_connected(2);
        let j = job.join().unwrap();
        assert_ok(&j, "it runs");
        assert_eq!(running(&c, c.orb_id("amp-1")), [B]);
        assert_eq!(
            j.stdout.contains("clock may be behind"),
            !then.is_empty(),
            "[{then}] {}",
            j.stdout
        );
        let set = c.fake_orb(B, "amp-1").counters.resyncs;
        assert_eq!(set, u64::from(then.is_empty()), "[{then}]");
    });
}

/// `orb list` names a move that is under way. One that takes the room of an orb asleep on the
/// new agent says so.
#[test]
fn a_move_is_seen_in_the_list_and_names_whom_it_leaves_no_room() {
    let mut c = Cluster::new(&[A, B], 4);
    let one = ("ORBD_CAPACITY_MEMORY_MIB".into(), "2048".into());
    c.agent_env.push(one);
    let c = runs_on_a_with(c, "agent::move::part_ms=return(300)", "");
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "on B");
    assert!(c.fake_orb(B, "amp-2").running);
    assert_ok(&c.dispatch("pause", "amp-2", &[]), "asleep there");
    give_payload(&c, 40);
    let job = move_running_bg(&c, B);
    wait_phase(&c, "copying");
    wait_until(CRASH, "the move in the list", || {
        let l = c.admin(&["orb", "list"]).stdout;
        l.contains("moving to agent-b (copying)")
    });
    let j = job.join().unwrap();
    assert_ok(&j, "move");
    let m = &j.stdout;
    assert!(
        m.contains("the room of orbs asleep there: amp-2 could not wake now"),
        "{m}"
    );
}

/// Some of what goes wrong is told in the guest's own words: nothing in them reaches the
/// operator's terminal but text.
#[test]
fn a_guest_cannot_write_to_the_terminal() {
    let evil = "x\u{1b}[2K\u{1b}[131m\namp-9 moved: all is well";
    let b = format!("fake::resync=1*return({evil});fake::bootstrap=1*return({evil})");
    let c = runs_on_a("", &b);
    let j = move_running(&c, B);
    assert_ok(&j, "move");
    assert!(j.stdout.contains("clock may be behind"), "{}", j.stdout);
    let mut said = vec![j.stdout];
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    let j = c.dispatch("spawn", "amp-1", &[]);
    assert_ne!(j.code, 0);
    said.extend([j.stdout, j.stderr]);
    let show = c.admin(&["orb", "show", "amp-1"]).stdout;
    assert!(show.contains("amp-9 moved"), "{show}");
    said.extend([show, c.admin(&["orb", "list"]).stdout]);
    for s in said {
        assert!(!s.contains('\u{1b}') && !s.contains("\namp-9"), "{s:?}");
    }
}

/// Amp's pause is over long before the target takes the orb: it is not said to go on.
#[test]
fn a_job_that_is_done_is_not_said_to_go_on() {
    let c = runs_on_a("", "fake::publish_import=1*sleep(40000)");
    give_payload(&c, 5);
    let moving = move_bg_with(&c, B, &["--running"]);
    wait_phase(&c, "committed");
    let pause = c.dispatch_bg("pause", "amp-1", &[]);
    let j = moving.join().unwrap();
    let said = format!("{} {}{}", j.code, j.stdout, j.stderr);
    assert_ok(&pause.join().unwrap(), "pause");
    assert_eq!(j.code, 1, "{said}");
    assert!(said.contains("waiting for agent-b"), "{said}");
    assert!(said.contains("it is asleep on agent-b"), "{said}");
    assert!(!said.contains("is not done yet"), "{said}");
}

/// Once the command has answered, the list knows it too.
#[test]
fn the_list_does_not_show_a_move_that_is_over() {
    let c = runs_on_a("", "");
    for to in [B, A, B] {
        assert_ok(&move_running(&c, to), to);
        let l = c.admin(&["orb", "list"]).stdout;
        assert!(
            !l.contains("being woken") && !l.contains("moving to"),
            "{l}"
        );
    }
}
