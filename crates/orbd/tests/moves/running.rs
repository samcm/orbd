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
            'fleet', 'agent-e', 'agent-e', 2, 2147483648, 0, '', 0, 0)",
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

/// It could not even be put to sleep and runs on, or lost its memory in the attempt.
#[test]
fn an_orb_that_cannot_sleep_is_not_moved() {
    let c = runs_on_a("fake::checkpoint_and_stop=1*return(disk-full)", "");
    let j = move_running(&c, B);
    assert_ne!(j.code, 0, "{}", j.stdout);
    assert!(j.stderr.contains("disk-full"), "{}", j.stderr);
    assert_eq!(unfinished(&c), 0);
    assert!(moves(&c).is_empty());
    let id = c.orb_id("amp-1");
    assert_eq!(holders(&c, id), [A]);
    // As after any pause that could not save it: the next message starts it.
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    assert_eq!(running(&c, id), [A]);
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

/// A host that has no memory to spare just then is asked again.
#[test]
fn a_refused_wake_is_tried_again() {
    let c = runs_on_a("", "agent::admit=2*return");
    let j = move_running(&c, B);
    // It moved, which is what was asked for.
    assert_ok(&j, "move");
    assert!(
        j.stdout.contains("does not run again yet") && j.stdout.contains("memory: injected"),
        "{}",
        j.stdout
    );
    assert_runs_on(&c, B, None, "tried again");
}
