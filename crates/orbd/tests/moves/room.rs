//! `wake_room_orbs` and `move --running` together: the room of an orb on its way counts once.
use super::*;

/// amp-1 runs on A. A and B have room for so many orbs; `keep`: `wake_room_orbs`.
fn pair(keep: u32, a: (u64, &str), b: (u64, &str)) -> Cluster {
    let mut c = alone(keep, a);
    start(&mut c, B, b);
    c.wait_connected(2);
    c
}

/// B is not there yet.
fn alone(keep: u32, a: (u64, &str)) -> Cluster {
    let mut c = Cluster::new(&[A, B], 4);
    let path = c.root().join("coordinator.yaml");
    let yaml = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("wake_room_orbs: {keep}\n{yaml}")).unwrap();
    c.start_coordinator("");
    start(&mut c, A, a);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "amp-1");
    c
}

fn start(c: &mut Cluster, id: &str, (orbs, points): (u64, &str)) {
    let (v, m) = ((2 * orbs).to_string(), (2048 * orbs).to_string());
    let env = [
        ("ORBD_CAPACITY_VCPUS", v.as_str()),
        ("ORBD_CAPACITY_MEMORY_MIB", m.as_str()),
    ];
    c.start_agent_with(id, points, &env);
}

#[test]
fn the_source_keeps_the_room_of_an_orb_on_its_way_once() {
    each(&[0, 1], |keep| {
        let c = pair(*keep, (2, "agent::move::part_ms=return(400)"), (1, ""));
        give_payload(&c, 40);
        let job = move_bg_with(&c, B, &["--running"]);
        wait_phase(&c, "copying");
        let j = c.dispatch("spawn", "amp-2", &[]);
        assert_ok(&j, &format!("[{keep}] there is room beside amp-1's"));
        assert!(c.fake_orb(A, "amp-2").running);
        assert_ok(&job.join().unwrap(), "the move");
    });
}

/// Also while its wake there is refused and tried again.
#[test]
fn the_target_keeps_the_room_of_an_orb_on_its_way_once() {
    let c = pair(1, (1, ""), (2, "agent::admit=3*return"));
    let job = move_bg_with(&c, B, &["--running"]);
    wait_until(CRASH, "the orb to be moved", || {
        agent_of(&c) == B && moves(&c).is_empty()
    });
    assert_ok(&c.dispatch("spawn", "amp-3", &[]), "A is free again");
    let j = c.dispatch("spawn", "amp-2", &[]);
    assert!(!j.stderr.contains("keeps room"), "{}", j.stderr);
    let _ = job.join();
    // The agent refused one of the two for the test, not the coordinator for room.
    assert_ok(&c.dispatch("spawn", "amp-2", &[]), "there is room for both");
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "and amp-1 has its own");
}

/// An orb whose first start was refused goes where it was, though another is on its way from
/// there.
#[test]
fn a_first_start_tried_again_fits_beside_a_move() {
    let a = "agent::move::part_ms=return(400);agent::admit=1*off->1*return->off";
    let mut c = alone(1, (2, a));
    give_payload(&c, 40);
    let j = c.dispatch("spawn", "amp-2", &[]);
    assert_ne!(j.code, 0, "refused for the test");
    start(&mut c, B, (1, ""));
    c.wait_connected(2);
    let job = move_bg_with(&c, B, &["--running"]);
    wait_phase(&c, "copying");
    assert_ok(
        &c.dispatch("spawn", "amp-2", &[]),
        "A has room beside amp-1's",
    );
    assert_ok(&job.join().unwrap(), "the move");
}
