//! Moves and pools (`ORBD_POOL`): an orb goes to another pool only when told to.
use super::*;

#[test]
fn an_orb_moves_to_another_pool_only_with_the_flag() {
    let mut c = Cluster::new(&[A, B], 4);
    c.pools.insert(B.into(), "spot".into());
    let c = asleep_on_a_with(c, "", "");
    let j = move_to(&c, B, &[]);
    assert_ne!(j.code, 0, "moved");
    let why = "agent-b is in pool spot, and the orb in pool default on agent-a";
    assert!(j.stderr.contains(why), "{}", j.stderr);
    assert!(j.stderr.contains("--change-pool"), "{}", j.stderr);
    assert!(moves(&c).is_empty());

    assert_ok(&move_to(&c, B, &["--change-pool"]), "with the flag");
    settle(&c, "moved");
    assert_only_on(&c, B, true, None, "moved");
    // It is of that pool now.
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    let j = move_to(&c, A, &[]);
    let why = "agent-a is in pool default, and the orb in pool spot";
    assert!(j.stderr.contains(why), "{}", j.stderr);
}

/// Giving a move up puts the orb back in its pool without the flag.
#[test]
fn a_cancelled_move_goes_back_to_its_pool() {
    let mut c = Cluster::new(&[A, B], 4);
    c.pools.insert(B.into(), "spot".into());
    let c = asleep_on_a_with(c, "", "fake::publish_import=return(broken)");
    let job = move_bg_with(&c, B, &["--change-pool"]);
    wait_phase(&c, "committed");
    let j = c.admin(&["orb", "move", "amp-1", "--cancel"]);
    assert_ok(&j, "cancel");
    job.join().unwrap();
    settle(&c, "back");
    assert_only_on(&c, A, true, None, "back");
}
