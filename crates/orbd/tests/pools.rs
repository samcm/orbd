//! Pools of agents (`ORBD_POOL`, an orb type's `pool`), through real processes: which agents a
//! new orb may go to, that an orb stays where it is, and what operators see. Moves between
//! agents are in `moves/pools.rs`.
mod common;
use common::*;
use std::time::Duration;

/// The orb type of pool `spot` ([`Cluster::serve_orb_types`]); the default one names no pool.
const SPOT: [(&str, &str); 1] = [("ORB_TYPE", "fake-4vcpu-4gb")];

/// Agents by id and `ORBD_POOL`, each with room for `vcpus`, all connected.
fn cluster(agents: &[(&str, &str, u64)]) -> Cluster {
    let mut c = Cluster::new(&[], 1);
    c.serve_orb_types("    pool: spot\n");
    c.start_coordinator("");
    for (id, pool, vcpus) in agents {
        start(&mut c, id, pool, *vcpus, &[]);
    }
    c.wait_connected(agents.len());
    c
}

fn start(c: &mut Cluster, id: &str, pool: &str, vcpus: u64, env: &[(&str, &str)]) {
    if !pool.is_empty() {
        c.pools.insert(id.into(), pool.into());
    }
    let (v, m) = (vcpus.to_string(), (vcpus * 1024).to_string());
    let room = [
        ("ORBD_CAPACITY_VCPUS", v.as_str()),
        ("ORBD_CAPACITY_MEMORY_MIB", m.as_str()),
    ];
    c.start_agent_with_env(id, &[&room, env].concat());
}

fn configure(c: &Cluster, from: &str, to: &str) {
    let path = c.root().join("coordinator.yaml");
    let old = std::fs::read_to_string(&path).unwrap();
    assert!(old.contains(from), "{old}");
    std::fs::write(&path, old.replace(from, to)).unwrap();
}

/// The agent of each orb.
fn places(c: &Cluster) -> Vec<(String, String)> {
    c.orb_rows().into_iter().map(|r| (r.0, r.2)).collect()
}

fn on(orb: &str, agent: &str) -> (String, String) {
    (orb.into(), agent.into())
}

fn refused(c: &Cluster, orb: &str, extra: &[(&str, &str)], why: &str) {
    let j = c.dispatch("spawn", orb, extra);
    assert_ne!(j.code, 0, "{orb} was placed: {:?}", places(c));
    assert!(j.stderr.contains(why), "{orb}, {why}: {}", j.stderr);
}

fn json(c: &Cluster, args: &[&str]) -> serde_json::Value {
    let j = c.admin(args);
    serde_json::from_str(&j.stdout).unwrap_or_else(|e| panic!("{e}: {} {}", j.stdout, j.stderr))
}

fn pool_problems(c: &Cluster) -> Vec<(String, String)> {
    let v = json(c, &["status", "--json"]);
    let all = v["problems"].as_array().unwrap().iter();
    let mine = all.filter(|p| p["kind"] == "pool_empty");
    let text = |v: &serde_json::Value| v.as_str().unwrap().to_owned();
    mine.map(|p| (text(&p["severity"]), text(&p["message"])))
        .collect()
}

/// However much room the other pool has.
#[test]
fn new_orbs_go_only_to_their_pool() {
    let c = cluster(&[("base", "", 2), ("spot-1", "spot", 8), ("big", "other", 64)]);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "amp-1");
    assert_ok(&c.dispatch("spawn", "amp-2", &SPOT), "amp-2");
    assert_ok(&c.dispatch("spawn", "amp-3", &SPOT), "amp-3");
    let all = [
        on("amp-1", "base"),
        on("amp-2", "spot-1"),
        on("amp-3", "spot-1"),
    ];
    assert_eq!(places(&c), all);
    refused(&c, "amp-4", &[], "no host in pool default has capacity");
    refused(&c, "amp-5", &SPOT, "no host in pool spot has capacity");
    // Nor when the pool's agents are away.
    let mut c = c;
    c.terminate_agent("spot-1", Duration::from_secs(30));
    c.wait_connected(2);
    refused(&c, "amp-5", &SPOT, "no available host in pool spot can run");
    assert_eq!(places(&c), all);
}

/// Overflow agents are the last choice among those of the pool, and no choice for another.
#[test]
fn overflow_applies_within_a_pool() {
    let mut c = cluster(&[("spot-1", "spot", 4)]);
    let overflow = [("ORBD_OVERFLOW", "true")];
    start(&mut c, "base-spare", "", 64, &overflow);
    start(&mut c, "spot-spare", "spot", 4, &overflow);
    c.wait_connected(3);
    for orb in ["amp-1", "amp-2"] {
        assert_ok(&c.dispatch("spawn", orb, &SPOT), orb);
    }
    assert_eq!(
        places(&c),
        [on("amp-1", "spot-1"), on("amp-2", "spot-spare")]
    );
    refused(&c, "amp-3", &SPOT, "no host in pool spot has capacity");
    assert_ok(&c.dispatch("spawn", "amp-4", &[]), "amp-4");
    assert_eq!(places(&c)[2], on("amp-4", "base-spare"));
}

/// A pool no agent is in, such as a misspelt one, is said by the refusal and by `orbd status`.
#[test]
fn a_pool_without_agents_is_reported() {
    let mut c = cluster(&[("base", "sopt", 8)]);
    refused(&c, "amp-1", &SPOT, "no agent in pool spot runs fake orbs");
    refused(&c, "amp-2", &[], "no agent in pool default runs fake orbs");
    let warned = |pool: &str, ty: &str| {
        let what = format!("no agent known to be in pool {pool}, for new orbs of type {ty}");
        ("warning".to_owned(), what)
    };
    let default = warned("default", OFFERING);
    assert_eq!(
        pool_problems(&c),
        [default.clone(), warned("spot", "fake-4vcpu-4gb")]
    );
    // One that is only away is not missing.
    start(&mut c, "spot-1", "spot", 8, &[]);
    c.wait_connected(2);
    assert_eq!(pool_problems(&c), [default]);
    c.terminate_agent("spot-1", Duration::from_secs(30));
    c.wait_connected(1);
    assert_eq!(pool_problems(&c).len(), 1);
    // After a restart it is not known which it was in.
    c.kill_coordinator();
    c.start_coordinator("");
    c.wait_connected(1);
    let p = pool_problems(&c);
    assert_eq!(p.len(), 2, "{p:?}");
    assert!(p.iter().all(|(severity, _)| severity == "info"), "{p:?}");
}

/// An orb wakes where it is, whichever pools its agent and its type are in by then.
#[test]
fn an_orb_stays_when_pools_change() {
    let mut c = cluster(&[("base", "", 8), ("spot-1", "spot", 8)]);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "amp-1");
    assert_ok(&c.dispatch("spawn", "amp-2", &SPOT), "amp-2");
    for orb in ["amp-1", "amp-2"] {
        assert_ok(&c.dispatch("pause", orb, &[]), orb);
    }
    let ids = [c.orb_id("amp-1"), c.orb_id("amp-2")];
    c.terminate_agent("base", Duration::from_secs(30));
    c.kill_coordinator();
    configure(&c, "pool: spot", "pool: other");
    c.start_coordinator("");
    c.wait_connected(1);
    c.pools.insert("base".into(), "moved".into());
    c.start_agent("base", "");
    start(&mut c, "third", "other", 8, &[]);
    c.wait_connected(3);
    for orb in ["amp-1", "amp-2"] {
        assert_ok(&c.dispatch("spawn", orb, &[]), orb);
    }
    assert_eq!(places(&c), [on("amp-1", "base"), on("amp-2", "spot-1")]);
    assert_eq!([c.orb_id("amp-1"), c.orb_id("amp-2")], ids);
    assert_eq!(c.fake_orb("spot-1", "amp-2").counters.restores, 1);

    // New ones follow the configuration.
    assert_ok(&c.dispatch("spawn", "amp-3", &SPOT), "amp-3");
    assert_eq!(places(&c)[2], on("amp-3", "third"));
}

/// An orb that never started has nothing on its agent: placed anew, it goes to its type's pool.
#[test]
fn an_unstarted_orb_is_placed_anew_in_its_types_pool() {
    let picky = [("ORBD_IMAGE_ALLOW", "example.invalid/tools/*")];
    let mut c = cluster(&[("base", "", 64)]);
    start(&mut c, "spot-1", "spot", 8, &picky);
    c.wait_connected(2);
    assert_ne!(c.dispatch("spawn", "amp-1", &SPOT).code, 0);
    assert_eq!(places(&c), [on("amp-1", "spot-1")]);
    let first = c.orb_id("amp-1");
    assert_ne!(c.dispatch("spawn", "amp-1", &SPOT).code, 0);
    assert_eq!(
        c.orb_id("amp-1"),
        first,
        "base could take it, but is not in the pool"
    );
    start(&mut c, "spot-2", "spot", 4, &[]);
    c.wait_connected(3);
    assert_ok(&c.dispatch("spawn", "amp-1", &SPOT), "amp-1");
    assert_eq!(places(&c), [on("amp-1", "spot-2")]);
}

/// A project snapshot does not draw an orb into another pool; it counts as one that is
/// elsewhere.
#[test]
fn a_snapshot_in_another_pool_is_not_used() {
    let snap = [("ORB_SNAPSHOT_ID", "project-1")];
    let c = cluster(&[("base", "", 8), ("spot-1", "spot", 8)]);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "amp-1");
    assert_ok(&c.dispatch("pause", "amp-1", &snap), "publish project-1");
    assert_ok(&c.dispatch("spawn", "amp-2", &[snap[0], SPOT[0]]), "amp-2");
    assert_eq!(places(&c)[1], on("amp-2", "spot-1"));
    let m = c.metrics().unwrap();
    let elsewhere = "orbd_project_snapshot_placements_total{result=\"elsewhere\"} 1";
    assert!(m.contains(elsewhere), "{m}");
}

/// Where nobody names a pool nothing is said of them; `default` is not one of its own.
#[test]
fn pools_are_shown_only_where_one_is_named() {
    for explicit in [false, true] {
        let mut c = Cluster::new(&[], 1);
        c.serve_orb_types(if explicit { "    pool: default\n" } else { "" });
        c.start_coordinator("");
        start(
            &mut c,
            "base",
            if explicit { "default" } else { "" },
            4,
            &[],
        );
        c.wait_connected(1);
        assert_ok(&c.dispatch("spawn", "amp-1", &SPOT), "amp-1");
        refused(
            &c,
            "amp-2",
            &[],
            "no host has capacity for this orb (2 vCPUs",
        );
        let mut said = String::new();
        for args in [
            &["agent", "list"][..],
            &["status"],
            &["orb", "show", "amp-1"],
        ] {
            said += &c.admin(args).stdout;
        }
        assert!(
            said.contains("base") && !said.to_lowercase().contains("pool"),
            "{said}"
        );
        assert!(said.contains("base\tconnected\t1 orbs"), "{said}");
        let agents = json(&c, &["agent", "list", "--json"]);
        assert_eq!(agents["agents"][0]["pool"], "default", "{agents}");
        assert_ok(&c.dispatch("delete", "amp-1", &[]), "delete");

        start(&mut c, "spot-1", "spot", 4, &[]);
        c.wait_connected(2);
        assert_ok(&c.dispatch("spawn", "amp-1", &SPOT), "amp-1");
        for (args, says) in [
            (
                &["agent", "list"][..],
                "base\tconnected (pool default)\t1 orbs",
            ),
            (&["agent", "list"], "spot-1\tconnected (pool spot)\t0 orbs"),
            (&["status"], "connected (pool spot)"),
            (&["orb", "show", "amp-1"], "base (pool default)"),
        ] {
            let out = c.admin(args).stdout;
            assert!(out.contains(says), "{args:?}: {out}");
        }
    }
}

#[test]
fn an_agent_with_an_invalid_pool_does_not_start() {
    let c = Cluster::new(&[], 1);
    for bad in ["Spot", "a b", "-a", "a,b"] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_orbd"))
            .args(["agent", "--state-dir"])
            .arg(c.root().join("bad"))
            .env("ORBD_POOL", bad)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("invalid pool"),
            "{bad}: {err}"
        );
    }
}
