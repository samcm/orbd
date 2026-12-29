//! The shared store, through real processes: an agent starts orbs from project snapshots
//! that another one published, and whatever is wrong with the store, orbs start and pause
//! as they do without it. Needs `--features failpoints`.
#![cfg(feature = "failpoints")]

mod common;
use common::*;
use orbd::model::ProjectSnapshotKey;
use orbd::runtime::fake::payload_file;
use orbd_proto::control::v1 as pb;
use orbd_proto::control::v1::agent_control_client::AgentControlClient;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const A: &str = "agent-a";
const B: &str = "agent-b";
/// In the payloads: disks hold what nobody but the orb may see.
const SECRET: &[u8] = b"content-that-must-never-be-readable";
const MIB: u64 = 1 << 20;
const K1: (&str, &str) = ("ORB_SNAPSHOT_ID", "project-1");
const K2: (&str, &str) = ("ORB_SNAPSHOT_ID", "project-2");
const LONG: Duration = Duration::from_secs(40);

fn state_dir(c: &Cluster, agent: &str) -> PathBuf {
    c.root().join("agents").join(agent).join("state")
}
fn payload(c: &Cluster, agent: &str, orb: &str) -> PathBuf {
    payload_file(&state_dir(c, agent), c.orb_id(orb))
}
fn snapshot(c: &Cluster, agent: &str, key: &str) -> PathBuf {
    let key = ProjectSnapshotKey::from_external(key);
    let projects = state_dir(c, agent).join("projects");
    projects.join(key.as_str()).join("disk.raw")
}
fn store_dir(c: &Cluster) -> PathBuf {
    c.root().join("store")
}

/// Two agents and a coordinator with a store, none of them started.
fn cluster() -> Cluster {
    let c = Cluster::new(&[A, B], 8);
    std::fs::create_dir(store_dir(&c)).unwrap();
    let path = c.root().join("coordinator.yaml");
    let yaml = std::fs::read_to_string(&path).unwrap();
    let url = store_dir(&c).display().to_string();
    std::fs::write(&path, format!("{yaml}store:\n  url: {url}\n")).unwrap();
    c
}

/// Sparse, with `mib` of data that does not compress.
fn write_payload(path: &Path, mib: u64, seed: u64) {
    let size = 128 * MIB;
    let f = std::fs::File::create(path).unwrap();
    f.set_len(size).unwrap();
    f.write_all_at(SECRET, 0).unwrap();
    let mut x = 0x9e37_79b9_7f4a_7c15_u64 ^ seed;
    for i in 0..mib {
        let block: Vec<u8> = (0..MIB / 8)
            .flat_map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_le_bytes()
            })
            .collect();
        f.write_all_at(&block, (i * 3 + 1) * MIB).unwrap();
    }
    f.write_all_at(SECRET, size - SECRET.len() as u64).unwrap();
}

fn same(a: &Path, b: &Path) -> bool {
    std::fs::read(a).unwrap() == std::fs::read(b).unwrap()
}

/// The value of a metric's line that has all of `labels`.
fn metric(c: &Cluster, name: &str, labels: &[&str]) -> u64 {
    let m = c.metrics().unwrap_or_default();
    m.lines()
        .filter(|l| l.starts_with(name) && labels.iter().all(|x| l.contains(x)))
        .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .sum::<f64>() as u64
}
fn stored(c: &Cluster) -> u64 {
    let labels = ["task=\"put\"", "result=\"stored\""];
    metric(c, "orbd_shared_store_tasks_total", &labels)
}
fn placed(c: &Cluster, result: &str) -> u64 {
    let label = format!("result=\"{result}\"");
    metric(c, "orbd_project_snapshot_placements_total", &[&label])
}
fn wait_stored(c: &Cluster, n: u64) {
    wait_until(LONG, "the snapshot stored", || stored(c) >= n);
}

/// agent-a alone; its orb `amp-1` has a payload and paused, publishing `project-1`.
fn publish(mut c: Cluster, coordinator: &str, a: &str, mib: u64) -> Cluster {
    c.start_coordinator(coordinator);
    wait_until(LONG, "the store open", || {
        metric(&c, "orbd_shared_store_up", &[]) == 1
    });
    c.start_agent(A, a);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn amp-1");
    write_payload(&payload(&c, A, "amp-1"), mib, 1);
    assert_ok(&c.dispatch("pause", "amp-1", &[K1]), "pause amp-1");
    c
}

/// `gone` is killed, and `agent` takes its place.
fn replace(c: &mut Cluster, gone: &str, agent: &str, failpoints: &str) {
    c.kill_agent(gone);
    c.start_agent(agent, failpoints);
    // By name: the one that was killed counts as connected for a moment.
    wait_until(LONG, "only the other agent connected", || {
        let list = c.admin(&["agent", "list", "--json"]).stdout;
        let list: serde_json::Value = serde_json::from_str(&list).unwrap();
        let connected = |id: &str| {
            let mut all = list["agents"].as_array().unwrap().iter();
            all.any(|a| a["agent_id"] == id && a["state"] == "connected")
        };
        !connected(gone) && connected(agent)
    });
    // Until then it gets no orb. Not `wait_connected`, for which the other's would do.
    wait_until(LONG, "its disk reported", || {
        let disk = format!("orbd_agent_disk_free_bytes{{agent=\"{agent}\"}}");
        c.metrics().is_some_and(|m| m.contains(&disk))
    });
}
fn only_b(c: &mut Cluster, b: &str) {
    replace(c, A, B, b);
}

/// `orb` starts from `project-1` on agent-b with exactly the bytes agent-a published.
fn starts_from_it(c: &Cluster, orb: &str) {
    assert_ok(&c.dispatch("spawn", orb, &[K1]), orb);
    assert!(c.fake_orb(B, orb).running);
    assert!(same(&payload(c, B, orb), &snapshot(c, A, "project-1")));
}
fn starts_from_image(c: &Cluster, agent: &str, orb: &str, snap: (&str, &str)) {
    assert_ok(&c.dispatch("spawn", orb, &[snap]), orb);
    assert!(c.fake_orb(agent, orb).running);
    assert!(!payload(c, agent, orb).exists());
}

#[test]
fn an_orb_starts_from_a_snapshot_another_agent_published() {
    let mut c = publish(cluster(), "", "", 20);
    wait_stored(&c, 1);
    only_b(&mut c, "");
    assert!(!snapshot(&c, B, "project-1").exists());
    starts_from_it(&c, "amp-2");
    assert_eq!((placed(&c, "shared"), placed(&c, "hit")), (1, 0));
    // agent-b has it now.
    assert!(snapshot(&c, B, "project-1").exists());
    starts_from_it(&c, "amp-3");
    assert_eq!((placed(&c, "shared"), placed(&c, "hit")), (1, 1));

    // And back: agent-b's orb goes on, and agent-a gets only what changed.
    let before = metric(&c, "orbd_shared_store_bytes_total", &["in"]);
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(payload(&c, B, "amp-2"))
        .unwrap();
    f.write_all_at(&[7; 300_000], 40 * MIB).unwrap();
    assert_ok(&c.dispatch("pause", "amp-2", &[K2]), "pause amp-2");
    wait_stored(&c, 2);
    let added = metric(&c, "orbd_shared_store_bytes_total", &["in"]) - before;
    assert!(added < MIB, "{added} bytes for what changed");
    replace(&mut c, B, A, "");
    assert_ok(&c.dispatch("spawn", "amp-4", &[K2]), "amp-4");
    let (at_a, at_b) = (payload(&c, A, "amp-4"), snapshot(&c, B, "project-2"));
    assert!(same(&at_a, &at_b));
    let logs = c.logs();
    assert!(!logs.contains(std::str::from_utf8(SECRET).unwrap()));

    // The store holds nothing anyone can read, and not its key.
    let key = std::fs::read_to_string(c.root().join("coordinator/store.key")).unwrap();
    let mut dirs = vec![store_dir(&c)];
    let mut files = 0;
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            if e.path().is_dir() {
                dirs.push(e.path());
                continue;
            }
            files += 1;
            let b = std::fs::read(e.path()).unwrap();
            for s in [SECRET, key.trim().as_bytes()] {
                assert!(!b.windows(s.len()).any(|w| w == s), "{:?}", e.path());
            }
        }
    }
    assert!(files >= 5, "{files}");
}

/// No store, one that is gone, and one whose content is damaged: orbs start from their
/// image, pauses publish as ever, and what was damaged is stored again.
#[test]
fn a_broken_store_holds_nothing_up() {
    let mut c = publish(cluster(), "", "", 8);
    wait_stored(&c, 1);
    // Every pack has a byte flipped in its first chunk.
    let packs = std::fs::read_dir(store_dir(&c).join("packs")).unwrap();
    for scope in packs.flatten() {
        for p in std::fs::read_dir(scope.path()).unwrap().flatten() {
            let mut b = std::fs::read(p.path()).unwrap();
            b[40] ^= 1;
            std::fs::write(p.path(), b).unwrap();
        }
    }
    only_b(&mut c, "");
    starts_from_image(&c, B, "amp-2", K1);
    assert!(!snapshot(&c, B, "project-1").exists());
    wait_until(LONG, "the damage noticed", || {
        metric(&c, "orbd_shared_store_damaged_total", &[]) == 1
    });
    // No longer promised to anyone.
    starts_from_image(&c, B, "amp-3", K1);
    assert_eq!((placed(&c, "shared"), placed(&c, "elsewhere")), (1, 1));
    // agent-a still has it, and offers it when it is back.
    c.start_agent(A, "");
    wait_stored(&c, 2);
    c.kill_agent(A);
    wait_until(LONG, "agent-a gone", || c.connected_agents() == Some(1));
    starts_from_it(&c, "amp-4");

    // The whole store gone.
    std::fs::rename(store_dir(&c), c.root().join("unmounted")).unwrap();
    let t = Instant::now();
    assert_ok(&c.dispatch("pause", "amp-4", &[K2]), "pause amp-4");
    std::fs::remove_dir_all(state_dir(&c, B).join("projects")).unwrap();
    starts_from_image(&c, B, "amp-5", K1);
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
    assert!(!store_dir(&c).exists(), "not made again");
    // The coordinator starts without it, says so, and takes it back with what it had.
    c.kill_coordinator();
    c.start_coordinator("");
    c.wait_connected(1);
    wait_until(LONG, "the store's loss logged", || {
        c.logs().contains("is its disk mounted?")
    });
    starts_from_image(&c, B, "amp-6", K1);
    std::fs::rename(c.root().join("unmounted"), store_dir(&c)).unwrap();
    c.kill_coordinator();
    c.start_coordinator("");
    c.wait_connected(1);
    wait_until(LONG, "the store open", || {
        metric(&c, "orbd_shared_store_up", &[]) == 1
    });
    starts_from_it(&c, "amp-7");
}

/// A store too slow for a spawn: the orb starts from its image in good time, and the
/// next one from the snapshot, which came in meanwhile.
#[test]
fn a_slow_store_holds_nothing_up() {
    let mut c = publish(cluster(), "", "", 40);
    wait_stored(&c, 1);
    c.kill_coordinator();
    c.start_coordinator("store::get_ms=return(20000)");
    wait_until(LONG, "the store open", || {
        metric(&c, "orbd_shared_store_up", &[]) == 1
    });
    only_b(&mut c, "");
    let t = Instant::now();
    starts_from_image(&c, B, "amp-2", K1);
    let took = t.elapsed();
    assert!(took < Duration::from_secs(60), "{took:?}");
    wait_until(Duration::from_secs(120), "the snapshot on agent-b", || {
        snapshot(&c, B, "project-1").exists()
    });
    starts_from_it(&c, "amp-3");
}

/// How long an orb waits is up to the operator, whatever time its spawn has.
#[test]
fn an_orb_waits_no_longer_than_it_is_told() {
    let mut c = cluster();
    c.agent_env
        .push(("ORBD_STORE_WAIT_SECS".into(), "3".into()));
    let mut c = publish(c, "store::get_ms=return(4000)", "", 8);
    wait_stored(&c, 1);
    only_b(&mut c, "");
    let t = Instant::now();
    starts_from_image(&c, B, "amp-2", K1);
    assert!(t.elapsed() < Duration::from_secs(9), "{:?}", t.elapsed());
    wait_until(LONG, "the snapshot on agent-b", || {
        snapshot(&c, B, "project-1").exists()
    });
    starts_from_it(&c, "amp-3");
}

/// The store is away for a while in the middle of a long upload, which goes on when it is
/// back, with what it had stored. Meanwhile `orbd status` says so.
#[test]
fn storing_goes_on_after_the_store_was_away() {
    let mut c = cluster();
    c.agent_env.push(("ORBD_MOVE_MIB_S".into(), "8".into()));
    let mut c = publish(c, "store::down_ms=return(3000)", "", 42);
    let packs = |c: &Cluster| {
        let scopes = std::fs::read_dir(store_dir(c).join("packs"));
        let scopes = scopes.into_iter().flatten().flatten();
        let n = scopes.map(|s| std::fs::read_dir(s.path()).unwrap().count());
        n.sum::<usize>()
    };
    wait_until(LONG, "a first pack", || packs(&c) > 0);
    let away = c.root().join("away");
    std::fs::rename(store_dir(&c), &away).unwrap();
    wait_until(LONG, "the store's loss told", || {
        c.admin(&["status"])
            .stdout
            .contains("shared store is not used")
    });
    std::fs::rename(&away, store_dir(&c)).unwrap();
    wait_stored(&c, 1);
    assert!(!c.logs().contains("not stored in the shared store"));
    let status = c.admin(&["status"]).stdout;
    assert!(
        status.contains("in use") && status.contains("1 project snapshots"),
        "{status}"
    );
    only_b(&mut c, "");
    starts_from_it(&c, "amp-2");
}

/// Processes killed at every step of storing: the next start stores it whole.
#[test]
fn storing_survives_crashes() {
    std::thread::scope(|s| {
        for (at, fp) in [
            (A, "put::after_pack=return"),
            (A, "put::after_manifest=return"),
            (A, "agent::store::stored=return"),
            ("", "store::before_commit=return"),
            ("", "store::after_commit=return"),
        ] {
            s.spawn(move || {
                let (coordinator, a) = if at == A { ("", fp) } else { (fp, "") };
                let mut c = publish(cluster(), coordinator, a, 20);
                if at == A {
                    c.wait_agent_crash(A, LONG);
                    c.start_agent(A, "");
                } else {
                    c.wait_coordinator_crash(LONG);
                    c.start_coordinator("");
                }
                c.wait_connected(1);
                wait_until(LONG, fp, || stored(&c) == 1);
                only_b(&mut c, "");
                starts_from_it(&c, "amp-2");
            });
        }
    });
}

/// agent-b killed while it fetches: the spawn goes on once it is back, and nothing half
/// done is left.
#[test]
fn fetching_survives_crashes() {
    std::thread::scope(|s| {
        for fp in [
            "get::during_download=20*off->return",
            "agent::store::fetched=return",
            "agent::store::installed=return",
        ] {
            s.spawn(move || {
                let mut c = publish(cluster(), "", "", 20);
                wait_stored(&c, 1);
                only_b(&mut c, fp);
                let job = c.dispatch_bg("spawn", "amp-2", &[K1]);
                c.wait_agent_crash(B, LONG);
                c.start_agent(B, "");
                assert_ok(&job.join().unwrap(), fp);
                assert!(same(
                    &payload(&c, B, "amp-2"),
                    &snapshot(&c, A, "project-1")
                ));
                let staging = std::fs::read_dir(state_dir(&c, B).join("staging")).unwrap();
                assert_eq!(staging.count(), 0, "{fp}");
            });
        }
    });
}

/// The coordinator killed in the middle of a long upload: it goes on afterwards, as the
/// same task.
#[test]
fn storing_goes_on_after_the_coordinator_restarts() {
    let mut c = cluster();
    c.agent_env.push(("ORBD_MOVE_MIB_S".into(), "8".into()));
    let mut c = publish(c, "", "", 42);
    let packs = |c: &Cluster| {
        let scopes = std::fs::read_dir(store_dir(c).join("packs"));
        let scopes = scopes.into_iter().flatten().flatten();
        let n = scopes.map(|s| std::fs::read_dir(s.path()).unwrap().count());
        n.sum::<usize>()
    };
    wait_until(LONG, "a first pack", || packs(&c) > 0);
    assert_eq!(stored(&c), 0);
    c.kill_coordinator();
    std::thread::sleep(Duration::from_secs(1));
    c.start_coordinator("");
    wait_stored(&c, 1);
    assert!(!c.logs().contains("not stored in the shared store"));
    only_b(&mut c, "");
    starts_from_it(&c, "amp-2");
}

/// An agent that could not ask the coordinator does so when it is back, not minutes later.
#[test]
fn storing_waits_only_for_the_coordinator() {
    let mut c = publish(cluster(), "", "agent::store::begin=1*return->off", 4);
    wait_until(LONG, "the first try", || {
        c.logs().contains("cannot ask the coordinator to store it")
    });
    c.kill_coordinator();
    c.start_coordinator("");
    wait_stored(&c, 1);
}

/// A client with `agent`'s own certificate, as a compromised agent has it.
async fn client(c: &Cluster, agent: &str) -> AgentControlClient<tonic::transport::Channel> {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let pki = |f: &str| std::fs::read(find(&state_dir(c, agent), f)).unwrap();
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(pki("ca.pem")))
        .identity(Identity::from_pem(pki("agent.pem"), pki("agent.key")))
        .domain_name("localhost");
    let url = format!("https://localhost:{}", c.control_port());
    let channel = Endpoint::from_shared(url).unwrap().tls_config(tls).unwrap();
    AgentControlClient::new(channel.connect().await.unwrap())
}
fn find(dir: &Path, name: &str) -> PathBuf {
    let all = std::fs::read_dir(dir).unwrap().flatten().map(|e| e.path());
    let mut dirs = Vec::new();
    for p in all {
        if p.file_name().unwrap() == name {
            return p;
        }
        if p.is_dir() && !p.ends_with("fake") {
            dirs.push(p);
        }
    }
    let found = dirs
        .iter()
        .map(|d| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| find(d, name))).ok());
    found.flatten().next().expect("the file")
}

/// An agent gets nothing it was not given an orb for, may store nothing it did not
/// publish, and can use no task but its own, for no object but that task's.
#[test]
fn agents_are_kept_to_their_own_tasks() {
    use pb::store_begin_reply::Reply;
    let mut c = publish(cluster(), "", "", 4);
    wait_stored(&c, 1);
    c.start_agent(B, "");
    c.wait_connected(2);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (mut a, mut b) = (client(&c, A).await, client(&c, B).await);
        let k1 = ProjectSnapshotKey::from_external("project-1").0;
        let ask = |key: &str, put| pb::StoreBeginRequest {
            snapshot: key.into(),
            put,
            meta: "{}".into(),
        };
        let refused = |r: pb::StoreBeginReply| match r.reply.unwrap() {
            Reply::Refused(r) => r.reason(),
            Reply::Granted(_) => panic!("granted"),
        };
        use pb::store_refusal::Reason::*;
        for (r, why) in [
            (ask(&k1, false), NotAllowed),
            (ask(&k1, true), NotAllowed),
            (ask("other", true), NotAllowed),
        ] {
            let got = refused(b.store_begin(r.clone()).await.unwrap().into_inner());
            assert_eq!(got, why, "{r:?}");
        }
        let got = a.store_begin(ask(&k1, true)).await.unwrap();
        assert_eq!(refused(got.into_inner()), Stored);
        // Not even the agent that published it, without an orb that starts from it.
        let got = a.store_begin(ask(&k1, false)).await.unwrap();
        assert_eq!(refused(got.into_inner()), NotAllowed);

        // agent-a gets such an orb.
        assert_ok(&c.dispatch("spawn", "amp-2", &[K1]), "amp-2");
        let t = a.store_begin(ask(&k1, false)).await.unwrap();
        let Some(Reply::Granted(t)) = t.into_inner().reply else {
            panic!("refused")
        };
        let v: orbd_store::manifest::VersionRef = serde_json::from_str(&t.version).unwrap();
        let get = |token: &str, object: String| pb::StoreGetRequest {
            token: token.into(),
            object,
            offset: 0,
            length: v.bytes,
        };
        let own = v.object().unwrap().to_string();
        assert!(a.store_get(get(&t.token, own.clone())).await.is_ok());
        assert!(b.store_get(get(&t.token, own.clone())).await.is_err());
        assert!(a.store_get(get("0", own.clone())).await.is_err());
        let id = "00".repeat(16);
        for o in [
            format!("packs/{}/{id}", v.scope),
            "orbd-store.json".into(),
            format!("../coordinator/{own}"),
        ] {
            assert!(a.store_get(get(&t.token, o)).await.is_err());
        }
        // Nor does a task to fetch store anything.
        let part = pb::StorePart {
            token: t.token.clone(),
            object: format!("packs/{}/{id}", v.scope),
            data: vec![1],
        };
        assert!(a.store_put(tokio_stream::iter([part])).await.is_err());
        let end = pb::StoreEndRequest {
            token: t.token.clone(),
            version: t.version.clone(),
            fetched: true,
            ..Default::default()
        };
        assert!(b.store_end(end.clone()).await.is_err());
        assert!(a.store_end(end.clone()).await.is_ok());
        assert!(a.store_end(end).await.is_err(), "over");
        assert!(a.store_get(get(&t.token, own)).await.is_err(), "over");
    });
}

/// Two snapshots, each of which fits, are fetched at once: only one is taken, and the
/// other orb starts from its image. The coordinator does not take that for damage.
#[test]
fn fetches_share_the_room_there_is() {
    // 1000 GiB are free, less this reserve, less the 20 that a fetch leaves: 1 GiB.
    one_of_two_is_fetched("ORBD_DISK_RESERVE_GIB", 979);
}

/// The same with the room the operator gave the agent.
#[test]
fn fetches_share_the_capacity_there_is() {
    one_of_two_is_fetched("ORBD_CAPACITY_DISK_GIB", 21);
}

fn one_of_two_is_fetched(setting: &'static str, gib: u32) {
    let mut c = cluster();
    c.start_coordinator("store::get_ms=return(300)");
    wait_until(LONG, "the store open", || {
        metric(&c, "orbd_shared_store_up", &[]) == 1
    });
    c.start_agent(A, "");
    c.wait_connected(1);
    for (orb, key, byte) in [("amp-1", K1, 1), ("amp-2", K2, 2)] {
        assert_ok(&c.dispatch("spawn", orb, &[]), orb);
        let f = std::fs::File::create(payload(&c, A, orb)).unwrap();
        f.set_len(1000 * MIB).unwrap();
        // One chunk over and over: quick to store, and large all the same.
        let block = vec![byte; 8 * MIB as usize];
        (0..80).for_each(|i| f.write_all_at(&block, i * 8 * MIB).unwrap());
        assert_ok(&c.dispatch("pause", orb, &[key]), orb);
    }
    wait_until(LONG * 2, "both stored", || stored(&c) == 2);
    c.agent_env.push((setting.into(), gib.to_string()));
    only_b(&mut c, "");
    let jobs = [("amp-3", K1), ("amp-4", K2)].map(|(orb, key)| c.dispatch_bg("spawn", orb, &[key]));
    for j in jobs {
        assert_ok(&j.join().unwrap(), "spawn");
    }
    let there = ["project-1", "project-2"].map(|k| snapshot(&c, B, k).exists());
    assert!(there[0] != there[1], "{there:?}");
    let from = ["amp-3", "amp-4"].map(|orb| payload(&c, B, orb).exists());
    assert_eq!(from, there);
    assert!(c.logs().contains("there is room for"));
    let ended = |r: &str| {
        let r = format!("result=\"{r}\"");
        metric(&c, "orbd_shared_store_tasks_total", &["task=\"get\"", &r])
    };
    assert_eq!(
        (ended("fetched"), ended("failed"), ended("damaged")),
        (1, 1, 0)
    );
}

/// Something else fills the host's disk while a snapshot is fetched: the fetch gives way.
#[test]
fn a_fetch_does_not_take_the_last_of_the_disk() {
    let mut c = publish(cluster(), "store::get_ms=return(2000)", "", 40);
    wait_stored(&c, 1);
    only_b(&mut c, "agent::store::disk_full=return");
    starts_from_image(&c, B, "amp-2", K1);
    assert!(c.logs().contains("the disk is about to be full"));
    let staging = std::fs::read_dir(state_dir(&c, B).join("staging"));
    assert_eq!(staging.unwrap().count(), 0);
}

/// Disks the store does not take are not uploaded, not once and not again and again.
#[test]
fn a_disk_that_is_too_large_is_not_uploaded() {
    let mut c = cluster();
    c.start_coordinator("");
    wait_until(LONG, "the store open", || {
        metric(&c, "orbd_shared_store_up", &[]) == 1
    });
    c.start_agent(A, "");
    c.wait_connected(1);
    // Larger than any the store takes, and larger than the orb's own.
    for (orb, key, name, gib) in [
        ("amp-1", K1, "project-1", 300),
        ("amp-2", K2, "project-2", 200),
    ] {
        assert_ok(&c.dispatch("spawn", orb, &[]), orb);
        write_payload(&payload(&c, A, orb), 4, 1);
        assert_ok(&c.dispatch("pause", orb, &[key]), orb);
        let disk = snapshot(&c, A, name);
        let f = std::fs::OpenOptions::new().write(true).open(disk);
        f.unwrap().set_len(gib << 30).unwrap();
    }
    let refused = || c.logs().matches("too large for the shared store").count();
    wait_until(LONG, "both refused", || refused() == 2);
    assert_eq!(metric(&c, "orbd_shared_store_bytes_total", &["in"]), 0);
    // Another pause has everything offered again, except those.
    assert_ok(&c.dispatch("spawn", "amp-3", &[]), "amp-3");
    write_payload(&payload(&c, A, "amp-3"), 4, 3);
    let k3 = ("ORB_SNAPSHOT_ID", "project-3");
    assert_ok(&c.dispatch("pause", "amp-3", &[k3]), "pause amp-3");
    wait_stored(&c, 1);
    let granted = ["task=\"put\"", "result=\"granted\""];
    assert_eq!(metric(&c, "orbd_shared_store_tasks_total", &granted), 2);
    assert_eq!(refused(), 2);
}

/// A snapshot that could not be stored is left alone for a while, whatever else is stored.
#[test]
fn a_failed_upload_is_not_repeated_at_once() {
    let mut c = cluster();
    // Off, until the disk is one that cannot be read.
    std::fs::remove_dir(store_dir(&c)).unwrap();
    c.start_coordinator("");
    c.start_agent(A, "");
    c.wait_connected(1);
    let publish = |c: &Cluster, orb: &str, key| {
        assert_ok(&c.dispatch("spawn", orb, &[]), orb);
        write_payload(&payload(c, A, orb), 4, 1);
        assert_ok(&c.dispatch("pause", orb, &[key]), orb);
    };
    publish(&c, "amp-1", K1);
    let disk = snapshot(&c, A, "project-1");
    std::fs::remove_file(&disk).unwrap();
    std::fs::create_dir(&disk).unwrap();
    std::fs::create_dir(store_dir(&c)).unwrap();
    c.kill_coordinator();
    c.start_coordinator("");
    let failed = || c.logs().matches("not stored in the shared store").count();
    wait_until(LONG * 2, "the first try", || failed() == 1);
    publish(&c, "amp-2", K2);
    wait_stored(&c, 1);
    let granted = ["task=\"put\"", "result=\"granted\""];
    assert_eq!(
        (
            metric(&c, "orbd_shared_store_tasks_total", &granted),
            failed()
        ),
        (2, 1)
    );
}

/// An orb the host has no place for is refused at once, not after its snapshot is there.
#[test]
fn an_orb_that_does_not_fit_waits_for_no_fetch() {
    let mut c = publish(cluster(), "store::get_ms=return(3000)", "", 8);
    wait_stored(&c, 1);
    only_b(&mut c, "agent::admit=return");
    let t = Instant::now();
    assert_ne!(c.dispatch("spawn", "amp-2", &[K1]).code, 0);
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    let granted = ["task=\"get\"", "result=\"granted\""];
    assert_eq!(metric(&c, "orbd_shared_store_tasks_total", &granted), 0);
}

/// The coordinator starts while the store's disk hangs: agents connect, and orbs start and
/// pause, as without a store. Once the disk answers it is used.
#[test]
fn a_disk_that_hangs_holds_nothing_up() {
    let mut c = cluster();
    let hang = format!("bucket::hang=return({})", store_dir(&c).display());
    let t = Instant::now();
    c.start_coordinator(&hang);
    c.start_agent(A, "");
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "spawn");
    write_payload(&payload(&c, A, "amp-1"), 4, 1);
    assert_ok(&c.dispatch("pause", "amp-1", &[K1]), "pause");
    assert_ok(&c.dispatch("spawn", "amp-2", &[K1]), "from the snapshot");
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
    assert_eq!(metric(&c, "orbd_shared_store_up", &[]), 0);
    // Nor the end of the coordinator, though a thread waits for the disk for ever.
    let t = Instant::now();
    assert!(c.terminate_coordinator(Duration::from_secs(40)));
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
    c.start_coordinator("");
    c.wait_connected(1);
    wait_stored(&c, 1);
}
