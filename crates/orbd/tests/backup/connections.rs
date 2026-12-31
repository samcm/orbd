//! An agent opens a connection of its own to the coordinator for each transfer. One that breaks
//! as it is made is made again, while the agent's session, which goes on, hears nothing of it.
use super::*;
use std::collections::VecDeque;
use std::sync::Mutex;
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Copy, PartialEq)]
pub enum Next {
    Passes,
    /// It ends in its handshake.
    Breaks,
    /// Another than the coordinator answers.
    Impostor,
}
use Next::{Breaks, Impostor, Passes};

/// The way from an agent to the coordinator.
pub struct Door {
    url: String,
    next: Arc<Mutex<VecDeque<Next>>>,
}

impl Door {
    pub fn new(store: &Store, c: &Cluster) -> Self {
        let l = store.rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let url = format!("https://localhost:{}", l.local_addr().unwrap().port());
        let to = format!("127.0.0.1:{}", c.control_port());
        let next = Arc::new(Mutex::new(VecDeque::new()));
        let (_, tls) = private_tls();
        let now = next.clone();
        store.rt.spawn(async move {
            while let Ok((mut from, _)) = l.accept().await {
                let (to, tls): (_, TlsAcceptor) = (to.clone(), tls.clone());
                let what = now.lock().unwrap().pop_front().unwrap_or(Passes);
                tokio::spawn(async move {
                    match what {
                        Passes => {
                            let mut c = TcpStream::connect(to).await?;
                            tokio::io::copy_bidirectional(&mut from, &mut c).await?;
                        }
                        // The agent has begun to say who it is.
                        Breaks => drop(from.read(&mut [0; 1]).await?),
                        Impostor => drop(tls.accept(from).await?),
                    }
                    std::io::Result::Ok(())
                });
            }
        });
        Self { url, next }
    }

    /// What becomes of the next connections; any later ones pass.
    pub fn then(&self, next: &[Next]) {
        *self.next.lock().unwrap() = next.iter().copied().collect();
    }

    #[track_caller]
    pub fn all_came(&self) {
        assert!(self.next.lock().unwrap().is_empty(), "fewer connections");
    }

    pub fn start(&self, c: &mut Cluster, agent: &str) {
        c.start_agent_with(agent, "", &[("ORBD_COORDINATOR_URL", &self.url)]);
    }
}

fn agent_log(c: &Cluster, agent: &str) -> String {
    std::fs::read_to_string(c.root().join(format!("agent-{agent}.log"))).unwrap()
}

/// The orb sleeps in the store, agent-b can bring its programs back, and agent-c cannot.
fn to_be_fetched(store: &Store) -> (Cluster, Door) {
    let c = with_another_cpu_beside(&[A, C], 2);
    let mut c = asleep_in(c, store, &[A, C], 2, "");
    stored_on(&c, A);
    let door = Door::new(store, &c);
    door.start(&mut c, B);
    c.wait_connected(3);
    lose(&mut c, A);
    (c, door)
}

/// One for its disk and one for its memory, and neither is made at once.
#[test]
fn a_fetch_makes_its_connections_again() {
    let store = Store::new("");
    let (c, door) = to_be_fetched(&store);
    door.then(&[Breaks, Breaks, Passes, Breaks]);
    woke_with_its_programs(&c, &c.dispatch("spawn", "amp-1", &[]), B);
    door.all_came();
    let log = c_log(&c);
    let begun = log
        .matches("an agent fetches an orb from the store")
        .count();
    assert_eq!(begun, 1, "{log}");
}

/// That is not tried for long: the coordinator hears of it, and the orb wakes elsewhere.
#[test]
fn a_fetch_from_an_impostor_ends() {
    let store = Store::new("");
    let (c, door) = to_be_fetched(&store);
    door.then(&[Impostor; 9]);
    let t = Instant::now();
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "wake");
    assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
    assert_eq!(info_of(&c, "amp-1")["agent_id"], C);
    let log = c_log(&c);
    let why = "not tried again: the coordinator: invalid peer certificate";
    let failed = log
        .lines()
        .filter(|l| l.contains("an agent could not fetch"));
    let failed: Vec<_> = failed.collect();
    assert!(!failed.is_empty() && failed.iter().all(|l| l.contains(why)));
    // One connection each.
    assert_eq!(door.next.lock().unwrap().len(), 9 - failed.len(), "{log}");
}

/// Nor does an orb wait for its next backup because of that, and what is stored can be checked.
#[test]
fn a_backup_makes_its_connections_again() {
    let store = Store::new("");
    let c = Cluster::new(&[A], 1);
    let mut c = asleep_in(c, &store, &[A], 2, "");
    stored_on(&c, A);
    let door = Door::new(&store, &c);
    c.kill_agent(A);
    c.wait_connected(0);
    door.start(&mut c, A);
    c.wait_connected(1);
    assert_ok(&c.dispatch("spawn", "amp-1", &[]), "wake");
    door.then(&[Breaks, Breaks, Passes, Breaks]);
    assert_ok(&c.dispatch("pause", "amp-1", &[]), "pause");
    stored_on(&c, A);
    door.all_came();
    let log = agent_log(&c, A);
    assert!(!log.contains("backup failed"), "{log}");

    door.then(&[Breaks, Breaks]);
    assert_ok(&c.admin(&["orb", "check-backup", "amp-1"]), "check-backup");
    door.all_came();
}
