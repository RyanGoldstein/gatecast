//! `gatecast_proxy::gossip` at work (docs/GOSSIP.md): a small fleet on
//! loopback joins from one seed and feeds each cluster registry; a crash is
//! found dead, a stop heard as leaving; a bad datagram is dropped, counted and
//! never answered; a port in use is refused. ⇄ TypeScript `test/gossip.test.ts`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::cluster::ClusterRegistry;
use gatecast_core::gossip::{encode_gossip, GossipBody, GossipKind, GossipSettings, MemberState};
use gatecast_proxy::gossip::Gossip;

const SECRET: &str = "gossip-test-secret-0123";
const INTERVAL: u64 = 100;

fn settings(seeds: Vec<String>) -> GossipSettings {
    GossipSettings { port: 0, seeds, secret: SECRET.into(), cidrs: vec!["127.0.0.0/8".into()], interval_ms: INTERVAL }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

struct Member {
    tag: String,
    gossip: Arc<Gossip>,
    registry: Arc<Mutex<ClusterRegistry>>,
}

async fn member(n: usize, seeds: Vec<String>) -> Member {
    let tag = format!("r{n:02}x{}", "0123456789abcdef0123");
    let base = format!("http://127.0.0.1:{}", 20_000 + n);
    let registry = Arc::new(Mutex::new(ClusterRegistry::new(&tag, Some(&base))));
    let gossip = Arc::new(Gossip::new(&tag, Some(&base), settings(seeds), Arc::clone(&registry)));
    gossip.start(None).await.unwrap();
    Member { tag, gossip, registry }
}

fn state_of(m: &Member, tag: &str) -> Option<MemberState> {
    m.gossip.stats().members.iter().find(|r| r.i == tag).map(|r| r.st)
}

async fn until(what: &str, ms: u64, mut check: impl FnMut() -> bool) {
    let end = tokio::time::Instant::now() + Duration::from_millis(ms);
    while !check() {
        assert!(tokio::time::Instant::now() < end, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fleet_joins_from_one_seed_finds_a_crash_dead_and_hears_a_stop_as_leaving() {
    let first = member(0, Vec::new()).await;
    let seed = format!("127.0.0.1:{}", first.gossip.port().unwrap());
    let mut fleet = vec![first];
    for n in 1..8 {
        fleet.push(member(n, vec![seed.clone()]).await);
    }
    let tags: Vec<String> = fleet.iter().map(|m| m.tag.clone()).collect();
    until("every member knows every other", 15_000, || {
        fleet.iter().all(|m| tags.iter().all(|t| *t == m.tag || state_of(m, t) == Some(MemberState::Alive)))
    })
    .await;
    // The registry follows each state change just after it (outside the state
    // machine's lock), so it is waited for too, not read the same instant.
    let registry_of = |m: &Member| {
        let mut others = m.registry.lock().unwrap().others(now_ms());
        others.sort();
        others
    };
    let want_of = |m: &Member| {
        let mut want: Vec<String> = tags.iter().filter(|t| **t != m.tag).cloned().collect();
        want.sort();
        want
    };
    until("every other in every registry", 3_000, || fleet.iter().all(|m| registry_of(m) == want_of(m))).await;

    // A crash: no leave.
    let crashed = fleet.remove(3);
    crashed.gossip.stop(false).await;
    until("the crash found dead by all", 15_000, || fleet.iter().all(|m| state_of(m, &crashed.tag) == Some(MemberState::Dead))).await;
    assert!(fleet.iter().map(|m| m.gossip.stats().suspicions).sum::<u64>() > 0);
    // The registry again: waited for.
    until("the crash out of every registry", 3_000, || {
        fleet.iter().all(|m| !m.registry.lock().unwrap().others(now_ms()).contains(&crashed.tag))
    })
    .await;

    // A stop in order: told directly — it left.
    let leaving = fleet.remove(5);
    leaving.gossip.stop(true).await;
    until("the stop heard as leaving", 3_000, || fleet.iter().all(|m| state_of(m, &leaving.tag) == Some(MemberState::Left))).await;
    for m in &fleet {
        m.gossip.stop(false).await;
    }
}

#[tokio::test]
async fn a_bad_datagram_is_dropped_counted_and_never_answered() {
    let a = member(0, Vec::new()).await;
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let to = format!("127.0.0.1:{}", a.gossip.port().unwrap());
    let ping = |secret: &str, s: u64| {
        let mut body = GossipBody::new(GossipKind::Ping, "zzzz9999", s, now_ms());
        body.p = Some(1);
        encode_gossip(secret, &body, 1150)
    };
    udp.send_to(&ping("not-the-fleet-secret-000", 1), &to).await.unwrap();
    udp.send_to(b"GCG1 garbage", &to).await.unwrap();
    udp.send_to(&vec![1u8; 2000], &to).await.unwrap();
    let good = ping(SECRET, 2);
    udp.send_to(&good, &to).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let (n, _) = tokio::time::timeout(Duration::from_secs(3), udp.recv_from(&mut buf)).await.expect("the good ping answered").unwrap();
    assert!(n <= 1150, "no answer larger than the question");
    udp.send_to(&good, &to).await.unwrap();
    until("four dropped", 3_000, || a.gossip.stats().dropped.values().sum::<u64>() == 4).await;
    let dropped = a.gossip.stats().dropped;
    assert_eq!(dropped.get("signature"), Some(&1));
    assert_eq!(dropped.get("malformed"), Some(&1));
    assert_eq!(dropped.get("oversize"), Some(&1));
    assert_eq!(dropped.get("replay"), Some(&1));
    assert!(tokio::time::timeout(Duration::from_millis(300), udp.recv_from(&mut buf)).await.is_err(), "nothing else answered");
    a.gossip.stop(false).await;
}

#[tokio::test]
async fn a_port_in_use_is_refused() {
    let a = member(0, Vec::new()).await;
    let registry = Arc::new(Mutex::new(ClusterRegistry::new("bbbb2222", None)));
    let b = Gossip::new("bbbb2222", None, GossipSettings { port: a.gossip.port().unwrap(), ..settings(Vec::new()) }, registry);
    assert!(b.bind().await.is_err());
    a.gossip.stop(false).await;
}
