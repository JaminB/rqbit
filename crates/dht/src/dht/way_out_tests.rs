// Added by JaminB, 2026: tests of the DHT while the way out is shut, and after.

use std::{
    io::Write,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bencode::ByteBufOwned;
use librqbit_core::hash_id::Id20;
use librqbit_dualstack_sockets::{Tie, WayOut};
use tokio::{net::UdpSocket, time::timeout};

use super::{DhtConfig, DhtState, LOOKUPS, now};
use crate::{
    Dht,
    bprotocol::{self, MessageKind},
    routing_table::{NodeStatus, RoutingTable},
};

const SOON: Duration = Duration::from_secs(10);
const SILENT: Duration = Duration::from_secs(1);

/// What was logged.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn start(way: &WayOut, bootstrap: String, table: Option<RoutingTable>) -> Dht {
    DhtState::with_config(DhtConfig {
        listen_addr: Some((Ipv4Addr::LOCALHOST, 0).into()),
        bootstrap_addrs: Some(vec![bootstrap]),
        peer_id: table.as_ref().map(|t| t.id()),
        routing_table: table,
        bind_device: Some(&way.clone().into()),
        ..Default::default()
    })
    .await
    .unwrap()
}

/// Whether a query comes that `which` takes.
async fn asked(at: &UdpSocket, wait: Duration, which: fn(&str) -> bool) -> bool {
    let mut buf = [0; 1500];
    let query = async {
        loop {
            // Windows tells of a closed port here; there is none.
            let len = at.recv(&mut buf).await.unwrap();
            let msg = bprotocol::deserialize_message::<ByteBufOwned>(&buf[..len]).unwrap();
            let name = match msg.kind {
                MessageKind::PingRequest(_) => "ping",
                MessageKind::FindNodeRequest(_) => "find_node",
                MessageKind::GetPeersRequest(_) => "get_peers",
                _ => "other",
            };
            if which(name) {
                break;
            }
        }
    };
    timeout(wait, query).await.is_ok()
}

#[tokio::test]
async fn shut_for_25_hours_then_opened() {
    LOOKUPS.set(0);
    let (log, writer) = {
        let log = Log::default();
        (log.clone(), log)
    };
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let node = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let way = WayOut::shut(Tie::None);
    let dht = start(&way, node.local_addr().unwrap().to_string(), None).await;
    // For its name, which cannot be looked up.
    let _other = start(&way, "bootstrap.invalid:1".to_owned(), None).await;
    let _peers = dht.get_peers(Id20::default(), None);

    tokio::time::pause();
    for _ in 0..25 * 60 {
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    tokio::time::resume();
    assert!(!asked(&node, SILENT, |_| true).await);
    assert!(log.0.lock().unwrap().is_empty());
    assert_eq!(LOOKUPS.get(), 0);
    assert_eq!(dht.stats().outstanding_requests, 0);

    way.set_open(Tie::None);
    assert!(asked(&node, SOON, |q| q == "find_node").await);
    timeout(SOON, async {
        // One for each.
        while LOOKUPS.get() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

/// Shut while its answer is awaited, twice over: two failures would make the node bad.
#[tokio::test]
async fn a_shut_way_marks_no_node() {
    let node = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = node.local_addr().unwrap();
    let id = |n| Id20::new([n; 20]);
    let mut table = RoutingTable::new(id(1), None);
    table.add_node(id(2), addr);
    let way = WayOut::shut(Tie::None);
    let dht = start(&way, addr.to_string(), Some(table)).await;
    for _ in 0..3 {
        assert!(!asked(&node, SILENT, |_| true).await);
        way.set_open(Tie::None);
        assert!(asked(&node, SOON, |q| q == "ping").await);
        way.set_shut();
        // What was sent before.
        while node.try_recv(&mut [0; 1500]).is_ok() {}
    }
    tokio::time::sleep(SILENT).await;
    assert_eq!(dht.stats().outstanding_requests, 0);
    dht.with_routing_tables(|v4, _| {
        assert_eq!(v4.iter().count(), 1);
        assert!(
            v4.iter()
                .all(|n| !matches!(n.status(now()), NodeStatus::Bad))
        );
    });
}

/// The far node is in no routing table: only the root's answers to `get_peers` name it.
#[tokio::test]
async fn a_node_cut_short_is_asked_again_at_once() {
    let root = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let far = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let root_addr = root.local_addr().unwrap();
    let far_port = far.local_addr().unwrap().port();
    let mut table = RoutingTable::new(Id20::new([1; 20]), None);
    table.add_node(Id20::new([2; 20]), root_addr);
    tokio::spawn(async move {
        let mut buf = [0; 1500];
        loop {
            let (len, from) = root.recv_from(&mut buf).await.unwrap();
            let msg = bprotocol::deserialize_message::<ByteBufOwned>(&buf[..len]).unwrap();
            let mut answer = b"d1:rd2:id20:".to_vec();
            answer.extend([2; 20]);
            if matches!(msg.kind, MessageKind::GetPeersRequest(_)) {
                answer.extend(b"5:nodes26:");
                answer.extend([3; 20]);
                answer.extend([127, 0, 0, 1]);
                answer.extend(far_port.to_be_bytes());
            }
            let tid: &[u8] = msg.transaction_id.as_ref();
            answer.extend(format!("e1:t{}:", tid.len()).bytes());
            answer.extend(tid);
            answer.extend(b"1:y1:re");
            root.send_to(&answer, from).await.unwrap();
        }
    });
    let way = WayOut::open(Tie::None);
    let dht = start(&way, root_addr.to_string(), Some(table)).await;
    let _peers = dht.get_peers(Id20::new([3; 20]), None);
    let get_peers = |q: &str| q == "get_peers";
    assert!(asked(&far, SOON, get_peers).await);
    way.set_shut();
    tokio::time::sleep(SILENT).await;
    while far.try_recv(&mut [0; 1500]).is_ok() {}
    way.set_open(Tie::None);
    assert!(asked(&far, SOON, get_peers).await);
}
