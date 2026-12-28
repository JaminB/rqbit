// Added by JaminB, 2026: tests of the announces while the way out is shut, and after.

use std::{
    collections::HashSet,
    io::Write,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::StreamExt;
use librqbit_dualstack_sockets::{Tie, WayOut};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, UdpSocket},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{TrackerComms, UdpTrackerClient};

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

impl Log {
    fn start(level: tracing::Level) -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }

    fn has(&self, what: &str) -> bool {
        String::from_utf8_lossy(&self.0.lock().unwrap()).contains(what)
    }
}

async fn announce(way: &WayOut, trackers: &[String]) {
    let udp = UdpTrackerClient::new(CancellationToken::new(), Some(&way.clone().into()))
        .await
        .unwrap();
    let trackers: HashSet<_> = trackers.iter().map(|t| t.parse().unwrap()).collect();
    let mut peers = TrackerComms::start(
        Default::default(),
        Default::default(),
        trackers,
        Box::new(()),
        None,
        4240,
        reqwest::Client::builder().no_proxy().build().unwrap(),
        way.untied(),
        Some(udp),
    )
    .unwrap();
    tokio::spawn(async move { while peers.next().await.is_some() {} });
}

/// So that every sleep in between ends when it is due.
async fn hours_pass(hours: u32) {
    tokio::time::pause();
    for _ in 0..hours * 60 {
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    tokio::time::resume();
}

#[tokio::test]
async fn shut_for_25_hours_then_opened() {
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let trackers = [
        format!("udp://{}", udp.local_addr().unwrap()),
        format!("http://{}/announce", http.local_addr().unwrap()),
    ];
    let (log, _guard) = Log::start(tracing::Level::WARN);
    let way = WayOut::shut(Tie::None);
    announce(&way, &trackers).await;
    hours_pass(25).await;
    let mut buf = [0; 99];
    assert!(timeout(SILENT, udp.recv(&mut buf)).await.is_err());
    assert!(timeout(SILENT, http.accept()).await.is_err());
    assert!(log.is_empty());

    way.set_open(Tie::None);
    timeout(SOON, udp.recv(&mut buf)).await.unwrap().unwrap();
    timeout(SOON, http.accept()).await.unwrap().unwrap();
}

/// (Until a session takes a resolver of its own, that a name was looked up shows in the log.)
#[tokio::test]
async fn shut_means_no_lookup() {
    const FAILED: &str = "error resolving tracker";
    let (log, _guard) = Log::start(tracing::Level::DEBUG);
    let way = WayOut::shut(Tie::None);
    announce(&way, &["udp://tracker.invalid:1".to_owned()]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!log.has(FAILED));
    way.set_open(Tie::None);
    timeout(Duration::from_secs(60), async {
        while !log.has(FAILED) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_request_under_way_is_dropped_at_a_change() {
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let way = WayOut::open(Tie::None);
    announce(&way, &[format!("http://{}/a", http.local_addr().unwrap())]).await;
    let (mut asked, _) = timeout(SOON, http.accept()).await.unwrap().unwrap();
    assert_ne!(asked.read(&mut [0; 4096]).await.unwrap(), 0);
    way.set_shut();
    // Closed or reset.
    let end = timeout(SOON, asked.read(&mut [0; 4096])).await.unwrap();
    assert!(matches!(end, Ok(0) | Err(_)), "{end:?}");
    assert!(timeout(SILENT, http.accept()).await.is_err());
}
