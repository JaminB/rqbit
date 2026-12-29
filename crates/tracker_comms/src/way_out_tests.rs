// Added by JaminB, 2026: tests of the announces while the way out is shut, and after.

use std::{
    collections::HashSet,
    io::Write,
    net::Ipv4Addr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use futures::StreamExt;
use librqbit_dualstack_sockets::{Tie, WayOut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{HttpClient, TrackerComms, UdpTrackerClient, tracker_comms::LOOKUPS};

const SOON: Duration = Duration::from_secs(10);
const SILENT: Duration = Duration::from_secs(1);

/// What was logged.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Write::write(&mut *self.0.lock().unwrap(), buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }
}

async fn announce(way: &WayOut, trackers: &[String]) {
    let udp = UdpTrackerClient::new(CancellationToken::new(), Some(&way.clone().into()))
        .await
        .unwrap();
    let trackers: HashSet<_> = trackers.iter().map(|t| t.parse().unwrap()).collect();
    let http = HttpClient::new(way.untied(), |_| {
        Ok(reqwest::Client::builder().no_proxy().build()?)
    })
    .unwrap();
    let mut peers = TrackerComms::start(
        Default::default(),
        Default::default(),
        trackers,
        Box::new(()),
        None,
        4240,
        Arc::new(http),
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
    let (log, _guard) = Log::start();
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

/// (Names of HTTP trackers are looked up by `reqwest`, which takes no resolver of ours yet.)
#[tokio::test]
async fn shut_means_no_lookup() {
    LOOKUPS.set(0);
    let way = WayOut::shut(Tie::None);
    announce(&way, &["udp://tracker.invalid:1".to_owned()]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(LOOKUPS.get(), 0);
    way.set_open(Tie::None);
    timeout(SOON, async {
        while LOOKUPS.get() == 0 {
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
    // It had no answer, so it is made again at once, but only one time.
    way.set_open(Tie::None);
    timeout(SOON, http.accept()).await.unwrap().unwrap();
    way.set_shut();
    way.set_open(Tie::None);
    assert!(timeout(SILENT, http.accept()).await.is_err());
}

/// Of a tracker that answers, of one that says no, and with an empty answer of one that takes its time.
fn count_http(tracker: TcpListener, answer: &'static str) -> Arc<AtomicUsize> {
    let times = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let times = times.clone();
        async move {
            let mut slow = vec![];
            loop {
                let (mut asked, _) = tracker.accept().await.unwrap();
                let _ = asked.read(&mut [0; 4096]).await;
                times.fetch_add(1, SeqCst);
                let _ = asked.write_all(answer.as_bytes()).await;
                if answer.is_empty() {
                    slow.push(asked);
                }
            }
        }
    });
    times
}

/// Announces only. Every second one gets a no.
fn count_udp(tracker: UdpSocket) -> Arc<AtomicUsize> {
    let times = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let times = times.clone();
        async move {
            let mut buf = [0; 999];
            loop {
                let (_, from) = tracker.recv_from(&mut buf).await.unwrap();
                let connects = buf[8..12] == [0; 4];
                let mut answer = if connects {
                    vec![0; 16]
                } else if times.fetch_add(1, SeqCst) % 2 == 0 {
                    let mut answer = vec![0; 20];
                    answer[3] = 1;
                    // Again after 1792 seconds.
                    answer[10] = 7;
                    answer
                } else {
                    b"\0\0\0\x03....no".to_vec()
                };
                answer[4..8].copy_from_slice(&buf[12..16]);
                tracker.send_to(&answer, from).await.unwrap();
            }
        }
    });
    times
}

#[tokio::test]
async fn many_openings_are_no_many_announces() {
    const YES: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\nd8:intervali1800e12:min intervali1800e5:peers0:e";
    const NO: &str = "HTTP/1.1 503 No\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    let (mut trackers, mut counts) = (vec![], vec![]);
    for answer in [YES, NO, ""] {
        let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        trackers.push(format!("http://{}/a", http.local_addr().unwrap()));
        counts.push(count_http(http, answer));
    }
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    trackers.push(format!("udp://{}", udp.local_addr().unwrap()));
    counts.push(count_udp(udp));
    let heard = || counts.iter().map(|c| c.load(SeqCst)).collect::<Vec<_>>();

    let way = WayOut::open(Tie::None);
    announce(&way, &trackers).await;
    timeout(SOON, async {
        while heard().contains(&0) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        way.set_shut();
        tokio::time::sleep(Duration::from_millis(250)).await;
        way.set_open(Tie::None);
    }
    let before = heard();
    assert!(before.iter().all(|n| *n <= 2), "{before:?}");

    // And after the minute it is told.
    tokio::time::pause();
    for _ in 0..66 {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    tokio::time::resume();
    timeout(SOON, async {
        while heard()
            .iter()
            .zip(&before)
            .any(|(now, before)| now == before)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{before:?} {:?}", heard()));
}
