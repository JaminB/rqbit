// Added by JaminB, 2026: tests of a session whose way out is shut, and opened later. Whoever it could reach listens
// on 127.0.0.1 and counts.

use std::{
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use librqbit_core::hash_id::Id20;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    time::{sleep, timeout},
};
use tracker_comms::HttpClient;

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, DhtSessionConfig,
    Error, ListenerOptions, Session, SessionOptions, SessionPersistenceConfig, Tie, WayOut,
    create_torrent,
    http_client::HttpClientOptions,
    peer_info_reader::read_metainfo_from_peer,
    spawn_utils::BlockingSpawner,
    stream_connect::{SocksProxyConfig, StreamConnector, StreamConnectorArgs},
    tests::test_util::{create_default_random_dir_with_torrents, setup_test_logging},
};

const SOON: Duration = Duration::from_secs(20);

#[derive(Clone)]
struct Heard {
    addr: SocketAddr,
    times: Arc<AtomicUsize>,
}

impl Heard {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            times: Default::default(),
        }
    }

    fn times(&self) -> usize {
        self.times.load(SeqCst)
    }

    async fn datagrams() -> Self {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let heard = Self::new(sock.local_addr().unwrap());
        let times = heard.times.clone();
        tokio::spawn(async move {
            loop {
                if sock.recv(&mut [0; 2048]).await.is_ok() {
                    times.fetch_add(1, SeqCst);
                }
            }
        });
        heard
    }

    /// Each caller is told `answer` and then kept waiting.
    async fn connects(answer: Vec<u8>) -> Self {
        let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let heard = Self::new(tcp.local_addr().unwrap());
        let times = heard.times.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = tcp.accept().await {
                times.fetch_add(1, SeqCst);
                let answer = answer.clone();
                tokio::spawn(async move {
                    if answer.is_empty() {
                        return sleep(Duration::from_secs(600)).await;
                    }
                    let _ = stream.read(&mut [0; 4096]).await;
                    let _ = stream.write_all(&answer).await;
                });
            }
        });
        heard
    }
}

struct World {
    udp_tracker: Heard,
    http_tracker: Heard,
    peer: Heard,
    socks: Heard,
    bootstrap: Heard,
    dir: TempDir,
    torrent: Vec<u8>,
}

impl World {
    async fn new() -> Self {
        let peer = Heard::connects(vec![]).await;
        let mut body = b"d8:intervali1800e5:peers6:".to_vec();
        body.extend([127, 0, 0, 1]);
        body.extend(peer.addr.port().to_be_bytes());
        body.push(b'e');
        let mut answer = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        answer.extend(body);
        let http_tracker = Heard::connects(answer).await;
        Self::with(peer, http_tracker).await
    }

    async fn with_http_tracker(addr: SocketAddr) -> Self {
        Self::with(Heard::connects(vec![]).await, Heard::new(addr)).await
    }

    async fn with(peer: Heard, http_tracker: Heard) -> Self {
        let udp_tracker = Heard::datagrams().await;
        let files = create_default_random_dir_with_torrents(1, 65536, Some("way_out"));
        let options = CreateTorrentOptions {
            trackers: vec![
                format!("udp://{}", udp_tracker.addr),
                format!("http://{}/announce", http_tracker.addr),
            ],
            ..Default::default()
        };
        let torrent = create_torrent(files.path(), options, &BlockingSpawner::new(1))
            .await
            .unwrap();
        Self {
            udp_tracker,
            http_tracker,
            peer,
            socks: Heard::connects(vec![]).await,
            bootstrap: Heard::datagrams().await,
            dir: TempDir::with_prefix("way_out").unwrap(),
            torrent: torrent.as_bytes().unwrap().to_vec(),
        }
    }

    async fn session(&self, way: &WayOut, proxy: bool) -> Arc<Session> {
        let options = SessionOptions {
            dht: (!proxy).then(|| DhtSessionConfig {
                bootstrap_addrs: Some(vec![self.bootstrap.addr.to_string()]),
                port: None,
                persistence: None,
            }),
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(self.dir.path().join("session")),
            }),
            connect: Some(ConnectionOptions {
                proxy_url: proxy.then(|| format!("socks5://{}", self.socks.addr)),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            way_out: Some(way.clone()),
            ..Default::default()
        };
        Session::new_with_opts(self.dir.path().join("files"), options)
            .await
            .unwrap()
    }

    async fn add(&self, session: &Arc<Session>) {
        let options = AddTorrentOptions {
            initial_peers: Some(vec![self.peer.addr]),
            ..Default::default()
        };
        session
            .add_torrent(AddTorrent::from_bytes(self.torrent.clone()), Some(options))
            .await
            .unwrap();
    }

    fn heard(&self) -> [(&'static str, usize); 5] {
        [
            ("UDP tracker", self.udp_tracker.times()),
            ("HTTP tracker", self.http_tracker.times()),
            ("peer", self.peer.times()),
            ("SOCKS server", self.socks.times()),
            ("bootstrap", self.bootstrap.times()),
        ]
    }
}

/// And opened later it connects.
async fn a_shut_session_sends_nothing(proxy: bool, restored: bool) {
    setup_test_logging();
    let world = World::new().await;
    if restored {
        let session = world.session(&WayOut::shut(Tie::None), proxy).await;
        world.add(&session).await;
        session.stop().await;
    }
    let way = WayOut::shut(Tie::None);
    let session = world.session(&way, proxy).await;
    if !restored {
        world.add(&session).await;
    }
    let (count, paused) = session.with_torrents(|t| {
        t.fold((0, false), |(n, paused), (_, t)| {
            (n + 1, paused | t.is_paused())
        })
    });
    assert_eq!((count, paused), (1, false));
    // Not while it is still being checked, which would be a silence of another kind.
    timeout(Duration::from_secs(60), async {
        while session.with_torrents(|t| t.filter(|(_, t)| t.live().is_none()).count()) > 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    sleep(Duration::from_secs(3)).await;
    assert!(
        world.heard().iter().all(|h| h.1 == 0),
        "{:?}",
        world.heard()
    );

    way.set_open(Tie::None);
    // Behind a proxy the HTTP tracker and the peer are only reached through it.
    let awaited = if proxy {
        vec![&world.socks]
    } else {
        vec![
            &world.udp_tracker,
            &world.http_tracker,
            &world.peer,
            &world.bootstrap,
        ]
    };
    timeout(SOON, async {
        while awaited.iter().any(|h| h.times() == 0) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{:?}", world.heard()));
    if proxy {
        // Time enough for whatever would go beside it.
        sleep(Duration::from_secs(3)).await;
        let beside = world.heard().into_iter().filter(|h| h.0 != "SOCKS server");
        assert_eq!(beside.map(|h| h.1).sum::<usize>(), 0, "{:?}", world.heard());
    }
    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shut_session_sends_nothing_for_an_added_torrent() {
    a_shut_session_sends_nothing(false, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shut_session_sends_nothing_for_a_restored_torrent() {
    a_shut_session_sends_nothing(false, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shut_session_sends_nothing_to_its_proxy_for_an_added_torrent() {
    a_shut_session_sends_nothing(true, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shut_session_sends_nothing_to_its_proxy_for_a_restored_torrent() {
    a_shut_session_sends_nothing(true, true).await;
}

/// Made as the bridge makes it at the start of the PC, before the VPN is there. Each new tie reaches all of its sockets.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_session_follows_the_tie() {
    let world = World::new().await;
    let way = WayOut::shut(Tie::Pending);
    let session = world.session(&way, false).await;
    world.add(&session).await;
    let awaited = [
        // The trackers answered or were asked twice within the minute, so later they are not asked at once.
        (&world.udp_tracker, 1),
        (&world.http_tracker, 1),
        (&world.peer, 3),
        (&world.bootstrap, 3),
    ];
    sleep(Duration::from_secs(1)).await;
    assert!(
        world.heard().iter().all(|h| h.1 == 0),
        "{:?}",
        world.heard()
    );
    for (seen, tie) in [loopback(1), loopback(2), Tie::None]
        .into_iter()
        .enumerate()
    {
        way.set_open(tie);
        let before = awaited.map(|(h, _)| h.times());
        timeout(SOON, async {
            while awaited
                .iter()
                .zip(before)
                .any(|((h, rounds), before)| seen < *rounds && h.times() == before)
            {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("round {seen}: {:?}", world.heard()));
        way.set_shut();
        sleep(Duration::from_millis(300)).await;
    }
    session.stop().await;
}

/// The tracker would keep it; so we end it, and nothing is left that could send once it is shut.
#[tokio::test(flavor = "multi_thread")]
async fn no_idle_connection_outlives_an_answer() {
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let world = World::with_http_tracker(tracker.local_addr().unwrap()).await;
    let session = world.session(&WayOut::open(Tie::None), false).await;
    world.add(&session).await;
    let (mut asked, _) = timeout(SOON, tracker.accept()).await.unwrap().unwrap();
    assert_ne!(asked.read(&mut [0; 4096]).await.unwrap(), 0);
    asked
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 27\r\nconnection: keep-alive\r\n\r\nd8:intervali1800e5:peers0:e")
        .await
        .unwrap();
    let end = timeout(Duration::from_secs(1), asked.read(&mut [0; 99])).await;
    assert!(matches!(end.expect("kept"), Ok(0) | Err(_)));
    session.stop().await;
}

/// The adapter every system has.
fn loopback(seen: u64) -> Tie {
    Tie::Device {
        name: if cfg!(windows) {
            "Loopback Pseudo-Interface 1"
        } else if cfg!(target_os = "macos") {
            "lo0"
        } else {
            "lo"
        }
        .into(),
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen,
    }
}

fn http_client(way: &WayOut) -> HttpClient {
    let options = HttpClientOptions {
        proxy_url: None,
        bind_device_name: None,
        user_agent: "test".to_owned(),
        has_way_out: true,
        resolver: None,
    };
    HttpClient::new(way.any(), move |tie| options.make(tie)).unwrap()
}

/// Whether it hears of a request within two seconds. The answer is not awaited.
async fn is_asked(at: &TcpListener, http: &HttpClient, url: &str) -> bool {
    let request = http.get().unwrap().get(url).send();
    tokio::select! {
        r = at.accept() => r.is_ok(),
        _ = async { request.await.err(); std::future::pending::<()>().await } => false,
        () = sleep(Duration::from_secs(2)) => false,
    }
}

#[tokio::test]
async fn the_tracker_client_is_tied_and_follows_the_tie() {
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let Tie::Device { name, v6, seen, .. } = loopback(1) else {
        unreachable!()
    };
    // For documentation: no adapter has it.
    let v4 = Ipv4Addr::new(192, 0, 2, 7);
    let not_there = Tie::Device { name, v4, v6, seen };
    let way = WayOut::open(not_there.clone());
    let http = http_client(&way);
    for (tie, reached) in [
        (not_there.clone(), false),
        (loopback(2), true),
        (not_there, false),
        (Tie::None, true),
    ] {
        way.set_open(tie.clone());
        assert_eq!(is_asked(&tracker, &http, &url).await, reached, "{tie:?}");
    }
}

/// In a process of its own, since the environment is one for all tests.
#[test]
fn a_tied_client_ignores_the_environments_proxy() {
    let proxy = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let test = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["with_a_proxy_in_the_environment", "--ignored"])
        .env(
            "HTTP_PROXY",
            format!("http://{}", proxy.local_addr().unwrap()),
        )
        .env_remove("NO_PROXY")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&test.stdout);
    assert!(test.status.success(), "{said}");
    assert!(said.contains("1 passed"), "{said}");
    // Once, by the client without a tie.
    proxy.set_nonblocking(true).unwrap();
    proxy.accept().unwrap();
    assert!(proxy.accept().is_err());
}

#[tokio::test]
#[ignore = "started by a_tied_client_ignores_the_environments_proxy"]
async fn with_a_proxy_in_the_environment() {
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    for (tie, reached) in [(Tie::None, false), (loopback(1), true)] {
        let http = http_client(&WayOut::open(tie));
        assert_eq!(is_asked(&tracker, &http, &url).await, reached);
    }
}

/// With a listener and local discovery too, and under each tie: a bind is no reason to fail.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_with_dht_and_udp_trackers_is_made_shut() {
    let device = Tie::Device {
        name: "no such adapter".into(),
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen: 1,
    };
    for tie in [Tie::None, Tie::Pending, device] {
        let dir = TempDir::with_prefix("way_out").unwrap();
        let options = SessionOptions {
            dht: Some(DhtSessionConfig {
                persistence: None,
                ..Default::default()
            }),
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            way_out: Some(WayOut::shut(tie)),
            ..Default::default()
        };
        let session = timeout(SOON, Session::new_with_opts(dir.path().into(), options))
            .await
            .unwrap()
            .unwrap();
        assert!(session.get_dht().is_some());
        session.stop().await;
    }
}

/// A torrent from an address is asked for by the user, who is told; it does not wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_from_an_address_is_refused_while_shut() {
    let world = World::new().await;
    let session = world.session(&WayOut::shut(Tie::None), false).await;
    let url = format!("http://{}/a.torrent", world.http_tracker.addr);
    let added = session.add_torrent(AddTorrent::from_url(url), None);
    let e = timeout(SOON, added).await.unwrap().err().unwrap();
    assert!(format!("{e:#}").contains("no way out"), "{e:#}");
    assert_eq!(world.http_tracker.times(), 0);
}

/// Says who was asked for, and that all of them are here.
#[derive(Debug, Default)]
struct Names {
    asked: std::sync::Mutex<Vec<String>>,
    refuses: bool,
}

impl crate::Resolve for Names {
    fn resolve(
        &self,
        name: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Vec<std::net::IpAddr>>> + Send>>
    {
        self.asked.lock().unwrap().push(name.to_owned());
        let refuses = self.refuses;
        Box::pin(async move {
            if refuses {
                return Err(std::io::Error::other("refused"));
            }
            Ok(vec![Ipv4Addr::LOCALHOST.into()])
        })
    }
}

/// `n1.invalid` is 192.0.2.1, and so on: addresses for documentation, where nobody is.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct Numbers;

#[cfg(target_os = "linux")]
impl crate::Resolve for Numbers {
    fn resolve(
        &self,
        name: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Vec<std::net::IpAddr>>> + Send>>
    {
        let last = name.as_bytes()[1] - b'0';
        Box::pin(async move { Ok(vec![Ipv4Addr::new(192, 0, 2, last).into()]) })
    }
}

/// For a runner of GitHub's: it takes an adapter `mote0` away and makes it anew. `second-adapter.sh` makes it, listens
/// to all adapters and judges what it heard.
#[cfg(target_os = "linux")]
#[ignore = "needs a second adapter and root"]
#[tokio::test(flavor = "multi_thread")]
async fn a_session_is_held_to_a_second_adapter() {
    let tie = |last, seen| Tie::Device {
        name: "mote0".into(),
        v4: Ipv4Addr::new(10, 77, 0, last),
        v6: None,
        seen,
    };
    let sudo_ip = |args: &str| {
        let status = std::process::Command::new("sudo")
            .arg("ip")
            .args(args.split(' '))
            .status();
        assert!(status.unwrap().success(), "{args}");
    };
    let files = create_default_random_dir_with_torrents(1, 65536, Some("way_out"));
    let options = CreateTorrentOptions {
        trackers: vec![
            "udp://n1.invalid:6969".into(),
            "http://n2.invalid/announce".into(),
        ],
        ..Default::default()
    };
    let torrent = create_torrent(files.path(), options, &BlockingSpawner::new(1))
        .await
        .unwrap();
    let way = WayOut::shut(Tie::Pending);
    let dir = TempDir::with_prefix("way_out").unwrap();
    let options = SessionOptions {
        dht: Some(DhtSessionConfig {
            bootstrap_addrs: Some(vec!["n3.invalid:6881".into()]),
            port: None,
            persistence: None,
        }),
        disable_local_service_discovery: true,
        way_out: Some(way.clone()),
        resolver: Some(Arc::new(Numbers)),
        ..Default::default()
    };
    let session = Session::new_with_opts(dir.path().to_owned(), options)
        .await
        .unwrap();
    let options = AddTorrentOptions {
        initial_peers: Some(vec!["192.0.2.4:6881".parse().unwrap()]),
        ..Default::default()
    };
    let torrent = AddTorrent::from_bytes(torrent.as_bytes().unwrap());
    session.add_torrent(torrent, Some(options)).await.unwrap();

    way.set_open(tie(2, 1));
    sleep(Duration::from_secs(5)).await;
    assert_eq!((way.gone(), way.not_held()), (0, 0));
    // While it still counts as open.
    sudo_ip("link del mote0");
    timeout(Duration::from_secs(60), async {
        while way.gone() == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    sudo_ip("link add mote0 type dummy");
    sudo_ip("addr add 10.77.0.3/24 dev mote0");
    sudo_ip("link set mote0 up");
    way.set_open(tie(3, 2));
    sleep(Duration::from_secs(10)).await;
    assert_eq!(way.not_held(), 0);
    session.stop().await;
}

/// None of them exists, so no other resolver finds them.
async fn names_are_asked_of(names: Arc<Names>) {
    let world = World::new().await;
    let way = WayOut::shut(Tie::None);
    let url = |scheme, name, at: &Heard| {
        let port = at.addr.port();
        format!("{scheme}://{name}.invalid:{port}/announce")
            .parse()
            .unwrap()
    };
    let options = SessionOptions {
        dht: Some(DhtSessionConfig {
            bootstrap_addrs: Some(vec![format!(
                "bootstrap.invalid:{}",
                world.bootstrap.addr.port()
            )]),
            port: None,
            persistence: None,
        }),
        trackers: [
            url("udp", "udp", &world.udp_tracker),
            url("http", "http", &world.http_tracker),
        ]
        .into(),
        disable_local_service_discovery: true,
        way_out: Some(way.clone()),
        resolver: Some(names.clone()),
        ..Default::default()
    };
    let session = Session::new_with_opts(world.dir.path().join("files"), options)
        .await
        .unwrap();
    // Without the trackers it names.
    let info: crate::TorrentMetaV1Borrowed = crate::torrent_from_bytes(&world.torrent).unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{}", info.info_hash.as_string());
    // It waits for a peer, who never answers.
    let adding = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .add_torrent(AddTorrent::from_url(magnet), None)
                .await
                .is_ok()
        }
    });
    sleep(Duration::from_secs(2)).await;
    assert!(names.asked.lock().unwrap().is_empty());

    way.set_open(Tie::None);
    let mut all = ["bootstrap.invalid", "http.invalid", "udp.invalid"].to_vec();
    timeout(SOON, async {
        while !all.is_empty() {
            sleep(Duration::from_millis(20)).await;
            let asked = names.asked.lock().unwrap();
            all.retain(|name| !asked.iter().any(|a| a == name));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not asked for {all:?}"));
    sleep(Duration::from_secs(2)).await;
    let reached =
        [&world.udp_tracker, &world.http_tracker, &world.bootstrap].map(|h| h.times() > 0);
    assert_eq!(reached, [!names.refuses; 3]);
    adding.abort();
    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_resolver_is_asked_for_each_kind_and_not_while_shut() {
    names_are_asked_of(Arc::default()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusing_resolver_means_no_packet() {
    let names = Names {
        refuses: true,
        ..Default::default()
    };
    names_are_asked_of(Arc::new(names)).await;
}

fn connector(way: &WayOut, socks: Option<SocketAddr>) -> StreamConnectorArgs {
    StreamConnectorArgs {
        enable_tcp: socks.is_none(),
        socks_proxy_config: socks
            .map(|addr| SocksProxyConfig::parse(&format!("socks5://{addr}")).unwrap()),
        bind_device: Some(way.clone().into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_dial_under_way_fails_when_it_is_shut() {
    let socks = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let way = WayOut::open(Tie::None);
    let args = connector(&way, Some(socks.local_addr().unwrap()));
    let connector = StreamConnector::new(args).await.unwrap();
    let peer = SocketAddr::from(([127, 0, 0, 1], 1));
    let dial = tokio::spawn(async move { connector.connect(peer).await.err() });
    // It greets the proxy, which never answers.
    let (mut asked, _) = timeout(SOON, socks.accept()).await.unwrap().unwrap();
    assert_ne!(asked.read(&mut [0; 99]).await.unwrap(), 0);
    assert!(!dial.is_finished());
    way.set_shut();
    let e = timeout(SOON, dial).await.unwrap().unwrap();
    assert!(matches!(e, Some(Error::Shut)), "{e:?}");
    let end = timeout(SOON, asked.read(&mut [0; 99])).await.unwrap();
    assert!(matches!(end, Ok(0) | Err(_)), "{end:?}");
}

/// The dial to a proxy is not tied, so under a tie there is none.
#[tokio::test]
async fn no_dial_to_a_proxy_under_a_tie() {
    let socks = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let way = WayOut::open(Tie::Device {
        name: "any".into(),
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen: 1,
    });
    let args = connector(&way, Some(socks.local_addr().unwrap()));
    let connector = StreamConnector::new(args).await.unwrap();
    let r = connector.connect(([127, 0, 0, 1], 1).into()).await;
    assert!(matches!(r, Err(Error::Shut)));
    assert!(
        timeout(Duration::from_millis(300), socks.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn whoever_holds_a_way_out_needs_no_way_to_connect() {
    let none = |bind_device| StreamConnectorArgs {
        bind_device,
        ..Default::default()
    };
    assert!(StreamConnector::new(none(None)).await.is_err());
    // `bind_device_name` is no such thing.
    #[cfg(unix)]
    {
        let name = if cfg!(target_os = "macos") {
            "lo0"
        } else {
            "lo"
        };
        let named = librqbit_dualstack_sockets::BindDevice::new_from_name(name).unwrap();
        assert!(StreamConnector::new(none(Some(named))).await.is_err());
    }
    let way = WayOut::shut(Tie::None);
    assert!(StreamConnector::new(none(Some(way.into()))).await.is_ok());
}

/// The peer is dialled within seconds, though its connect time limit is one.
#[tokio::test]
async fn a_peer_waits_25_hours_for_the_opening() {
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = peer.local_addr().unwrap();
    let way = WayOut::shut(Tie::None);
    let connector = StreamConnector::new(connector(&way, None)).await.unwrap();
    let options = crate::PeerConnectionOptions {
        connect_timeout: Some(Duration::from_secs(1)),
        ..Default::default()
    };
    let dial = tokio::spawn(read_metainfo_from_peer(
        addr,
        Default::default(),
        Default::default(),
        Some(options),
        BlockingSpawner::new(1),
        Arc::new(connector),
        "test".to_owned(),
    ));
    tokio::time::pause();
    for _ in 0..25 * 60 {
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    tokio::time::resume();
    assert!(!dial.is_finished());
    assert!(
        timeout(Duration::from_secs(1), peer.accept())
            .await
            .is_err()
    );
    way.set_open(Tie::None);
    timeout(SOON, peer.accept()).await.unwrap().unwrap();
}

/// A session with a listener and nothing else, and its torrent once it is live.
async fn listening(
    world: &World,
    way: &WayOut,
    initial_peers: Vec<SocketAddr>,
) -> (Arc<Session>, crate::torrent_state::ManagedTorrentHandle) {
    let options = SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        disable_trackers: true,
        listen: Some(ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        way_out: Some(way.clone()),
        ..Default::default()
    };
    let session = Session::new_with_opts(world.dir.path().join("files"), options)
        .await
        .unwrap();
    let options = AddTorrentOptions {
        initial_peers: Some(initial_peers),
        ..Default::default()
    };
    let torrent = session
        .add_torrent(AddTorrent::from_bytes(world.torrent.clone()), Some(options))
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    timeout(SOON, async {
        while torrent.live().is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    (session, torrent)
}

/// Says who it is, and hears who the other one is.
async fn shake_hands(stream: &mut TcpStream, info_hash: Id20) {
    let mut hello = b"\x13BitTorrent protocol\0\0\0\0\0\0\0\0".to_vec();
    hello.extend(info_hash.0);
    hello.extend(b"-XX0000-abcdefghijkl");
    stream.write_all(&hello).await.unwrap();
    let mut heard = [0; 68];
    let read = stream.read_exact(&mut heard);
    timeout(SOON, read).await.unwrap().unwrap();
    assert_eq!(heard[28..48], info_hash.0);
}

async fn ends_within_a_second(stream: &mut TcpStream) {
    let end = async { while let Ok(1..) = stream.read(&mut [0; 4096]).await {} };
    timeout(Duration::from_secs(1), end).await.expect("goes on");
}

/// Opened again the peer is dialled at once: being cut is no failure of it.
#[tokio::test(flavor = "multi_thread")]
async fn shut_cuts_a_dialled_peer_within_a_second() {
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let world = World::new().await;
    let way = WayOut::open(Tie::None);
    let (session, torrent) = listening(&world, &way, vec![peer.local_addr().unwrap()]).await;
    for _ in 0..3 {
        let (mut stream, _) = timeout(Duration::from_secs(5), peer.accept())
            .await
            .expect("not dialled")
            .unwrap();
        shake_hands(&mut stream, torrent.info_hash()).await;
        way.set_shut();
        ends_within_a_second(&mut stream).await;
        let again = timeout(Duration::from_secs(2), peer.accept()).await;
        assert!(again.is_err(), "dialled while shut");
        way.set_open(Tie::None);
    }
    session.stop().await;
}

/// Its dial may have failed because the adapter was gone. Else it would wait 10 seconds, and later an hour.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_ends_the_wait_for_a_peer_that_failed() {
    let world = World::new().await;
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = tcp.local_addr().unwrap();
    drop(tcp);
    let way = WayOut::open(Tie::None);
    let (session, torrent) = listening(&world, &way, vec![addr]).await;
    let stats = || torrent.live().unwrap().stats_snapshot().peer_stats;
    // (Windows tries for two seconds.)
    timeout(Duration::from_secs(8), async {
        while stats().dead == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let tcp = TcpListener::bind(addr).await.unwrap();
    way.set_open(loopback(1));
    timeout(Duration::from_secs(5), tcp.accept())
        .await
        .unwrap()
        .unwrap();
    session.stop().await;
}

/// And nobody is answered until the opening, then at the same port as before.
#[tokio::test(flavor = "multi_thread")]
async fn shut_cuts_a_caller_within_a_second() {
    let world = World::new().await;
    let way = WayOut::open(Tie::None);
    let (session, torrent) = listening(&world, &way, vec![]).await;
    let addr = session.listen_addr().unwrap();
    for _ in 0..2 {
        let call = async {
            loop {
                match TcpStream::connect(addr).await {
                    Ok(stream) => break stream,
                    Err(_) => sleep(Duration::from_millis(20)).await,
                }
            }
        };
        let mut stream = timeout(SOON, call).await.unwrap();
        shake_hands(&mut stream, torrent.info_hash()).await;
        // One that has said nothing yet.
        let mut silent = TcpStream::connect(addr).await.unwrap();
        sleep(Duration::from_millis(200)).await;
        way.set_shut();
        ends_within_a_second(&mut stream).await;
        ends_within_a_second(&mut silent).await;
        sleep(Duration::from_millis(200)).await;
        TcpStream::connect(addr).await.expect_err("answered");
        way.set_open(Tie::None);
    }
    session.stop().await;
}

/// The port is known all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_made_shut_answers_no_caller() {
    let world = World::new().await;
    let way = WayOut::shut(Tie::Pending);
    let (session, torrent) = listening(&world, &way, vec![]).await;
    let addr = session.listen_addr().unwrap();
    assert_ne!(addr.port(), 0);
    TcpStream::connect(addr).await.expect_err("answered");
    way.set_open(Tie::None);
    sleep(Duration::from_millis(500)).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    shake_hands(&mut stream, torrent.info_hash()).await;
    session.stop().await;
}

/// The first listener was made for no tie, on every address.
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_from_before_a_change_is_not_kept() {
    let world = World::new().await;
    let way = WayOut::open(Tie::None);
    let (session, torrent) = listening(&world, &way, vec![]).await;
    let addr = session.listen_addr().unwrap();
    way.set_open(loopback(1));
    sleep(Duration::from_millis(500)).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    shake_hands(&mut stream, torrent.info_hash()).await;
    way.set_open(loopback(2));
    ends_within_a_second(&mut stream).await;
    session.stop().await;
}

/// Nor anything else, also not as the session ends.
#[tokio::test(flavor = "multi_thread")]
async fn no_stopped_announce_after_shut() {
    let world = World::new().await;
    let way = WayOut::open(Tie::None);
    let session = world.session(&way, false).await;
    world.add(&session).await;
    timeout(SOON, async {
        while [&world.udp_tracker, &world.http_tracker, &world.peer]
            .iter()
            .any(|h| h.times() == 0)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{:?}", world.heard()));
    way.set_shut();
    // What was on its way.
    sleep(Duration::from_millis(200)).await;
    let before = world.heard();
    sleep(Duration::from_secs(3)).await;
    session.stop().await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(world.heard(), before);
}

/// Whatever is half written when its peer is cut: every byte arrives, and is right.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_cut_twenty_times_completes() {
    let files = create_default_random_dir_with_torrents(1, 32 * 1024 * 1024, Some("way_out"));
    let torrent = create_torrent(files.path(), Default::default(), &BlockingSpawner::new(1))
        .await
        .unwrap()
        .as_bytes()
        .unwrap();
    let from = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .and_then(|free| free.local_addr())
        .unwrap();
    let _seeder = seeder(files.path(), &torrent, from).await;
    let way = WayOut::open(Tie::None);
    let cut = async {
        for _ in 0..20 {
            sleep(Duration::from_millis(30)).await;
            way.set_shut();
            sleep(Duration::from_millis(10)).await;
            way.set_open(Tie::None);
        }
    };
    tokio::join!(cut, download(&torrent, from, Some(way.clone())));
}

/// From adding the torrent to its last byte.
async fn download(torrent: &[u8], from: SocketAddr, way_out: Option<WayOut>) -> Duration {
    let dir = TempDir::with_prefix("way_out").unwrap();
    let options = SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        way_out,
        ..Default::default()
    };
    let session = Session::new_with_opts(dir.path().into(), options)
        .await
        .unwrap();
    let options = AddTorrentOptions {
        initial_peers: Some(vec![from]),
        ..Default::default()
    };
    let start = Instant::now();
    let handle = session
        .add_torrent(AddTorrent::from_bytes(torrent.to_vec()), Some(options))
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    timeout(Duration::from_secs(60), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    let took = start.elapsed();
    session.stop().await;
    took
}

#[tokio::test(flavor = "multi_thread")]
async fn first_peer_as_before() {
    let files = create_default_random_dir_with_torrents(1, 4 * 1024 * 1024, Some("way_out"));
    let torrent = create_torrent(files.path(), Default::default(), &BlockingSpawner::new(1))
        .await
        .unwrap()
        .as_bytes()
        .unwrap();
    let from = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .and_then(|free| free.local_addr())
        .unwrap();
    let _seeder = seeder(files.path(), &torrent, from).await;
    // The first one of all is not counted.
    download(&torrent, from, None).await;
    let mut took = [vec![], vec![]];
    for round in 0..5 {
        for i in [round % 2, 1 - round % 2] {
            let way = (i == 1).then(|| WayOut::open(Tie::None));
            took[i].push(download(&torrent, from, way).await);
        }
    }
    let [without, with] = took.map(|mut t| {
        t.sort();
        t
    });
    println!("4 MiB from one peer: {without:?} without a way out, {with:?} with an open one");
    assert!(with[2] < without[2] * 2 + Duration::from_millis(300));
}

async fn seeder(files: &Path, torrent: &[u8], listen_addr: SocketAddr) -> Arc<Session> {
    let options = SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        listen: Some(ListenerOptions {
            listen_addr,
            ..Default::default()
        }),
        ..Default::default()
    };
    let session = Session::new_with_opts(files.into(), options).await.unwrap();
    let options = AddTorrentOptions {
        output_folder: Some(files.to_str().unwrap().to_owned()),
        overwrite: true,
        ..Default::default()
    };
    let handle = session
        .add_torrent(AddTorrent::from_bytes(torrent.to_vec()), Some(options))
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    timeout(Duration::from_secs(60), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    session
}
