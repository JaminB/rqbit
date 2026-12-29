use std::{
    future::poll_fn,
    io::IoSlice,
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use network_interface::NetworkInterface;
use tokio::time::timeout;

use crate::{
    BindDevice, BindOpts, ConnectOpts, Error, MulticastUdpSocket, PollSendToVectored, Tie,
    UdpSocket, WayOut, multicast::JOINS, tcp_connect,
};

const LOCAL: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const SOON: Duration = Duration::from_secs(5);
const SILENT: Duration = Duration::from_millis(300);

fn device(seen: u64) -> Tie {
    Tie::Device {
        name: "no such adapter".into(),
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen,
    }
}

fn socket(way: &WayOut) -> UdpSocket {
    let device = BindDevice::from(way.clone());
    let opts = BindOpts {
        device: Some(&device),
        ..Default::default()
    };
    UdpSocket::bind_udp(LOCAL, opts).unwrap()
}

fn listener() -> tokio::net::UdpSocket {
    let sock = std::net::UdpSocket::bind(LOCAL).unwrap();
    sock.set_nonblocking(true).unwrap();
    tokio::net::UdpSocket::from_std(sock).unwrap()
}

fn assert_shut<T: std::fmt::Debug>(r: std::io::Result<T>) {
    let e = r.expect_err("sent");
    let e = e.get_ref().and_then(|e| e.downcast_ref::<Error>());
    assert!(matches!(e, Some(Error::Shut)), "{e:?}");
}

fn assert_all_shut(sent: [std::io::Result<usize>; 3]) {
    for r in sent {
        assert_shut(r);
    }
}

/// By each way a datagram can go.
async fn every_send(sock: &UdpSocket, to: SocketAddr) -> [std::io::Result<usize>; 3] {
    let bufs = [IoSlice::new(b"a"), IoSlice::new(b"b")];
    [
        sock.send_to(b"ab", to).await,
        poll_fn(|cx| sock.poll_send_to(cx, b"ab", to)).await,
        poll_fn(|cx| sock.poll_send_to_vectored(cx, &bufs, to)).await,
    ]
}

async fn assert_silent(at: &tokio::net::UdpSocket) {
    assert!(timeout(SILENT, at.recv(&mut [0; 9])).await.is_err());
}

async fn assert_hears(at: &tokio::net::UdpSocket, times: usize) {
    for _ in 0..times {
        timeout(SOON, at.recv(&mut [0; 9])).await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_shut_socket_is_bound_and_sends_nothing() {
    let way = WayOut::shut(Tie::None);
    let (sock, at) = (socket(&way), listener());
    let to = at.local_addr().unwrap();
    assert_ne!(sock.bind_addr().port(), 0);
    assert_all_shut(every_send(&sock, to).await);
    assert_silent(&at).await;

    way.set_open(Tie::None);
    for sent in every_send(&sock, to).await {
        assert_eq!(sent.unwrap(), 2);
    }
    assert_hears(&at, 3).await;

    way.set_shut();
    assert_all_shut(every_send(&sock, to).await);
    assert_silent(&at).await;
}

#[tokio::test]
async fn a_socket_made_under_another_tie_never_sends() {
    for made in [Tie::Pending, Tie::None, device(1)] {
        let way = WayOut::shut(made);
        let (sock, at) = (socket(&way), listener());
        way.set_open(device(2));
        assert!(way.is_open());
        assert_all_shut(every_send(&sock, at.local_addr().unwrap()).await);
        assert!(timeout(SILENT, sock.tied().ready()).await.is_err());
        assert_silent(&at).await;
    }
}

#[tokio::test]
async fn pending_never_sends_even_open() {
    let way = WayOut::open(Tie::Pending);
    let (sock, at) = (socket(&way), listener());
    assert!(!way.is_open());
    assert!(timeout(SILENT, way.opened()).await.is_err());
    assert_all_shut(every_send(&sock, at.local_addr().unwrap()).await);
    assert_silent(&at).await;
}

/// The adapter cannot be tied to, so the socket is mute under the very tie it was made with.
#[tokio::test]
async fn a_socket_that_could_not_be_tied_is_mute() {
    let way = WayOut::open(device(1));
    let (sock, at) = (socket(&way), listener());
    assert_all_shut(every_send(&sock, at.local_addr().unwrap()).await);
    assert_silent(&at).await;

    let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
    let device = way.into();
    let opts = ConnectOpts {
        bind_device: Some(&device),
        ..Default::default()
    };
    // Not `Shut`: who waits for the opening would dial again at once.
    let r = tcp_connect(tcp.local_addr().unwrap(), opts).await;
    assert!(matches!(r, Err(Error::BindDeviceInvalid)), "{r:?}");
}

/// Applied in full or not at all.
#[tokio::test]
async fn an_adapter_is_tied_to_on_linux_only() {
    let name = crate::bind_device::tests::find_localhost_name();
    let way = WayOut::open(Tie::Device {
        name,
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen: 1,
    });
    let (sock, at) = (socket(&way), listener());
    let sent = every_send(&sock, at.local_addr().unwrap()).await;
    if cfg!(any(windows, target_os = "macos")) {
        assert_all_shut(sent);
        assert_silent(&at).await;
    } else {
        for sent in sent {
            assert_eq!(sent.unwrap(), 2);
        }
        assert_hears(&at, 3).await;
    }
}

#[tokio::test]
async fn no_connect_while_shut() {
    let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
    let to = tcp.local_addr().unwrap();
    let way = WayOut::shut(Tie::None);
    let device = way.clone().into();
    let opts = ConnectOpts {
        bind_device: Some(&device),
        ..Default::default()
    };
    let r = tcp_connect(to, opts).await;
    assert!(matches!(r, Err(Error::Shut)), "{r:?}");
    assert!(timeout(SILENT, tcp.accept()).await.is_err());
    way.set_open(Tie::None);
    tcp_connect(to, opts).await.unwrap();
    timeout(SOON, tcp.accept()).await.unwrap().unwrap();
}

#[tokio::test]
async fn changed_since_sees_a_quick_shut_and_open() {
    let way = WayOut::open(Tie::None);
    let n = way.number();
    way.set_shut();
    way.set_open(Tie::None);
    let now = timeout(SOON, way.changed_since(n)).await.unwrap();
    assert_eq!(now, n + 2);
    assert!(timeout(SILENT, way.changed_since(now)).await.is_err());
    // What began before it is dropped, though it is open again.
    let r = way.any().race(n, std::future::ready(())).await;
    assert!(matches!(r, Err(Error::Shut)));
}

#[tokio::test]
async fn what_is_under_way_is_dropped_at_a_change() {
    let way = WayOut::open(Tie::None);
    let task = tokio::spawn({
        let way = way.any();
        async move { way.once(std::future::pending::<()>()).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!task.is_finished());
    way.set_open(Tie::None);
    let r = timeout(SOON, task).await.unwrap().unwrap();
    assert!(matches!(r, Err(Error::Shut)));
}

#[tokio::test]
async fn while_open_begins_anew() {
    let way = WayOut::shut(Tie::None);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn({
        let way = way.any();
        async move {
            let mut begun = 0;
            way.while_open(|| {
                begun += 1;
                tx.send(begun).unwrap();
                async move {
                    if begun < 3 {
                        std::future::pending::<()>().await
                    }
                    begun
                }
            })
            .await
        }
    });
    assert!(timeout(SILENT, rx.recv()).await.is_err());
    for n in 1..=3 {
        way.set_open(Tie::None);
        assert_eq!(timeout(SOON, rx.recv()).await.unwrap(), Some(n));
        if n < 3 {
            way.set_shut();
        }
    }
    assert_eq!(timeout(SOON, task).await.unwrap().unwrap(), 3);
}

/// The system tells the router of a join, so a shut way must hold it back too.
#[tokio::test]
async fn groups_are_joined_at_the_opening() {
    let way = WayOut::shut(Tie::None);
    let sock = MulticastUdpSocket::new(
        "[::]:1906".parse().unwrap(),
        "239.255.255.250:1906".parse().unwrap(),
        "[ff05::c]:1906".parse().unwrap(),
        None,
        Some(&way.clone().into()),
    )
    .await
    .unwrap();
    let _ = timeout(SILENT, sock.recv_from(&mut [0; 9])).await;
    assert!(!sock.joined());
    way.set_open(Tie::None);
    let _ = timeout(SILENT, sock.recv_from(&mut [0; 9])).await;
    assert!(sock.joined());
}

/// As after sleep, when the network comes back later than the way out.
#[tokio::test]
async fn a_join_that_failed_is_tried_again() {
    let way = WayOut::shut(Tie::None);
    let mut sock = MulticastUdpSocket::new(
        "[::]:1907".parse().unwrap(),
        "239.255.255.250:1907".parse().unwrap(),
        "[ff05::c]:1907".parse().unwrap(),
        None,
        Some(&way.clone().into()),
    )
    .await
    .unwrap();
    // The loopback adapter is up, and another one is not.
    let mut nics = sock.nics().to_vec();
    nics.retain(|nic| nic.addr.iter().any(|a| a.ip().is_loopback()));
    assert!(!nics.is_empty());
    nics.push(NetworkInterface::new_afinet(
        "not up",
        Ipv4Addr::new(10, 255, 255, 1),
        None,
        None,
        99_999,
        false,
    ));
    JOINS.set(0);
    sock.swap_nics(&mut nics);
    way.set_open(Tie::None);
    let mut buf = [0; 9];
    // Every wait ends at once.
    tokio::time::pause();
    let _ = timeout(Duration::from_secs(90), sock.recv_from(&mut buf)).await;
    assert_eq!(JOINS.get(), 2);
    let change = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        way.set_open(Tie::None);
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    tokio::select! {
        _ = sock.recv_from(&mut buf) => panic!("nobody sends"),
        _ = change => {}
    }
    assert_eq!(JOINS.get(), 4);
    assert!(!sock.joined());

    tokio::time::resume();
    sock.swap_nics(&mut nics);
    let _ = timeout(SILENT, sock.recv_from(&mut buf)).await;
    assert!(sock.joined());
}

/// A guard against a wait that slipped in, not a measurement.
#[tokio::test]
async fn an_open_way_costs_no_wait() {
    let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
    let to = tcp.local_addr().unwrap();
    tokio::spawn(async move { while tcp.accept().await.is_ok() {} });
    let open = BindDevice::from(WayOut::open(Tie::None));
    let mut took = [None, Some(&open)].map(|d| (d, Duration::ZERO));
    for _ in 0..20 {
        for (bind_device, sum) in &mut took {
            let opts = ConnectOpts {
                bind_device: *bind_device,
                ..Default::default()
            };
            let start = Instant::now();
            tcp_connect(to, opts).await.unwrap();
            *sum += start.elapsed();
        }
    }
    let [(_, without), (_, with)] = took;
    println!("20 connects: {without:?} without a way out, {with:?} with an open one");
    assert!(with < without * 2 + Duration::from_millis(100));
}

/// Prints what the question costs each datagram: `cargo test --release -p librqbit-dualstack-sockets what_a_send_costs
/// -- --ignored --nocapture`.
#[tokio::test]
#[ignore]
async fn what_a_send_costs() {
    const N: u32 = 20_000;
    let at = listener();
    let to = at.local_addr().unwrap();
    let without = UdpSocket::bind_udp(LOCAL, BindOpts::default()).unwrap();
    let with = socket(&WayOut::open(Tie::None));
    let mut buf = [0; 1500];
    for round in 0..5 {
        // By turns, and the other one first each time.
        let mut socks = [("without", &without), ("with an open one", &with)];
        socks.rotate_left(round % 2);
        for (name, sock) in socks {
            let start = Instant::now();
            for _ in 0..N {
                sock.send_to(&[0; 1400], to).await.unwrap();
            }
            println!("{name}: {:?} a datagram", start.elapsed() / N);
            while at.try_recv(&mut buf).is_ok() {}
        }
    }
}
