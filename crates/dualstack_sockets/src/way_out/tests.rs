use std::{
    future::poll_fn,
    io::IoSlice,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use dontfrag::UdpSocketExt;
use network_interface::NetworkInterface;
use tokio::time::timeout;

use crate::{
    BindDevice, BindOpts, ConnectOpts, Error, MulticastUdpSocket, PollSendToVectored, Tie,
    UdpSocket, WayOut,
    adapter::{ARE_GONE, LOOKUPS},
    multicast::JOINS,
    tcp_connect,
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
async fn no_socket_sends_under_a_tie_it_cannot_have() {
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

/// Under the very tie it was made with, since it could not be held to it.
#[tokio::test]
async fn no_adapter_or_no_such_address_is_a_mute_socket() {
    let Tie::Device { name, v6, seen, .. } = loopback(1) else {
        unreachable!()
    };
    let no_address = Tie::Device {
        name,
        v4: Ipv4Addr::new(192, 0, 2, 7),
        v6,
        seen,
    };
    for tie in [device(1), no_address] {
        let way = WayOut::open(tie.clone());
        let (sock, at) = (socket(&way), listener());
        // Where nobody reaches it from outside.
        assert!(sock.bind_addr().ip().is_loopback());
        assert_all_shut(every_send(&sock, at.local_addr().unwrap()).await);
        assert_silent(&at).await;

        let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
        // Not `Shut`: who waits for the opening would dial again at once.
        match connect(&way, tcp.local_addr().unwrap()).await {
            Err(e) if e.is_of_adapter() => {}
            r => panic!("{tie:?}: {r:?}"),
        }
    }
}

/// As just after a VPN has come up, when its address may still refuse a socket.
#[tokio::test]
async fn a_socket_that_could_not_be_held_is_told() {
    let Tie::Device { name, v6, seen, .. } = loopback(1) else {
        unreachable!()
    };
    let way = WayOut::shut(Tie::Pending);
    let (sock, at) = (socket(&way), listener());
    let to = at.local_addr().unwrap();
    assert_eq!(way.not_held(), 0);
    let v4 = Ipv4Addr::new(192, 0, 2, 7);
    way.set_open(Tie::Device { name, v4, v6, seen });
    assert_all_shut(every_send(&sock, to).await);
    assert_eq!((way.not_held(), way.gone()), (1, 0));
    way.set_open(loopback(1));
    assert_eq!(sock.send_to(b"ab", to).await.unwrap(), 2);
    assert_eq!(way.not_held(), 1);
}

/// The loopback adapter, which every system has.
fn loopback(seen: u64) -> Tie {
    Tie::Device {
        name: crate::bind_device::tests::find_localhost_name(),
        v4: Ipv4Addr::LOCALHOST,
        v6: None,
        seen,
    }
}

async fn connect(way: &WayOut, to: SocketAddr) -> crate::Result<tokio::net::TcpStream> {
    let device = way.clone().into();
    let opts = ConnectOpts {
        bind_device: Some(&device),
        ..Default::default()
    };
    tcp_connect(to, opts).await
}

/// Whatever address was asked for. On Windows no connect and no send succeeds with the number in the wrong byte order.
#[tokio::test]
async fn a_tied_socket_reaches_its_own_adapter_by_its_address() {
    let way = WayOut::open(loopback(1));
    let device = way.clone().into();
    let opts = BindOpts {
        device: Some(&device),
        ..Default::default()
    };
    let sock = UdpSocket::bind_udp("[::]:0".parse().unwrap(), opts).unwrap();
    assert_eq!(sock.bind_addr().ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(sock.bind_addr().port(), 0);
    let at = listener();
    for sent in every_send(&sock, at.local_addr().unwrap()).await {
        assert_eq!(sent.unwrap(), 2);
    }
    assert_hears(&at, 3).await;

    let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
    let port = tcp.local_addr().unwrap().port();
    for to in ["127.0.0.1", "::ffff:127.0.0.1"] {
        let to = SocketAddr::new(to.parse().unwrap(), port);
        let stream = connect(&way, to).await.unwrap();
        assert_eq!(stream.local_addr().unwrap().ip(), Ipv4Addr::LOCALHOST);
    }
    assert_eq!(way.aside(), 0);
}

#[tokio::test]
async fn an_ipv6_destination_under_a_tie_is_refused() {
    let way = WayOut::open(loopback(1));
    let to = "[::1]:9".parse().unwrap();
    assert!(matches!(connect(&way, to).await, Err(Error::NoV6)));
    for sent in every_send(&socket(&way), to).await {
        let e = sent.expect_err("sent");
        let e = e.get_ref().and_then(|e| e.downcast_ref::<Error>());
        assert!(matches!(e, Some(Error::NoV6)), "{e:?}");
    }
}

/// By the option alone, without an address. On Linux the system names the adapter; its choice of an address says nothing
/// there. Connecting a UDP socket sends nothing: the system only says by which address
/// it would. (192.0.2.1 is an address for documentation.)
#[tokio::test]
async fn the_option_alone_keeps_a_socket_off_another_adapter() {
    let name = crate::bind_device::tests::find_localhost_name();
    let local = |to: &str, is_v6: bool, tied: bool| {
        let domain = if is_v6 {
            socket2::Domain::IPV6
        } else {
            socket2::Domain::IPV4
        };
        let sock = socket2::Socket::new(domain, socket2::Type::DGRAM, None).unwrap();
        if is_v6 {
            sock.set_only_v6(false).unwrap();
        }
        if tied {
            crate::adapter::tie_to(&sock, &name, is_v6).unwrap();
            #[cfg(target_os = "linux")]
            assert_eq!(sock.device().unwrap().unwrap(), name.as_bytes());
        }
        let to: SocketAddr = to.parse().unwrap();
        sock.connect(&to.into())?;
        sock.local_addr().map(|a| a.as_socket().unwrap().ip())
    };
    // The second one as the engine's sockets for both families.
    for (to, is_v6) in [("192.0.2.1:9", false), ("[::ffff:192.0.2.1]:9", true)] {
        let ordinary = local(to, is_v6, false).unwrap();
        if let Ok(tied) = local(to, is_v6, true)
            && !cfg!(target_os = "linux")
        {
            assert_ne!(tied, ordinary, "{to}");
        }
    }
}

#[tokio::test]
async fn the_number_is_looked_up_each_time() {
    let way = WayOut::open(loopback(1));
    let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
    LOOKUPS.set(0);
    for n in 0..3 {
        assert_eq!(LOOKUPS.get(), 2 * n);
        let _udp = socket(&way);
        connect(&way, tcp.local_addr().unwrap()).await.unwrap();
    }
}

/// Whatever it was made under, also one that could not be held then, and as the adapter comes back with the same name,
/// number and address.
#[tokio::test]
async fn a_new_tie_reaches_live_udp_sockets() {
    let at = listener();
    let to = at.local_addr().unwrap();
    for made in [Tie::Pending, Tie::None, device(1), loopback(1)] {
        let way = WayOut::shut(made.clone());
        let sock = socket(&way);
        for seen in 2..5 {
            way.set_shut_as(loopback(seen));
            assert_all_shut(every_send(&sock, to).await);
            way.set_open(loopback(seen));
            for sent in every_send(&sock, to).await {
                assert_eq!(sent.unwrap(), 2, "{made:?}");
            }
            assert_hears(&at, 3).await;
            assert!(sock.tied().now().is_ok());
        }
        // One that is not there, and then none.
        way.set_open(device(9));
        assert_all_shut(every_send(&sock, to).await);
        assert_silent(&at).await;
        way.set_open(Tie::None);
        assert_eq!(sock.send_to(b"ab", to).await.unwrap(), 2);
        assert_hears(&at, 1).await;
    }
}

/// (macOS has 127.0.0.1 only.)
#[cfg(not(target_os = "macos"))]
#[tokio::test]
async fn a_new_address_of_the_adapter_is_taken() {
    let way = WayOut::open(loopback(1));
    let (sock, at) = (socket(&way), listener());
    let to = at.local_addr().unwrap();
    let Tie::Device { name, v6, seen, .. } = loopback(2) else {
        unreachable!()
    };
    let v4 = Ipv4Addr::new(127, 0, 0, 2);
    way.set_open(Tie::Device { name, v4, v6, seen });
    sock.send_to(b"ab", to).await.unwrap();
    let (_, from) = timeout(SOON, at.recv_from(&mut [0; 9]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(from.ip(), v4);
}

/// Also if a sender is first, while the receive loop still has the old socket. So are uTP's options. (macOS has 127.0.0.1
/// only, where the first socket has the port.)
#[cfg(not(target_os = "macos"))]
#[tokio::test]
async fn the_port_and_the_options_are_kept() {
    let tie = |seen| {
        let Tie::Device { name, v6, seen, .. } = loopback(seen) else {
            unreachable!()
        };
        let v4 = Ipv4Addr::new(127, 0, 0, 2);
        Tie::Device { name, v4, v6, seen }
    };
    let way = WayOut::shut(Tie::Pending);
    let port = listener().local_addr().unwrap().port();
    let device = BindDevice::from(way.clone()).dont_fragment();
    let opts = BindOpts {
        device: Some(&device),
        ..Default::default()
    };
    // By the family of the socket, not by the one asked for.
    let sock = UdpSocket::bind_udp((Ipv6Addr::UNSPECIFIED, port).into(), opts).unwrap();
    let size = |sock: &UdpSocket| {
        socket2::SockRef::from(sock.socket())
            .recv_buffer_size()
            .unwrap()
    };
    let before = size(&sock);
    socket2::SockRef::from(sock.socket())
        .set_recv_buffer_size(100_000)
        .unwrap();
    assert_ne!(size(&sock), before);
    let sock = std::sync::Arc::new(sock);
    let receive = tokio::spawn({
        let sock = sock.clone();
        async move { sock.recv_from(&mut [0; 9]).await.map(|r| r.0) }
    });
    let at = listener();
    let to = at.local_addr().unwrap();
    for seen in 1..5 {
        way.set_open(tie(seen));
        sock.send_to(b"ab", to).await.unwrap();
        tokio::time::sleep(SILENT).await;
        sock.send_to(b"ab", to).await.unwrap();
        at.recv_from(&mut [0; 9]).await.unwrap();
        let (_, from) = at.recv_from(&mut [0; 9]).await.unwrap();
        assert_eq!(from, (Ipv4Addr::new(127, 0, 0, 2), port).into(), "{seen}");
        let newest = sock.newest().unwrap();
        assert_eq!(size(&newest), size(&sock));
        assert!(newest.socket().dontfrag_v4().unwrap());
    }
    at.send_to(b"abc", (Ipv4Addr::new(127, 0, 0, 2), port))
        .await
        .unwrap();
    let len = timeout(SOON, receive).await.unwrap().unwrap().unwrap();
    assert_eq!(len, 3);
}

/// Nobody sends meanwhile, and the answer comes to the new socket.
#[tokio::test]
async fn the_receive_loop_wakes() {
    let way = WayOut::open(Tie::None);
    let (sock, at) = (std::sync::Arc::new(socket(&way)), listener());
    let receive = tokio::spawn({
        let sock = sock.clone();
        async move { sock.recv_from(&mut [0; 9]).await.map(|r| r.0) }
    });
    tokio::time::sleep(SILENT).await;
    way.set_open(loopback(1));
    tokio::time::sleep(SILENT).await;
    sock.send_to(b"ab", at.local_addr().unwrap()).await.unwrap();
    let (_, from) = timeout(SOON, at.recv_from(&mut [0; 9]))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(from, sock.bind_addr());
    at.send_to(b"abc", from).await.unwrap();
    let len = timeout(SOON, receive).await.unwrap().unwrap().unwrap();
    assert_eq!(len, 3);
}

/// While others send without a pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_sent_between_the_two_ties() {
    let way = WayOut::open(loopback(0));
    let (sock, at) = (std::sync::Arc::new(socket(&way)), listener());
    let to = at.local_addr().unwrap();
    let senders = [(); 2].map(|()| {
        let sock = sock.clone();
        tokio::spawn(async move {
            loop {
                let _ = sock.send_to(b"ab", to).await;
                tokio::task::yield_now().await;
            }
        })
    });
    let mut before = std::collections::HashSet::new();
    let hear = async |wait| {
        let mut heard = vec![];
        let hear = async {
            loop {
                heard.push(at.recv_from(&mut [0; 9]).await.unwrap().1);
            }
        };
        let _ = timeout(wait, hear).await;
        heard
    };
    for seen in 1..20 {
        before.extend(hear(Duration::from_millis(20)).await);
        way.set_shut_as(loopback(seen));
        // What was on its way.
        before.extend(hear(Duration::from_millis(20)).await);
        assert!(hear(Duration::from_millis(20)).await.is_empty());
        way.set_open(loopback(seen));
        let after = hear(Duration::from_millis(20)).await;
        assert!(!after.is_empty());
        assert!(after.iter().all(|from| !before.contains(from)));
    }
    for sender in senders {
        sender.abort();
    }
}

/// Before anybody has shut the way.
#[tokio::test]
async fn an_error_mutes_a_socket_only_if_its_adapter_is_gone() {
    let way = WayOut::open(loopback(1));
    let (sock, at) = (socket(&way), listener());
    let to = at.local_addr().unwrap();
    let too_long = vec![0; 70_000];
    // Of this datagram, not of the adapter.
    sock.send_to(&too_long, to).await.unwrap_err();
    assert_eq!(sock.send_to(b"ab", to).await.unwrap(), 2);
    assert_hears(&at, 1).await;

    assert_eq!(way.gone(), 0);

    ARE_GONE.set(true);
    // By a way that holds the way out as it sends.
    poll_fn(|cx| sock.poll_send_to(cx, &too_long, to))
        .await
        .unwrap_err();
    assert_all_shut(every_send(&sock, to).await);
    assert_silent(&at).await;
    assert_eq!(way.gone(), 1);
    // Back, and the same tie again, as the gate saw no change.
    ARE_GONE.set(false);
    way.set_open(loopback(1));
    assert_eq!(sock.send_to(b"ab", to).await.unwrap(), 2);
}

/// Else the DHT would end with it, and the loop of the UDP trackers would go round without a pause. The error is that of a
/// closed port, which a connected socket is told. (Windows gives that one for a single datagram, and goes on.)
#[cfg(unix)]
#[tokio::test]
async fn a_receive_error_waits_for_a_change() {
    let way = WayOut::open(loopback(1));
    let sock = std::sync::Arc::new(socket(&way));
    let closed = listener().local_addr().unwrap();
    sock.socket().connect(closed).await.unwrap();
    let error = async || {
        sock.socket().send(b"a").await.unwrap();
        tokio::time::sleep(SILENT).await;
    };
    let receive = tokio::spawn({
        let sock = sock.clone();
        async move { sock.recv_from(&mut [0; 9]).await.map(|r| r.0) }
    });
    tokio::time::sleep(SILENT).await;
    error().await;
    // The second one stays where it is: nobody receives.
    error().await;
    assert!(sock.socket().take_error().unwrap().is_some());
    way.set_open(loopback(1));
    tokio::time::sleep(SILENT).await;
    error().await;
    assert!(sock.socket().take_error().unwrap().is_none());
    assert!(!receive.is_finished());
    receive.abort();
}

/// The error stays, as that of an adapter that is gone does.
#[cfg(windows)]
#[tokio::test]
async fn a_receive_error_does_not_end_the_caller() {
    let sock = socket(&WayOut::open(loopback(1)));
    let sref = socket2::SockRef::from(sock.socket());
    sref.shutdown(std::net::Shutdown::Read).unwrap();
    sock.socket().try_recv_from(&mut [0; 9]).unwrap_err();
    let received = timeout(SILENT, sock.recv_from(&mut [0; 9])).await;
    assert!(received.is_err(), "{received:?}");
}

/// Only another program could bring it about, so the address is made up.
#[test]
fn a_local_address_that_is_not_the_adapters_is_aside() {
    let way = WayOut::open(loopback(1));
    let n = way.number();
    let check = |ip: &str| {
        let local = SocketAddr::new(ip.parse().unwrap(), 1);
        crate::connect::refuse_aside(&way, Ipv4Addr::LOCALHOST, local)
    };
    check("127.0.0.1").unwrap();
    assert_eq!(way.aside(), 0);
    assert!(matches!(check("192.0.2.1"), Err(Error::Aside)));
    assert!(matches!(check("::1"), Err(Error::Aside)));
    assert_eq!((way.aside(), way.number()), (2, n));
}

/// Neither joined nor sent to, also once the way is open.
#[tokio::test]
async fn no_group_under_a_tie() {
    for tie in [loopback(1), Tie::Pending] {
        let way = WayOut::shut(tie);
        JOINS.set(0);
        let sock = MulticastUdpSocket::new(
            "[::]:1908".parse().unwrap(),
            "239.255.255.250:1908".parse().unwrap(),
            "[ff05::c]:1908".parse().unwrap(),
            None,
            Some(&way.clone().into()),
        )
        .await
        .unwrap();
        way.set_open(loopback(1));
        let _ = timeout(SILENT, sock.recv_from(&mut [0; 9])).await;
        assert_eq!(JOINS.get(), 0);
        let at = listener();
        assert_shut(sock.send_to(b"ab", at.local_addr().unwrap()).await);
    }
}

/// The system would go on sending it for minutes after the connection's end.
#[tokio::test]
async fn what_is_not_sent_yet_is_thrown_away_after_a_change() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for change in [false, true] {
        let tcp = tokio::net::TcpListener::bind(LOCAL).await.unwrap();
        let way = WayOut::open(Tie::None);
        let stream = connect(&way, tcp.local_addr().unwrap()).await.unwrap();
        let (read, mut write) = crate::split_tcp(stream, &way.any(), way.number());
        let (mut far, _) = tcp.accept().await.unwrap();
        // Until nothing more fits, as the other side does not read.
        let mut written = 0;
        while let Ok(n) = timeout(SILENT, write.write(&[7; 65536])).await {
            written += n.unwrap();
        }
        if change {
            way.set_shut();
        }
        drop((read, write));
        let mut got = vec![];
        let end = far.read_to_end(&mut got).await;
        let all = end.is_ok() && got.len() == written;
        assert_eq!(all, !change, "{} of {written}, {end:?}", got.len());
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
