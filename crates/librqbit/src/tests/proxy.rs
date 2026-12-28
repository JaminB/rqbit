// Added by JaminB, 2026: tests that behind a proxy nothing goes beside it.

use std::{net::Ipv4Addr, sync::Arc, time::Duration};

use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::mpsc,
    time::timeout,
};

use crate::{
    AddTorrent, ConnectionOptions, CreateTorrentOptions, DhtSessionConfig, ListenerOptions,
    Session, SessionOptions, SessionPersistenceConfig, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_default_random_dir_with_torrents, setup_test_logging},
};

const SOON: Duration = Duration::from_secs(20);

fn behind(proxy: &str) -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        connect: Some(ConnectionOptions {
            proxy_url: Some(proxy.to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn refused(options: SessionOptions) -> String {
    let dir = TempDir::with_prefix("proxy").unwrap();
    let session = Session::new_with_opts(dir.path().into(), options).await;
    format!("{:#}", session.err().expect("refused"))
}

#[tokio::test]
async fn what_goes_beside_the_proxy_is_refused() {
    let good = || behind("socks5://127.0.0.1:1");
    let dht = Some(DhtSessionConfig {
        persistence: None,
        ..Default::default()
    });
    let e = refused(SessionOptions { dht, ..good() }).await;
    assert!(e.contains("dht"), "{e}");
    let listen = Some(ListenerOptions {
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    let e = refused(SessionOptions { listen, ..good() }).await;
    assert!(e.contains("listen"), "{e}");
    let e = refused(SessionOptions {
        disable_local_service_discovery: false,
        ..good()
    })
    .await;
    assert!(e.contains("local service discovery"), "{e}");

    let dir = TempDir::with_prefix("proxy").unwrap();
    Session::new_with_opts(dir.path().into(), good())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_bad_proxy_address_names_no_login() {
    for bad in [
        "http://someone:secret@myhost:1",
        "socks5://someone:secret@myhost",
        "socks5://someone:secret@myhost:x",
        "socks5://someone:secret%ff@myhost:1",
        "someone:secret@myhost:1",
    ] {
        let e = refused(behind(bad)).await;
        for part in ["someone", "secret", "myhost", "@"] {
            assert!(!e.contains(part), "{e}");
        }
    }
}

/// A SOCKS5 server that wants a login and tells the login and whom it was asked for.
async fn socks() -> (String, mpsc::UnboundedReceiver<(String, String)>) {
    async fn serve(mut from: TcpStream, tx: mpsc::UnboundedSender<(String, String)>) -> Option<()> {
        let n = from.read_u16().await.ok()? & 0xff;
        from.read_exact(&mut vec![0; n.into()]).await.ok()?;
        // Version 5, by name and password.
        from.write_all(&[5, 2]).await.ok()?;
        from.read_u8().await.ok()?;
        let mut login = vec![];
        for _ in 0..2 {
            let mut part = vec![0; from.read_u8().await.ok()?.into()];
            from.read_exact(&mut part).await.ok()?;
            login.push(String::from_utf8(part).unwrap());
        }
        from.write_all(&[1, 0]).await.ok()?;
        let mut head = [0; 4];
        from.read_exact(&mut head).await.ok()?;
        assert_eq!(head[3], 1, "an IPv4 address");
        let ip = Ipv4Addr::from(from.read_u32().await.ok()?);
        let port = from.read_u16().await.ok()?;
        let to = (ip, port);
        tx.send((login.join(" "), format!("{ip}:{port}"))).ok()?;
        let mut to = TcpStream::connect(to).await.ok()?;
        from.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await.ok()?;
        tokio::io::copy_bidirectional(&mut from, &mut to)
            .await
            .ok()?;
        Some(())
    }
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((from, _)) = server.accept().await {
            tokio::spawn(serve(from, tx.clone()));
        }
    });
    (addr, rx)
}

/// An added one, and one restored from the session's own store.
#[tokio::test(flavor = "multi_thread")]
async fn trackers_behind_a_proxy() {
    setup_test_logging();
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let http_addr = http.local_addr().unwrap().to_string();
    let files = create_default_random_dir_with_torrents(1, 65536, Some("proxy"));
    let options = CreateTorrentOptions {
        trackers: vec![
            format!("udp://{}", udp.local_addr().unwrap()),
            format!("http://{http_addr}/announce"),
        ],
        ..Default::default()
    };
    let torrent = create_torrent(files.path(), options, &BlockingSpawner::new(1))
        .await
        .unwrap()
        .as_bytes()
        .unwrap();
    let (proxy, mut asked) = socks().await;
    let dir = TempDir::with_prefix("proxy").unwrap();
    let session = async || -> Arc<Session> {
        let options = SessionOptions {
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(dir.path().join("session")),
            }),
            ..behind(&format!("socks5://so%20me:p%40ss@{proxy}"))
        };
        Session::new_with_opts(dir.path().join("files"), options)
            .await
            .unwrap()
    };
    for restored in [false, true] {
        let session = session().await;
        if !restored {
            session
                .add_torrent(AddTorrent::from_bytes(torrent.clone()), None)
                .await
                .unwrap();
        }
        let (login, to) = timeout(SOON, asked.recv()).await.unwrap().unwrap();
        assert_eq!((login.as_str(), &to), ("so me p@ss", &http_addr));
        // The request comes out of the proxy.
        let (mut request, _) = timeout(SOON, http.accept()).await.unwrap().unwrap();
        let mut start = [0; 14];
        request.read_exact(&mut start).await.unwrap();
        assert_eq!(&start, b"GET /announce?");
        let heard = timeout(Duration::from_secs(3), udp.recv(&mut [0; 99])).await;
        assert!(heard.is_err(), "a UDP tracker was asked");
        session.stop().await;
        drop(request);
        while asked.try_recv().is_ok() {}
        while timeout(Duration::from_millis(300), http.accept())
            .await
            .is_ok()
        {}
    }
}
