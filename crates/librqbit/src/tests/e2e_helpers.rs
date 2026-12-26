// Added by JaminB, 2026: tests of the helpers on a waited piece.
//
// A reader waits on a piece a slow peer holds; a good peer that joins later helps with it
// instead of waiting for a steal threshold. Both seeders listen on 127.0.0.1.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use anyhow::Context;
use librqbit_core::hash_id::Id20;
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, time::timeout};
use tracing::info;

use crate::{
    AddTorrent, CreateTorrentOptions, Session, create_torrent,
    piece_tracker::MAX_HELPERS,
    spawn_utils::BlockingSpawner,
    tests::test_util::{TestPeerMetadata, setup_test_logging},
};

use super::test_util::create_default_random_dir_with_torrents;

const PIECE: u32 = 1024 * 1024; // 64 chunks

/// These tests time a few seconds of swarm behaviour: they run one at a time, so they do not
/// slow each other down (other suites still run beside them, hence the generous inner waits).
/// The outer limit of each is a backstop only: starting the seeders takes a minute on a busy disk.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const FILE: usize = 4 * PIECE as usize;

/// A peer id `TestPeerMetadata::from_peer_id` reads back. (`as_peer_id` fills the whole id with
/// random bytes after writing the "test" marker, so its sleep never applies.)
fn test_peer_id(meta: &TestPeerMetadata) -> Id20 {
    let mut id = TestPeerMetadata::good().as_peer_id();
    id.0[15..19].copy_from_slice(b"test");
    id.0[14] = meta.server_id;
    id.0[13] = meta.max_random_sleep_ms;
    id.0[12] = meta.stall_after_chunks;
    id.0[11] = meta.delay_per_chunk;
    id
}

async fn seeder(
    dir: &std::path::Path,
    torrent: &[u8],
    port: u16,
    meta: TestPeerMetadata,
) -> anyhow::Result<(std::sync::Arc<Session>, SocketAddr)> {
    let session = Session::new_with_opts(
        dir.into(),
        crate::SessionOptions {
            dht: None,
            peer_id: Some(test_peer_id(&meta)),
            persistence: None,
            listen: Some(crate::listen::ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, port).into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .context("error creating seeder session")?;
    // Its initial hash check can be slow on a loaded machine: setup only, not under test.
    timeout(
        Duration::from_secs(120),
        session
            .add_torrent(
                AddTorrent::from_bytes(torrent.to_vec()),
                Some(crate::AddTorrentOptions {
                    paused: false,
                    output_folder: Some(dir.to_str().unwrap().to_owned()),
                    overwrite: true,
                    // A silent client (its window full at a stalled seeder) is not dropped.
                    peer_opts: Some(crate::PeerConnectionOptions {
                        read_write_timeout: Some(Duration::from_secs(60)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap()
            .wait_until_completed(),
    )
    .await?
    .context("seeder did not complete")?;
    let addr = session.listen_addr().context("expected listen_addr")?;
    Ok((session, addr))
}

async fn e2e_helper_on_waited_piece() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, FILE, Some("test_e2e_helpers"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let orig = std::fs::read(files.path().join("0.data")).unwrap();

    // Each chunk the slow seeder sends waits 0-255 ms: about 8 s for one 64-chunk piece.
    let slow_meta = TestPeerMetadata {
        server_id: 0, // even: no injected disconnects or bad data
        max_random_sleep_ms: 255,
        stall_after_chunks: 0,
        delay_per_chunk: 0,
    };
    let (_slow, slow_addr) = seeder(files.path(), &bytes, 16031, slow_meta).await?;
    let (_good, good_addr) = seeder(files.path(), &bytes, 16032, TestPeerMetadata::good()).await?;
    info!("seeders ready");

    let client_dir = TempDir::with_prefix("test_e2e_helpers_client")?;
    let client = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![slow_addr]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;

    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });

    // Wait until the slow seeder holds piece 0, then let the good one in.
    let live = handle.live().context("not live")?;
    let p0 = handle
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    timeout(Duration::from_secs(30), async {
        loop {
            let held = handle.inflight_holder(p0.get()).map(|h| h.owner);
            if held == Some(slow_addr) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("slow seeder never held piece 0")?;
    let t0 = Instant::now();
    live.add_peer_if_not_seen(good_addr)?;

    let buf = timeout(Duration::from_secs(30), reader).await???;
    let took = t0.elapsed();
    info!(?took, "piece 0 read");
    // The slow seeder still delivered: only the completion cancels its duplicated requests.
    assert_eq!(live.outstanding_requests(p0), 0);
    assert!(buf[..] == orig[..PIECE as usize], "piece 0 differs");
    // Half of the slow seeder's ~8 s piece time.
    assert!(took < Duration::from_secs(4), "piece 0 took {took:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_helper_on_waited_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(Duration::from_secs(300), e2e_helper_on_waited_piece()).await?
}

// The measured failure: the owner stalls mid-piece (stops sending, stays connected) and a cap of
// helpers walk the piece and then stall too. A peer that comes later must still be let in (only
// walking helpers count against the cap) and complete the piece.
async fn e2e_later_peer_completes_a_stalled_piece() -> anyhow::Result<()> {
    setup_test_logging();
    // One piece only, so no peer ever has a mean piece time to steal with.
    let files = create_default_random_dir_with_torrents(1, PIECE as usize, Some("test_e2e_stall"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let orig = std::fs::read(files.path().join("0.data")).unwrap();
    let stall = |n: u8| TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: n,
        delay_per_chunk: 0,
    };
    let (_o, owner) = seeder(files.path(), &bytes, 16041, stall(8)).await?;
    let mut helpers = Vec::new();
    let mut keep = Vec::new();
    // A full cap of helpers (ports 16042..).
    for (i, port) in (16042u16..).take(MAX_HELPERS).enumerate() {
        let (s, a) = seeder(
            files.path(),
            &bytes,
            port,
            stall(2 + u8::try_from(i).unwrap()),
        )
        .await?;
        keep.push(s);
        helpers.push(a);
    }
    let (_g, good) = seeder(files.path(), &bytes, 16049, TestPeerMetadata::good()).await?;

    let client_dir = TempDir::with_prefix("test_e2e_stall_client")?;
    let client = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![owner]),
                // A stalled peer stays connected (live peers send keep-alives only every 120 s,
                // the read timeout is 10 s: without this the owner would be dropped).
                peer_opts: Some(crate::PeerConnectionOptions {
                    read_write_timeout: Some(Duration::from_secs(60)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    let live = handle.live().context("not live")?;
    let p0 = handle
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    let state = |f: &dyn Fn(&crate::piece_tracker::InflightPiece) -> bool| {
        live.lock_read("test")
            .get_pieces()
            .ok()
            .and_then(|p| p.get_inflight(p0).map(f))
            .unwrap_or(false)
    };
    let wait =
        |what: &'static str,
         f: Box<dyn Fn(&crate::piece_tracker::InflightPiece) -> bool + Send>| {
            let state = &state;
            async move {
                timeout(Duration::from_secs(30), async {
                    while !state(&*f) {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .with_context(|| format!("timed out waiting: {what}"))
            }
        };
    wait("owner holds piece 0", Box::new(move |i| i.peer == owner)).await?;
    for (k, h) in helpers.iter().copied().enumerate() {
        live.add_peer_if_not_seen(h)?;
        // Each helper joins, sends its requests and ends its walk; its later chunks never come.
        wait(
            "helper joined and its walk ended",
            Box::new(move |i| i.contributors.len() == k + 1 && i.walking() == 0),
        )
        .await?;
    }
    assert!(
        !reader.is_finished(),
        "the stalled peers should not complete the piece"
    );
    let t0 = Instant::now();
    live.add_peer_if_not_seen(good)?;
    let buf = timeout(Duration::from_secs(30), reader)
        .await
        .context("the later peer did not complete the stalled piece")???;
    info!(took = ?t0.elapsed(), "stalled piece completed by the later peer");
    // The stalled peers' requests for it were cancelled: their windows are free again.
    assert_eq!(live.outstanding_requests(p0), 0);
    // The owner wrote 8 of its chunks: its pace gives it a piece time.
    timeout(Duration::from_secs(10), async {
        while !live.has_piece_time(owner) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("the owner got no piece time")?;
    assert!(buf[..] == orig[..], "piece 0 differs");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_later_peer_completes_a_stalled_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_later_peer_completes_a_stalled_piece(),
    )
    .await?
}

async fn wait(
    handle: &crate::ManagedTorrent,
    what: &'static str,
    f: &dyn Fn(&crate::InflightHolder) -> bool,
) -> anyhow::Result<()> {
    wait_piece(handle, 0, what, f).await
}

async fn wait_piece(
    handle: &crate::ManagedTorrent,
    piece: u32,
    what: &'static str,
    f: &dyn Fn(&crate::InflightHolder) -> bool,
) -> anyhow::Result<()> {
    timeout(Duration::from_secs(30), async {
        while !handle.inflight_holder(piece).is_some_and(|h| f(&h)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .with_context(|| format!("timed out waiting: {what}"))
}

// A walking slot is held by delivery: the owner stalls mid-piece and a cap of helpers are slow but
// alive (one chunk per 6 s, slower than HELPER_IDLE). A fast peer that comes later must take an
// idle walker's slot and finish the piece within about HELPER_IDLE plus a retry.
async fn e2e_fast_peer_displaces_slow_walkers() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, PIECE as usize, Some("test_e2e_slow"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let orig = std::fs::read(files.path().join("0.data")).unwrap();
    let meta = |stall: u8, delay: u8| TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: stall,
        delay_per_chunk: delay,
    };
    let (_o, owner) = seeder(files.path(), &bytes, 16051, meta(8, 0)).await?;
    let mut keep = Vec::new();
    let mut helpers = Vec::new();
    for port in (16052u16..).take(MAX_HELPERS) {
        let (s, a) = seeder(files.path(), &bytes, port, meta(0, 60)).await?;
        keep.push(s);
        helpers.push(a);
    }
    let (_g, fast) = seeder(files.path(), &bytes, 16059, TestPeerMetadata::good()).await?;

    let client_dir = TempDir::with_prefix("test_e2e_slow_client")?;
    let client = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![owner]),
                // A window much smaller than the piece's 64 chunks, as a 4 MiB piece (256
                // chunks) is to the default 128: a slow walker stays blocked on its own
                // requests, walking, instead of ending its walk at once.
                // The stalled owner stays connected, as above.
                peer_opts: Some(crate::PeerConnectionOptions {
                    max_request_window: Some(8),
                    read_write_timeout: Some(Duration::from_secs(60)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    let live = handle.live().context("not live")?;
    wait(&handle, "owner holds piece 0 and stalled", &|h| {
        h.owner == owner && h.owner_delivered == 8
    })
    .await?;
    for (k, h) in helpers.iter().copied().enumerate() {
        live.add_peer_if_not_seen(h)?;
        wait(&handle, "helper walking", &|x| x.walkers.len() == k + 1).await?;
    }
    // Let every slow helper deliver at least once: they are alive, not stalled.
    wait(&handle, "each helper delivered", &|x| {
        x.walkers.len() == MAX_HELPERS && x.walkers.iter().all(|w| w.delivered >= 1)
    })
    .await?;
    assert!(!reader.is_finished());
    let t0 = Instant::now();
    live.add_peer_if_not_seen(fast)?;
    let buf = timeout(Duration::from_secs(20), reader)
        .await
        .context("the fast peer did not finish the piece")???;
    let took = t0.elapsed();
    info!(?took, "piece finished after the fast peer came");
    assert!(buf[..] == orig[..], "piece 0 differs");
    // Without displacement the slow walkers (6 s a chunk) would take far longer.
    let bound = crate::piece_tracker::HELPER_IDLE + Duration::from_secs(3);
    assert!(took < bound, "took {took:?}, want < {bound:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_fast_peer_displaces_slow_walkers() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_fast_peer_displaces_slow_walkers(),
    )
    .await?
}

// A read that starts waiting wakes the idle peers at once: a peer that found nothing to do and
// sleeps (5 s while no read waits) helps with the waited piece right away instead of after its
// sleep. The owner stalls (and is idle) first, so its chunks are the helper's to take.
async fn e2e_a_read_starting_to_wait_wakes_idle_peers() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, PIECE as usize, Some("test_e2e_wake"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let slow_meta = TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: 8,
        delay_per_chunk: 0,
    };
    let (_s, slow) = seeder(files.path(), &bytes, 16061, slow_meta).await?;
    let (_g, good) = seeder(files.path(), &bytes, 16062, TestPeerMetadata::good()).await?;
    let client_dir = TempDir::with_prefix("test_e2e_wake_client")?;
    let client = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![slow]),
                // The stalled owner stays connected (see the stalled-piece test).
                peer_opts: Some(crate::PeerConnectionOptions {
                    read_write_timeout: Some(Duration::from_secs(60)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the owner holds piece 0 and is idle", &|h| {
        h.owner == slow
            && h.owner_delivered == 8
            && h.owner_idle > crate::piece_tracker::HELPER_IDLE
    })
    .await?;
    // The good peer connects, finds nothing to do (the only piece is in flight) and sleeps.
    live.add_peer_if_not_seen(good)?;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        handle
            .inflight_holder(0)
            .is_some_and(|h| h.walkers.is_empty())
    );
    // Now a read starts waiting on piece 0.
    let t0 = Instant::now();
    let mut stream = handle.clone().stream(0).await?;
    let mut buf = vec![0u8; PIECE as usize];
    timeout(Duration::from_secs(30), stream.read_exact(&mut buf)).await??;
    let took = t0.elapsed();
    info!(?took, "read after waking the idle peer");
    assert!(
        took < Duration::from_secs(2),
        "took {took:?}: the idle peer slept on"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_read_starting_to_wait_wakes_idle_peers() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_read_starting_to_wait_wakes_idle_peers(),
    )
    .await?
}

async fn small_client(
    prefix: &str,
    torrent: &[u8],
    peer: SocketAddr,
    window: Option<usize>,
    storage: Option<crate::storage::BoxStorageFactory>,
) -> anyhow::Result<(
    TempDir,
    std::sync::Arc<Session>,
    std::sync::Arc<crate::ManagedTorrent>,
)> {
    let dir = TempDir::with_prefix(prefix)?;
    let session = Session::new_with_opts(
        dir.path().into(),
        crate::SessionOptions {
            dht: None,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.to_vec()),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![peer]),
                storage_factory: storage,
                peer_opts: Some(crate::PeerConnectionOptions {
                    max_request_window: window,
                    read_write_timeout: Some(Duration::from_secs(60)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    Ok((dir, session, handle))
}

async fn torrent_of(
    prefix: &str,
    pieces: usize,
) -> anyhow::Result<(TempDir, bytes::Bytes, Vec<u8>)> {
    let files = create_default_random_dir_with_torrents(1, pieces * PIECE as usize, Some(prefix));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let orig = std::fs::read(files.path().join("0.data"))?;
    Ok((files, torrent.as_bytes()?, orig))
}

// A peer in the middle of a piece of its own, with a small window, starts on the waited piece at
// once (between chunks), not after its own piece, and its own piece still completes.
async fn e2e_a_busy_peer_switches_to_the_waited_piece() -> anyhow::Result<()> {
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_switch", 2).await?;
    let meta = |stall: u8, delay: u8| TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: stall,
        delay_per_chunk: delay,
    };
    let (_a, stalled) = seeder(files.path(), &bytes, 16071, meta(2, 0)).await?;
    // 64 chunks at 100 ms: 6.4 s for a piece.
    let (_b, busy) = seeder(files.path(), &bytes, 16072, meta(0, 1)).await?;
    let (_dir, _client, handle) =
        small_client("test_e2e_switch_client", &bytes, stalled, Some(32), None).await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the stalled peer holds piece 0", &|h| {
        h.owner == stalled && h.owner_delivered == 2
    })
    .await?;
    live.add_peer_if_not_seen(busy)?;
    timeout(Duration::from_secs(30), async {
        while !handle
            .inflight_holder(1)
            .is_some_and(|h| h.owner == busy && h.owner_delivered >= 2)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the busy peer never started piece 1")?;
    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; 2 * PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    wait(&handle, "the busy peer walks piece 0", &|h| {
        h.walkers.iter().any(|w| w.peer == busy)
    })
    .await?;
    let at_switch = handle.inflight_holder(1).context("piece 1 not in flight")?;
    wait(&handle, "the busy peer delivers piece 0", &|h| {
        h.walkers.iter().any(|w| w.peer == busy && w.delivered >= 1)
    })
    .await?;
    let own = handle.inflight_holder(1).context("piece 1 not in flight")?;
    // Its window of 32 was full of its own piece's chunks: cancelled, so the waited ones come next.
    assert!(
        own.owner == busy && own.owner_delivered < at_switch.owner_delivered + 16,
        "its own piece came first: {at_switch:?}, then {own:?}"
    );
    let buf = timeout(Duration::from_secs(90), reader)
        .await
        .context("not read")???;
    assert!(buf[..] == orig[..], "data differs");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_busy_peer_switches_to_the_waited_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_busy_peer_switches_to_the_waited_piece(),
    )
    .await?
}

// The owner sends a chunk a second and six peers stall after one chunk. Each chunk written wakes
// them, but a silent peer keeps no slot: a fast peer that comes later finishes the piece.
async fn e2e_silent_helpers_do_not_keep_a_late_peer_out() -> anyhow::Result<()> {
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_lockout", 1).await?;
    let meta = |stall: u8, delay: u8| TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: stall,
        delay_per_chunk: delay,
    };
    let (_o, owner) = seeder(files.path(), &bytes, 16320, meta(0, 10)).await?;
    let (mut keep, mut silent) = (vec![], vec![]);
    for port in (16321u16..).take(MAX_HELPERS) {
        let (s, a) = seeder(files.path(), &bytes, port, meta(1, 0)).await?;
        keep.push(s);
        silent.push(a);
    }
    let (_f, fast) = seeder(files.path(), &bytes, 16330, TestPeerMetadata::good()).await?;
    let (_dir, _client, handle) =
        small_client("test_e2e_lockout_client", &bytes, owner, None, None).await?;
    let live = handle.live().context("not live")?;
    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    wait(&handle, "the owner delivers", &|h| h.owner_delivered >= 1).await?;
    for a in silent {
        live.add_peer_if_not_seen(a)?;
    }
    wait(&handle, "all are asked", &|h| h.helping == MAX_HELPERS).await?;
    // Silent for longer than HELPER_IDLE, with the owner's chunks coming in between.
    tokio::time::sleep(crate::piece_tracker::HELPER_IDLE + Duration::from_secs(2)).await;
    assert!(!reader.is_finished());
    let t0 = Instant::now();
    live.add_peer_if_not_seen(fast)?;
    let buf = timeout(Duration::from_secs(100), reader)
        .await
        .context("not read")???;
    let took = t0.elapsed();
    println!("LOCKOUT read {took:?} after the fast peer came");
    assert!(buf[..] == orig[..], "data differs");
    // The owner alone needs about another minute.
    assert!(took < Duration::from_secs(15), "took {took:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_silent_helpers_do_not_keep_a_late_peer_out() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_silent_helpers_do_not_keep_a_late_peer_out(),
    )
    .await?
}

// A peer that asked all of a piece of its own looks for more work and joins the waited piece: its
// requests stay, so its own piece comes first and nothing is thrown away.
async fn e2e_joining_a_waited_piece_keeps_the_peers_requests() -> anyhow::Result<()> {
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_join", 3).await?;
    let meta = |stall: u8, delay: u8| TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: stall,
        delay_per_chunk: delay,
    };
    let (_a, stalled) = seeder(files.path(), &bytes, 16341, meta(2, 0)).await?;
    let (_b, busy) = seeder(files.path(), &bytes, 16342, meta(0, 1)).await?;
    let (_dir, _client, handle) =
        small_client("test_e2e_join_client", &bytes, stalled, Some(64), None).await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the stalled peer holds piece 0", &|h| {
        h.owner == stalled && h.owner_delivered == 2
    })
    .await?;
    // (Its two free slots went to the last piece, which comes before the middle one.)
    live.add_peer_if_not_seen(busy)?;
    let own_piece = handle
        .with_metadata(|m| m.lengths().validate_piece_index(1))?
        .unwrap();
    // The window holds the whole piece: once a chunk came, every one was asked, its walk is over
    // and it looks for more work.
    wait_piece(&handle, 1, "the busy peer delivers piece 1", &|h| {
        h.owner == busy && h.owner_delivered >= 1
    })
    .await?;
    let mut stream = handle.clone().stream(0).await?;
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    wait(&handle, "the busy peer joins piece 0", &|h| h.helping > 0).await?;
    let out = live.outstanding_requests(own_piece);
    let own = handle.inflight_holder(1).context("piece 1 not in flight")?;
    println!("JOIN {out} requests out, {} delivered", own.owner_delivered);
    assert!(
        out + own.owner_delivered as usize >= 60,
        "it lost requests by joining: {out} out, {own:?}"
    );
    let buf = timeout(Duration::from_secs(90), reader)
        .await
        .context("not read")???;
    assert!(buf[..] == orig[..PIECE as usize], "data differs");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_joining_a_waited_piece_keeps_the_peers_requests() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_joining_a_waited_piece_keeps_the_peers_requests(),
    )
    .await?
}

/// Filesystem storage whose next read fails once armed, and that holds one write back until told.
#[derive(Clone, Default)]
struct FailingRead {
    armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    held_write: HeldWrite,
    /// Writes done.
    written: std::sync::Arc<std::sync::atomic::AtomicU32>,
}

type HeldWrite = std::sync::Arc<std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>>;

struct FailingReadStorage<U> {
    u: U,
    c: FailingRead,
}

impl crate::storage::StorageFactory for FailingRead {
    type Storage = FailingReadStorage<crate::storage::filesystem::FilesystemStorage>;

    fn create(
        &self,
        shared: &crate::ManagedTorrentShared,
        metadata: &crate::torrent_state::TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(FailingReadStorage {
            u: crate::storage::filesystem::FilesystemStorageFactory::default()
                .create(shared, metadata)?,
            c: self.clone(),
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        use crate::storage::StorageFactoryExt;
        self.clone().boxed()
    }
}

impl<U: crate::storage::TorrentStorage> crate::storage::TorrentStorage for FailingReadStorage<U> {
    fn init(
        &mut self,
        shared: &crate::ManagedTorrentShared,
        metadata: &crate::torrent_state::TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.u.init(shared, metadata)
    }
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if self
            .c
            .armed
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            anyhow::bail!("injected read failure");
        }
        self.u.pread_exact(file_id, offset, buf)
    }
    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let held = self.c.held_write.lock().unwrap().take();
        if let Some(rx) = held {
            let _ = rx.recv();
        }
        let r = self.u.pwrite_all(file_id, offset, buf);
        (self.c.written).fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        r
    }
    fn remove_file(&self, file_id: usize, filename: &std::path::Path) -> anyhow::Result<()> {
        self.u.remove_file(file_id, filename)
    }
    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.u.remove_directory_if_empty(path)
    }
    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.u.ensure_file_length(file_id, length)
    }
    fn take(&self) -> anyhow::Result<Box<dyn crate::storage::TorrentStorage>> {
        Ok(Box::new(FailingReadStorage {
            u: self.u.take()?,
            c: self.c.clone(),
        }))
    }
}

// The hash check of a complete piece fails to read the file (no verdict): the piece is queued
// again and another peer fetches it, instead of staying "being hashed" for good.
async fn e2e_a_piece_without_a_verdict_is_fetched_again() -> anyhow::Result<()> {
    use crate::storage::StorageFactoryExt;
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_verdict", 1).await?;
    // Slow enough to arm the failure while the piece is in flight (64 chunks at 100 ms).
    let slow = TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: 0,
        delay_per_chunk: 1,
    };
    let (_a, first) = seeder(files.path(), &bytes, 16081, slow).await?;
    let (_b, second) = seeder(files.path(), &bytes, 16082, TestPeerMetadata::good()).await?;
    let storage = FailingRead::default();
    let armed = storage.armed.clone();
    let (_dir, _client, handle) = small_client(
        "test_e2e_verdict_client",
        &bytes,
        first,
        None,
        Some(storage.boxed()),
    )
    .await?;
    wait(&handle, "piece 0 in flight", &|h| h.owner_delivered >= 1).await?;
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    timeout(Duration::from_secs(30), async {
        while armed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("the hash check never read the file")?;
    handle
        .live()
        .context("not live")?
        .add_peer_if_not_seen(second)?;
    let mut stream = handle.clone().stream(0).await?;
    let mut buf = vec![0u8; PIECE as usize];
    timeout(Duration::from_secs(20), stream.read_exact(&mut buf))
        .await
        .context("the piece was never fetched again")??;
    assert!(buf[..] == orig[..], "data differs");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_piece_without_a_verdict_is_fetched_again() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_piece_without_a_verdict_is_fetched_again(),
    )
    .await?
}

fn meta(stall: u8, delay: u8) -> TestPeerMetadata {
    TestPeerMetadata {
        server_id: 0,
        max_random_sleep_ms: 0,
        stall_after_chunks: stall,
        delay_per_chunk: delay,
    }
}

// No reader. A peer sends corrupt chunks of a piece and stalls; another steals the piece. The
// stealer is not blamed for those chunks: it fetches the piece itself and stays connected.
async fn e2e_a_stealer_is_not_blamed_for_the_old_owner() -> anyhow::Result<()> {
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_blame", 4).await?;
    let bad_dir = TempDir::with_prefix("test_e2e_blame_bad")?;
    std::fs::write(bad_dir.path().join("0.data"), &orig)?;
    let (_a, bad) = seeder(bad_dir.path(), &bytes, 16351, meta(8, 0)).await?;
    // It checked its files; from now on it sends piece 0 wrong.
    let mut data = orig.clone();
    data[..PIECE as usize].fill(0x55);
    std::fs::write(bad_dir.path().join("0.data"), &data)?;
    let (_b, good) = seeder(files.path(), &bytes, 16352, TestPeerMetadata::good()).await?;
    // The window keeps the bad peer on piece 0.
    let (dir, _client, handle) =
        small_client("test_e2e_blame_client", &bytes, bad, Some(8), None).await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the bad peer sent its chunks", &|h| {
        h.owner == bad && h.owner_delivered == 8
    })
    .await?;
    live.add_peer_if_not_seen(good)?;
    timeout(Duration::from_secs(60), handle.wait_until_completed())
        .await
        .context("not completed")??;
    let counters = |p| {
        use std::sync::atomic::Ordering::Relaxed;
        live.peer_counters(p)
            .map(|c| (c.times_i_stole.load(Relaxed), c.errors.load(Relaxed)))
    };
    // It may steal again: the bad peer takes another piece once the first is gone.
    let (stolen, errors) = counters(good).context("the good peer is gone")?;
    assert!(
        stolen >= 1 && errors == 0,
        "{stolen} stolen, {errors} errors"
    );
    assert!(
        std::fs::read(dir.path().join("0.data"))? == orig,
        "data differs"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_stealer_is_not_blamed_for_the_old_owner() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_stealer_is_not_blamed_for_the_old_owner(),
    )
    .await?
}

// The file is deselected and selected again while a chunk is being written, and another peer gets
// the piece: the chunk does not count for it, or that peer would be blamed for it.
async fn e2e_a_chunk_written_after_a_reselect_does_not_count() -> anyhow::Result<()> {
    use crate::storage::StorageFactoryExt;
    use std::{collections::HashSet, sync::atomic::Ordering::SeqCst};
    setup_test_logging();
    let (files, bytes, _) = torrent_of("test_e2e_reselect", 1).await?;
    let (_a, old) = seeder(files.path(), &bytes, 16353, meta(0, 1)).await?;
    // 2 s a chunk: it has brought none when we look.
    let (_b, new) = seeder(files.path(), &bytes, 16354, meta(0, 20)).await?;
    let storage = FailingRead::default();
    // The window keeps the old owner from asking for the piece again itself.
    let (_dir, _client, handle) = small_client(
        "test_e2e_reselect_client",
        &bytes,
        old,
        Some(8),
        Some(storage.clone().boxed()),
    )
    .await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the old owner delivers", &|h| {
        h.owner_delivered >= 4
    })
    .await?;
    let (release, rx) = std::sync::mpsc::channel();
    *storage.held_write.lock().unwrap() = Some(rx);
    timeout(Duration::from_secs(30), async {
        while storage.held_write.lock().unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("no write to hold")?;
    let writes = storage.written.load(SeqCst);
    handle.update_only_files(&HashSet::new())?;
    handle.update_only_files(&HashSet::from([0]))?;
    live.add_peer_if_not_seen(new)?;
    wait(&handle, "the new peer owns it", &|h| h.owner == new).await?;
    release.send(())?;
    timeout(Duration::from_secs(30), async {
        while storage.written.load(SeqCst) == writes {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("not written")?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let p0 = handle
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    let g = live.lock_read("test");
    let chunks = g.get_pieces()?.chunks();
    let marked: Vec<_> = (0..64)
        .filter(|&c| chunks.is_chunk_downloaded(p0, c))
        .collect();
    assert!(marked.is_empty(), "counted for the new owner: {marked:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_chunk_written_after_a_reselect_does_not_count() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_chunk_written_after_a_reselect_does_not_count(),
    )
    .await?
}

// Two readers. A peer that switches to the piece one waits on keeps its requests of its own piece
// that the other waits on, and drops only those nobody waits on.
async fn e2e_a_switch_keeps_what_another_reader_waits_on() -> anyhow::Result<()> {
    use tokio::io::AsyncSeekExt;
    setup_test_logging();
    let (files, bytes, orig) = torrent_of("test_e2e_two", 4).await?;
    let (_a, stalled) = seeder(files.path(), &bytes, 16355, meta(2, 0)).await?;
    let (_b, busy) = seeder(files.path(), &bytes, 16356, meta(0, 1)).await?;
    let (_dir, _client, handle) =
        small_client("test_e2e_two_client", &bytes, stalled, Some(64), None).await?;
    let live = handle.live().context("not live")?;
    wait(&handle, "the stalled peer holds piece 0", &|h| {
        h.owner == stalled && h.owner_delivered == 2
    })
    .await?;
    // (Its two free slots went to piece 3: the last piece comes second.)
    live.add_peer_if_not_seen(busy)?;
    // It asked all of piece 1 and is walking piece 2.
    wait_piece(&handle, 2, "the busy peer walks piece 2", &|h| {
        h.owner == busy
    })
    .await?;
    let mut readers = vec![];
    for piece in [1u32, 0] {
        let mut stream = handle.clone().stream(0).await?;
        let from = u64::from(piece) * u64::from(PIECE);
        stream.seek(std::io::SeekFrom::Start(from)).await?;
        readers.push((
            usize::try_from(from).unwrap(),
            tokio::spawn(async move {
                let mut buf = vec![0u8; PIECE as usize];
                stream.read_exact(&mut buf).await.map(|_| buf)
            }),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    wait(&handle, "the busy peer helps with piece 0", &|h| {
        h.helping > 0
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let p1 = handle
        .with_metadata(|m| m.lengths().validate_piece_index(1))?
        .unwrap();
    let out = live.outstanding_requests(p1);
    let own = handle.inflight_holder(1).context("piece 1 not in flight")?;
    println!("TWO {out} requests out, {} delivered", own.owner_delivered);
    assert!(
        out + own.owner_delivered as usize >= 60,
        "it lost requests another reader waits on: {out} out, {own:?}"
    );
    for (from, r) in readers {
        let buf = timeout(Duration::from_secs(90), r)
            .await
            .context("not read")???;
        assert!(buf[..] == orig[from..from + PIECE as usize], "data differs");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_a_switch_keeps_what_another_reader_waits_on() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_a_switch_keeps_what_another_reader_waits_on(),
    )
    .await?
}

// The owner stalls and two helpers join. The first asks from the end, one chunk a second; the
// second starts elsewhere instead of repeating what the first brings next.
async fn e2e_helpers_start_at_different_places() -> anyhow::Result<()> {
    setup_test_logging();
    let (files, bytes, _) = torrent_of("test_e2e_places", 1).await?;
    let (_o, owner) = seeder(files.path(), &bytes, 16357, meta(1, 0)).await?;
    let (_a, first) = seeder(files.path(), &bytes, 16358, meta(0, 10)).await?;
    let (_b, second) = seeder(files.path(), &bytes, 16359, meta(0, 1)).await?;
    let (_dir, _client, handle) =
        small_client("test_e2e_places_client", &bytes, owner, None, None).await?;
    let live = handle.live().context("not live")?;
    let mut stream = handle.clone().stream(0).await?;
    let _reader = tokio::spawn(async move {
        let mut buf = vec![0u8; PIECE as usize];
        stream.read_exact(&mut buf).await.map(|_| buf)
    });
    wait(&handle, "the owner is idle", &|h| {
        h.owner_delivered == 1 && h.owner_idle > crate::piece_tracker::HELPER_IDLE
    })
    .await?;
    let p0 = handle
        .with_metadata(|m| m.lengths().validate_piece_index(0))?
        .unwrap();
    let got = |c: u32| {
        live.lock_read("test")
            .get_pieces()
            .is_ok_and(|p| p.chunks().is_chunk_downloaded(p0, c))
    };
    let start = |h| u32::try_from(crate::piece_tracker::walk_index(64, 0, Some(h))).unwrap();
    let (at_first, at_second) = (start(0), start(1));
    let until = async |c: u32| {
        timeout(Duration::from_secs(30), async {
            while !got(c) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .with_context(|| format!("chunk {c} never came"))
    };
    live.add_peer_if_not_seen(first)?;
    until(at_first - 1).await?;
    live.add_peer_if_not_seen(second)?;
    until(at_second).await?;
    // From the first one's place it would have passed here on the way.
    assert!(!got(at_second + 3), "the second helper repeats the first");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_helpers_start_at_different_places() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(300),
        e2e_helpers_start_at_different_places(),
    )
    .await?
}

/// Measurement (ignored): seeders of given pace, one sequential reader of the whole file.
/// RV2_DELAYS: 100 ms a chunk for each seeder ("1,1,1,2,2,3,3"); RV2_WINDOW; RV2_MIB.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn measure_swarm_with_reader() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let var = |n: &str, d: &str| std::env::var(n).unwrap_or_else(|_| d.to_owned());
    let mib: usize = var("RV2_MIB", "12").parse()?;
    let (files, bytes, _) = torrent_of("measure", mib).await?;
    let mut keep = vec![];
    let mut addrs = vec![];
    for (i, d) in var("RV2_DELAYS", "1,1,1,2,2,3,3").split(',').enumerate() {
        let meta = TestPeerMetadata {
            server_id: 0,
            max_random_sleep_ms: 0,
            stall_after_chunks: 0,
            delay_per_chunk: d.parse()?,
        };
        let (s, a) = seeder(files.path(), &bytes, 16300 + u16::try_from(i)?, meta).await?;
        keep.push(s);
        addrs.push(a);
    }
    let window = std::env::var("RV2_WINDOW")
        .ok()
        .and_then(|v| v.parse().ok());
    let t0 = Instant::now();
    let (_dir, _client, handle) =
        small_client("measure_client", &bytes, addrs[0], window, None).await?;
    let live = handle.live().context("not live")?;
    for a in &addrs[1..] {
        live.add_peer_if_not_seen(*a)?;
    }
    let mut stream = handle.clone().stream(0).await?;
    let mut buf = vec![0u8; PIECE as usize];
    let mut at = vec![];
    for _ in 0..mib {
        stream.read_exact(&mut buf).await?;
        at.push(t0.elapsed().as_secs_f32());
    }
    handle.wait_until_completed().await?;
    let total = t0.elapsed().as_secs_f32();
    let gap = at.windows(2).map(|w| w[1] - w[0]).fold(0f32, f32::max);
    println!(
        "MEASURE window={window:?} first={:.1} maxgap={gap:.1} all={total:.1}",
        at[0],
    );
    Ok(())
}
