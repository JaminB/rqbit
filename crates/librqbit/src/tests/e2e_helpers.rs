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
        Duration::from_secs(60),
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
    assert!(buf[..] == orig[..PIECE as usize], "piece 0 differs");
    // Half of the slow seeder's ~8 s piece time.
    assert!(took < Duration::from_secs(4), "piece 0 took {took:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_helper_on_waited_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(Duration::from_secs(120), e2e_helper_on_waited_piece()).await?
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
    assert!(buf[..] == orig[..], "piece 0 differs");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_later_peer_completes_a_stalled_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    timeout(
        Duration::from_secs(60),
        e2e_later_peer_completes_a_stalled_piece(),
    )
    .await?
}

async fn wait(
    handle: &crate::ManagedTorrent,
    what: &'static str,
    f: &dyn Fn(&crate::InflightHolder) -> bool,
) -> anyhow::Result<()> {
    timeout(Duration::from_secs(30), async {
        while !handle.inflight_holder(0).is_some_and(|h| f(&h)) {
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
        Duration::from_secs(60),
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
        Duration::from_secs(120),
        e2e_a_read_starting_to_wait_wakes_idle_peers(),
    )
    .await?
}
