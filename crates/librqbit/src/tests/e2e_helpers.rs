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
    spawn_utils::BlockingSpawner,
    tests::test_util::{TestPeerMetadata, setup_test_logging},
};

use super::test_util::create_default_random_dir_with_torrents;

const PIECE: u32 = 1024 * 1024; // 64 chunks
const FILE: usize = 4 * PIECE as usize;

/// A peer id `TestPeerMetadata::from_peer_id` reads back. (`as_peer_id` fills the whole id with
/// random bytes after writing the "test" marker, so its sleep never applies.)
fn test_peer_id(meta: &TestPeerMetadata) -> Id20 {
    let mut id = TestPeerMetadata::good().as_peer_id();
    id.0[15..19].copy_from_slice(b"test");
    id.0[14] = meta.server_id;
    id.0[13] = meta.max_random_sleep_ms;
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
    timeout(
        Duration::from_secs(10),
        session
            .add_torrent(
                AddTorrent::from_bytes(torrent.to_vec()),
                Some(crate::AddTorrentOptions {
                    paused: false,
                    output_folder: Some(dir.to_str().unwrap().to_owned()),
                    overwrite: true,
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
    timeout(Duration::from_secs(10), async {
        loop {
            let held = live
                .lock_read("test")
                .get_pieces()
                .ok()
                .and_then(|p| p.get_inflight(p0).map(|i| i.peer));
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
    // A third of the slow seeder's ~8 s piece time.
    assert!(took < Duration::from_millis(2700), "piece 0 took {took:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_helper_on_waited_piece() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), e2e_helper_on_waited_piece()).await?
}
