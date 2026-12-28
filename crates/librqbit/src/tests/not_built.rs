// Added by JaminB, 2026: an option whose feature is not in the build is refused, never passed over.

#[cfg(not(all(feature = "utp", feature = "upnp")))]
async fn refused(o: crate::SessionOptions, option: &str, feature: &str) {
    let dir = tempfile::TempDir::with_prefix("not_built").unwrap();
    let o = crate::SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        ..o
    };
    let r = crate::Session::new_with_opts(dir.path().into(), o).await;
    let e = format!("{:#}", r.err().expect("refused"));
    assert!(
        e.contains(option) && e.contains(&format!("`{feature}`")),
        "{e}"
    );
}

#[cfg(not(feature = "utp"))]
#[tokio::test]
async fn utp_is_refused() {
    for mode in [crate::ListenerMode::UtpOnly, crate::ListenerMode::TcpAndUtp] {
        let listen = Some(crate::ListenerOptions {
            mode,
            ..Default::default()
        });
        let o = crate::SessionOptions {
            listen,
            ..Default::default()
        };
        refused(o, "uTP", "utp").await;
    }
}

#[cfg(not(feature = "upnp"))]
#[tokio::test]
async fn upnp_is_refused() {
    let listen = Some(crate::ListenerOptions {
        enable_upnp_port_forwarding: true,
        ..Default::default()
    });
    let o = crate::SessionOptions {
        listen,
        ..Default::default()
    };
    refused(o, "enable_upnp_port_forwarding", "upnp").await;
}

#[cfg(not(feature = "file-regex"))]
#[tokio::test]
async fn a_file_regex_is_refused() -> anyhow::Result<()> {
    use crate::{AddTorrent, AddTorrentOptions, CreateTorrentOptions, Session, SessionOptions};
    let dir = tempfile::TempDir::with_prefix("not_built")?;
    std::fs::write(dir.path().join("a"), [1; 1000])?;
    let torrent = crate::create_torrent(
        &dir.path().join("a"),
        CreateTorrentOptions::default(),
        &crate::spawn_utils::BlockingSpawner::new(1),
    )
    .await?;
    let o = SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        ..Default::default()
    };
    let session = Session::new_with_opts(dir.path().join("out"), o).await?;
    let o = AddTorrentOptions {
        only_files_regex: Some("b".into()),
        ..Default::default()
    };
    let r = session
        .add_torrent(AddTorrent::from_bytes(torrent.as_bytes()?), Some(o))
        .await;
    let e = format!("{:#}", r.err().expect("refused"));
    assert!(
        e.contains("only_files_regex") && e.contains("`file-regex`"),
        "{e}"
    );
    Ok(())
}
