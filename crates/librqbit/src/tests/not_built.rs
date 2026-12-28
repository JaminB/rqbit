// Added by JaminB, 2026: an option whose feature is not in the build is refused, never passed over.

#[cfg(not(all(feature = "utp", feature = "upnp", feature = "blocklist")))]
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

/// A list that would work, so that only the feature can be the reason.
#[cfg(not(feature = "blocklist"))]
#[tokio::test]
async fn a_blocklist_and_an_allowlist_are_refused() {
    let dir = tempfile::TempDir::with_prefix("not_built").unwrap();
    let list = dir.path().join("list");
    std::fs::write(&list, "a:1.2.3.4-1.2.3.5").unwrap();
    let url = url::Url::from_file_path(&list).unwrap().to_string();
    let o = crate::SessionOptions {
        blocklist_url: Some(url.clone()),
        ..Default::default()
    };
    refused(o, "blocklist_url", "blocklist").await;
    let o = crate::SessionOptions {
        allowlist_url: Some(url),
        ..Default::default()
    };
    refused(o, "allowlist_url", "blocklist").await;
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
    // The magnet has no peers: without the refusal it would wait for them.
    let magnet = format!("magnet:?xt=urn:btih:{}", "a".repeat(40));
    for add in [
        AddTorrent::from_bytes(torrent.as_bytes()?),
        AddTorrent::from_url(magnet),
    ] {
        let o = AddTorrentOptions {
            only_files_regex: Some("b".into()),
            ..Default::default()
        };
        let r = session.add_torrent(add, Some(o));
        let r = tokio::time::timeout(std::time::Duration::from_secs(5), r).await?;
        let e = format!("{:#}", r.err().expect("refused"));
        assert!(
            e.contains("only_files_regex") && e.contains("`file-regex`"),
            "{e}"
        );
    }
    Ok(())
}
