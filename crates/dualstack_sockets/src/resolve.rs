// Added by JaminB, 2026: names can be looked up by the caller's own resolver.

use std::{
    fmt::Debug,
    future::Future,
    io::{Error, ErrorKind, Result},
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
};

/// Asked instead of the system, whose resolver goes by any adapter it likes.
pub trait Resolve: Debug + Send + Sync + 'static {
    /// `name` is never an address. It must end, with an error if need be: nobody here gives up waiting. It may be dropped at
    /// any time, and must not ask the system itself under a tie. The addresses are used as they are: leave out private and
    /// loopback ones if a tracker may not name them.
    fn resolve(&self, name: &str) -> Pin<Box<dyn Future<Output = Result<Vec<IpAddr>>> + Send>>;
}

/// `None`: the system's.
pub type Resolver = Option<Arc<dyn Resolve>>;

/// Every name but the proxy's own, and those that `reqwest` looks up without a resolver, goes through here.
pub async fn lookup(resolver: &Resolver, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
    let Some(resolver) = resolver else {
        return Ok(tokio::net::lookup_host((host, port)).await?.collect());
    };
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![(ip, port).into()]);
    }
    let ips = resolver.resolve(host).await?;
    Ok(ips.into_iter().map(|ip| (ip, port).into()).collect())
}

/// `lookup` of `host:port`, with an IPv6 address in brackets.
pub async fn lookup_with_port(resolver: &Resolver, host_port: &str) -> Result<Vec<SocketAddr>> {
    let invalid = || Error::new(ErrorKind::InvalidInput, "expected host:port");
    let (host, port) = host_port.rsplit_once(':').ok_or_else(invalid)?;
    let port = port.parse().map_err(|_| invalid())?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    lookup(resolver, host, port).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[tokio::test]
    async fn an_address_is_no_name() {
        #[derive(Debug)]
        struct One;
        impl Resolve for One {
            fn resolve(
                &self,
                name: &str,
            ) -> Pin<Box<dyn Future<Output = Result<Vec<IpAddr>>> + Send>> {
                assert_eq!(name, "a.test");
                Box::pin(async { Ok(vec![[192, 0, 2, 1].into()]) })
            }
        }
        let resolver: Resolver = Some(Arc::new(One));
        for (asked, answer) in [
            ("a.test:1", "192.0.2.1:1"),
            ("127.0.0.1:2", "127.0.0.1:2"),
            ("[::1]:3", "[::1]:3"),
        ] {
            let found = lookup_with_port(&resolver, asked).await.unwrap();
            assert_eq!(found, [answer.parse().unwrap()]);
        }
        for wrong in ["a.test", "a.test:x"] {
            lookup_with_port(&resolver, wrong).await.unwrap_err();
            lookup_with_port(&None, wrong).await.unwrap_err();
        }
    }

    /// Else a name could be looked up past the caller's resolver. A client of `reqwest` looks names up itself.
    #[test]
    fn the_system_is_asked_here_only() {
        fn walk(dir: &Path, calls: &[&str], found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                if path.is_dir() {
                    if name != "target" && name != "tests" {
                        walk(&path, calls, found);
                    }
                } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
                    let text = std::fs::read_to_string(&path).unwrap();
                    let text = text.split("\nmod tests {").next().unwrap();
                    if calls.iter().any(|call| text.contains(call)) {
                        found.push(name);
                    }
                }
            }
        }
        let having = |calls: &[&str]| {
            let mut found = vec![];
            let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
            walk(&crates, calls, &mut found);
            found.sort();
            found
        };
        let lookups = ["lookup_host(", "to_socket_addrs(", "getaddrinfo"];
        assert_eq!(having(&lookups), ["resolve.rs"]);
        let clients = [
            "reqwest::Client::",
            "reqwest::ClientBuilder",
            "reqwest::get(",
            "use reqwest::Client",
            "use reqwest::{",
        ];
        // The session's; that of `rqbit`'s own API; of `upnp-serve`, no session's traffic; of `upnp`, only under `Tie::None`.
        let allowed = [
            "http_client.rs",
            "http_api_client.rs",
            "content_directory.rs",
            "lib.rs",
        ];
        let found = having(&clients);
        assert!(
            found.iter().all(|f| allowed.contains(&f.as_str())),
            "{found:?}"
        );
        // `lib.rs` is that of `upnp` alone.
        assert_eq!(found.iter().filter(|f| *f == "lib.rs").count(), 1);
    }
}
