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
    /// `name` is never an address.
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

    /// Else a name could be looked up past the caller's resolver.
    #[test]
    fn the_system_is_asked_here_only() {
        fn walk(dir: &Path, found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    if path
                        .file_name()
                        .is_none_or(|n| n != "target" && n != "tests")
                    {
                        walk(&path, found);
                    }
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let text = std::fs::read_to_string(&path).unwrap();
                    if ["lookup_host(", "to_socket_addrs(", "getaddrinfo"]
                        .iter()
                        .any(|call| text.contains(call))
                    {
                        found.push(path.file_name().unwrap().to_string_lossy().into_owned());
                    }
                }
            }
        }
        let mut found = vec![];
        walk(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join(".."),
            &mut found,
        );
        assert_eq!(found, ["resolve.rs"]);
    }
}
