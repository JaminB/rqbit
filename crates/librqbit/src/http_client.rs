// Added by JaminB, 2026: how the session's HTTP client is made. Out of session.rs, since it is made for each tie.

use std::sync::Arc;

use anyhow::{Context, bail};
use librqbit_dualstack_sockets::{Resolve, Resolver, Tie};

/// What stays the same from one tie to the next.
pub(crate) struct HttpClientOptions {
    pub proxy_url: Option<String>,
    pub bind_device_name: Option<String>,
    pub user_agent: String,
    pub has_way_out: bool,
    pub resolver: Resolver,
}

struct ForReqwest(Arc<dyn Resolve>);

impl reqwest::dns::Resolve for ForReqwest {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let found = self.0.resolve(name.as_str());
        Box::pin(async move {
            // `reqwest` puts the port in.
            let addrs = found.await?.into_iter().map(|ip| (ip, 0u16).into());
            Ok(Box::new(addrs) as reqwest::dns::Addrs)
        })
    }
}

impl HttpClientOptions {
    pub fn make(&self, tie: &Tie) -> anyhow::Result<reqwest::Client> {
        let builder = match (&self.proxy_url, tie) {
            (Some(proxy_url), _) => {
                // Whichever was asked for, no tracker's name is looked up beside the proxy.
                let mut proxy_url =
                    url::Url::parse(proxy_url).context("error parsing the proxy URL")?;
                if proxy_url.set_scheme("socks5h").is_err() {
                    bail!("error setting the scheme of the proxy URL");
                }
                let proxy = reqwest::Proxy::all(proxy_url.as_str())
                    .context("error creating socks5 proxy for HTTP")?;
                reqwest::Client::builder().proxy(proxy)
            }
            // With an IPv4 address of its own it goes to no IPv6 address. A proxy from the environment would be another
            // way out. (`reqwest` cannot tie to the adapter itself on Windows.)
            (
                None,
                Tie::Device {
                    name: _name, v4, ..
                },
            ) => {
                let b = reqwest::Client::builder()
                    .no_proxy()
                    .local_address(std::net::IpAddr::V4(*v4));
                #[cfg(not(windows))]
                let b = b.interface(_name);
                b
            }
            (None, Tie::None | Tie::Pending) => {
                #[allow(unused_mut)]
                let mut b = reqwest::Client::builder();
                #[cfg(not(windows))]
                if let Some(bd) = &self.bind_device_name {
                    b = b.interface(bd);
                }
                b
            }
        };

        // On all paths above: with a proxy the certificate is checked here too.
        #[cfg(all(
            target_os = "android",
            any(feature = "rust-tls", feature = "default-tls")
        ))]
        let builder = builder.tls_backend_preconfigured(
            crate::mozilla_roots::client_config().context("error configuring TLS")?,
        );

        let builder = match &self.resolver {
            // A proxy looks up all names but its own.
            Some(resolver) if self.proxy_url.is_none() => {
                builder.dns_resolver(Arc::new(ForReqwest(resolver.clone())))
            }
            _ => builder,
        };

        // An idle connection would go on telling a tracker that we are there while the way out is shut.
        let builder = if self.has_way_out {
            builder.pool_max_idle_per_host(0)
        } else {
            builder
        };

        builder
            .user_agent(&self.user_agent)
            .build()
            .context("error building HTTP(S) client")
    }
}
