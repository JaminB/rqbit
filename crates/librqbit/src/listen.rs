// Modified by JaminB, 2026: uTP and UPnP as features, and a TCP listener that can be made again.

use std::{
    net::{Ipv6Addr, SocketAddr},
    sync::Arc,
};

use anyhow::Context;
use librqbit_dualstack_sockets::{BindDevice, BindOpts, TcpListener, Tied, split_tcp};
#[cfg(feature = "utp")]
use librqbit_utp::UtpSocketUdpOpts;
use tokio::io::AsyncWrite;
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::{
    stream_connect::ConnectionKind, utp::UtpSocketUdp, vectored_traits::AsyncReadVectored,
};

pub(crate) fn bind_tcp(
    addr: SocketAddr,
    ipv4_only: bool,
    device: Option<&BindDevice>,
) -> anyhow::Result<TcpListener> {
    let opts = BindOpts {
        request_dualstack: !ipv4_only,
        reuseport: false,
        device,
    };
    TcpListener::bind_tcp(addr, opts).context("error starting TCP listener")
}

pub(crate) struct ListenResult {
    /// Without the listener if it was made shut, when only its port was wanted: the system would answer callers.
    pub tcp_socket: Option<Option<TcpListener>>,
    /// The number of the way out before they were made.
    pub way: u64,
    pub ipv4_only: bool,
    pub utp_socket: Option<Arc<UtpSocketUdp>>,
    #[cfg_attr(not(feature = "upnp"), allow(dead_code))]
    pub enable_upnp_port_forwarding: bool,
    pub addr: SocketAddr,
    pub announce_port: Option<u16>,
    pub max_pending_incoming_handshake_checks: usize,
}

#[derive(Debug, Clone, Copy)]
pub enum ListenerMode {
    TcpOnly,
    UtpOnly,
    TcpAndUtp,
}

pub const DEFAULT_MAX_PENDING_INCOMING_HANDSHAKE_CHECKS: usize = 256;

impl ListenerMode {
    pub fn tcp_enabled(&self) -> bool {
        match self {
            ListenerMode::TcpOnly => true,
            ListenerMode::UtpOnly => false,
            ListenerMode::TcpAndUtp => true,
        }
    }

    pub fn utp_enabled(&self) -> bool {
        match self {
            ListenerMode::TcpOnly => false,
            ListenerMode::UtpOnly => true,
            ListenerMode::TcpAndUtp => true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ListenerOptions {
    pub mode: ListenerMode,
    pub listen_addr: SocketAddr,
    pub enable_upnp_port_forwarding: bool,
    /// Without the feature `utp` there is no such options value.
    pub utp_opts: Option<crate::utp::SocketOpts>,
    pub announce_port: Option<u16>,
    pub ipv4_only: bool,
    pub max_pending_incoming_handshake_checks: usize,
}

impl Default for ListenerOptions {
    fn default() -> Self {
        Self {
            // TODO: once uTP is stable upgrade default to both
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv6Addr::UNSPECIFIED, 0).into(),
            enable_upnp_port_forwarding: false,
            utp_opts: None,
            announce_port: None,
            ipv4_only: false,
            max_pending_incoming_handshake_checks: DEFAULT_MAX_PENDING_INCOMING_HANDSHAKE_CHECKS,
        }
    }
}

impl ListenerOptions {
    pub(crate) async fn start(
        self,
        parent_span: Option<tracing::Id>,
        cancellation_token: CancellationToken,
        bind_device: Option<&BindDevice>,
    ) -> anyhow::Result<ListenResult> {
        #[cfg(feature = "utp")]
        let utp_opts = {
            let mut o = self.utp_opts.unwrap_or_default();
            o.cancellation_token = cancellation_token.clone();
            o.parent_span = parent_span;
            o.dont_wait_for_lastack = true;
            o
        };
        #[cfg(not(feature = "utp"))]
        let _ = (parent_span, cancellation_token);

        let way = bind_device.map(|bd| bd.way().any()).unwrap_or_default();
        let number = way.number();

        let mut listen_addr = if self.ipv4_only {
            if self.listen_addr.is_ipv6() && self.listen_addr.ip().is_unspecified() {
                // Force to IPv4 unspecified if IPv6 unspecified was requested but we are v4 only
                SocketAddr::from(([0, 0, 0, 0], self.listen_addr.port()))
            } else {
                self.listen_addr
            }
        } else {
            self.listen_addr
        };

        let tcp_socket = if self.mode.tcp_enabled() {
            let listener = bind_tcp(listen_addr, self.ipv4_only, bind_device)?;
            // The address stays the one asked for: that of a mute socket is loopback.
            listen_addr.set_port(listener.bind_addr().port());
            info!(
                "Listening on TCP {:?} for incoming peer connections",
                listen_addr
            );
            Some(way.now().is_ok().then_some(listener))
        } else {
            None
        };

        #[cfg(not(feature = "utp"))]
        let utp_socket = None;
        #[cfg(feature = "utp")]
        let utp_socket = if self.mode.utp_enabled() {
            let bind_result = UtpSocketUdp::new_udp_with_opts(
                listen_addr,
                utp_opts,
                UtpSocketUdpOpts {
                    bind_device: bind_device.cloned().map(BindDevice::dont_fragment).as_ref(),
                },
            )
            .await;
            match bind_result {
                Ok(sock) => {
                    listen_addr.set_port(sock.bind_addr().port());
                    info!(
                        "Listening on UDP {:?} for incoming uTP peer connections",
                        listen_addr
                    );
                    Some(sock)
                }
                Err(e) if tcp_socket.is_some() => {
                    // If we listen over TCP, it's not a fatal error if we can't listen over uTP.
                    tracing::error!("Error listening on UDP {listen_addr:?}: {e:#}");
                    None
                }
                Err(e) => {
                    return Err(e.into());
                }
            }
        } else {
            None
        };

        let announce_port = if let Some(p) = self.announce_port {
            Some(p)
        } else if listen_addr.ip().is_loopback() {
            None
        } else {
            Some(listen_addr.port())
        };
        Ok(ListenResult {
            tcp_socket,
            way: number,
            ipv4_only: self.ipv4_only,
            utp_socket,
            announce_port,
            addr: listen_addr,
            enable_upnp_port_forwarding: self.enable_upnp_port_forwarding,
            max_pending_incoming_handshake_checks: self.max_pending_incoming_handshake_checks,
        })
    }
}

pub(crate) trait Accept {
    const KIND: ConnectionKind;

    /// `n`: the number of `way` before it was called.
    async fn accept(
        &self,
        way: &Tied,
        n: u64,
    ) -> anyhow::Result<(
        SocketAddr,
        (
            impl AsyncReadVectored + Send + 'static,
            impl AsyncWrite + Unpin + Send + 'static,
        ),
    )>;
}

impl Accept for TcpListener {
    const KIND: ConnectionKind = ConnectionKind::Tcp;
    async fn accept(
        &self,
        way: &Tied,
        n: u64,
    ) -> anyhow::Result<(
        SocketAddr,
        (
            impl AsyncReadVectored + Send + 'static,
            impl AsyncWrite + Send + 'static,
        ),
    )> {
        let (stream, addr) = self.accept().await.context("error accepting TCP")?;
        let (read, write) = split_tcp(stream, way, n);
        Ok((addr, (read, write)))
    }
}

#[cfg(feature = "utp")]
impl Accept for Arc<UtpSocketUdp> {
    const KIND: ConnectionKind = ConnectionKind::Utp;
    async fn accept(
        &self,
        _: &Tied,
        _: u64,
    ) -> anyhow::Result<(
        SocketAddr,
        (
            impl AsyncReadVectored + Send + 'static,
            impl AsyncWrite + Unpin + Send + 'static,
        ),
    )> {
        let stream = self.accept().await.context("error accepting uTP")?;
        let addr = stream.remote_addr();
        let (read, write) = stream.split();
        Ok((addr, (read, write)))
    }
}
