// Modified by JaminB, 2026: each socket is held to its tie and remembers it, sends nothing while the way out is shut, and
// a UDP socket is made again at a new tie.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::Poll,
    time::Duration,
};

use dontfrag::UdpSocketExt;
use socket2::{Domain, SockRef, Socket};
use tracing::{debug, trace, warn};

use crate::{
    Error, Tie,
    adapter::Adapter,
    addr::{ToV6Mapped, TryToV4},
    bind_device::BindDevice,
    way_out::{Made, State, Tied},
};

#[derive(Clone, Copy, Debug)]
pub enum SocketAddrKind {
    V4(SocketAddrV4),
    V6 {
        addr: SocketAddrV6,
        is_dualstack: bool,
    },
}

impl SocketAddrKind {
    fn is_v6(&self) -> bool {
        matches!(self, SocketAddrKind::V6 { .. })
    }

    fn as_socketaddr(&self) -> SocketAddr {
        match *self {
            SocketAddrKind::V4(addr) => SocketAddr::V4(addr),
            SocketAddrKind::V6 { addr, .. } => SocketAddr::V6(addr),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct BindOpts<'a> {
    pub request_dualstack: bool,
    pub reuseport: bool,
    pub device: Option<&'a BindDevice>,
}

impl Default for BindOpts<'_> {
    fn default() -> Self {
        Self {
            request_dualstack: true,
            reuseport: false,
            device: None,
        }
    }
}

/// How long a socket held to an adapter waits after a failed receive, if the way out does not change before.
const RECEIVE_AGAIN: Duration = Duration::from_secs(5);

// Windows fails `recv_from` with these for a single datagram, and the socket goes on: WSAEMSGSIZE, WSAENETRESET and
// WSAECONNRESET.
fn is_datagram_error(e: &std::io::Error) -> bool {
    cfg!(windows) && matches!(e.raw_os_error(), Some(10040 | 10052 | 10054))
}

pub struct MaybeDualstackSocket<S> {
    socket: S,
    addr_kind: SocketAddrKind,
    /// None: made without a way out, so nothing is asked.
    pub(crate) tied: Option<Tied>,
    again: Option<Again<S>>,
}

/// How to make a UDP socket for the next tie. The first one stays, since `socket()` lends it out: it sends nothing under
/// another tie and is not listened to.
struct Again<S> {
    addr: SocketAddr,
    request_dualstack: bool,
    reuseport: bool,
    device: BindDevice,
    way: Tied,
    /// If it is not the first. Its lock is never asked for while the way out is held.
    newest: RwLock<Option<Arc<MaybeDualstackSocket<S>>>>,
    made: Arc<Made>,
    /// The newest has another port than `addr`, and the receive loop has not tried again yet.
    lost_port: AtomicBool,
}

impl<S> MaybeDualstackSocket<S> {
    /// The one it was made with. What a UDP socket sends and receives after a new tie goes by another one. Of the options
    /// set here it takes over the size of the receive buffer alone.
    pub fn socket(&self) -> &S {
        &self.socket
    }

    /// The way out as this socket sees it. What is sent past the wrapper, by `socket()`, does not ask it.
    pub fn tied(&self) -> Tied {
        if let Some(again) = &self.again {
            return again.device.way().following(again.made.clone());
        }
        self.tied.clone().unwrap_or_default()
    }

    /// While the answer is held, nobody can shut the way.
    pub(crate) fn hold(&self) -> std::io::Result<Option<tokio::sync::watch::Ref<'_, State>>> {
        self.tied
            .as_ref()
            .map(|tied| tied.hold().map_err(std::io::Error::other))
            .transpose()
    }

    fn adapter(&self) -> Option<&Adapter> {
        self.tied.as_ref()?.adapter.as_deref()
    }

    pub fn bind_addr(&self) -> SocketAddr {
        self.addr_kind.as_socketaddr()
    }

    pub fn is_dualstack(&self) -> bool {
        matches!(
            self.addr_kind,
            SocketAddrKind::V6 {
                is_dualstack: true,
                ..
            }
        )
    }

    pub(crate) fn convert_addr_for_send(&self, addr: SocketAddr) -> std::io::Result<SocketAddr> {
        if self.is_dualstack() {
            return Ok(SocketAddr::V6(addr.to_ipv6_mapped()));
        }
        if self.adapter().is_some() {
            let addr = addr.try_to_ipv4();
            if addr.is_ipv6() {
                return Err(std::io::Error::other(Error::NoV6));
            }
            return Ok(addr);
        }
        Ok(addr)
    }

    /// What the system answered to a send.
    pub(crate) fn sent(&self, r: std::io::Result<usize>) -> std::io::Result<usize> {
        if let Err(e) = &r
            && e.kind() != std::io::ErrorKind::WouldBlock
        {
            self.look_at_adapter();
        }
        r
    }

    /// After an error. Never while the way out is held: it is told.
    fn look_at_adapter(&self) {
        if let Some(tied) = &self.tied
            && tied.adapter.as_ref().is_some_and(|a| a.look())
        {
            tied.count_gone();
        }
    }
}

impl MaybeDualstackSocket<Socket> {
    /// Held to an adapter, only the port of `addr` counts. A socket that cannot be held, or not yet, is mute; so that
    /// nobody reaches it by another adapter either, it is bound to loopback.
    fn bind(addr: SocketAddr, opts: BindOpts, is_udp: bool) -> crate::Result<Self> {
        let tie = opts.device.map(|device| device.way().tie());
        Self::bind_as(addr, opts, is_udp, tie)
    }

    fn bind_as(
        addr: SocketAddr,
        opts: BindOpts,
        is_udp: bool,
        tie: Option<Tie>,
    ) -> crate::Result<Self> {
        let Some(tie) = tie else {
            return Self::bind_tied(addr, opts, is_udp, None);
        };
        let held_at = match &tie {
            Tie::None => Some(addr),
            Tie::Pending => None,
            Tie::Device { v4, .. } => Some((*v4, addr.port()).into()),
        };
        if let Some(at) = held_at {
            let is_device = tie != Tie::None;
            match Self::bind_tied(at, opts, is_udp, Some(tie)) {
                Err(e) if is_device && e.is_of_adapter() => {
                    warn!("a socket could not be held to its adapter, so it sends nothing: {e:#}");
                    if let Some(device) = opts.device {
                        device.way().count_not_held();
                    }
                }
                r => return r,
            }
        }
        let loopback = (Ipv4Addr::LOCALHOST, addr.port()).into();
        Self::bind_tied(loopback, opts, is_udp, Some(Tie::Pending))
    }

    fn bind_tied(
        addr: SocketAddr,
        opts: BindOpts,
        is_udp: bool,
        tie: Option<Tie>,
    ) -> crate::Result<Self> {
        let socket = Socket::new(
            if addr.is_ipv6() {
                Domain::IPV6
            } else {
                Domain::IPV4
            },
            if is_udp {
                socket2::Type::DGRAM
            } else {
                socket2::Type::STREAM
            },
            Some(if is_udp {
                socket2::Protocol::UDP
            } else {
                socket2::Protocol::TCP
            }),
        )
        .map_err(Error::SocketNew)?;

        let mut set_dualstack = false;

        let addr_kind = match (opts.request_dualstack, addr) {
            (request_dualstack, SocketAddr::V6(addr))
                if *addr.ip() == IpAddr::V6(Ipv6Addr::UNSPECIFIED) =>
            {
                let value = !request_dualstack;
                trace!(?addr, only_v6 = value, "setting only_v6");
                socket
                    .set_only_v6(value)
                    .map_err(|e| Error::OnlyV6 { value, source: e })?;
                #[cfg(not(windows))] // socket.only_v6() panics on windows somehow
                trace!(?addr, only_v6=?socket.only_v6());
                set_dualstack = true;
                SocketAddrKind::V6 {
                    addr,
                    is_dualstack: request_dualstack,
                }
            }
            (_, SocketAddr::V6(addr)) => SocketAddrKind::V6 {
                addr,
                is_dualstack: false,
            },
            (_, SocketAddr::V4(addr)) => SocketAddrKind::V4(addr),
        };

        if !set_dualstack {
            debug!(
                ?addr,
                "ignored dualstack request as it only applies to [::] address"
            );
        }

        #[cfg(not(windows))]
        {
            socket
                .set_reuse_address(true)
                .map_err(Error::ReuseAddress)?;
        }

        #[cfg(windows)]
        if opts.reuseport || !is_udp {
            socket
                .set_reuse_address(true)
                .map_err(Error::ReuseAddress)?;
        }

        #[cfg(not(windows))]
        if opts.reuseport {
            socket.set_reuse_port(true).map_err(Error::ReusePort)?;
            debug!(reuse_port=?socket.reuse_port());
            debug!(reuse_addr=?socket.reuse_address());
        }

        let mut tied = None;
        if let Some(device) = opts.device {
            device.tie_named(&socket, addr_kind.is_v6())?;
            tied = tie.map(|tie| device.way().tied_as(tie));
        }
        if let Some(tied) = &mut tied {
            tied.hold_to_adapter(&socket, addr_kind.is_v6())?;
        }

        socket.bind(&addr.into()).map_err(|e| {
            trace!(?addr, "error binding: {e:#}");
            Error::Bind(e)
        })?;

        let local_addr: SocketAddr = socket
            .local_addr()
            .map_err(Error::LocalAddr)?
            .as_socket()
            .ok_or(Error::AsSocket)?;

        let addr_kind = match (addr_kind, local_addr) {
            (SocketAddrKind::V4(..), SocketAddr::V4(received)) => SocketAddrKind::V4(received),
            (SocketAddrKind::V6 { is_dualstack, .. }, SocketAddr::V6(received)) => {
                SocketAddrKind::V6 {
                    addr: received,
                    is_dualstack,
                }
            }
            _ => {
                tracing::debug!(?local_addr, bind_addr=?addr, "mismatch between local_addr() and requested bind_addr");
                return Err(Error::LocalBindAddrMismatch);
            }
        };

        socket
            .set_nonblocking(true)
            .map_err(Error::SetNonblocking)?;

        Ok(Self {
            socket,
            addr_kind,
            tied,
            again: None,
        })
    }
}

#[cfg(target_os = "linux")]
impl TryFrom<std::os::fd::OwnedFd> for MaybeDualstackSocket<tokio::net::TcpListener> {
    type Error = crate::Error;
    /// Convert an owned file-descriptor to a tokio TCP Listener.
    ///
    /// If the passed file descriptor is not a TCP listener, the file descriptor will be closed and
    /// this function will return an error.
    fn try_from(fd: std::os::fd::OwnedFd) -> Result<Self, Self::Error> {
        use std::io;
        let sock = Socket::from(fd);
        match sock.protocol().map_err(Error::SocketFromFd)? {
            Some(socket2::Protocol::TCP) => {}
            Some(proto) => {
                return Err(Error::SocketFromFd(io::Error::other(format!(
                    "expected a TCP socket, got a {proto:?} socket"
                ))));
            }
            None => {
                return Err(Error::SocketFromFd(io::Error::other(
                    "socket has no protocol",
                )));
            }
        };

        if !sock.is_listener().map_err(Error::SocketFromFd)? {
            return Err(Error::SocketFromFd(io::Error::other(
                "expected a listening TCP socket",
            )));
        }

        let addr_kind = match sock
            .local_addr()
            .map_err(Error::LocalAddr)?
            .as_socket()
            .ok_or(Error::AsSocket)?
        {
            SocketAddr::V4(addr) => SocketAddrKind::V4(addr),
            SocketAddr::V6(addr) => SocketAddrKind::V6 {
                addr,
                is_dualstack: addr.ip().is_unspecified()
                    && !sock.only_v6().map_err(Error::SocketFromFd)?,
            },
        };

        sock.set_nonblocking(true).map_err(Error::SetNonblocking)?;

        Ok(Self {
            addr_kind,
            tied: None,
            again: None,
            socket: tokio::net::TcpListener::from_std(std::net::TcpListener::from(sock))
                .map_err(Error::TokioFromStd)?,
        })
    }
}

impl MaybeDualstackSocket<tokio::net::TcpListener> {
    pub fn bind_tcp(addr: SocketAddr, opts: BindOpts) -> crate::Result<Self> {
        let sock = MaybeDualstackSocket::bind(addr, opts, false)?;

        debug!(addr=?sock.bind_addr(), requested_addr=?addr, dualstack = sock.is_dualstack(), "listening on TCP");
        sock.socket().listen(1024).map_err(Error::Listen)?;

        Ok(Self {
            socket: tokio::net::TcpListener::from_std(std::net::TcpListener::from(sock.socket))
                .map_err(Error::TokioFromStd)?,
            addr_kind: sock.addr_kind,
            tied: sock.tied,
            again: None,
        })
    }

    pub async fn accept(&self) -> std::io::Result<(tokio::net::TcpStream, SocketAddr)> {
        let (s, addr) = self.socket.accept().await?;
        Ok((s, addr.try_to_ipv4()))
    }
}

#[cfg(feature = "axum")]
pub mod axum {
    use std::net::SocketAddr;

    use crate::socket::MaybeDualstackSocket;

    #[derive(Clone, Copy)]
    pub struct WrappedSocketAddr(pub SocketAddr);
    impl core::fmt::Debug for WrappedSocketAddr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{:?}", self.0)
        }
    }
    impl From<SocketAddr> for WrappedSocketAddr {
        fn from(value: SocketAddr) -> Self {
            Self(value)
        }
    }
    impl From<WrappedSocketAddr> for SocketAddr {
        fn from(value: WrappedSocketAddr) -> Self {
            value.0
        }
    }

    impl axum::serve::Listener for MaybeDualstackSocket<tokio::net::TcpListener> {
        type Io = tokio::net::TcpStream;

        type Addr = WrappedSocketAddr;

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            use backon::{ExponentialBuilder, Retryable};
            let (l, a) = (|| MaybeDualstackSocket::accept(self))
                .retry(
                    ExponentialBuilder::new()
                        .without_max_times()
                        .with_max_delay(std::time::Duration::from_secs(5)),
                )
                .notify(|e, retry_in| tracing::trace!(?retry_in, "error accepting: {e:#}"))
                .await
                .unwrap();
            (l, a.into())
        }

        fn local_addr(&self) -> tokio::io::Result<Self::Addr> {
            Ok(self.bind_addr().into())
        }
    }

    impl
        axum::extract::connect_info::Connected<
            axum::serve::IncomingStream<'_, MaybeDualstackSocket<tokio::net::TcpListener>>,
        > for WrappedSocketAddr
    {
        fn connect_info(
            stream: axum::serve::IncomingStream<'_, MaybeDualstackSocket<tokio::net::TcpListener>>,
        ) -> Self {
            *stream.remote_addr()
        }
    }
}

impl MaybeDualstackSocket<tokio::net::UdpSocket> {
    /// Under a way out it follows the tie: at a new one the next send or receive goes by a new socket, at the same port if
    /// that is free and `addr` names one.
    pub fn bind_udp(addr: SocketAddr, opts: BindOpts) -> crate::Result<Self> {
        let Some(device) = opts.device else {
            return Self::bind_udp_as(addr, opts, None);
        };
        let (number, tie) = device.way().number_and_tie();
        let mut sock = Self::bind_udp_as(addr, opts, Some(tie))?;
        let made = Made::new(number, sock.tied.clone().unwrap_or_default());
        sock.again = Some(Again {
            addr,
            request_dualstack: opts.request_dualstack,
            reuseport: opts.reuseport,
            device: device.clone(),
            way: device.way().any(),
            newest: RwLock::new(None),
            made: Arc::new(made),
            lost_port: AtomicBool::new(false),
        });
        Ok(sock)
    }

    /// For the tie of now only.
    pub(crate) fn bind_udp_once(addr: SocketAddr, opts: BindOpts) -> crate::Result<Self> {
        let tie = opts.device.map(|device| device.way().tie());
        Self::bind_udp_as(addr, opts, tie)
    }

    fn bind_udp_as(addr: SocketAddr, opts: BindOpts, tie: Option<Tie>) -> crate::Result<Self> {
        let sock = MaybeDualstackSocket::bind_as(addr, opts, true, tie)?;

        debug!(addr=?sock.bind_addr(), requested_addr=?addr, dualstack = sock.is_dualstack(), "listening on UDP");

        let sock = Self {
            socket: tokio::net::UdpSocket::from_std(std::net::UdpSocket::from(sock.socket))
                .map_err(Error::TokioFromStd)?,
            addr_kind: sock.addr_kind,
            tied: sock.tied,
            again: None,
        };
        if opts.device.is_some_and(BindDevice::must_not_fragment) {
            let set = match sock.bind_addr() {
                SocketAddr::V4(_) => sock.socket.set_dontfrag_v4(true),
                SocketAddr::V6(_) => sock.socket.set_dontfrag_v6(true),
            };
            if let Err(e) = set {
                debug!("error setting don't fragment: {e:#}");
            }
        }
        Ok(sock)
    }

    /// The socket for the tie of now, if it is not this one. Made here at most once for each number of the way out.
    pub(crate) fn newest(&self) -> Option<Arc<Self>> {
        let again = self.again.as_ref()?;
        let way = again.device.way();
        if again.made.number() == way.number() {
            let newest = again.newest.read();
            return newest.unwrap_or_else(PoisonError::into_inner).clone();
        }
        let mut newest = again.newest.write().unwrap_or_else(PoisonError::into_inner);
        let (number, tie) = way.number_and_tie();
        // Another thread may have been here before.
        if again.made.number() != number {
            let is_held = |sock: &Self| sock.tied.as_ref().is_some_and(|t| t.is_held_as(&tie));
            if is_held(self) {
                *newest = None;
            } else if tie != Tie::Pending && !newest.as_deref().is_some_and(is_held) {
                // The old one may be all that holds the port.
                *newest = None;
                match self.make_again(again, &tie) {
                    Ok(sock) => *newest = Some(Arc::new(sock)),
                    Err(e) => {
                        warn!("no socket for a new tie, so nothing is sent: {e:#}");
                        way.count_not_held();
                    }
                }
            }
            let sock = newest.as_deref().unwrap_or(self);
            again
                .made
                .set(number, sock.tied.clone().unwrap_or_default());
        }
        newest.clone()
    }

    fn make_again(&self, again: &Again<tokio::net::UdpSocket>, tie: &Tie) -> crate::Result<Self> {
        let made = self.make_at(again.addr.port(), again, tie);
        // The first one has the port, or the last one while somebody still uses it, or another program.
        let is_lost = matches!(made, Err(Error::Bind(_))) && again.addr.port() != 0;
        again.lost_port.store(is_lost, Relaxed);
        if is_lost {
            return self.make_at(0, again, tie);
        }
        made
    }

    fn make_at(
        &self,
        port: u16,
        again: &Again<tokio::net::UdpSocket>,
        tie: &Tie,
    ) -> crate::Result<Self> {
        let opts = BindOpts {
            request_dualstack: again.request_dualstack,
            reuseport: again.reuseport,
            device: Some(&again.device),
        };
        let addr = SocketAddr::new(again.addr.ip(), port);
        let sock = Self::bind_udp_as(addr, opts, Some(tie.clone()))?;
        // uTP makes it larger. Linux says twice what was asked for.
        let twice = if cfg!(any(target_os = "linux", target_os = "android")) {
            2
        } else {
            1
        };
        let size = SockRef::from(&self.socket).recv_buffer_size();
        if let Err(e) =
            size.and_then(|size| SockRef::from(&sock.socket).set_recv_buffer_size(size / twice))
        {
            debug!("error setting the receive buffer again: {e:#}");
        }
        Ok(sock)
    }

    /// Once for each new socket, by the receive loop: it was the last to let go of the old one.
    fn retake_port(&self) -> Option<Arc<Self>> {
        let again = self.again.as_ref()?;
        if !again.lost_port.swap(false, Relaxed) {
            return None;
        }
        let mut newest = again.newest.write().unwrap_or_else(PoisonError::into_inner);
        let (number, tie) = again.device.way().number_and_tie();
        if again.made.number() != number {
            return None;
        }
        let sock = self.make_at(again.addr.port(), again, &tie).ok()?;
        let tied = sock.tied.clone().filter(|t| t.is_held_as(&tie))?;
        again.made.set(number, tied);
        *newest = Some(Arc::new(sock));
        newest.clone()
    }

    pub async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        let (size, addr) = match &self.again {
            Some(again) => self.recv_by_newest(&again.way, buf).await?,
            None => self.socket.recv_from(buf).await?,
        };
        Ok((size, addr.try_to_ipv4()))
    }

    async fn recv_by_newest(
        &self,
        way: &Tied,
        buf: &mut [u8],
    ) -> std::io::Result<(usize, SocketAddr)> {
        loop {
            // Before the socket is chosen: a change since then ends the wait on it.
            let n = way.number();
            let newest = self.newest();
            let newest = self.retake_port().or(newest);
            let sock = newest.as_deref().unwrap_or(self);
            match (
                way.race(n, sock.socket.recv_from(buf)).await,
                sock.adapter(),
            ) {
                (Err(_), _) => {}
                // That of an adapter that is off or gone lasts. The caller would end, or go round and round.
                (Ok(Err(e)), Some(_)) if !is_datagram_error(&e) => {
                    debug!("error receiving: {e:#}");
                    sock.look_at_adapter();
                    let change = way.race(n, std::future::pending::<()>());
                    let _ = tokio::time::timeout(RECEIVE_AGAIN, change).await;
                }
                (Ok(r), _) => return r,
            }
        }
    }

    pub async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        if self.tied.is_none() {
            let target = self.convert_addr_for_send(target)?;
            return self.socket.send_to(buf, target).await;
        }
        loop {
            let newest = self.newest();
            let sock = newest.as_deref().unwrap_or(self);
            let target = sock.convert_addr_for_send(target)?;
            let sent = {
                let _open = sock.hold()?;
                sock.socket.try_send_to(buf, target)
            };
            match sent {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    sock.socket.writable().await?
                }
                sent => return sock.sent(sent),
            }
        }
    }

    pub fn poll_send_to(
        &self,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<std::io::Result<usize>> {
        self.poll_send_by_newest(target, |sock, target| sock.poll_send_to(cx, buf, target))
    }

    pub(crate) fn poll_send_by_newest(
        &self,
        target: SocketAddr,
        send: impl FnOnce(&tokio::net::UdpSocket, SocketAddr) -> Poll<std::io::Result<usize>>,
    ) -> Poll<std::io::Result<usize>> {
        let newest = self.newest();
        let sock = newest.as_deref().unwrap_or(self);
        let target = sock.convert_addr_for_send(target)?;
        let sent = {
            let _open = sock.hold()?;
            send(&sock.socket, target)
        };
        sent.map(|r| sock.sent(r))
    }
}
