// Modified by JaminB, 2026: no connect while the way out is shut, nor by another adapter.

use std::{
    future::poll_fn,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::pin,
    task::Poll,
};

use socket2::SockRef;

use crate::{Error, Tie, WayOut, adapter, addr::TryToV4, bind_device::BindDevice};

#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectOpts<'a> {
    pub source_port: Option<u16>,
    pub bind_device: Option<&'a BindDevice>,
}

pub async fn tcp_connect<'a>(
    addr: SocketAddr,
    opts: ConnectOpts<'a>,
) -> crate::Result<tokio::net::TcpStream> {
    // The number before the tie: a change in between is seen by `hold_at` and `race`.
    let way = match opts.bind_device {
        Some(bd) => Some((bd.way(), bd.way().any().now()?)),
        None => None,
    };
    let tie = way.map(|(way, _)| way.tie());
    let held = match &tie {
        Some(Tie::Device { name, v4, .. }) => Some((name, *v4)),
        _ => None,
    };
    let addr = match held {
        Some(_) => addr.try_to_ipv4(),
        None => addr,
    };

    let (sock, bind_addr) = if addr.is_ipv6() {
        if held.is_some() {
            return Err(Error::NoV6);
        }
        (
            tokio::net::TcpSocket::new_v6().map_err(Error::SocketNew)?,
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, opts.source_port.unwrap_or(0))),
        )
    } else {
        let ip = held.map_or(Ipv4Addr::UNSPECIFIED, |(_, v4)| v4);
        (
            tokio::net::TcpSocket::new_v4().map_err(Error::SocketNew)?,
            SocketAddr::from((ip, opts.source_port.unwrap_or(0))),
        )
    };
    let sref = SockRef::from(&sock);

    if let Some((name, _)) = held {
        adapter::tie_to(&sref, name, false)?;
    } else if let Some(bd) = opts.bind_device {
        bd.tie_named(&sref, addr.is_ipv6())?;
    }

    if bind_addr.port() > 0 {
        #[cfg(not(windows))]
        sref.set_reuse_port(true).map_err(Error::ReusePort)?;
        sref.set_reuse_address(true).map_err(Error::ReuseAddress)?;
    }
    if bind_addr.port() > 0 || held.is_some() {
        sref.bind(&bind_addr.into()).map_err(Error::Bind)?;
    }

    let mut connect = pin!(async move { sock.connect(addr).await.map_err(Error::Connect) });
    let Some((way, n)) = way else {
        return connect.await;
    };
    let tied = way.any();
    // The system is asked to connect in the first poll. Once `set_shut` has returned, no connect begins.
    let first = poll_fn(|cx| Poll::Ready(tied.hold_at(n).map(|_held| connect.as_mut().poll(cx))));
    let connected = match first.await? {
        Poll::Ready(connected) => connected,
        Poll::Pending => tied.race(n, connect).await?,
    }?;
    if let Some((_, v4)) = held {
        refuse_aside(way, v4, connected.local_addr().map_err(Error::LocalAddr)?)?;
    }
    Ok(connected)
}

/// A VPN program or a firewall can turn a connection round, whatever it was bound to.
pub(crate) fn refuse_aside(way: &WayOut, v4: Ipv4Addr, local: SocketAddr) -> crate::Result<()> {
    if local.ip() == v4 {
        return Ok(());
    }
    way.count_aside();
    Err(Error::Aside)
}
