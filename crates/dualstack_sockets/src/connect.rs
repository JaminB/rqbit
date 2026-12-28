// Modified by JaminB, 2026: no connect while the way out is shut.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use socket2::SockRef;

use crate::{Error, bind_device::BindDevice};

#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectOpts<'a> {
    pub source_port: Option<u16>,
    pub bind_device: Option<&'a BindDevice>,
}

pub async fn tcp_connect<'a>(
    addr: SocketAddr,
    opts: ConnectOpts<'a>,
) -> crate::Result<tokio::net::TcpStream> {
    let (sock, bind_addr) = if addr.is_ipv6() {
        (
            tokio::net::TcpSocket::new_v6().map_err(Error::SocketNew)?,
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, opts.source_port.unwrap_or(0))),
        )
    } else {
        (
            tokio::net::TcpSocket::new_v4().map_err(Error::SocketNew)?,
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, opts.source_port.unwrap_or(0))),
        )
    };
    let sref = SockRef::from(&sock);

    let tied = match opts.bind_device {
        Some(bd) => {
            // Before the tie: a change in between is seen by `race`.
            let n = bd.way().any().now()?;
            let tied = bd.tie(&sref, addr.is_ipv6())?;
            if tied.is_mute() {
                return Err(Error::BindDeviceInvalid);
            }
            Some((tied, n))
        }
        None => None,
    };

    if bind_addr.port() > 0 {
        #[cfg(not(windows))]
        sref.set_reuse_port(true).map_err(Error::ReusePort)?;
        sref.set_reuse_address(true).map_err(Error::ReuseAddress)?;
        sref.bind(&bind_addr.into()).map_err(Error::Bind)?;
    }

    let connect = async move { sock.connect(addr).await.map_err(Error::Connect) };
    match tied {
        Some((tied, n)) => tied.race(n, connect).await?,
        None => connect.await,
    }
}
