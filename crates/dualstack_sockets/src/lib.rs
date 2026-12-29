// Modified by JaminB, 2026: the way out.

#[cfg(test)]
mod tests;

mod adapter;
mod bind_device;
mod connect;
mod cut;
mod error;
mod multicast;
mod resolve;
mod traits;
mod way_out;
pub use error::{Error, Result};

use crate::socket::MaybeDualstackSocket;

pub mod addr;
pub mod socket;

pub type TcpListener = MaybeDualstackSocket<tokio::net::TcpListener>;
pub type UdpSocket = MaybeDualstackSocket<tokio::net::UdpSocket>;
pub use bind_device::BindDevice;
pub use connect::{ConnectOpts, tcp_connect};
pub use cut::{CutWriteHalf, split_tcp};
pub use multicast::{MulticastOpts, MulticastUdpSocket};
pub use resolve::{Resolve, Resolver, lookup, lookup_with_port};
pub use socket::BindOpts;
pub use traits::PollSendToVectored;
pub use way_out::{Tie, Tied, WayOut};

#[cfg(feature = "axum")]
pub use socket::axum::WrappedSocketAddr;
