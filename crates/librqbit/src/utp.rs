// Added by JaminB, 2026: uTP as a feature.

#[cfg(feature = "utp")]
pub use librqbit_utp::{Error, SocketOpts, UtpSocketUdp};

#[cfg(not(feature = "utp"))]
pub use off::{Error, SocketOpts, UtpSocketUdp};

/// In place of `librqbit_utp` where it is not built. None of these can be made, so an option that
/// holds one is `None`, and what is behind it never runs.
#[cfg(not(feature = "utp"))]
mod off {
    use std::net::SocketAddr;
    use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

    #[derive(Debug, thiserror::Error)]
    pub enum Error {}

    #[derive(Debug, Clone)]
    pub enum SocketOpts {}

    #[derive(Debug)]
    pub enum UtpSocketUdp {}

    pub enum UtpStream {}

    impl UtpSocketUdp {
        pub async fn connect(&self, _: SocketAddr) -> Result<UtpStream, Error> {
            match *self {}
        }
    }

    impl UtpStream {
        pub fn split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
            match self {}
        }
    }
}
