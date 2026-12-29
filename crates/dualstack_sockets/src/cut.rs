// Added by JaminB, 2026: the end of a TCP connection at a change of the way out.

use std::{
    io::{IoSlice, Result},
    mem::ManuallyDrop,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use socket2::SockRef;
use tokio::{
    io::AsyncWrite,
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::Tied;

/// The writing half of a connection made while the way out had the number `n`. Dropped under another number, it throws
/// away what the system has not sent yet, which that would else go on sending for minutes, by whatever adapter.
pub struct CutWriteHalf {
    half: ManuallyDrop<OwnedWriteHalf>,
    way: Tied,
    n: u64,
}

/// See `CutWriteHalf`.
pub fn split_tcp(stream: TcpStream, way: &Tied, n: u64) -> (OwnedReadHalf, CutWriteHalf) {
    let (read, half) = stream.into_split();
    let (half, way) = (ManuallyDrop::new(half), way.clone());
    (read, CutWriteHalf { half, way, n })
}

impl Drop for CutWriteHalf {
    fn drop(&mut self) {
        // Safety: `half` is not used again.
        let half = unsafe { ManuallyDrop::take(&mut self.half) };
        if self.way.number() != self.n {
            let tcp: &TcpStream = half.as_ref();
            let _ = SockRef::from(tcp).set_linger(Some(Duration::ZERO));
            // Dropped, it would first end the connection in the orderly way, and Windows then sends the rest.
            half.forget();
        }
    }
}

impl AsyncWrite for CutWriteHalf {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<Result<usize>> {
        Pin::new(&mut *self.half).poll_write(cx, b)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<Result<usize>> {
        Pin::new(&mut *self.half).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.half.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut *self.half).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut *self.half).poll_shutdown(cx)
    }
}
