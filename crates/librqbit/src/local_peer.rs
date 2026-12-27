// Added by JaminB, 2026.

//! A peer inside this process: another source of a torrent's pieces, spoken to over a pipe
//! instead of a socket. It takes part in the picking of pieces like any peer, by the times it
//! declares. No stranger hears of it, and it counts in no limit and no number of peers.

use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

/// The address the local peer goes by (per-peer stats, `inflight_holder`). Nothing can be reached
/// at it, and it is refused when a tracker, the DHT or another peer names it.
pub const LOCAL_PEER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 1);

pub(crate) fn is_local_peer(addr: &SocketAddr) -> bool {
    addr.ip() == LOCAL_PEER.ip()
}

/// Pieces asked beyond the one on its way, at most.
const MAX_AHEAD: u32 = 3;

/// With so many pieces that were all its own and failed their check the local peer is left alone.
const MAX_BAD: usize = 3;

/// The local peer of a torrent, for as long as the torrent is known.
#[derive(Default)]
pub(crate) struct LocalPeerSlot {
    /// And how often it was set or taken away, to tell whether a connection is of this one.
    set: RwLock<(u64, Option<Arc<dyn LocalPeer>>)>,
    /// Pieces that failed their check and had chunks of the local peer: it has a bad copy of
    /// them (true: it brought all of it), or may have.
    bad: RwLock<HashMap<ValidPieceIndex, bool>>,
}

impl LocalPeerSlot {
    pub fn set(&self, peer: Option<Arc<dyn LocalPeer>>) {
        let mut g = self.set.write();
        let old = std::mem::replace(&mut g.1, peer);
        g.0 += 1;
        drop(g);
        // Its own code, so under no lock.
        drop(old);
    }

    pub fn get(&self) -> (u64, Option<Arc<dyn LocalPeer>>) {
        self.set.read().clone()
    }

    /// The piece failed its check. `alone`: all of it was the local peer's.
    pub fn failed(&self, piece: ValidPieceIndex, alone: bool) {
        *self.bad.write().entry(piece).or_default() |= alone;
    }

    /// It failed with all of it from one ordinary peer: that one spoiled it before too, if the
    /// local peer was not alone with it then.
    pub fn failed_without(&self, piece: ValidPieceIndex) {
        let mut bad = self.bad.write();
        if bad.get(&piece) == Some(&false) {
            bad.remove(&piece);
        }
    }

    /// It is not asked for anything any more.
    pub fn given_up(&self) -> bool {
        self.bad.read().values().filter(|alone| **alone).count() >= MAX_BAD
    }

    /// It may be asked for the piece.
    pub fn trusted_with(&self, piece: ValidPieceIndex) -> bool {
        !self.given_up() && !self.bad.read().contains_key(&piece)
    }
}

/// See [`crate::ManagedTorrent::set_local_peer`].
pub trait LocalPeer: Send + Sync + 'static {
    /// A new connection: our end of the pipe. The other end speaks the BitTorrent protocol as a
    /// seeder: it reads our handshake, answers with its own (another peer id), its bitfield and
    /// an unchoke. Called again for each reconnect. None: not now, until the local peer is set
    /// again or the torrent needs pieces again.
    fn connect(&self) -> Option<tokio::io::DuplexStream>;

    /// What the path does now, None if unknown (taken as 256 KiB/s). Asked for every request and
    /// under no lock: answer at once.
    fn pace(&self) -> Option<LocalPace>;
}

/// How soon a [`LocalPeer`] brings pieces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalPace {
    pub bytes_per_sec: u64,
    /// From asking for a piece to its first byte.
    pub round_trip: Duration,
}

impl LocalPace {
    pub(crate) const UNKNOWN: Self = Self {
        bytes_per_sec: 256 * 1024,
        round_trip: Duration::ZERO,
    };

    /// A piece's bytes on their way.
    pub(crate) fn each(&self, piece_len: u32) -> Duration {
        Duration::from_secs_f64(f64::from(piece_len) / self.bytes_per_sec.max(1024) as f64)
    }

    /// From asking for a piece to having it.
    pub(crate) fn first(&self, piece_len: u32) -> Duration {
        self.each(piece_len) + self.round_trip
    }

    /// The bytes of all pieces that may be on their way at once.
    pub(crate) fn all_under_way(&self, piece_len: u32) -> Duration {
        self.each(piece_len) * (MAX_AHEAD + 1)
    }

    /// Chunk requests to keep out: one piece, and one chunk of each piece it should fetch next.
    /// The next pieces are asked when one arrives, so as many must be on their way as fit in the
    /// round trip, or the path is idle between pieces.
    pub(crate) fn request_window(&self, piece_len: u32, chunks_per_piece: u32) -> usize {
        let fit = self.round_trip.as_secs_f64() / self.each(piece_len).as_secs_f64().max(1e-6);
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let ahead = (fit.ceil() as u32).clamp(1, MAX_AHEAD);
        chunks_per_piece as usize * ahead as usize + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_covers_the_round_trip() {
        let mib = 1 << 20;
        let w = |bytes_per_sec, ms| {
            LocalPace {
                bytes_per_sec,
                round_trip: Duration::from_millis(ms),
            }
            .request_window(mib, 64)
        };
        assert_eq!(w(20 << 20, 0), 65);
        // 0.5 s a piece: one ahead is enough for 200 ms.
        assert_eq!(w(2 << 20, 200), 65);
        // 0.1 s a piece: two for 200 ms.
        assert_eq!(w(10 << 20, 200), 129);
        assert_eq!(w(100 << 20, 200), 193, "at most three ahead");
        assert_eq!(w(0, 200), 65);
    }

    /// A stranger may have spoiled a shared piece: that bars the piece only.
    #[test]
    fn only_pieces_it_brought_alone_count_against_it() {
        let lengths = librqbit_core::lengths::Lengths::new(16 << 14, 1 << 14).unwrap();
        let p = |i| lengths.validate_piece_index(i).unwrap();
        let slot = LocalPeerSlot::default();
        for i in 0..5 {
            slot.failed(p(i), false);
            assert!(!slot.trusted_with(p(i)));
        }
        slot.failed(p(5), true);
        slot.failed(p(6), true);
        assert!(!slot.given_up() && slot.trusted_with(p(8)) && !slot.trusted_with(p(6)));
        slot.failed(p(7), true);
        assert!(slot.given_up() && !slot.trusted_with(p(8)));
    }

    /// A stranger that then fails it alone had spoiled it. What the local peer brought alone stays
    /// barred.
    #[test]
    fn a_piece_a_stranger_spoils_alone_is_open_again() {
        let lengths = librqbit_core::lengths::Lengths::new(16 << 14, 1 << 14).unwrap();
        let p = |i| lengths.validate_piece_index(i).unwrap();
        let slot = LocalPeerSlot::default();
        slot.failed(p(0), false);
        slot.failed(p(1), true);
        for i in 0..2 {
            slot.failed_without(p(i));
            assert_eq!(slot.trusted_with(p(i)), i == 0);
        }
    }

    /// Replaced, it is dropped under no lock: its own code runs then.
    #[test]
    fn a_replaced_peer_is_dropped_under_no_lock() {
        struct Peer(Arc<LocalPeerSlot>, Arc<std::sync::atomic::AtomicBool>);
        impl LocalPeer for Peer {
            fn connect(&self) -> Option<tokio::io::DuplexStream> {
                None
            }
            fn pace(&self) -> Option<LocalPace> {
                None
            }
        }
        impl Drop for Peer {
            fn drop(&mut self) {
                let free = self.0.set.try_read().is_some();
                self.1.store(free, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let (slot, free) = (Arc::new(LocalPeerSlot::default()), Arc::default());
        slot.set(Some(Arc::new(Peer(slot.clone(), Arc::clone(&free)))));
        slot.set(None);
        assert!(free.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn only_the_reserved_address_is_local() {
        assert!(is_local_peer(&LOCAL_PEER));
        assert!(is_local_peer(&"0.0.0.0:6881".parse().unwrap()));
        for a in ["127.0.0.1:1", "10.0.0.1:1", "[::]:1"] {
            assert!(!is_local_peer(&a.parse().unwrap()), "{a}");
        }
    }
}
