// Added by JaminB, 2026: tests of peers that send whole pieces.
use super::*;
use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
use librqbit_core::lengths::Lengths;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

const CHUNK: u32 = 16384;
const N: u32 = 64;
const LENDER: PeerHandle = crate::LOCAL_PEER;
const MS: Duration = Duration::from_millis(1);

fn peer(id: u8) -> PeerHandle {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
}

fn tracker(pieces: u32) -> (PieceTracker, FileInfos) {
    let len = u64::from(CHUNK * N) * u64::from(pieces);
    let lengths = Lengths::new(len, CHUNK * N).unwrap();
    let bf = || BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());
    let mut selected = bf();
    for i in 0..pieces as usize {
        selected.set(i, true);
    }
    let fi = vec![crate::file_info::FileInfo {
        relative_filename: "test.dat".into(),
        offset_in_torrent: 0,
        len,
        piece_range: 0..pieces,
        attrs: Default::default(),
    }];
    let ct = ChunkTracker::new(bf().into_dyn(), selected, lengths, &fi).unwrap();
    (PieceTracker::new(ct), fi)
}

fn p(t: &PieceTracker, i: u32) -> ValidPieceIndex {
    t.chunks().get_lengths().validate_piece_index(i).unwrap()
}

/// The stream's next pieces are 0, 1, 2...
fn acq(
    t: &mut PieceTracker,
    fi: &FileInfos,
    who: PeerHandle,
    waited: &[u32],
    avg: Option<Duration>,
) -> AcquireResult {
    let fp: FilePriorities = (0..fi.len()).collect();
    let all = t.chunks().get_lengths().total_pieces().min(8);
    let next: Vec<_> = (0..all).map(|i| p(t, i)).collect();
    let waited: Vec<_> = waited.iter().map(|i| p(t, *i)).collect();
    t.acquire_piece(AcquireRequest {
        peer: who,
        peer_avg_time: avg,
        priority_pieces: next.into_iter(),
        waited_pieces: &waited,
        file_priorities: &fp,
        file_infos: fi,
        peer_has_piece: |_| true,
        can_steal: |_| true,
    })
}

/// `who` asks every chunk of the piece it may; how many.
fn ask(t: &mut PieceTracker, piece: u32, who: PeerHandle) -> usize {
    let piece = p(t, piece);
    (0..N)
        .filter(|&c| t.request_chunk(piece, c, who, false, true) == WantChunk::Request)
        .count()
}

fn bring(t: &mut PieceTracker, piece: u32, chunks: std::ops::Range<u32>, who: PeerHandle) {
    let data = vec![0u8; CHUNK as usize];
    for c in chunks {
        t.mark_chunk_downloaded(&Piece::from_data(piece, c * CHUNK, &data[..]), who);
    }
}

/// Time passes.
fn pass(t: &mut PieceTracker, d: Duration) {
    let back = |e: &mut Option<Expected>| {
        if let Some(e) = e {
            e.eta -= d;
            e.due -= d;
        }
    };
    for i in t.inflight.values_mut() {
        i.started -= d;
        i.in_flight_since -= d;
        i.owner_last_chunk_at -= d;
        i.owner_pace_base.0 -= d;
        i.owner_since -= d;
        back(&mut i.expected);
        for c in &mut i.contributors {
            c.last_chunk_at -= d;
            c.delivered_at -= d;
            c.pace_base.0 -= d;
            c.joined -= d;
            back(&mut c.expected);
        }
    }
    for w in t.whole.values_mut() {
        if let Some(r) = &mut w.rest_until {
            *r -= d;
        }
    }
    t.strangers.since -= d;
}

fn owns(t: &PieceTracker, piece: u32) -> Option<PeerHandle> {
    t.get_inflight(p(t, piece)).map(|i| i.peer)
}

/// 1 MiB pieces at 20 MiB/s.
fn fast(t: &mut PieceTracker) {
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
}

/// 1 MiB pieces at 16 s each.
fn slow(t: &mut PieceTracker) {
    t.declare_whole(LENDER, 16_000 * MS, 16_000 * MS);
}

/// A slow stranger owns piece 0 and brings 100 KiB/s; it is not waited on. The lender leaves it
/// alone while there is anything to reserve, however slow the stranger is.
#[test]
fn a_lender_reserves_before_it_takes_over() {
    let (mut t, fi) = tracker(4);
    fast(&mut t);
    assert!(
        matches!(acq(&mut t, &fi, peer(1), &[], None), AcquireResult::Reserved(x) if x.get() == 0)
    );
    ask(&mut t, 0, peer(1));
    pass(&mut t, 640 * MS);
    bring(&mut t, 0, 0..4, peer(1));
    for want in 1..4 {
        let r = acq(&mut t, &fi, LENDER, &[], Some(50 * MS));
        assert!(
            matches!(r, AcquireResult::Reserved(x) if x.get() == want),
            "{r:?}"
        );
    }
    // Nothing left: now it takes the piece over, and fetches all of it.
    let r = acq(&mut t, &fi, LENDER, &[], Some(50 * MS));
    assert!(
        matches!(r, AcquireResult::Stolen { piece, from_peer } if piece.get() == 0 && from_peer == peer(1)),
        "{r:?}"
    );
    assert_eq!(ask(&mut t, 0, LENDER), N as usize);
}

/// The same stranger holds the piece the reader waits on, and plenty is left to reserve: the
/// lender helps with it at once.
#[test]
fn a_waited_piece_of_a_slow_stranger_goes_first() {
    let (mut t, fi) = tracker(64);
    fast(&mut t);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 640 * MS);
    bring(&mut t, 0, 0..4, peer(1));
    let r = acq(&mut t, &fi, LENDER, &[0], Some(50 * MS));
    assert!(
        matches!(r, AcquireResult::Helping(x) if x.get() == 0),
        "{r:?}"
    );
}

/// Also when the piece takes no helpers (a hash failed): then it takes the piece over.
#[test]
fn a_waited_piece_that_takes_no_helpers_is_taken_over() {
    let (mut t, fi) = tracker(64);
    fast(&mut t);
    acq(&mut t, &fi, peer(1), &[], None);
    let p0 = p(&t, 0);
    t.no_share.insert(p0);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 640 * MS);
    bring(&mut t, 0, 0..4, peer(1));
    let r = acq(&mut t, &fi, LENDER, &[0], Some(50 * MS));
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
}

/// But not where the stranger is done sooner.
#[test]
fn a_waited_piece_nearly_here_is_left_alone() {
    let (mut t, fi) = tracker(64);
    t.declare_whole(LENDER, 2_000 * MS, 2_000 * MS);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 6_000 * MS);
    bring(&mut t, 0, 0..60, peer(1)); // 0.1 s a chunk: 0.4 s to go
    let r = acq(&mut t, &fi, LENDER, &[0], Some(2_000 * MS));
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 1),
        "{r:?}"
    );
}

/// Nothing left to reserve and nobody waits: a piece 90 % here stays with its stranger.
#[test]
fn a_piece_nearly_here_is_not_taken_over() {
    let (mut t, fi) = tracker(1);
    fast(&mut t);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 9_000 * MS);
    bring(&mut t, 0, 0..58, peer(1));
    let r = acq(&mut t, &fi, LENDER, &[], Some(50 * MS));
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    // Its stranger stops: now it is.
    pass(&mut t, 4_000 * MS);
    let r = acq(&mut t, &fi, LENDER, &[], Some(50 * MS));
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
}

/// The lender is silent while it fetches. Strangers neither help with its waited piece nor take
/// it over before it would have it; then they do at once.
#[test]
fn a_silent_lender_keeps_its_piece_until_it_is_due() {
    let (mut t, fi) = tracker(1);
    t.declare_whole(LENDER, 4_000 * MS, 4_000 * MS);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 3_500 * MS); // past HELPER_IDLE; 0.5 s to go
    for avg in [None, Some(1_000 * MS)] {
        let r = acq(&mut t, &fi, peer(1), &[0], avg);
        assert!(matches!(r, AcquireResult::NoneAvailable), "{avg:?} {r:?}");
    }
    pass(&mut t, 3_000 * MS); // past 1.5 times its time
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
}

/// Strangers that are faster help at once, with chunks of their own each.
#[test]
fn faster_strangers_share_out_a_slow_lenders_waited_piece() {
    let (mut t, fi) = tracker(1);
    slow(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    assert_eq!(ask(&mut t, 0, LENDER), N as usize);
    let r = acq(&mut t, &fi, peer(1), &[0], Some(1_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    let p0 = p(&t, 0);
    for c in 0..32 {
        assert_eq!(
            t.request_chunk(p0, c, peer(1), false, true),
            WantChunk::Request
        );
    }
    let r = acq(&mut t, &fi, peer(2), &[0], Some(1_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    assert_eq!(
        ask(&mut t, 0, peer(2)),
        32,
        "only what the first did not ask"
    );
}

/// A piece asked behind another is due later.
#[test]
fn a_queued_piece_is_not_idle_while_the_one_before_it_comes() {
    let (mut t, fi) = tracker(8);
    t.declare_whole(LENDER, 4_000 * MS, 4_000 * MS);
    for i in 0..2 {
        acq(&mut t, &fi, LENDER, &[], None);
        ask(&mut t, i, LENDER);
    }
    pass(&mut t, 7_000 * MS);
    let idle = |t: &PieceTracker, i| t.get_inflight(p(t, i)).unwrap().owner_idle();
    assert!(idle(&t, 0) && !idle(&t, 1));
}

/// A lender that brings nothing in time gets no other piece, rests once others brought its piece,
/// longer each time, and is back in as soon as it delivers.
#[test]
fn a_lender_that_stalls_rests() {
    let (mut t, fi) = tracker(8);
    fast(&mut t);
    for (piece, rest) in [(0, 10_000), (1, 20_000)] {
        let r = acq(&mut t, &fi, LENDER, &[], None);
        assert!(
            matches!(r, AcquireResult::Reserved(x) if x.get() == piece),
            "{r:?}"
        );
        ask(&mut t, piece, LENDER);
        pass(&mut t, 3_100 * MS);
        let none = |t: &mut PieceTracker| {
            matches!(acq(t, &fi, LENDER, &[], None), AcquireResult::NoneAvailable)
        };
        assert!(none(&mut t), "it is overdue");
        let r = acq(&mut t, &fi, peer(1), &[piece], None);
        assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
        bring(&mut t, piece, 0..N, peer(1));
        let p = p(&t, piece);
        t.take_inflight(p).unwrap();
        t.mark_piece_hash_ok(p);
        pass(&mut t, (rest - 100) * MS);
        assert!(none(&mut t), "it rests");
        pass(&mut t, 200 * MS);
    }
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 2, LENDER);
    bring(&mut t, 2, 0..1, LENDER);
    assert_eq!(t.whole[&LENDER].strikes, 0);
}

/// Strangers bring `per_sec` chunks for 5 s; one of them holds piece 0.
fn strangers_bring(t: &mut PieceTracker, fi: &FileInfos, per_sec: u32) {
    let _ = acq(t, fi, peer(1), &[], None);
    for _ in 0..5 {
        for _ in 0..per_sec {
            t.strangers.add();
        }
        pass(t, 1_000 * MS);
    }
}

/// A slow lender takes pieces from the end while the strangers bring them sooner; not when a
/// reader waits, nor when the strangers bring too little, nor when they stop.
#[test]
fn a_slow_lender_works_from_the_end_only_while_strangers_deliver() {
    let run = |per_sec, waited: &[u32], stopped_ms| {
        let (mut t, fi) = tracker(64);
        slow(&mut t);
        strangers_bring(&mut t, &fi, per_sec);
        pass(&mut t, stopped_ms * MS);
        match acq(&mut t, &fi, LENDER, waited, None) {
            AcquireResult::Reserved(x) => x.get(),
            r => panic!("{r:?}"),
        }
    };
    // 64 chunks in 16 s: 4 a second. (iter_piece_priorities ends with the last piece but one.)
    assert!(run(40, &[], 0) >= 62);
    assert_eq!(run(40, &[1], 0), 1, "a reader waits");
    assert_eq!(run(3, &[], 0), 1, "the strangers are slower than it");
    assert_eq!(run(0, &[], 0), 1, "they bring nothing");
    assert_eq!(run(40, &[], 6_000), 1, "they stopped");
}

/// A fast lender is always near.
#[test]
fn a_fast_lender_takes_the_next_piece() {
    let (mut t, fi) = tracker(64);
    fast(&mut t);
    strangers_bring(&mut t, &fi, 40);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 1),
        "{r:?}"
    );
}

/// It dies mid-piece: its pieces are free, and nothing of it is remembered.
#[test]
fn a_lender_that_dies_leaves_its_pieces() {
    let (mut t, fi) = tracker(2);
    fast(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    bring(&mut t, 0, 0..10, LENDER);
    assert_eq!(t.release_pieces_owned_by(LENDER), 1);
    assert!(t.whole.is_empty());
    let r = acq(&mut t, &fi, peer(1), &[], None);
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 0),
        "{r:?}"
    );
    assert_eq!(ask(&mut t, 0, peer(1)), N as usize);
    assert_eq!(owns(&t, 0), Some(peer(1)));
}
