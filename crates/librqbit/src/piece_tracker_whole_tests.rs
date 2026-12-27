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
            e.late -= d;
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
    for since in t.unfetched.values_mut() {
        *since -= d;
    }
    for w in t.writes.0.lock().values_mut() {
        *w -= d;
    }
    t.strangers.since -= d;
    if let Some(l) = &mut t.strangers.last {
        *l -= d;
    }
}

fn owns(t: &PieceTracker, piece: u32) -> Option<PeerHandle> {
    t.get_inflight(p(t, piece)).map(|i| i.peer)
}

/// The lender brought a piece before.
fn proven(t: &mut PieceTracker) {
    t.proved(LENDER);
}

/// 1 MiB pieces at 20 MiB/s.
fn fast(t: &mut PieceTracker) {
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    proven(t);
}

/// 1 MiB pieces at 16 s each.
fn slow(t: &mut PieceTracker) {
    t.declare_whole(LENDER, 16_000 * MS, 16_000 * MS);
    proven(t);
}

/// A slow stranger owns piece 0 and brings 100 KiB/s; it is not waited on. The lender leaves it
/// alone, however slow the stranger is.
#[test]
fn a_lender_takes_no_piece_from_a_slow_stranger() {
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
    // Nothing left: the piece is the stranger's still.
    let r = acq(&mut t, &fi, LENDER, &[], Some(50 * MS));
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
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
    proven(&mut t);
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

/// The lender is silent while it fetches. Strangers neither help with its waited piece nor take
/// it over before it is late; then they do at once.
#[test]
fn a_silent_lender_keeps_its_piece_until_it_is_due() {
    let (mut t, fi) = tracker(1);
    t.declare_whole(LENDER, 4_000 * MS, 4_000 * MS);
    proven(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 3_500 * MS); // past HELPER_IDLE; 0.5 s to go
    for avg in [None, Some(1_000 * MS)] {
        let r = acq(&mut t, &fi, peer(1), &[0], avg);
        assert!(matches!(r, AcquireResult::NoneAvailable), "{avg:?} {r:?}");
    }
    pass(&mut t, 3_000 * MS); // past 1.5 times its time
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
}

/// Strangers that have a slow lender's waited piece sooner take it: one owns it, the next help it,
/// as if it had been queued. The lender's late chunks are not written.
#[test]
fn faster_strangers_take_a_slow_lenders_waited_piece() {
    let (mut t, fi) = tracker(1);
    slow(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    assert_eq!(ask(&mut t, 0, LENDER), N as usize);
    let r = acq(&mut t, &fi, peer(1), &[0], Some(1_000 * MS));
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
    let zero = p(&t, 0);
    let info = t.get_inflight(zero).unwrap();
    assert!(info.peer == peer(1) && !info.shared && !info.is_contributor(LENDER));
    assert_eq!(ask(&mut t, 0, peer(1)), N as usize);
    let r = acq(&mut t, &fi, peer(2), &[0], Some(1_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
}

/// (a) What a lender declares holds nobody back before it brought a piece that passed its check: a
/// chunk is not enough. A stranger takes the next piece in line, waited on or not, the lender's or
/// a free one.
#[test]
fn a_lender_has_to_bring_a_piece_first() {
    for checked in [false, true] {
        for waited in [&[0][..], &[]] {
            let (mut t, fi) = tracker(4);
            t.declare_whole(LENDER, 50 * MS, 50 * MS);
            if checked {
                t.proved(LENDER);
            }
            for i in 0..2 {
                acq(&mut t, &fi, LENDER, &[], None);
                ask(&mut t, i, LENDER);
            }
            bring(&mut t, 0, 0..1, LENDER);
            let r = acq(&mut t, &fi, peer(1), waited, Some(1_000 * MS));
            let took = matches!(r, AcquireResult::Stolen { piece, .. } if piece.get() == 0);
            assert_eq!(took, !checked, "{r:?}");
            assert_eq!(t.whole[&LENDER].proven, checked);
            // Only the one it came to.
            assert_eq!(owns(&t, 1), Some(LENDER));
        }
    }
}

/// A piece it holds for nothing keeps its place in the queue, also beyond what a stream wants next.
#[test]
fn a_lenders_lapsed_piece_keeps_its_place() {
    let (mut t, fi) = tracker(12);
    for i in 0..8 {
        acq(&mut t, &fi, peer(i), &[], None);
    }
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    acq(&mut t, &fi, LENDER, &[], None);
    // The last piece of a file is in line before its middle.
    ask(&mut t, 11, LENDER);
    assert_eq!(owns(&t, 11), Some(LENDER));
    let r = acq(&mut t, &fi, peer(8), &[], None);
    assert!(
        matches!(r, AcquireResult::Stolen { piece, .. } if piece.get() == 11),
        "{r:?}"
    );
}

/// (b) Nor once it is late by what it declared: a second, or half as long again.
#[test]
fn a_lender_loses_a_piece_when_it_breaks_its_pace() {
    let (mut t, fi) = tracker(4);
    fast(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 1_000 * MS);
    let r = acq(&mut t, &fi, peer(1), &[], Some(1_000 * MS));
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 1),
        "{r:?}"
    );
    pass(&mut t, 100 * MS);
    let r = acq(&mut t, &fi, peer(2), &[], Some(1_000 * MS));
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
}

/// (c) Nor against a peer that has the piece sooner. Where a reader waits all strangers count
/// together: at 0.7 s for a piece they take one of 3 s though each alone takes 4.
#[test]
fn a_lenders_piece_goes_to_who_has_it_sooner() {
    let taken = |waited: &[u32], avg: u32, per_sec: u32| {
        let (mut t, fi) = tracker(64);
        t.declare_whole(LENDER, 3_000 * MS, 3_000 * MS);
        proven(&mut t);
        acq(&mut t, &fi, LENDER, &[], None);
        ask(&mut t, 0, LENDER);
        for _ in 0..per_sec {
            t.strangers.add();
        }
        let r = acq(&mut t, &fi, peer(1), waited, Some(avg * MS));
        matches!(r, AcquireResult::Stolen { .. })
    };
    assert!(taken(&[], 2_000, 0));
    assert!(!taken(&[], 4_000, 90), "nobody waits: only itself counts");
    assert!(taken(&[0], 4_000, 90));
    assert!(!taken(&[0], 4_000, 10));
}

/// A piece only one may fetch (its hash failed) is not taken by all strangers together, or it would
/// go to and fro.
#[test]
fn a_piece_for_one_is_weighed_against_one() {
    let (mut t, fi) = tracker(64);
    t.declare_whole(LENDER, 3_000 * MS, 3_000 * MS);
    proven(&mut t);
    let zero = p(&t, 0);
    t.no_share.insert(zero);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    (0..90).for_each(|_| t.strangers.add());
    acq(&mut t, &fi, peer(1), &[0], Some(4_000 * MS));
    assert_eq!(owns(&t, 0), Some(LENDER));
    acq(&mut t, &fi, peer(1), &[0], Some(2_000 * MS));
    assert_eq!(owns(&t, 0), Some(peer(1)));
}

/// A lender that helps a stalled stranger keeps no others out who together are sooner.
#[test]
fn a_helping_lender_keeps_nobody_out() {
    let (mut t, fi) = tracker(64);
    t.declare_whole(LENDER, 3_000 * MS, 3_000 * MS);
    proven(&mut t);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 3_100 * MS);
    let r = acq(&mut t, &fi, LENDER, &[0], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    ask(&mut t, 0, LENDER);
    (0..90).for_each(|_| t.strangers.add());
    let r = acq(&mut t, &fi, peer(2), &[0], Some(4_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
}

/// Piece 0 of a silent stranger, which the lender now helps with. It says it needs a second.
fn lender_helps(t: &mut PieceTracker, fi: &FileInfos) {
    t.declare_whole(LENDER, 1_000 * MS, 1_000 * MS);
    acq(t, fi, peer(1), &[], None);
    ask(t, 0, peer(1));
    pass(t, 3_100 * MS);
    let r = acq(t, fi, LENDER, &[0], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    assert_eq!(ask(t, 0, LENDER), N as usize);
}

/// Late with a piece it helps with, a lender keeps slower strangers out no longer.
#[test]
fn a_helping_lender_that_is_late_is_helped() {
    let (mut t, fi) = tracker(64);
    lender_helps(&mut t, &fi);
    proven(&mut t);
    t.expect(p(&t, 0), LENDER);
    pass(&mut t, 1_900 * MS);
    let r = acq(&mut t, &fi, peer(2), &[0], Some(4_000 * MS));
    assert!(matches!(r, AcquireResult::Reserved(_)), "{r:?}");
    pass(&mut t, 200 * MS);
    let r = acq(&mut t, &fi, peer(2), &[0], Some(4_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
}

/// One that never brought a piece keeps nobody out, and what it was asked is shared out.
#[test]
fn a_new_lender_that_helps_is_helped_at_once() {
    let (mut t, fi) = tracker(64);
    lender_helps(&mut t, &fi);
    let r = acq(&mut t, &fi, peer(2), &[0], Some(4_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    assert_eq!(ask(&mut t, 0, peer(2)), N as usize);
}

/// A lender's piece that lapsed is taken in its turn, not before what is queued ahead of it.
#[test]
fn a_lapsed_piece_is_not_stolen_out_of_turn() {
    let (mut t, fi) = tracker(8);
    fast(&mut t);
    let two = p(&t, 2);
    t.reserve_piece(two, LENDER);
    ask(&mut t, 2, LENDER);
    pass(&mut t, 5_000 * MS);
    let r = acq(&mut t, &fi, peer(1), &[], Some(100 * MS));
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 0),
        "{r:?}"
    );
}

/// What the lender wrote of a piece is lost to who takes it over: that counts. Its last chunks are
/// helped with instead.
#[test]
fn a_piece_nearly_here_is_not_started_anew() {
    let (mut t, fi) = tracker(64);
    t.declare_whole(LENDER, 3_000 * MS, 3_000 * MS);
    proven(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 2_500 * MS);
    bring(&mut t, 0, 0..60, LENDER);
    (0..10).for_each(|_| t.strangers.add());
    let r = acq(&mut t, &fi, peer(1), &[0], Some(4_000 * MS));
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    assert_eq!(t.get_inflight(p(&t, 0)).unwrap().written, 60);
}

/// Nothing is taken from a lender while its chunk is being written: the write ends in its piece.
#[test]
fn a_piece_being_written_is_not_taken_over() {
    let (mut t, fi) = tracker(4);
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    let writing = t.writes().begin(LENDER);
    acq(&mut t, &fi, peer(1), &[0], Some(1_000 * MS));
    assert_eq!(owns(&t, 0), Some(LENDER));
    drop(writing);
    acq(&mut t, &fi, peer(1), &[0], Some(1_000 * MS));
    assert_eq!(owns(&t, 0), Some(peer(1)));
}

/// Beside strangers that deliver it proves itself on the last piece in line, one at a time, and
/// helps with none; then it comes to the front. Alone it starts there. Gone, it begins anew.
#[test]
fn a_new_lender_proves_itself_out_of_the_way() {
    let (mut t, fi) = tracker(8);
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    strangers_bring(&mut t, &fi, 40);
    let r = acq(&mut t, &fi, LENDER, &[0], None);
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 7),
        "{r:?}"
    );
    let r = acq(&mut t, &fi, LENDER, &[0], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    ask(&mut t, 7, LENDER);
    bring(&mut t, 7, 0..N, LENDER);
    let last = p(&t, 7);
    t.take_inflight(last).unwrap();
    t.mark_piece_hash_ok(last);
    t.proved(LENDER);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(
        matches!(r, AcquireResult::Reserved(x) if x.get() == 1),
        "{r:?}"
    );
    t.release_pieces_owned_by(LENDER);
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    assert!(!t.whole[&LENDER].proven);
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
        assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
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

/// One chunk of each piece, then silence: the same.
#[test]
fn a_lender_that_brings_a_little_of_each_piece_rests() {
    let (mut t, fi) = tracker(8);
    fast(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    bring(&mut t, 0, 0..1, LENDER);
    pass(&mut t, 3_100 * MS);
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
    bring(&mut t, 0, 0..N, peer(1));
    let zero = p(&t, 0);
    t.take_inflight(zero).unwrap();
    t.mark_piece_hash_ok(zero);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
}

/// A rest of minutes ends when a reader waits and the strangers stopped.
#[test]
fn a_rest_ends_when_nobody_else_delivers() {
    let (mut t, fi) = tracker(64);
    fast(&mut t);
    strangers_bring(&mut t, &fi, 40);
    acq(&mut t, &fi, peer(2), &[], None);
    let w = t.whole.get_mut(&LENDER).unwrap();
    (w.strikes, w.rest_until) = (6, Some(Instant::now() + 300_000 * MS));
    let mut takes = |ms: u32, waited: &[u32]| {
        pass(&mut t, ms * MS);
        !matches!(
            acq(&mut t, &fi, LENDER, waited, None),
            AcquireResult::NoneAvailable
        )
    };
    assert!(!takes(500, &[1]), "they deliver");
    assert!(!takes(600, &[]), "nobody waits");
    assert!(takes(0, &[1]));
}

/// It walks a quiet shared piece again (step 0c): the time it needs counts from then.
#[test]
fn a_slow_lender_is_not_idle_when_it_walks_a_piece_again() {
    let (mut t, fi) = tracker(1);
    slow(&mut t);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 0, peer(1));
    pass(&mut t, 3_100 * MS);
    let r = acq(&mut t, &fi, LENDER, &[0], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    let zero = p(&t, 0);
    for c in 0..32 {
        t.request_chunk(zero, c, LENDER, false, true);
    }
    t.walk_ended(zero, LENDER);
    bring(&mut t, 0, 0..32, LENDER);
    pass(&mut t, 30_000 * MS);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    assert_eq!(ask(&mut t, 0, LENDER), 32);
    pass(&mut t, 4_000 * MS);
    assert!(!t.get_inflight(zero).unwrap().quiet());
}

/// Whose chunks are in a piece is known when it is checked, also of a lender that is gone; not
/// after another peer took the piece over and fetches all of it.
#[test]
fn a_piece_tells_of_the_lender() {
    for (by_lender, helps, want) in [
        (0..1, true, true),
        (0..0, true, false),
        (0..1, false, false),
    ] {
        let (mut t, fi) = tracker(1);
        fast(&mut t);
        if helps {
            acq(&mut t, &fi, peer(1), &[], None);
            ask(&mut t, 0, peer(1));
            pass(&mut t, 3_100 * MS);
            let r = acq(&mut t, &fi, LENDER, &[0], None);
            assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
            bring(&mut t, 0, by_lender, LENDER);
            t.release_pieces_owned_by(LENDER);
        } else {
            acq(&mut t, &fi, LENDER, &[], None);
            ask(&mut t, 0, LENDER);
            bring(&mut t, 0, by_lender, LENDER);
            pass(&mut t, 4_000 * MS);
            let r = acq(&mut t, &fi, peer(1), &[], Some(100 * MS));
            assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
        }
        bring(&mut t, 0, 0..N, peer(1));
        assert_eq!(t.take_inflight(p(&t, 0)).unwrap().from_whole, want);
    }
}

/// Strangers bring `per_sec` chunks for 5 s, till now; one of them holds piece 0.
fn strangers_bring(t: &mut PieceTracker, fi: &FileInfos, per_sec: u32) {
    let _ = acq(t, fi, peer(1), &[], None);
    for _ in 0..10 {
        pass(t, 500 * MS);
        for _ in 0..per_sec / 2 {
            t.strangers.add();
            t.strangers.last = Some(Instant::now());
        }
    }
}

/// What a slow lender (16 s a piece, so 4 chunks a second) takes of 64 pieces beside strangers
/// that brought `per_sec`, and nothing for `stopped_ms`. Two hold pieces 0 and 1.
fn slow_takes(per_sec: u32, waited: &[u32], stopped_ms: u32) -> Option<u32> {
    let (mut t, fi) = tracker(64);
    slow(&mut t);
    strangers_bring(&mut t, &fi, per_sec);
    acq(&mut t, &fi, peer(2), &[], None);
    pass(&mut t, stopped_ms * MS);
    match acq(&mut t, &fi, LENDER, waited, None) {
        AcquireResult::Reserved(x) => Some(x.get()),
        AcquireResult::NoneAvailable => None,
        r => panic!("{r:?}"),
    }
}

/// It takes nothing from the queue while the strangers bring pieces sooner, also when a reader
/// waits a moment for one of theirs.
#[test]
fn a_slow_lender_stays_out_while_strangers_deliver() {
    assert_eq!(slow_takes(40, &[], 0), None);
    assert_eq!(slow_takes(40, &[1], 900), None);
    assert_eq!(slow_takes(40, &[], 2_000), None);
}

/// It takes the next piece when they are slower than it, bring nothing, or stopped: with a reader
/// waiting that is known after a second.
#[test]
fn a_slow_lender_comes_to_the_play_head_when_strangers_do_not_deliver() {
    assert_eq!(slow_takes(2, &[], 0), Some(2));
    assert_eq!(slow_takes(0, &[], 0), Some(2));
    assert_eq!(slow_takes(40, &[1], 1_100), Some(2));
    assert_eq!(slow_takes(40, &[], 6_000), Some(2));
}

/// What a reader waits on it takes if nobody fetches it for a second, whatever the strangers bring:
/// they may not have it.
#[test]
fn a_slow_lender_takes_a_waited_piece_nobody_fetches() {
    let (mut t, fi) = tracker(64);
    slow(&mut t);
    strangers_bring(&mut t, &fi, 40);
    let mut takes = |after: u32, waited: &[u32]| {
        pass(&mut t, after * MS);
        t.strangers.last = Some(Instant::now());
        match acq(&mut t, &fi, LENDER, waited, None) {
            AcquireResult::Reserved(x) => Some(x.get()),
            AcquireResult::NoneAvailable => None,
            r => panic!("{r:?}"),
        }
    };
    assert_eq!(takes(0, &[5]), None);
    assert_eq!(takes(900, &[5]), None);
    // Another reader, another piece: a second of its own.
    assert_eq!(takes(900, &[6]), None);
    assert_eq!(takes(0, &[5, 6]), None);
    assert_eq!(takes(1_100, &[5, 6]), Some(5));
}

/// Before anything is measured it leaves the next pieces to strangers that just started on one,
/// not to silent ones, nor to those that hold nothing (they choke us).
#[test]
fn a_slow_lender_gives_new_strangers_a_moment() {
    let (mut t, fi) = tracker(64);
    slow(&mut t);
    let take = |t: &mut PieceTracker| match acq(t, &fi, LENDER, &[], None) {
        AcquireResult::Reserved(x) => Some(x.get()),
        AcquireResult::NoneAvailable => None,
        r => panic!("{r:?}"),
    };
    assert_eq!(take(&mut t), Some(0), "it is alone");
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 1, peer(1));
    assert_eq!(take(&mut t), None);
    pass(&mut t, 3_100 * MS);
    assert_eq!(take(&mut t), Some(2));
}

/// The rate is known a moment after the start.
#[test]
fn the_strangers_rate_is_over_the_time_measured() {
    let (mut t, _) = tracker(1);
    assert_eq!(t.strangers.per_sec(), 0.0);
    for _ in 0..4 {
        pass(&mut t, 500 * MS);
        (0..20).for_each(|_| t.strangers.add());
    }
    let r = t.strangers.per_sec();
    assert!((39.0..=41.0).contains(&r), "{r}");
}

/// A fast lender that is late: strangers take a waited piece a second after it should have
/// come, not only when the lender counts as idle.
#[test]
fn a_late_lender_loses_its_piece_soon() {
    let (mut t, fi) = tracker(1);
    fast(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 1_000 * MS);
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    pass(&mut t, 100 * MS);
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
}

/// The pieces a lender leaves for a waited one are given back: the next waited piece comes before
/// them.
#[test]
fn a_lender_does_not_return_to_what_it_left() {
    let (mut t, fi) = tracker(64);
    slow(&mut t);
    for i in 0..2 {
        acq(&mut t, &fi, peer(1), &[], None);
        ask(&mut t, i, peer(1));
    }
    pass(&mut t, 3_100 * MS);
    assert!(t.comes_first(p(&t, 0), LENDER) && !t.comes_first(p(&t, 0), peer(2)));
    // The strangers are silent. It has 2 on the way and set out on 3; nobody waits on them.
    acq(&mut t, &fi, LENDER, &[], None);
    acq(&mut t, &fi, LENDER, &[], None);
    let left: Vec<_> = (0..64).filter(|i| owns(&t, *i) == Some(LENDER)).collect();
    assert_eq!(left.len(), 2, "{left:?}");
    ask(&mut t, left[0], LENDER);
    let (w, current) = (p(&t, 0), p(&t, left[1]));
    assert_eq!(
        t.switch_to_help(&[w], LENDER, |_| true, current, None),
        Some(w)
    );
    assert_eq!(t.leave_unwaited(LENDER, &[w]).len(), 2);
    assert!(left.iter().all(|i| owns(&t, *i).is_none()));
    ask(&mut t, 0, LENDER);
    bring(&mut t, 0, 0..N, LENDER);
    t.take_inflight(w);
    t.mark_piece_hash_ok(w);
    let r = acq(&mut t, &fi, LENDER, &[1], None);
    assert!(
        matches!(r, AcquireResult::Helping(x) if x.get() == 1),
        "{r:?}"
    );
}

/// The disk takes 5 s for one chunk of a peer. It is not idle, nobody takes over or helps, a lender
/// does not rest, and none of it is in its times. A peer that is silent as long loses its piece.
#[test]
fn a_slow_write_is_not_the_peers_silence() {
    for writing in [true, false] {
        let (mut t, fi) = tracker(2);
        fast(&mut t);
        acq(&mut t, &fi, LENDER, &[], None);
        ask(&mut t, 0, LENDER);
        acq(&mut t, &fi, peer(1), &[], None);
        ask(&mut t, 1, peer(1));
        pass(&mut t, 640 * MS);
        bring(&mut t, 1, 0..32, peer(1)); // 20 ms a chunk
        let w = writing.then(|| [t.writes.begin(LENDER), t.writes.begin(peer(1))]);
        pass(&mut t, 5_000 * MS);
        let idle = |t: &PieceTracker, i| t.get_inflight(p(t, i)).unwrap().owner_idle();
        assert_eq!([idle(&t, 0), idle(&t, 1)], [!writing; 2]);
        assert_eq!(t.unfit(LENDER, false), !writing);
        // Another stranger: the lender's piece waited on, then none.
        for (waited, avg) in [(&[0][..], None), (&[][..], Some(300 * MS))] {
            let r = acq(&mut t, &fi, peer(2), waited, avg);
            assert_eq!(matches!(r, AcquireResult::NoneAvailable), writing, "{r:?}");
        }
        let Some([lender, stranger]) = w else {
            continue;
        };
        for (who, w) in [(LENDER, &lender), (peer(1), &stranger)] {
            let d = w.slow().unwrap();
            assert!(d >= 5_000 * MS);
            t.written_slowly(who, d);
        }
        drop((lender, stranger));
        assert!(!idle(&t, 0) && !idle(&t, 1) && !t.unfit(LENDER, false));
        assert!(t.whole[&LENDER].rest_until.is_none());
        let pace = t.get_inflight(p(&t, 1)).unwrap().pace_of(peer(1)).unwrap();
        assert!(pace < 30 * MS, "{pace:?}");
        // The last chunk too: the piece is done before its write is.
        let w = t.writes.begin(peer(1));
        pass(&mut t, 5_000 * MS);
        bring(&mut t, 1, 32..N, peer(1));
        let took = t.take_inflight(p(&t, 1)).unwrap().elapsed;
        assert!(took < 1_000 * MS, "{took:?}");
        drop(w);
        // From now on silence is silence.
        pass(&mut t, 5_000 * MS);
        assert!(idle(&t, 0));
    }
}

/// A slow lender does not take the disk's stall for the strangers' silence.
#[test]
fn a_slow_lender_stays_out_while_the_disk_hangs() {
    let (mut t, fi) = tracker(64);
    slow(&mut t);
    strangers_bring(&mut t, &fi, 40);
    let w = t.writes.begin(peer(1));
    pass(&mut t, 5_000 * MS);
    acq(&mut t, &fi, peer(2), &[], None);
    let r = acq(&mut t, &fi, LENDER, &[1], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    drop(w);
    let r = acq(&mut t, &fi, LENDER, &[1], None);
    assert!(matches!(r, AcquireResult::Reserved(_)), "{r:?}");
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
