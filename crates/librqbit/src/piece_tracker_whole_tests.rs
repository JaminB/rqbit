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
    t.whole.get_mut(&LENDER).unwrap().proven = true;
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
/// it over before it would have it; then they do at once.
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

/// Strangers that help with a lender's piece divide it as they would without it: one forward from
/// the start, the others backward.
#[test]
fn helpers_of_a_lenders_piece_leave_no_half_to_one() {
    for by_lender in [true, false] {
        let (mut t, fi) = tracker(1);
        slow(&mut t);
        let mut peers = vec![peer(1), peer(2), peer(3), peer(4)];
        if by_lender {
            acq(&mut t, &fi, LENDER, &[], None);
            ask(&mut t, 0, LENDER);
        } else {
            acq(&mut t, &fi, peers.remove(0), &[], None);
        }
        let zero = p(&t, 0);
        let mut n = vec![];
        for who in &peers {
            let r = acq(&mut t, &fi, *who, &[0], Some(1_000 * MS));
            assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
            n.push(t.helper_number(zero, *who));
        }
        let want = [None, Some(0), Some(1), Some(2)];
        assert_eq!(n, want[usize::from(!by_lender)..]);
    }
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
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
    bring(&mut t, 0, 1..N, peer(1));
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

/// Whose chunks are in a piece is known when it is checked, also of a lender that is gone, or was
/// late with them; not after another peer took the piece over and fetches all of it.
#[test]
fn a_piece_tells_of_the_lender() {
    let taken = |by_lender: std::ops::Range<u32>, stolen: bool| {
        let (mut t, fi) = tracker(1);
        fast(&mut t);
        acq(&mut t, &fi, LENDER, &[], None);
        ask(&mut t, 0, LENDER);
        bring(&mut t, 0, by_lender, LENDER);
        pass(&mut t, 4_000 * MS);
        let waited: &[u32] = if stolen { &[] } else { &[0] };
        let r = acq(&mut t, &fi, peer(1), waited, Some(100 * MS));
        assert_eq!(matches!(r, AcquireResult::Stolen { .. }), stolen, "{r:?}");
        if !stolen {
            t.release_pieces_owned_by(LENDER);
        }
        bring(&mut t, 0, 0..N, peer(1));
        t.take_inflight(p(&t, 0)).unwrap().from_whole
    };
    assert!(taken(0..1, false));
    assert!(!taken(0..0, false));
    assert!(!taken(0..1, true));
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

/// A fast lender that is late: strangers help with a waited piece a second after it should have
/// come, not only when the lender counts as idle.
#[test]
fn a_late_lender_is_helped_soon() {
    let (mut t, fi) = tracker(1);
    fast(&mut t);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    pass(&mut t, 1_000 * MS);
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    pass(&mut t, 100 * MS);
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(matches!(r, AcquireResult::Helping(_)), "{r:?}");
}

/// Once it brought something its word counts: a second after its time, not at once.
#[test]
fn a_lender_that_delivered_is_given_its_time() {
    let (mut t, fi) = tracker(2);
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    for i in 0..2 {
        acq(&mut t, &fi, LENDER, &[], None);
        ask(&mut t, i, LENDER);
        let r = acq(&mut t, &fi, peer(1), &[i], None);
        assert_eq!(matches!(r, AcquireResult::Helping(_)), i == 0, "{r:?}");
        bring(&mut t, i, 0..N, LENDER);
        let done = p(&t, i);
        t.take_inflight(done);
        t.mark_piece_hash_ok(done);
    }
}

/// Until it brought something its word holds nobody back: a waited piece takes helpers at once,
/// and the rest of what they were asked makes way.
#[test]
fn a_lender_that_never_brought_anything_is_helped_at_once() {
    let (mut t, fi) = tracker(64);
    t.declare_whole(LENDER, 50 * MS, 50 * MS);
    acq(&mut t, &fi, LENDER, &[], None);
    ask(&mut t, 0, LENDER);
    acq(&mut t, &fi, peer(1), &[], None);
    ask(&mut t, 1, peer(1));
    let r = acq(&mut t, &fi, peer(1), &[0], None);
    assert!(
        matches!(r, AcquireResult::Helping(x) if x.get() == 0),
        "{r:?}"
    );
    let zero = p(&t, 0);
    assert!(t.comes_first(zero, peer(1)) && !t.comes_first(zero, LENDER));
    assert_eq!(t.leave_unwaited(peer(1), &[zero]), [p(&t, 1)]);
    assert_eq!(
        owns(&t, 1),
        Some(peer(1)),
        "an ordinary peer walks it again later"
    );
    // Others bring it after its time: it gets no other piece for a while.
    ask(&mut t, 0, peer(1));
    pass(&mut t, 100 * MS);
    bring(&mut t, 0, 0..N, peer(1));
    t.take_inflight(zero);
    t.mark_piece_hash_ok(zero);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
    pass(&mut t, 10_000 * MS);
    let r = acq(&mut t, &fi, LENDER, &[], None);
    assert!(matches!(r, AcquireResult::Reserved(_)), "{r:?}");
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
