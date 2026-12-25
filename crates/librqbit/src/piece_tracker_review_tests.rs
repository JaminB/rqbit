// Review findings on the helpers patch, each turned into a test of the fixed behaviour.
use super::*;
use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
use librqbit_core::lengths::Lengths;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

const PL: u32 = 4 * 16384; // 4 chunks a piece

fn peer(id: u8) -> PeerHandle {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
}

fn tracker(num_pieces: u32) -> (PieceTracker, FileInfos) {
    let total_length = PL as u64 * num_pieces as u64;
    let lengths = Lengths::new(total_length, PL).unwrap();
    let bf_len = lengths.piece_bitfield_bytes();
    let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
    let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
    for i in 0..num_pieces as usize {
        selected.set(i, true);
    }
    let file_infos = vec![crate::file_info::FileInfo {
        relative_filename: "test.dat".into(),
        offset_in_torrent: 0,
        len: total_length,
        piece_range: 0..num_pieces,
        attrs: Default::default(),
    }];
    let ct = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
    (PieceTracker::new(ct), file_infos)
}

fn acquire_p(
    t: &mut PieceTracker,
    fi: &FileInfos,
    who: PeerHandle,
    priority: Vec<ValidPieceIndex>,
    waited: &[ValidPieceIndex],
    avg: Option<Duration>,
) -> AcquireResult {
    let fp: FilePriorities = (0..fi.len()).collect();
    t.acquire_piece(AcquireRequest {
        peer: who,
        peer_avg_time: avg,
        priority_pieces: priority.into_iter(),
        waited_pieces: waited,
        file_priorities: &fp,
        file_infos: fi,
        peer_has_piece: |_| true,
        can_steal: |_| true,
    })
}

fn acquire(
    t: &mut PieceTracker,
    fi: &FileInfos,
    who: PeerHandle,
    waited: &[ValidPieceIndex],
) -> AcquireResult {
    acquire_p(t, fi, who, vec![], waited, None)
}

fn write_by(t: &mut PieceTracker, piece: u32, chunk: u32, by: PeerHandle) -> ChunkMarkingResult {
    let data = vec![0u8; 16384];
    t.mark_chunk_downloaded(&Piece::from_data(piece, chunk * 16384, &data[..]), by)
        .unwrap()
}

fn p(t: &PieceTracker, i: u32) -> ValidPieceIndex {
    t.chunks().get_lengths().validate_piece_index(i).unwrap()
}

fn backdate_owner(t: &mut PieceTracker, piece: ValidPieceIndex, secs: u64) {
    t.inflight.get_mut(&piece).unwrap().owner_last_chunk_at =
        Instant::now() - Duration::from_secs(secs);
}

/// R1 (B1). Re-selecting a file while a piece is being hashed must not hand the piece out again:
/// neither the stream priority loop nor the plain queue loop. A verified piece is never in flight.
#[test]
fn r1_reselect_while_hashing_does_not_hand_the_piece_out() {
    let (mut t, fi) = tracker(3);
    let p0 = p(&t, 0);
    assert!(matches!(acquire(&mut t, &fi, peer(1), &[]), AcquireResult::Reserved(x) if x == p0));
    for c in 0..3 {
        assert!(matches!(
            write_by(&mut t, 0, c, peer(1)),
            ChunkMarkingResult::NotCompleted
        ));
    }
    assert!(matches!(
        write_by(&mut t, 0, 3, peer(1)),
        ChunkMarkingResult::Completed
    ));
    assert!(t.take_inflight(p0).is_some());
    assert!(t.is_hashing(p0));

    // The completer hashes. Meanwhile the file is deselected and selected again.
    t.update_only_files(&fi, &HashSet::new()).unwrap();
    t.update_only_files(&fi, &[0usize].into_iter().collect())
        .unwrap();

    // Neither the priority loop nor the queue loop hands p0 out.
    let r = acquire_p(&mut t, &fi, peer(2), vec![p0], &[], None);
    assert!(!matches!(r, AcquireResult::Reserved(x) if x == p0), "{r:?}");
    assert!(t.get_inflight(p0).is_none());

    // The hash passes: have, and not in flight.
    t.mark_piece_hash_ok(p0);
    assert!(t.chunks().is_piece_have(p0));
    assert!(t.get_inflight(p0).is_none());
    assert!(!t.is_hashing(p0));
}

/// B1: whatever put a piece in flight, a passing hash takes it out of flight.
#[test]
fn b1_hash_ok_drops_an_inflight_entry() {
    let (mut t, fi) = tracker(2);
    let p0 = p(&t, 0);
    assert!(matches!(
        acquire(&mut t, &fi, peer(1), &[]),
        AcquireResult::Reserved(_)
    ));
    for c in 0..4 {
        let _ = write_by(&mut t, 0, c, peer(1));
    }
    t.take_inflight(p0).unwrap();
    // Simulate a stray reservation of the piece while it was hashed.
    t.inflight.insert(p0, InflightPiece::new(peer(2)));
    t.rewalk.insert(p0);
    t.mark_piece_hash_ok(p0);
    assert!(t.get_inflight(p0).is_none());
    assert!(!t.rewalk.contains(&p0));
}

/// R4 (S1). A hash check that ends without a verdict (an I/O error) gives the piece back: it
/// leaves `hashing` and is queued again, so a waiting reader's piece is fetched.
#[test]
fn r4_hashing_without_a_verdict_requeues() {
    let (mut t, fi) = tracker(1);
    let p0 = p(&t, 0);
    assert!(matches!(
        acquire(&mut t, &fi, peer(1), &[]),
        AcquireResult::Reserved(_)
    ));
    for c in 0..4 {
        let _ = write_by(&mut t, 0, c, peer(1));
    }
    assert!(t.take_inflight(p0).is_some());
    t.abort_hashing(p0);
    assert!(!t.is_hashing(p0));
    let r = acquire_p(&mut t, &fi, peer(2), vec![p0], &[p0], None);
    assert!(matches!(r, AcquireResult::Reserved(x) if x == p0), "{r:?}");
    // Once is enough: aborting a piece not being hashed does nothing.
    t.abort_hashing(p0);
    assert!(t.get_inflight(p0).is_some());
}

/// R3 (S2). A choke drops the remote's queue of our requests. Every peer that choked us has its
/// asks forgotten on every piece it owns or helps with, walking or not, and those pieces are
/// walked again: the owner (via the rewalk) or a helper asks the chunks again.
#[test]
fn r3_a_choke_makes_all_its_asks_re_askable() {
    let (mut t, fi) = tracker(3);
    let p0 = p(&t, 0);
    let (o, h) = (peer(1), peer(2));
    assert!(matches!(
        acquire(&mut t, &fi, o, &[]),
        AcquireResult::Reserved(_)
    ));
    for k in 0..4 {
        assert_eq!(t.wants_chunk(p0, k, o, false), WantChunk::Request);
    }
    assert!(matches!(
        acquire(&mut t, &fi, h, &[p0]),
        AcquireResult::Helping(_)
    ));
    for k in (0..4).rev() {
        assert_eq!(t.wants_chunk(p0, k, h, false), WantChunk::Skip);
    }
    t.walk_ended(p0, h);
    // Both choke us: their requests are gone, whether walking or not, owner or not.
    assert_eq!(t.on_choked(h), 1);
    assert_eq!(t.on_choked(o), 1);
    let info = t.get_inflight(p0).unwrap();
    assert!(
        (0..4).all(|k| !info.is_asked(k)),
        "nothing counts as asked any more"
    );
    assert!(t.rewalk.contains(&p0));
    // The owner walks it again once unchoked.
    assert!(matches!(acquire(&mut t, &fi, o, &[p0]), AcquireResult::Helping(x) if x == p0));
    assert_eq!(t.wants_chunk(p0, 0, o, false), WantChunk::Request);
}

/// S2. A request the peer's own queue refused (an entry from before) is not recorded as asked.
#[test]
fn s2_a_refused_request_is_not_recorded_as_asked() {
    let (mut t, fi) = tracker(3);
    let p0 = p(&t, 0);
    assert!(matches!(
        acquire(&mut t, &fi, peer(1), &[]),
        AcquireResult::Reserved(_)
    ));
    assert_eq!(t.wants_chunk(p0, 2, peer(1), false), WantChunk::Request);
    t.unask(p0, 2, peer(1));
    assert!(!t.get_inflight(p0).unwrap().is_asked(2));
    // Only the peer's own ask is undone.
    assert!(matches!(
        acquire(&mut t, &fi, peer(2), &[p0]),
        AcquireResult::Helping(_)
    ));
    assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
    t.unask(p0, 3, peer(1));
    assert!(t.get_inflight(p0).unwrap().is_asked(3));
}

/// S2, the steal case. A helper that steals the piece asks again the chunks it asked as a helper
/// (its own queue decides whether they are still outstanding).
#[test]
fn s2_a_stealer_re_requests_what_it_asked_before() {
    let (mut t, fi) = tracker(3);
    let p0 = p(&t, 0);
    let (o, y) = (peer(1), peer(2));
    assert!(matches!(
        acquire(&mut t, &fi, o, &[]),
        AcquireResult::Reserved(_)
    ));
    assert!(matches!(
        acquire(&mut t, &fi, y, &[p0]),
        AcquireResult::Helping(_)
    ));
    assert_eq!(t.wants_chunk(p0, 3, y, false), WantChunk::Request);
    t.walk_ended(p0, y);
    t.inflight.get_mut(&p0).unwrap().started = Instant::now() - Duration::from_secs(60);
    let r = acquire_p(&mut t, &fi, y, vec![], &[], Some(Duration::from_millis(1)));
    assert!(
        matches!(r, AcquireResult::Stolen { piece, .. } if piece == p0),
        "{r:?}"
    );
    assert_eq!(t.wants_chunk(p0, 3, y, false), WantChunk::Request);
}

/// R2 (S3). The endgame pass duplicates only chunks whose asker delivered nothing of this piece for
/// HELPER_IDLE (or is gone): a healthy owner's outstanding chunks are not fetched again.
#[test]
fn r2_endgame_leaves_a_healthy_owners_chunks_alone() {
    let (mut t, fi) = tracker(3);
    let p0 = p(&t, 0);
    assert!(matches!(
        acquire(&mut t, &fi, peer(1), &[]),
        AcquireResult::Reserved(_)
    ));
    assert_eq!(t.wants_chunk(p0, 0, peer(1), false), WantChunk::Request);
    assert_eq!(t.wants_chunk(p0, 1, peer(1), false), WantChunk::Request);
    let mut dup = 0;
    for h in 2..5u8 {
        assert!(matches!(
            acquire(&mut t, &fi, peer(h), &[p0]),
            AcquireResult::Helping(_)
        ));
        for k in (0..4).rev() {
            let _ = t.wants_chunk(p0, k, peer(h), false);
        }
        for k in (0..4).rev() {
            if t.wants_chunk(p0, k, peer(h), true) == WantChunk::Request {
                dup += 1;
            }
        }
    }
    assert!(!t.get_inflight(p0).unwrap().owner_idle());
    assert_eq!(dup, 0, "nobody's live outstanding chunk is fetched twice");
    // The owner goes idle: now its chunks are duplicated (once: the asker becomes the helper).
    backdate_owner(&mut t, p0, HELPER_IDLE.as_secs() + 1);
    assert_eq!(t.wants_chunk(p0, 0, peer(2), true), WantChunk::Request);
    assert_eq!(t.wants_chunk(p0, 0, peer(3), true), WantChunk::Skip);
    // A walker that went idle too has its chunks duplicated.
    t.inflight.get_mut(&p0).unwrap().contributors[0].last_chunk_at =
        Instant::now() - Duration::from_secs(HELPER_IDLE.as_secs() + 1);
    assert_eq!(t.wants_chunk(p0, 0, peer(3), true), WantChunk::Request);
}

/// S4. A peer walking a piece of its own that nobody waits on switches, between chunks, to help a
/// waited piece under the cap; its own piece is walked again by it afterwards.
#[test]
fn s4_an_owner_switches_to_help_between_chunks() {
    let (mut t, fi) = tracker(3);
    let AcquireResult::Reserved(p0) = acquire(&mut t, &fi, peer(1), &[]) else {
        panic!()
    };
    let AcquireResult::Reserved(p1) = acquire(&mut t, &fi, peer(2), &[]) else {
        panic!()
    };
    assert_eq!(t.wants_chunk(p1, 0, peer(2), false), WantChunk::Request);
    // A read now waits on p0.
    assert!(t.could_help(&[p0], peer(2), |_| true, p1));
    assert_eq!(t.switch_to_help(&[p0], peer(2), |_| true, p1), Some(p0));
    assert!(
        t.get_inflight(p0)
            .unwrap()
            .contributors
            .iter()
            .any(|c| c.peer == peer(2) && c.walking)
    );
    // Its own piece stays its own, to be walked again.
    assert_eq!(t.get_inflight(p1).unwrap().peer, peer(2));
    t.walk_ended(p0, peer(2));
    assert!(matches!(acquire(&mut t, &fi, peer(2), &[]), AcquireResult::Helping(x) if x == p1));
    // Not for the waited piece itself, not without the piece, not over a full cap.
    assert!(!t.could_help(&[p1], peer(2), |_| true, p1));
    assert!(!t.could_help(&[p0], peer(3), |_| false, p1));
}

/// Nit: a pause while a piece is being hashed queues it again (a resumed torrent fetches it), as
/// it does for in-flight pieces.
#[test]
fn n_pause_during_hashing_requeues_the_piece() {
    let (mut t, fi) = tracker(2);
    let AcquireResult::Reserved(p0) = acquire(&mut t, &fi, peer(1), &[]) else {
        panic!()
    };
    for c in 0..4 {
        let _ = write_by(&mut t, p0.get(), c, peer(1));
    }
    t.take_inflight(p0).unwrap();
    let fp: FilePriorities = (0..fi.len()).collect();
    let chunks = t.into_chunks();
    assert!(chunks.iter_queued_pieces(&fp, &fi).any(|x| x == p0));
}

/// Nit: a contributor forgotten (the list is full) has its asked chunks forgotten too.
#[test]
fn n_a_forgotten_contributor_forgets_its_asks() {
    let (mut t, fi) = tracker(2);
    let AcquireResult::Reserved(p0) = acquire(&mut t, &fi, peer(1), &[]) else {
        panic!()
    };
    assert!(matches!(
        acquire(&mut t, &fi, peer(2), &[p0]),
        AcquireResult::Helping(_)
    ));
    assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
    t.walk_ended(p0, peer(2));
    #[allow(clippy::cast_possible_truncation)]
    for i in 0..MAX_CONTRIBUTORS as u8 {
        let info = t.inflight.get_mut(&p0).unwrap();
        info.remember(Contributor::walker(peer(100 + i)));
        info.contributors.last_mut().unwrap().walking = false;
    }
    let info = t.get_inflight(p0).unwrap();
    assert!(!info.is_contributor(peer(2)));
    assert!(!info.is_asked(3));
}

/// Nit (and R5): on the owner's death the contributor that delivered within HELPER_IDLE is
/// promoted, before a walking or a more recent one that did not.
#[test]
fn n_promotion_prefers_a_delivering_contributor() {
    let (mut t, fi) = tracker(3);
    let (o, d, w) = (peer(1), peer(2), peer(3));
    let AcquireResult::Reserved(p0) = acquire(&mut t, &fi, o, &[]) else {
        panic!()
    };
    assert!(matches!(
        acquire(&mut t, &fi, d, &[p0]),
        AcquireResult::Helping(_)
    ));
    t.walk_ended(p0, d);
    assert!(matches!(
        acquire(&mut t, &fi, w, &[p0]),
        AcquireResult::Helping(_)
    ));
    let old = Instant::now() - Duration::from_secs(60);
    for c in &mut t.inflight.get_mut(&p0).unwrap().contributors {
        c.last_chunk_at = old;
    }
    // d delivers now; w walks but delivered nothing for long.
    let _ = write_by(&mut t, p0.get(), 2, d);
    t.release_pieces_owned_by(o);
    assert_eq!(t.get_inflight(p0).unwrap().peer, d);
}
