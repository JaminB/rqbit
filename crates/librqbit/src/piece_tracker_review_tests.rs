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
