// Second review: a model of the requester/writer/completer loops over the real tracker, driven by
// seeded random schedules, and the findings as tests of the fixed behaviour.
use super::*;
use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
use librqbit_core::lengths::Lengths;
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

const CHUNK: u32 = 16384;

fn peer(id: u8) -> PeerHandle {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
}

fn tracker_n(num_pieces: u32, chunks_per_piece: u32) -> (PieceTracker, FileInfos) {
    let pl = CHUNK * chunks_per_piece;
    let total_length = pl as u64 * num_pieces as u64;
    let lengths = Lengths::new(total_length, pl).unwrap();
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

fn acq(
    t: &mut PieceTracker,
    fi: &FileInfos,
    who: PeerHandle,
    waited: &[ValidPieceIndex],
    avg: Option<Duration>,
) -> AcquireResult {
    let fp: FilePriorities = (0..fi.len()).collect();
    t.acquire_piece(AcquireRequest {
        peer: who,
        peer_avg_time: avg,
        priority_pieces: std::iter::empty(),
        waited_pieces: waited,
        file_priorities: &fp,
        file_infos: fi,
        peer_has_piece: |_| true,
        can_steal: |_| true,
    })
}

fn write_by(t: &mut PieceTracker, piece: u32, chunk: u32, by: PeerHandle) -> ChunkMarkingResult {
    let data = vec![0u8; CHUNK as usize];
    t.mark_chunk_downloaded(&Piece::from_data(piece, chunk * CHUNK, &data[..]), by)
        .unwrap()
}

fn vp(t: &PieceTracker, i: u32) -> ValidPieceIndex {
    t.chunks().get_lengths().validate_piece_index(i).unwrap()
}

// ---------------------------------------------------------------------------------------------
// A model of the requester / writer / completer loops of live/mod.rs over the real PieceTracker,
// driven by a seeded random schedule. Each peer has a model of its request queue (what our
// LivePeerState.inflight_requests holds) and of what the remote will really answer.
// ---------------------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap()
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Default, Clone)]
struct MPeer {
    dead: bool,
    choked: bool,
    /// Our queue (inflight_requests).
    queue: BTreeSet<(u32, u32)>,
    /// Requests in our queue the remote will never answer (it dropped them on a choke that raced
    /// our send).
    ghosts: BTreeSet<(u32, u32)>,
    /// Stalled: delivers nothing during the chaos phase.
    stalled: bool,
}

struct Model {
    t: PieceTracker,
    fi: FileInfos,
    peers: Vec<MPeer>,
    hashing: Vec<ValidPieceIndex>,
    completed_twice: u32,
    selected: bool,
    violations: Vec<String>,
}

impl Model {
    fn new(pieces: u32, cpp: u32, npeers: usize) -> Self {
        let (t, fi) = tracker_n(pieces, cpp);
        Self {
            t,
            fi,
            peers: vec![MPeer::default(); npeers],
            hashing: vec![],
            completed_twice: 0,
            selected: true,
            violations: vec![],
        }
    }

    fn h(i: usize) -> PeerHandle {
        peer(u8::try_from(i + 1).unwrap())
    }

    fn total(&self) -> u32 {
        self.t.chunks().get_lengths().total_pieces()
    }

    fn cpp(&self, p: ValidPieceIndex) -> u32 {
        self.t.chunks().get_lengths().chunks_per_piece(p)
    }

    fn check(&mut self, what: &str) {
        for i in 0..self.total() {
            let p = vp(&self.t, i);
            let have = self.t.chunks().is_piece_have(p);
            let inflight = self.t.get_inflight(p).is_some();
            let hashing = self.t.is_hashing(p);
            if have && inflight {
                self.violations
                    .push(format!("{what}: piece {i} have AND in flight"));
            }
            if hashing && inflight {
                self.violations
                    .push(format!("{what}: piece {i} hashing AND in flight"));
            }
            if have && hashing {
                self.violations
                    .push(format!("{what}: piece {i} have AND hashing"));
            }
            let all = (0..self.cpp(p)).all(|c| self.t.chunks().is_chunk_downloaded(p, c));
            if all && !have && !inflight && !hashing && self.selected {
                self.violations.push(format!(
                    "{what}: piece {i} all chunks written, not have/in flight/hashing: stuck"
                ));
            }
        }
    }

    /// The `ours` closure of write_to_disk followed by mark_chunk_downloaded and the completer.
    fn deliver(&mut self, i: usize, piece: u32, chunk: u32) {
        let who = Self::h(i);
        let p = vp(&self.t, piece);
        if self.t.chunks().is_piece_have(p) || self.t.is_hashing(p) {
            return;
        }
        match self.t.get_inflight(p) {
            Some(inf) if inf.is_contributor(who) => {}
            _ => return,
        }
        match write_by(&mut self.t, piece, chunk, who) {
            ChunkMarkingResult::Completed => match self.t.take_inflight(p) {
                Some(taken) => {
                    // cancel_piece_requests
                    for c in &taken.contributors {
                        if let Some(j) = (0..self.peers.len()).find(|&j| Self::h(j) == *c) {
                            self.peers[j].queue.retain(|(pp, _)| *pp != piece);
                            self.peers[j].ghosts.retain(|(pp, _)| *pp != piece);
                        }
                    }
                    self.hashing.push(p);
                }
                None => self
                    .violations
                    .push(format!("Completed but not in flight: piece {piece}")),
            },
            ChunkMarkingResult::PreviouslyCompleted | ChunkMarkingResult::NotCompleted => {}
        }
    }

    /// One whole requester walk of peer i (acquire + both passes), as task_peer_chunk_requester.
    fn walk(&mut self, i: usize, waited: &[ValidPieceIndex], steal: bool) {
        if self.peers[i].dead || self.peers[i].choked {
            return;
        }
        let who = Self::h(i);
        let avg = steal.then_some(Duration::from_nanos(1));
        let (piece, helping) = match acq(&mut self.t, &self.fi, who, waited, avg) {
            AcquireResult::Reserved(p) => (p, false),
            AcquireResult::Stolen { piece, from_peer } => {
                // on_steal: cancel the old owner's requests for the piece.
                if let Some(j) = (0..self.peers.len()).find(|&j| Self::h(j) == from_peer) {
                    self.peers[j].queue.retain(|(pp, _)| *pp != piece.get());
                    self.peers[j].ghosts.retain(|(pp, _)| *pp != piece.get());
                }
                (piece, false)
            }
            AcquireResult::Helping(p) => (p, true),
            AcquireResult::NoneAvailable => return,
        };
        let n = self.cpp(piece);
        'piece: for endgame in [false, true] {
            for k in 0..n {
                let c = if helping { n - 1 - k } else { k };
                if !helping {
                    let w: Vec<_> = waited.iter().copied().filter(|w| *w != piece).collect();
                    if let Some(_w) = self.t.switch_to_help(&w, who, |_| true, piece) {
                        // Its unserved requests of its own unwaited pieces are cancelled.
                        for left in self.t.leave_unwaited(who, &w) {
                            self.peers[i].queue.retain(|(pp, _)| *pp != left.get());
                        }
                        // The real loop walks _w next; the model's next walk does (0a/0b).
                        break 'piece;
                    }
                }
                match self.request(i, piece, c, endgame) {
                    WantChunk::Request => {}
                    WantChunk::Skip => continue,
                    WantChunk::Stop => break 'piece,
                }
                // add_inflight_request: false -> continue (recorded anyway).
                self.peers[i].queue.insert((piece.get(), c));
            }
        }
        self.t.walk_ended(piece, who);
    }

    /// wants_chunk, and Cancel to the stale asker it takes the chunk over from.
    fn request(&mut self, i: usize, p: ValidPieceIndex, c: u32, endgame: bool) -> WantChunk {
        let (r, from) = self.t.request_chunk(p, c, Self::h(i), endgame);
        if let Some(j) = from.and_then(|f| (0..self.peers.len()).find(|&j| Self::h(j) == f)) {
            self.peers[j].queue.remove(&(p.get(), c));
        }
        r
    }

    fn choke(&mut self, i: usize) {
        self.peers[i].choked = true;
        self.peers[i].queue.clear();
        self.peers[i].ghosts.clear();
        self.t.on_choked(Self::h(i));
    }

    fn die(&mut self, i: usize) {
        if self.peers[i].dead {
            return;
        }
        self.peers[i].dead = true;
        self.peers[i].queue.clear();
        self.peers[i].ghosts.clear();
        self.t.release_pieces_owned_by(Self::h(i));
    }

    fn deliver_one(&mut self, i: usize, rng: &mut Rng) {
        let pr = &self.peers[i];
        if pr.dead {
            return;
        }
        let real: Vec<_> = pr.queue.difference(&pr.ghosts).copied().collect();
        if real.is_empty() {
            return;
        }
        let (piece, chunk) = real[rng.index(real.len())];
        self.peers[i].queue.remove(&(piece, chunk));
        self.deliver(i, piece, chunk);
    }

    fn verdict(&mut self, rng: &mut Rng) {
        if self.hashing.is_empty() {
            return;
        }
        let p = self.hashing.remove(rng.index(self.hashing.len()));
        if !self.t.is_hashing(p) {
            return; // a pause took it (not modelled) or already handled
        }
        match rng.below(6) {
            0 => self.t.mark_piece_hash_failed(p),
            1 => self.t.mark_shared_piece_hash_failed(p),
            2 => self.t.abort_hashing(p),
            _ => {
                if self.t.chunks().is_piece_have(p) {
                    self.completed_twice += 1;
                }
                self.t.mark_piece_hash_ok(p);
            }
        }
    }

    fn waited(&self, rng: &mut Rng) -> Vec<ValidPieceIndex> {
        let n = self.total();
        match rng.below(3) {
            0 => vec![],
            _ => vec![vp(&self.t, u32::try_from(rng.below(u64::from(n))).unwrap())],
        }
    }

    fn chaos(&mut self, rng: &mut Rng, ops: usize) {
        let np = self.peers.len();
        for _ in 0..ops {
            let i = rng.index(np);
            let w = self.waited(rng);
            let op = rng.below(100);
            let label;
            match op {
                0..=29 => {
                    label = "walk";
                    self.walk(i, &w, false)
                }
                30..=31 => {
                    label = "steal";
                    for inf in self.t.inflight.values_mut() {
                        inf.started = Instant::now() - Duration::from_secs(60);
                    }
                    self.walk(i, &w, true)
                }
                32..=61 => {
                    label = "deliver";
                    if !self.peers[i].stalled {
                        self.deliver_one(i, rng)
                    }
                }
                62..=71 => {
                    label = "verdict";
                    self.verdict(rng)
                }
                72..=75 => {
                    label = "choke";
                    self.choke(i)
                }
                76..=81 => {
                    label = "unchoke";
                    self.peers[i].choked = false
                }
                82 => {
                    label = "die";
                    self.die(i)
                }
                83..=85 => {
                    label = "reselect";
                    if self.selected {
                        self.t.update_only_files(&self.fi, &HashSet::new()).unwrap();
                        self.selected = false;
                    } else {
                        self.t
                            .update_only_files(&self.fi, &[0usize].into_iter().collect())
                            .unwrap();
                        self.selected = true;
                    }
                }
                86..=88 => {
                    label = "stall-toggle";
                    self.peers[i].stalled = !self.peers[i].stalled
                }
                _ => {
                    label = "walk-waited-inflight";
                    // A read waits on an in-flight piece (the interesting case).
                    let w: Vec<_> = self.t.inflight.keys().copied().take(1).collect();
                    self.walk(i, &w, false)
                }
            }
            self.check(label);
        }
    }

    /// Everyone alive is unchoked and delivers what it was asked; the reader waits on the first
    /// missing piece. Every selected piece must become have.
    fn settle(&mut self, rng: &mut Rng, rounds: usize) -> bool {
        if !self.selected {
            self.t
                .update_only_files(&self.fi, &[0usize].into_iter().collect())
                .unwrap();
            self.selected = true;
        }
        // Keep one peer alive.
        if self.peers.iter().all(|p| p.dead) {
            self.peers.push(MPeer::default());
        }
        for p in &mut self.peers {
            p.choked = false;
            p.stalled = false;
        }
        for _ in 0..rounds {
            let missing: Vec<_> = (0..self.total())
                .map(|i| vp(&self.t, i))
                .filter(|p| !self.t.chunks().is_piece_have(*p))
                .collect();
            if missing.is_empty() {
                return true;
            }
            let w = vec![missing[0]];
            for i in 0..self.peers.len() {
                self.walk(i, &w, false);
                while !self.peers[i].dead
                    && self.peers[i]
                        .queue
                        .difference(&self.peers[i].ghosts)
                        .next()
                        .is_some()
                {
                    self.deliver_one(i, rng);
                }
            }
            while !self.hashing.is_empty() {
                let p = self.hashing.remove(0);
                if self.t.is_hashing(p) {
                    self.t.mark_piece_hash_ok(p);
                }
            }
            self.check("settle");
        }
        false
    }
}

fn run_model(seeds: u64) -> (u64, Vec<String>, u32) {
    let mut stuck = 0;
    let mut viol = vec![];
    let mut twice = 0;
    for seed in 1..=seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut m = Model::new(4, 6, 4);
        m.chaos(&mut rng, 300);
        if !m.settle(&mut rng, 60) {
            stuck += 1;
            if stuck <= 3 {
                let missing: Vec<_> = (0..m.total())
                    .map(|i| vp(&m.t, i))
                    .filter(|p| !m.t.chunks().is_piece_have(*p))
                    .map(|p| {
                        let inf = m.t.get_inflight(p).map(|i| {
                            (
                                i.peer,
                                i.contributors
                                    .iter()
                                    .map(|c| (c.peer, c.walking))
                                    .collect::<Vec<_>>(),
                                i.asked.clone(),
                            )
                        });
                        format!(
                            "piece {} chunks {:?} inflight {:?} hashing {}",
                            p.get(),
                            (0..m.cpp(p))
                                .map(|c| m.t.chunks().is_chunk_downloaded(p, c))
                                .collect::<Vec<_>>(),
                            inf,
                            m.t.is_hashing(p)
                        )
                    })
                    .collect();
                viol.push(format!("seed {seed} stuck: {missing:?}"));
            }
        }
        twice += m.completed_twice;
        viol.extend(
            m.violations
                .into_iter()
                .take(3)
                .map(|v| format!("seed {seed}: {v}")),
        );
    }
    (stuck, viol, twice)
}

/// B1 every end: no interleaving of acquire/steal/help/switch, chunk delivery, hash ok/fail/
/// abort, deselect/reselect, choke/unchoke, death, stalls leaves a piece have and in flight,
/// hashing and in flight, completed twice, or all-written and owned by nobody; and once peers are
/// healthy again every piece completes (liveness), when no choke races a request.
#[test]
fn model_invariants_and_liveness_without_the_choke_race() {
    let (stuck, viol, twice) = run_model(3000);
    assert_eq!(twice, 0, "completed twice");
    assert!(viol.is_empty(), "{}", viol.join("\n"));
    assert_eq!(stuck, 0);
}

fn age_everything(t: &mut PieceTracker, piece: ValidPieceIndex, secs: u64) {
    let old = Instant::now() - Duration::from_secs(secs);
    let i = t.inflight.get_mut(&piece).unwrap();
    i.started = old;
    i.owner_last_chunk_at = old;
    i.owner_pace_base.0 = old;
    for c in &mut i.contributors {
        c.last_chunk_at = old;
        c.delivered_at = old;
        c.pace_base.0 = old;
    }
}

/// A helper asks a healthy owner's chunk and stalls; the reader then goes elsewhere. The piece is
/// not waited on any more, yet once nobody makes progress on it its owner walks it again, or,
/// with the owner silent, a past contributor; one at a time, not while it progresses.
#[test]
fn sf1_an_unwaited_piece_with_a_stalled_helper_is_walked_again() {
    let (mut t, fi) = tracker_n(1, 4);
    let (o, h, g) = (peer(1), peer(2), peer(3));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert_eq!(t.wants_chunk(p0, 0, o, false), WantChunk::Request);
    for w in [h, g] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[p0], None),
            AcquireResult::Helping(_)
        ));
    }
    assert_eq!(t.wants_chunk(p0, 3, h, false), WantChunk::Request); // then stalls
    for c in 1..3 {
        assert_eq!(t.wants_chunk(p0, c, o, false), WantChunk::Request);
    }
    for c in 0..3 {
        let _ = write_by(&mut t, 0, c, o);
    }
    for w in [o, h, g] {
        t.walk_ended(p0, w);
    }
    // It progressed just now: left alone.
    for w in [o, g] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[], None),
            AcquireResult::NoneAvailable
        ));
    }
    let mut old = t.inflight.clone();
    age_everything(&mut t, p0, 4);
    // Not the stalled asker, not a stranger; the owner, once.
    for w in [h, peer(9)] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[], None),
            AcquireResult::NoneAvailable
        ));
    }
    std::mem::swap(&mut old, &mut t.inflight);
    age_everything(&mut t, p0, 4);
    assert!(matches!(acq(&mut t, &fi, o, &[], None), AcquireResult::Helping(x) if x == p0));
    assert!(
        matches!(acq(&mut t, &fi, g, &[], None), AcquireResult::NoneAvailable),
        "one at a time"
    );
    assert_eq!(t.wants_chunk(p0, 3, o, true), WantChunk::Request);
    // The owner stalls as well: after another silence the past contributor takes it.
    age_everything(&mut t, p0, 4);
    assert!(matches!(
        acq(&mut t, &fi, o, &[], None),
        AcquireResult::NoneAvailable
    ));
    assert!(matches!(acq(&mut t, &fi, g, &[], None), AcquireResult::Helping(x) if x == p0));
    assert_eq!(t.wants_chunk(p0, 3, g, true), WantChunk::Request);
    assert!(matches!(
        write_by(&mut t, 0, 3, g),
        ChunkMarkingResult::Completed
    ));
}

/// A shared piece still tells its owner's pace: what the whole piece would have taken it.
#[test]
fn sf1_a_shared_piece_gives_its_owner_a_piece_time() {
    let (mut t, fi) = tracker_n(1, 8);
    let (o, h) = (peer(1), peer(2));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert!(matches!(
        acq(&mut t, &fi, h, &[p0], None),
        AcquireResult::Helping(_)
    ));
    for c in 0..2 {
        let _ = write_by(&mut t, 0, c, o);
    }
    for c in 2..8 {
        let _ = write_by(&mut t, 0, c, h);
    }
    t.inflight.get_mut(&p0).unwrap().owner_pace_base = (Instant::now() - Duration::from_secs(2), 0);
    let taken = t.take_inflight(p0).unwrap();
    let est = taken.owner_piece_time.unwrap();
    // Two chunks in 2 s: eight in 8 s.
    assert!(
        est >= Duration::from_secs(8) && est < Duration::from_secs(9),
        "{est:?}"
    );
    assert_eq!(taken.contributors[0], o);
}

/// Switching to a waited piece gives up the peer's unserved requests of its own unwaited pieces
/// (cancelled, so the waited chunks are next in line); all are walked again later.
#[test]
fn sf2_switching_leaves_the_own_unwaited_pieces() {
    let (mut t, fi) = tracker_n(4, 4);
    let (me, other) = (peer(1), peer(2));
    let mut own = vec![];
    for _ in 0..2 {
        let AcquireResult::Reserved(p) = acq(&mut t, &fi, me, &[], None) else {
            panic!()
        };
        for c in 0..4 {
            assert_eq!(t.wants_chunk(p, c, me, false), WantChunk::Request);
        }
        own.push(p);
    }
    let AcquireResult::Reserved(w) = acq(&mut t, &fi, other, &[], None) else {
        panic!()
    };
    let _ = write_by(&mut t, own[0].get(), 0, me);
    assert_eq!(t.switch_to_help(&[w], me, |_| true, own[1]), Some(w));
    let mut left = t.leave_unwaited(me, &[w]);
    left.sort_unstable_by_key(|p| p.get());
    assert_eq!(left, own);
    t.walk_ended(w, me);
    let mut again = vec![];
    for _ in 0..2 {
        let AcquireResult::Helping(p) = acq(&mut t, &fi, me, &[], None) else {
            panic!()
        };
        for c in (0..4).rev() {
            if t.wants_chunk(p, c, me, false) == WantChunk::Request {
                again.push((p, c));
            }
        }
        t.walk_ended(p, me);
    }
    again.sort_unstable_by_key(|(p, c)| (p.get(), *c));
    let want: Vec<_> = own
        .iter()
        .flat_map(|p| (0..4).map(move |c| (*p, c)))
        .filter(|x| *x != (own[0], 0))
        .collect();
    assert_eq!(again, want, "each unwritten chunk once");
}

/// A take-over names the peer to send Cancel to only if that peer went silent on the piece; an
/// endgame duplicate of a live ask leaves both requests out.
#[test]
fn sf2_only_a_silent_asker_is_cancelled_on_takeover() {
    let (mut t, fi) = tracker_n(1, 4);
    let (o, h, g) = (peer(1), peer(2), peer(3));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert_eq!(t.request_chunk(p0, 0, o, false), (WantChunk::Request, None));
    for w in [h, g] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[p0], None),
            AcquireResult::Helping(_)
        ));
    }
    assert_eq!(t.request_chunk(p0, 0, h, true), (WantChunk::Request, None));
    age_everything(&mut t, p0, 4);
    assert_eq!(
        t.request_chunk(p0, 0, g, true),
        (WantChunk::Request, Some(h))
    );
    assert_eq!(t.request_chunk(p0, 0, g, true), (WantChunk::Skip, None));
}

/// A slow helper that still delivers does not keep the chunks it reaches late to itself: a walker
/// that finished is let back in for them, as it is for a slow owner's.
#[test]
fn sf3_a_slow_helper_lets_a_finished_walker_back_in() {
    let (mut t, fi) = tracker_n(1, 16);
    let (o, h, g) = (peer(1), peer(2), peer(3));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert_eq!(t.wants_chunk(p0, 0, o, false), WantChunk::Request);
    for w in [h, g] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[p0], None),
            AcquireResult::Helping(_)
        ));
    }
    for c in (1..16).rev() {
        assert_eq!(t.wants_chunk(p0, c, h, false), WantChunk::Request);
    }
    let _ = write_by(&mut t, 0, 0, o);
    let _ = write_by(&mut t, 0, 15, h);
    let _ = write_by(&mut t, 0, 14, h);
    t.walk_ended(p0, g);
    // Fast so far: its chunks are near.
    assert!(!t.may_help(p0, g, true));
    // Two chunks in 2 s: chunk 1 is twelve chunks (12 s) behind.
    let c = t.inflight.get_mut(&p0).unwrap();
    c.contributors
        .iter_mut()
        .find(|c| c.peer == h)
        .unwrap()
        .pace_base = (Instant::now() - Duration::from_secs(2), 0);
    assert!(t.may_help(p0, g, true));
    // It serves them backward, as it asked them: 13 is next, 1 is last.
    let info = t.get_inflight(p0).unwrap();
    assert!(!t.too_late(p0, info, h, 13));
    assert!(t.too_late(p0, info, h, 1));
    // Down to the one it sends next: left to it.
    for c in 1..13 {
        let _ = write_by(&mut t, 0, c, o);
    }
    let w = t.get_inflight(p0).unwrap().written;
    for c in &mut t.inflight.get_mut(&p0).unwrap().contributors {
        c.ended_at_written = w;
    }
    assert!(!t.may_help(p0, g, true));
}

/// A piece that failed its hash with several writers is single-source until it completes, no
/// longer (it may be fetched again after a re-check).
#[test]
fn sf4_no_share_ends_when_the_piece_completes() {
    let (mut t, fi) = tracker_n(1, 1);
    let (o, h) = (peer(1), peer(2));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    let _ = t.take_inflight(p0);
    t.mark_shared_piece_hash_failed(p0);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert!(!t.may_help(p0, h, true));
    let _ = t.take_inflight(p0);
    t.mark_piece_hash_failed(p0);
    assert!(
        t.no_share.contains(&p0),
        "still, after a single-source failure"
    );
    t.mark_piece_hash_ok(p0);
    assert!(t.no_share.is_empty());
}

/// A waited piece with a stalled asker (each role), after HELPER_IDLE: some live peer asks every
/// unwritten chunk within a bounded number of rounds of the real walk.
#[test]
fn waited_piece_liveness_over_stalled_roles() {
    for cpp in [1u32, 4, 16, 64, 256] {
        for stalled in 0..8u8 {
            // Peers 1..=8, peer 1 owns; peers up to `stalled` ask and never deliver; 8 is good.
            let (mut t, fi) = tracker_n(1, cpp);
            let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
                panic!()
            };
            for w in 1..=stalled.max(1) {
                if w > 1
                    && !matches!(
                        acq(&mut t, &fi, peer(w), &[p0], None),
                        AcquireResult::Helping(_)
                    )
                {
                    continue;
                }
                for k in 0..cpp {
                    // 128: the default request window.
                    if k < 128 {
                        let _ =
                            t.wants_chunk(p0, if w == 1 { k } else { cpp - 1 - k }, peer(w), false);
                    }
                }
            }
            let mut rounds = 0;
            while !(0..cpp).all(|c| t.chunks().is_chunk_downloaded(p0, c)) {
                rounds += 1;
                assert!(rounds < 200, "cpp {cpp}, stalled {stalled}: no progress");
                age_everything(&mut t, p0, 4); // everyone silent for 4 s
                if !matches!(
                    acq(&mut t, &fi, peer(8), &[p0], None),
                    AcquireResult::Helping(_)
                ) {
                    continue;
                }
                let mut got = vec![];
                for e in [false, true] {
                    for c in (0..cpp).rev() {
                        if t.wants_chunk(p0, c, peer(8), e) == WantChunk::Request {
                            got.push(c);
                        }
                    }
                }
                for c in got {
                    let _ = write_by(&mut t, 0, c, peer(8));
                }
                t.walk_ended(p0, peer(8));
            }
        }
    }
}
