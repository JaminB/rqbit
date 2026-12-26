// Added by JaminB, 2026: tests of the helpers on a waited piece.
//
// Third review: a timed simulation, the model with time, and single findings.
use super::*;
use std::collections::VecDeque;

fn advance(t: &mut PieceTracker, d: Duration) {
    for i in t.inflight.values_mut() {
        i.started -= d;
        i.in_flight_since -= d;
        i.owner_last_chunk_at -= d;
        i.owner_pace_base.0 -= d;
        i.owner_since -= d;
        for c in &mut i.contributors {
            c.last_chunk_at -= d;
            c.delivered_at -= d;
            c.pace_base.0 -= d;
            c.joined -= d;
        }
    }
}

struct Sim {
    n: usize,
    cpp: u32,
    rtt: u64,                   // ms from asking to the first byte
    chunk_ms: fn(usize) -> u64, // ms a chunk, by peer (0 owns)
    silent_until: u64,
    seed: u64,
    late: u64, // ms after which peers beyond the first 7 come
    waited: bool,
}
#[derive(Default, Debug)]
struct Out {
    done_ms: Option<u64>,
    requests: u32,
    walks: u32,
    unknown: u32,
    not_ours: u32,
    left_outstanding: usize,
    max_dup: usize,
    max_contrib: usize,
}

impl Sim {
    fn run(&self) -> Out {
        let mut out = Out::default();
        let mut rng = Rng(self.seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (mut t, fi) = tracker_n(1, self.cpp);
        let p0 = vp(&t, 0);
        let h = |i: usize| peer(u8::try_from(i + 1).unwrap());
        let ix = |a: PeerHandle| (0..self.n).find(|&j| h(j) == a).unwrap();
        // our queue; the remote's queue (chunk, ready at); what it is sending (chunk, done at)
        let mut ours: Vec<BTreeSet<u32>> = vec![Default::default(); self.n];
        let mut remote: Vec<VecDeque<(u32, u64)>> = vec![Default::default(); self.n];
        let mut sending: Vec<Option<(u32, u64)>> = vec![None; self.n];
        let mut poll: Vec<u64> = (0..self.n)
            .map(|i| {
                if i == 0 {
                    0
                } else {
                    self.late * u64::from(i > 6) + rng.below(1000)
                }
            })
            .collect();
        let step = 5;
        let mut now = 0;
        while now < 120_000 {
            for i in 0..self.n {
                // the remote
                if let Some((c, at)) = sending[i]
                    && at <= now
                    && now >= self.silent_until
                {
                    sending[i] = None;
                    if !ours[i].remove(&c) {
                        out.unknown += 1; // not in our queue: not written
                    } else if !t.get_inflight(p0).is_some_and(|f| f.is_contributor(h(i))) {
                        out.not_ours += 1;
                    } else {
                        match write_by(&mut t, 0, c, h(i)) {
                            ChunkMarkingResult::Completed => {
                                for who in t.take_inflight(p0).unwrap().contributors {
                                    ours[ix(who)].clear();
                                }
                                out.done_ms = Some(now);
                                out.left_outstanding = ours.iter().map(|o| o.len()).sum();
                                return out;
                            }
                            _ => poll.iter_mut().for_each(|p| *p = (*p).min(now + 1)),
                        }
                    }
                }
                if sending[i].is_none() && remote[i].front().is_some_and(|(_, r)| *r <= now) {
                    let (c, _) = remote[i].pop_front().unwrap();
                    sending[i] = Some((c, now + (self.chunk_ms)(i)));
                }
                // our requester
                if poll[i] > now {
                    continue;
                }
                let w: &[_] = if self.waited { &[p0] } else { &[] };
                for _ in 0..50 {
                    // Those that come later have a mean piece time.
                    let avg = Duration::from_millis((self.chunk_ms)(i) * u64::from(self.cpp));
                    let avg = (self.late > 0 && i > 6).then_some(avg);
                    let helping = match acq(&mut t, &fi, h(i), w, avg) {
                        AcquireResult::Reserved(_) => false,
                        AcquireResult::Helping(_) => true,
                        _ => {
                            poll[i] = now + 1000;
                            break;
                        }
                    };
                    for e in [false, true] {
                        for k in 0..self.cpp {
                            let c = if helping { self.cpp - 1 - k } else { k };
                            if t.request_chunk(p0, c, h(i), e, self.waited) == WantChunk::Request {
                                assert!(ours[i].insert(c), "asked twice while still out");
                                out.requests += 1;
                                remote[i].push_back((c, now + self.rtt));
                            }
                        }
                    }
                    t.walk_ended(p0, h(i));
                    out.walks += 1;
                    out.max_dup = out.max_dup.max(ours.iter().map(|o| o.len()).sum());
                    out.max_contrib = out
                        .max_contrib
                        .max(t.get_inflight(p0).unwrap().contributors.len());
                }
            }
            now += step;
            advance(&mut t, Duration::from_millis(step));
        }
        out
    }
}

/// Swarms on one waited piece: slow ones finish (nobody's request is taken away because its chunk
/// is long in coming), the requests stay within one per chunk for the owner and each helper
/// slot, and no chunk delivered is thrown away as not ours.
#[test]
fn rv3_sim_table() {
    let cap = 1 + u32::try_from(MAX_HELPERS).unwrap();
    // Name, peers, chunks, first byte ms, chunk ms, silent until ms, done within ms.
    type Row = (&'static str, usize, u32, u64, fn(usize) -> u64, u64, u64);
    let rows: [Row; 13] = [
        ("healthy 7", 7, 64, 100, |_| 20, 0, 1_000),
        ("healthy 25", 25, 64, 100, |_| 20, 0, 1_600),
        ("first byte 3.5 s, 2", 2, 64, 3500, |_| 20, 0, 5_000),
        ("first byte 3.5 s, 7", 7, 64, 3500, |_| 20, 0, 5_000),
        (
            "16 KB/s, first byte 3.5s, 7",
            7,
            64,
            3500,
            |_| 1000,
            0,
            40_000,
        ),
        (
            "8 KB/s, first byte 2.5s, 7",
            7,
            64,
            2500,
            |_| 2000,
            0,
            70_000,
        ),
        ("4 KB/s each, 2", 2, 16, 100, |_| 4000, 0, 35_000),
        ("4 KB/s each, 7", 7, 16, 100, |_| 4000, 0, 35_000),
        ("outage 4 s, rtt 100, 7", 7, 64, 100, |_| 20, 4000, 5_000),
        ("outage 4 s, rtt 300, 7", 7, 64, 300, |_| 100, 4000, 8_000),
        ("outage 4 s, rtt 300, 25", 25, 64, 300, |_| 100, 4000, 8_000),
        ("outage 4 s, rtt 1000, 7", 7, 64, 1000, |_| 100, 4000, 8_000),
        (
            "7 at 16 KB/s, then 3 fast",
            10,
            64,
            100,
            |i| if i < 7 { 1000 } else { 20 },
            0,
            7_000,
        ),
    ];
    let mut bad = vec![];
    for (name, n, cpp, rtt, chunk_ms, silent_until, within) in rows {
        for seed in 1..=8 {
            let o = Sim {
                n,
                cpp,
                rtt,
                chunk_ms,
                silent_until,
                seed,
                late: if name.contains("then") { 3000 } else { 0 },
                waited: true,
            }
            .run();
            if seed == 1 {
                println!("{name:28} {o:?}");
            }
            let silent = silent_until > 0 || rtt > 3000;
            let most = if silent || n == 10 {
                u32::try_from(n).unwrap()
            } else {
                cap
            } * cpp;
            if o.done_ms.is_none_or(|d| d > within)
                || o.requests > most
                || o.not_ours + o.unknown > 0
            {
                bad.push(format!("{name}, seed {seed}: {o:?}"));
            }
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

/// The endgame of a piece nobody waits on any more leaves the chunks of askers that deliver to
/// them, and asks those of a silent one.
#[test]
fn rv3_endgame_duplicates_an_unwaited_piece() {
    let (mut t, fi) = tracker_n(1, 8);
    let (o, h) = (peer(1), peer(2));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    for c in 0..8 {
        assert_eq!(t.wants_chunk(p0, c, o, false), WantChunk::Request);
    }
    assert!(matches!(
        acq(&mut t, &fi, h, &[p0], None),
        AcquireResult::Helping(_)
    ));
    // The reader leaves (seek) here.
    let n = |t: &mut PieceTracker| {
        (0..8)
            .filter(|c| t.request_chunk(p0, *c, h, true, false) == WantChunk::Request)
            .count()
    };
    assert_eq!(n(&mut t), 0, "an unwaited piece is duplicated wholesale");
    advance(&mut t, Duration::from_secs(4));
    assert_eq!(n(&mut t), 8);
}

/// A promoted owner whose pipelined chunks land in a burst gets a near-zero piece time.
#[test]
fn rv3_a_burst_after_promotion_gives_a_tiny_piece_time() {
    let (mut t, fi) = tracker_n(1, 256);
    let (o, h) = (peer(1), peer(2));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert!(matches!(
        acq(&mut t, &fi, h, &[p0], None),
        AcquireResult::Helping(_)
    ));
    for c in 0..254 {
        let _ = write_by(&mut t, 0, c, o);
    }
    advance(&mut t, Duration::from_secs(20));
    t.release_pieces_owned_by(o);
    let _ = write_by(&mut t, 0, 254, h);
    let _ = write_by(&mut t, 0, 255, h);
    let taken = t.take_inflight(p0).unwrap();
    // It asked them 20 s ago.
    assert!(taken.owner_piece_time.unwrap() >= Duration::from_secs(20));
}

/// A walker asks again what a silent peer was asked, that peer walks again, then the walker and
/// the owner die: the chunk is still out with the peer left, or asked by it anew.
#[test]
fn rv3_takeover_cancel_races_a_rewalk() {
    let (mut t, fi) = tracker_n(1, 1);
    let (o, f, me) = (peer(1), peer(2), peer(3));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    for w in [f, me] {
        assert!(matches!(
            acq(&mut t, &fi, w, &[p0], None),
            AcquireResult::Helping(_)
        ));
    }
    assert_eq!(t.wants_chunk(p0, 0, f, false), WantChunk::Request);
    t.walk_ended(p0, f);
    advance(&mut t, Duration::from_secs(4));
    assert_eq!(t.wants_chunk(p0, 0, me, true), WantChunk::Request);
    // Its request is still out: not let in to ask it again, and it would not.
    assert!(!matches!(
        acq(&mut t, &fi, f, &[p0], None),
        AcquireResult::Helping(_)
    ));
    t.release_pieces_owned_by(me);
    t.release_pieces_owned_by(o);
    assert!(t.get_inflight(p0).unwrap().has_request(f, 0));
    assert!(matches!(
        write_by(&mut t, 0, 0, f),
        ChunkMarkingResult::Completed
    ));
}

/// The model with time passing (steps 0c, silent askers, displacement). "Asked by X, not written"
/// must mean X's queue holds it.
#[test]
fn rv3_model_with_time() {
    let (mut stuck_w, mut stuck_u, mut bad_ask, mut viol) = (0, 0, 0, vec![]);
    let mut quiet_walks = 0;
    for seed in 1..=1000u64 {
        for waited_settle in [true, false] {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut m = Model::new(4, 6, 5);
            let mut seen = false;
            for _ in 0..300 {
                m.chaos(&mut rng, 1);
                advance(&mut m.t, Duration::from_millis(rng.below(800)));
                quiet_walks +=
                    m.t.inflight
                        .values()
                        .filter(|i| i.shared && i.quiet())
                        .count();
                for (p, i) in &m.t.inflight {
                    for (c, a) in i.asked.iter().enumerate() {
                        let c = u32::try_from(c).unwrap();
                        if let Some(a) = a
                            && !m.t.chunks().is_chunk_downloaded(*p, c)
                        {
                            let j = (0..m.peers.len()).find(|&j| Model::h(j) == *a).unwrap();
                            if !m.peers[j].queue.contains(&(p.get(), c)) {
                                if seen {
                                    continue;
                                }
                                seen = true;
                                bad_ask += 1;
                                if bad_ask <= 8 {
                                    println!(
                                        "RV3 seed {seed}: piece {} chunk {c} asked {a}, not in its queue after {}",
                                        p.get(),
                                        m.last
                                    );
                                }
                            }
                        }
                    }
                }
            }
            viol.extend(
                m.violations
                    .drain(..)
                    .take(2)
                    .map(|v| format!("seed {seed}: {v}")),
            );
            if waited_settle {
                if !m.settle(&mut rng, 60) {
                    stuck_w += 1;
                }
            } else {
                // Nobody waits; time passes; everybody healthy.
                if !m.selected {
                    m.t.update_only_files(&m.fi, &[0usize].into_iter().collect())
                        .unwrap();
                    m.selected = true;
                }
                if m.peers.iter().all(|p| p.dead) {
                    m.peers.push(MPeer::default());
                }
                for p in &mut m.peers {
                    p.choked = false;
                    p.stalled = false;
                }
                for _ in 0..60 {
                    for i in 0..m.peers.len() {
                        m.walk(i, &[], false);
                        while !m.peers[i].dead && !m.peers[i].queue.is_empty() {
                            m.deliver_one(i, &mut rng);
                        }
                    }
                    while let Some(p) = m.hashing.pop() {
                        if m.t.is_hashing(p) {
                            m.t.mark_piece_hash_ok(p);
                        }
                    }
                    advance(&mut m.t, Duration::from_secs(4));
                    m.check("settle-unwaited");
                }
                if (0..m.total()).any(|i| !m.t.chunks().is_piece_have(vp(&m.t, i))) {
                    stuck_u += 1;
                }
                viol.extend(
                    m.violations
                        .drain(..)
                        .take(2)
                        .map(|v| format!("seed {seed}: {v}")),
                );
            }
        }
    }
    assert!(quiet_walks > 0);
    assert!(viol.is_empty(), "{:?}", &viol[..viol.len().min(5)]);
    assert_eq!((stuck_w, stuck_u, bad_ask), (0, 0, 0));
}

/// The tracker's record of requests out is what the peers' queues hold, for a piece in flight. Not
/// once a file is selected anew: its pieces in flight are handed out a second time.
#[test]
fn rv3_requests_out_match_the_queues() {
    for seed in 1..=1000u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut m = Model::new(4, 6, 5);
        for _ in 0..300 {
            m.chaos(&mut rng, 1);
            if m.last.starts_with("reselect") {
                break;
            }
            advance(&mut m.t, Duration::from_millis(rng.below(800)));
            for (p, i) in &m.t.inflight {
                for (j, q) in m.peers.iter().enumerate() {
                    let out: BTreeSet<u32> = (i.requests.get(&Model::h(j)))
                        .map(|r| r.keys().copied().collect())
                        .unwrap_or_default();
                    let queue: BTreeSet<u32> = (q.queue.iter())
                        .filter(|(piece, _)| *piece == p.get())
                        .map(|(_, c)| *c)
                        .collect();
                    assert_eq!(out, queue, "seed {seed}, piece {p}, after {}", m.last);
                }
            }
        }
    }
}

/// A helper asked chunks it did not deliver keeps its slot after its walk; once silent, a peer
/// that comes takes it, and what the displaced one delivers late is still written.
#[test]
fn rv3_undelivered_asks_hold_a_slot() {
    let (mut t, fi) = tracker_n(1, 64);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    let last = 2 + u8::try_from(MAX_HELPERS).unwrap();
    for w in 2..last {
        assert!(matches!(
            acq(&mut t, &fi, peer(w), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert_eq!(t.wants_chunk(p0, 63, peer(w), true), WantChunk::Request);
        t.walk_ended(p0, peer(w));
    }
    assert!(!t.may_help(p0, peer(last), true, None));
    advance(&mut t, Duration::from_secs(4));
    assert!(matches!(
        acq(&mut t, &fi, peer(last), &[p0], None),
        AcquireResult::Helping(_)
    ));
    let info = t.get_inflight(p0).unwrap();
    assert_eq!(info.slots_held(), MAX_HELPERS);
    assert!((1..=last).all(|w| info.is_contributor(peer(w))));
}

/// At the cap a peer three times faster takes the slowest helper's slot; an equal one, or one of
/// unknown pace, does not.
#[test]
fn rv3_a_much_faster_peer_takes_a_slow_helpers_slot() {
    let (mut t, fi) = tracker_n(1, 64);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    let last = 2 + u8::try_from(MAX_HELPERS).unwrap();
    for w in 2..last {
        assert!(matches!(
            acq(&mut t, &fi, peer(w), &[p0], None),
            AcquireResult::Helping(_)
        ));
        for c in 0..64 {
            assert_eq!(t.wants_chunk(p0, c, peer(w), true), WantChunk::Request);
        }
        t.walk_ended(p0, peer(w));
    }
    // Two chunks each in 2 s, peer 4 in 3 s: 64 s and 96 s a piece.
    advance(&mut t, Duration::from_secs(2));
    for w in 2..last {
        for c in [2 * u32::from(w), 2 * u32::from(w) + 1] {
            let _ = write_by(&mut t, 0, c, peer(w));
        }
    }
    let info = t.inflight.get_mut(&p0).unwrap();
    info.contributors[2].pace_base.0 -= Duration::from_secs(1);
    let secs = |s| Some(Duration::from_secs(s));
    assert!(!t.may_help(p0, peer(last), true, None));
    assert!(!t.may_help(p0, peer(last), true, secs(40)));
    assert!(t.may_help(p0, peer(last), true, secs(20)));
    t.join_help(p0, peer(last), secs(20));
    let info = t.get_inflight(p0).unwrap();
    assert_eq!(info.slots_held(), MAX_HELPERS);
    assert!(info.contributors[2].displaced && info.is_contributor(peer(4)));
}

/// The owner's estimate counts, not only the time it was on the piece.
#[test]
fn rv3_the_owners_pace_counts_beyond_its_time_on_the_piece() {
    let (mut t, fi) = tracker_n(1, 8);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    advance(&mut t, Duration::from_secs(2));
    let _ = write_by(&mut t, 0, 0, peer(1));
    let _ = write_by(&mut t, 0, 1, peer(1));
    let taken = t.take_inflight(p0).unwrap();
    assert!(taken.owner_piece_time.unwrap() >= Duration::from_secs(8));
}

/// Step 0c does not let in a peer that still has a missing chunk to deliver, whoever asked it
/// since.
#[test]
fn rv3_a_quiet_piece_is_not_walked_by_a_peer_with_asks_out() {
    let (mut t, fi) = tracker_n(1, 2);
    let (o, h) = (peer(1), peer(2));
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, o, &[], None) else {
        panic!()
    };
    assert!(matches!(
        acq(&mut t, &fi, h, &[p0], None),
        AcquireResult::Helping(_)
    ));
    assert_eq!(t.wants_chunk(p0, 0, h, false), WantChunk::Request);
    assert_eq!(t.wants_chunk(p0, 1, o, false), WantChunk::Request);
    t.walk_ended(p0, h);
    advance(&mut t, Duration::from_secs(4));
    assert!(t.quiet_shared_piece(h).is_none());
    let _ = write_by(&mut t, 0, 0, h);
    advance(&mut t, Duration::from_secs(4));
    assert_eq!(t.quiet_shared_piece(h), Some(p0));
}

/// Many peers and a small piece, no data yet: each chunk is asked once by the owner and once by
/// each helper slot, and the count of helpers says so though nobody walks any more.
#[test]
fn rv93_small_piece_cap() {
    let (mut t, fi) = tracker_n(1, 4);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    let mut per_chunk = [0usize; 4];
    for w in 1..42u8 {
        if w > 1
            && !matches!(
                acq(&mut t, &fi, peer(w), &[p0], None),
                AcquireResult::Helping(_)
            )
        {
            continue;
        }
        for endgame in [false, true] {
            for c in 0..4u32 {
                if t.wants_chunk(p0, c, peer(w), endgame) == WantChunk::Request {
                    per_chunk[c as usize] += 1;
                }
            }
        }
        t.walk_ended(p0, peer(w));
    }
    assert_eq!(per_chunk, [1 + MAX_HELPERS; 4]);
    let info = t.get_inflight(p0).unwrap();
    assert_eq!((info.walking(), info.helping()), (0, MAX_HELPERS));
}

/// How long a piece is in flight survives its owner's death and a steal.
#[test]
fn rv93_in_flight_since_survives_promotion_and_steal() {
    let (mut t, fi) = tracker_n(1, 4);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    assert!(matches!(
        acq(&mut t, &fi, peer(2), &[p0], None),
        AcquireResult::Helping(_)
    ));
    advance(&mut t, Duration::from_secs(20));
    t.release_pieces_owned_by(peer(1));
    let info = t.get_inflight(p0).unwrap();
    assert_eq!(info.peer, peer(2));
    assert!(info.in_flight_since.elapsed() >= Duration::from_secs(20));
    let fast = Some(Duration::from_millis(1));
    assert!(matches!(
        acq(&mut t, &fi, peer(3), &[], fast),
        AcquireResult::Stolen { .. }
    ));
    let info = t.get_inflight(p0).unwrap();
    assert!(info.started.elapsed() < Duration::from_secs(5));
    assert!(info.in_flight_since.elapsed() >= Duration::from_secs(20));
}
