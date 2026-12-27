// Added by JaminB, 2026: tests of the helpers on a waited piece.
//
// Fourth review: a swarm simulation with request windows, own pieces, mean piece times and a moving
// reader, single findings, and (ignored) the tables the simulation was judged by.
use super::*;
use std::collections::VecDeque;

type Ck = (u32, u32);

#[derive(Clone)]
struct Pc {
    chunk_ms: u64,
    rtt: u64,
    join: u64,
    /// sends at most this many chunks, then nothing
    stall_after: u32,
    /// mean piece time known at the start
    known: bool,
    burst: u64, // >0: delivers in bursts: sends only while (now/burst)%2==0
}
fn pc(chunk_ms: u64) -> Pc {
    Pc {
        chunk_ms,
        rtt: 100,
        join: 0,
        stall_after: u32::MAX,
        known: false,
        burst: 0,
    }
}

#[derive(Clone, Copy, Debug)]
enum St {
    Poll(u64),
    Walk {
        p: ValidPieceIndex,
        helper: Option<usize>,
        eg: bool,
        k: u32,
        peeked: bool,
    },
}

struct Ps {
    c: Pc,
    tot: u64,
    cnt: u64,
    ours: BTreeSet<Ck>,
    /// (chunk, when it reaches the peer, number)
    remote: VecDeque<(Ck, u64, u64)>,
    asks: u64,
    /// Cancels on their way: (piece, when it reaches the peer, for asks numbered below)
    cancels: Vec<(u32, u64, u64)>,
    sending: Option<(Ck, u64)>,
    sent: u32,
    st: St,
    sw: Option<ValidPieceIndex>,
}

#[derive(Default, Debug, Clone)]
struct R4 {
    first_ms: Option<u64>,
    all_ms: Option<u64>,
    max_wait: u64,
    requests: u64,
    cancels: u64,
    received: u64,
    dup_or_late: u64,
    max_askers: usize,
    max_slots: usize,
    displaced: u64,
    switches: u64,
    walks: u64,
    max_contrib: usize,
    steals: u64,
}

#[derive(Clone)]
struct S4 {
    peers: Vec<Pc>,
    pieces: u32,
    cpp: u32,
    window: usize,
    help: bool,
    reader: bool,
    hop_ms: u64, // reader moves this often to a random unfinished piece (0: sequential)
    limit: u64,
    seed: u64,
    until_first: bool,
}

impl S4 {
    fn new(peers: Vec<Pc>, pieces: u32, cpp: u32) -> Self {
        Self {
            peers,
            pieces,
            cpp,
            window: 32, // what Mote asks for
            help: true,
            reader: true,
            hop_ms: 0,
            limit: 600_000,
            seed: 1,
            until_first: false,
        }
    }
    fn run(&self) -> R4 {
        let mut o = R4::default();
        let mut rng = Rng(self.seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (mut t, fi) = tracker_n(self.pieces, self.cpp);
        let h = |i: usize| peer(u8::try_from(i + 1).unwrap());
        let n = self.peers.len();
        let mut ps: Vec<Ps> = self
            .peers
            .iter()
            .map(|c| Ps {
                c: c.clone(),
                tot: if c.known {
                    c.chunk_ms * u64::from(self.cpp)
                } else {
                    0
                },
                cnt: u64::from(c.known),
                ours: Default::default(),
                remote: Default::default(),
                asks: 0,
                cancels: vec![],
                sending: None,
                sent: 0,
                st: St::Poll(c.join + if c.join > 0 { rng.below(300) } else { 0 }),
                sw: None,
            })
            .collect();
        let step = 10u64;
        let mut now = 0u64;
        let mut pos: Option<u32> = self.reader.then_some(0);
        let mut since = 0u64;
        let mut last_hop = 0u64;
        // Our window is free at once, the peer stops only when the Cancel reaches it.
        fn cancel(p: &mut Ps, piece: ValidPieceIndex, now: u64, o: &mut R4) {
            let b = p.ours.len();
            p.ours.retain(|(x, _)| *x != piece.get());
            if p.ours.len() < b {
                p.cancels.push((piece.get(), now + p.c.rtt, p.asks));
            }
            o.cancels += (b - p.ours.len()) as u64;
        }
        while now < self.limit {
            if self.hop_ms > 0 && now >= last_hop + self.hop_ms {
                last_hop = now;
                let left: Vec<u32> = (0..self.pieces)
                    .filter(|i| !t.chunks().is_piece_have(vp(&t, *i)))
                    .collect();
                if !left.is_empty() {
                    pos = Some(left[rng.index(left.len())]);
                    since = now;
                }
            }
            for i in 0..n {
                if ps[i].c.join > now {
                    continue;
                }
                // remote
                if let Some((c, at)) = ps[i].sending
                    && at <= now
                {
                    ps[i].sending = None;
                    ps[i].sent += 1;
                    o.received += 1;
                    let p = vp(&t, c.0);
                    if !ps[i].ours.remove(&c)
                        || t.chunks().is_piece_have(p)
                        || !t.get_inflight(p).is_some_and(|f| f.is_contributor(h(i)))
                    {
                        o.dup_or_late += 1;
                    } else {
                        if t.chunks().is_chunk_downloaded(p, c.1) {
                            o.dup_or_late += 1;
                        }
                        let mut wake = false;
                        match write_by(&mut t, c.0, c.1, h(i)) {
                            ChunkMarkingResult::Completed => {
                                let taken = t.take_inflight(p).unwrap();
                                for who in &taken.contributors {
                                    let j = (0..n).find(|&j| h(j) == *who).unwrap();
                                    cancel(&mut ps[j], p, now, &mut o);
                                }
                                let credit = if taken.shared {
                                    taken.owner_piece_time
                                } else {
                                    Some(taken.elapsed)
                                };
                                if let Some(d) = credit {
                                    let j =
                                        (0..n).find(|&j| h(j) == taken.contributors[0]).unwrap();
                                    ps[j].tot += u64::try_from(d.as_millis()).unwrap();
                                    ps[j].cnt += 1;
                                }
                                t.mark_piece_hash_ok(p);
                                if pos == Some(c.0) {
                                    o.max_wait = o.max_wait.max(now - since);
                                    if o.first_ms.is_none() {
                                        o.first_ms = Some(now);
                                        if self.until_first {
                                            return o;
                                        }
                                    }
                                    pos = (0..self.pieces)
                                        .find(|i| !t.chunks().is_piece_have(vp(&t, *i)));
                                    since = now;
                                    wake = true;
                                }
                                if (0..self.pieces).all(|i| t.chunks().is_piece_have(vp(&t, i))) {
                                    o.all_ms = Some(now);
                                    return o;
                                }
                            }
                            _ => wake = t.get_inflight(p).is_some_and(|x| x.shared),
                        }
                        if wake {
                            for q in ps.iter_mut() {
                                if let St::Poll(a) = &mut q.st {
                                    *a = (*a).min(now.max(q.c.join));
                                }
                            }
                        }
                    }
                }
                let q = &mut ps[i];
                for &(p, _, below) in q.cancels.iter().filter(|x| x.1 <= now) {
                    q.remote.retain(|((x, _), _, n)| *x != p || *n >= below);
                }
                q.cancels.retain(|x| x.1 > now);
                let live = ps[i].sent < ps[i].c.stall_after
                    && (ps[i].c.burst == 0 || (now / ps[i].c.burst).is_multiple_of(2));
                if live
                    && ps[i].sending.is_none()
                    && ps[i].remote.front().is_some_and(|(_, r, _)| *r <= now)
                {
                    let (c, _, _) = ps[i].remote.pop_front().unwrap();
                    ps[i].sending = Some((c, now + ps[i].c.chunk_ms));
                }
                // requester
                let w: Vec<ValidPieceIndex> = if self.help {
                    pos.iter()
                        .map(|x| vp(&t, *x))
                        .filter(|x| !t.chunks().is_piece_have(*x))
                        .collect()
                } else {
                    vec![]
                };
                let avg = (ps[i].cnt > 0 && ps[i].tot > 0)
                    .then(|| Duration::from_millis(ps[i].tot / ps[i].cnt));
                let who = h(i);
                let disp = |t: &PieceTracker| {
                    t.inflight
                        .values()
                        .map(|x| x.contributors.iter().filter(|c| c.displaced).count())
                        .sum::<usize>()
                };
                for guard in 0.. {
                    assert!(guard < 100_000, "spin at {now} peer {i} {:?}", ps[i].st);
                    let full = ps[i].ours.len() >= self.window;
                    match ps[i].st {
                        St::Poll(at) if at > now => break,
                        St::Poll(_) => {
                            if full {
                                break;
                            }
                            let d0 = disp(&t);
                            let (p, helping) = if let Some(x) = ps[i].sw.take() {
                                (x, true)
                            } else {
                                match acq(&mut t, &fi, who, &w, avg) {
                                    AcquireResult::Reserved(p) => (p, false),
                                    AcquireResult::Stolen { piece, from_peer } => {
                                        let j = (0..n).find(|&j| h(j) == from_peer).unwrap();
                                        cancel(&mut ps[j], piece, now, &mut o);
                                        o.steals += 1;
                                        (piece, false)
                                    }
                                    AcquireResult::Helping(p) => (p, true),
                                    AcquireResult::NoneAvailable => {
                                        ps[i].st =
                                            St::Poll(now + if w.is_empty() { 5000 } else { 1000 });
                                        break;
                                    }
                                }
                            };
                            o.displaced += disp(&t).saturating_sub(d0) as u64;
                            o.walks += 1;
                            ps[i].st = St::Walk {
                                p,
                                helper: helping.then(|| t.helper_number(p, who)).flatten(),
                                eg: false,
                                k: 0,
                                peeked: false,
                            };
                        }
                        St::Walk {
                            p,
                            helper,
                            eg,
                            k,
                            peeked,
                        } => {
                            if k >= self.cpp {
                                if eg {
                                    t.walk_ended(p, who);
                                    ps[i].st = St::Poll(now);
                                } else {
                                    ps[i].st = St::Walk {
                                        p,
                                        helper,
                                        eg: true,
                                        k: 0,
                                        peeked: false,
                                    };
                                }
                                continue;
                            }
                            let c =
                                u32::try_from(walk_index(self.cpp as usize, k as usize, helper))
                                    .unwrap();
                            let waited = eg && w.contains(&p);
                            if !peeked {
                                let w2: Vec<_> = w.iter().copied().filter(|x| *x != p).collect();
                                if helper.is_none() && !w2.is_empty() {
                                    let d0 = disp(&t);
                                    if let Some(x) = t.switch_to_help(&w2, who, |_| true, p, avg) {
                                        o.switches += 1;
                                        o.displaced += disp(&t).saturating_sub(d0) as u64;
                                        for l in t.leave_unwaited(who, &w2) {
                                            cancel(&mut ps[i], l, now, &mut o);
                                        }
                                        ps[i].sw = Some(x);
                                        t.walk_ended(p, who);
                                        ps[i].st = St::Poll(now);
                                        continue;
                                    }
                                }
                                match t.peek_chunk(p, c, who, eg, waited) {
                                    WantChunk::Request => {}
                                    WantChunk::Skip => {
                                        ps[i].st = St::Walk {
                                            p,
                                            helper,
                                            eg,
                                            k: k + 1,
                                            peeked: false,
                                        };
                                        continue;
                                    }
                                    WantChunk::Stop => {
                                        t.walk_ended(p, who);
                                        ps[i].st = St::Poll(now);
                                        continue;
                                    }
                                }
                            }
                            if full {
                                ps[i].st = St::Walk {
                                    p,
                                    helper,
                                    eg,
                                    k,
                                    peeked: true,
                                };
                                break;
                            }
                            match t.request_chunk(p, c, who, eg, waited) {
                                WantChunk::Request => {
                                    if ps[i].ours.insert((p.get(), c)) {
                                        o.requests += 1;
                                        let r = now + ps[i].c.rtt;
                                        let n = ps[i].asks;
                                        ps[i].remote.push_back(((p.get(), c), r, n));
                                        ps[i].asks += 1;
                                    }
                                }
                                WantChunk::Skip => {}
                                WantChunk::Stop => {
                                    t.walk_ended(p, who);
                                    ps[i].st = St::Poll(now);
                                    continue;
                                }
                            }
                            ps[i].st = St::Walk {
                                p,
                                helper,
                                eg,
                                k: k + 1,
                                peeked: false,
                            };
                        }
                    }
                }
            }
            if let Some(x) = pos {
                let p = vp(&t, x);
                if let Some(f) = t.get_inflight(p) {
                    o.max_contrib = o.max_contrib.max(f.contributors.len());
                    o.max_slots = o.max_slots.max(f.slots_held());
                    let mut cnt = vec![0usize; self.cpp as usize];
                    for q in &ps {
                        for (pp, c) in &q.ours {
                            if *pp == x && !t.chunks().is_chunk_downloaded(p, *c) {
                                cnt[*c as usize] += 1;
                            }
                        }
                    }
                    o.max_askers = o.max_askers.max(cnt.into_iter().max().unwrap_or(0));
                }
            }
            now += step;
            advance(&mut t, Duration::from_millis(step));
        }
        o
    }
}

fn both(name: &str, s: &S4) -> (R4, R4) {
    let a = s.run();
    let mut b = s.clone();
    b.help = false;
    let b = b.run();
    println!("{name}\n   help {a:?}\n   none {b:?}");
    (a, b)
}

/// One waited piece, everybody idle otherwise.
#[test]
#[ignore = "prints a table"]
fn rv4_one_piece() {
    for cpp in [4, 64, 256] {
        for n in [2usize, 7, 40] {
            for ms in [20u64, 1000, 4000] {
                if cpp == 256 && ms == 4000 {
                    continue;
                }
                for kn in [false, true] {
                    let mut s = S4::new(
                        (0..n)
                            .map(|_| Pc {
                                known: kn,
                                ..pc(ms)
                            })
                            .collect(),
                        1,
                        cpp,
                    );
                    s.limit = 1_500_000;
                    if cpp == 256 {
                        s.limit = 400_000;
                    }
                    let a = s.run();
                    println!(
                        "cpp {cpp} n {n} {ms} ms/chunk known {kn}: alone {} -> {a:?}",
                        ms * cpp as u64
                    );
                }
            }
        }
    }
}

/// Slow or stalled helpers hold the slots, a fast peer comes late.
#[test]
#[ignore = "prints a table"]
fn rv4_late_fast() {
    for kn in [false, true] {
        for (name, own, others) in [
            (
                "owner drips 1 s, 6 stalled",
                1000u64,
                Pc {
                    stall_after: 0,
                    ..pc(1000)
                },
            ),
            (
                "owner drips 2 s, 6 stalled",
                2000,
                Pc {
                    stall_after: 0,
                    ..pc(1000)
                },
            ),
            (
                "owner drips 4 s, 6 stalled",
                4000,
                Pc {
                    stall_after: 0,
                    ..pc(1000)
                },
            ),
            ("owner 1 s, 6 at 2 s", 1000, pc(2000)),
            ("owner 1 s, 6 at 4 s", 1000, pc(4000)),
            ("owner 4 s, 6 at 4 s", 4000, pc(4000)),
            ("owner 1 s, 6 at 1 s", 1000, pc(1000)),
        ] {
            for nfast in [1usize, 3] {
                let mut v = vec![pc(own)];
                v.extend((0..6).map(|_| others.clone()));
                v.extend((0..nfast).map(|_| Pc {
                    join: 5000,
                    known: kn,
                    ..pc(20)
                }));
                let s = S4::new(v, 1, 64);
                let a = s.run();
                println!("{name}, {nfast} fast known {kn}: {a:?}");
            }
        }
    }
}

/// Peers busy on their own pieces, a sequential reader.
#[test]
#[ignore = "prints a table"]
fn rv4_busy() {
    for (cpp, pieces) in [(16u32, 60u32), (64, 24), (256, 12)] {
        for n in [2usize, 7, 20] {
            for ms in [50u64, 200] {
                let v = (0..n)
                    .map(|i| Pc {
                        chunk_ms: ms * (1 + i as u64 % 4),
                        ..pc(ms)
                    })
                    .collect();
                let mut s = S4::new(v, pieces, cpp);
                s.limit = 400_000;
                both(&format!("cpp {cpp} n {n} {ms}+ ms"), &s);
            }
        }
    }
}

#[test]
#[ignore = "prints a table"]
fn rv4_hop() {
    for n in [3usize, 10, 40] {
        let v = (0..n)
            .map(|i| Pc {
                chunk_ms: 50 * (1 + i as u64 % 4),
                ..pc(50)
            })
            .collect();
        let mut s = S4::new(v, 40, 64);
        s.hop_ms = 1000;
        both(&format!("hop n {n}"), &s);
    }
}

/// Equal peers, mixed peers, and contributor growth.
#[test]
#[ignore = "prints a table"]
fn rv4_equal() {
    for (what, n, ms, cpp, pieces, spread, burst) in [
        ("equal idle", 40usize, 100u64, 64u32, 1u32, 1u64, 0u64),
        ("equal idle", 40, 500, 256, 1, 1, 0),
        ("equal busy", 20, 200, 64, 24, 1, 0),
        ("equal busy", 40, 200, 256, 24, 1, 0),
        ("equal busy bursty 2 s", 20, 100, 64, 24, 1, 2000),
        ("mixed busy", 40, 100, 64, 60, 8, 0),
        ("mixed busy bursty 4 s", 40, 50, 128, 30, 8, 4000),
        ("mixed slow 4-16 KB/s", 40, 1000, 64, 40, 4, 0),
    ] {
        let v = (0..n)
            .map(|i| Pc {
                chunk_ms: ms * (1 + i as u64 % spread),
                known: true,
                burst,
                ..pc(ms)
            })
            .collect();
        let mut s = S4::new(v, pieces, cpp);
        s.limit = 300_000;
        let a = s.run();
        s.help = false;
        let b = s.run();
        println!("{what} n {n} {ms} ms cpp {cpp}:\n   help {a:?}\n   none {b:?}");
    }
}

/// A known, 5-10x faster peer against 6 slow helpers, before any steal threshold.
#[test]
#[ignore = "prints a table"]
fn rv4_rule_alive() {
    for (slow, fast) in [(1000u64, 100u64), (1000, 200), (2000, 200), (2900, 290)] {
        for cpp in [64u32, 256] {
            let mut v: Vec<Pc> = (0..7).map(|_| pc(slow)).collect();
            v.push(Pc {
                join: 5000,
                known: true,
                ..pc(fast)
            });
            let a = S4::new(v, 1, cpp).run();
            println!(
                "slow {slow} fast {fast} cpp {cpp}: fast alone {} {a:?}",
                5000 + fast * cpp as u64
            );
        }
    }
}

/// Every waited piece finishes, and not later than about the owner alone: many settings.
#[test]
#[ignore = "prints a table"]
fn rv4_grid() {
    let (mut worst, mut n_bad, mut runs) = (0f64, 0, 0);
    for cpp in [4u32, 16, 64, 200] {
        for n in [2usize, 3, 7, 12, 40] {
            for rtt in [100u64, 2800, 3000, 3200, 6000] {
                for ms in [1000u64, 4000, 16000] {
                    if ms * u64::from(cpp) > 300_000 {
                        continue;
                    }
                    let v: Vec<Pc> = (0..n)
                        .map(|i| Pc {
                            rtt,
                            known: i % 2 == 0,
                            join: if i > 5 { 4000 } else { 0 },
                            ..pc(ms)
                        })
                        .collect();
                    let mut s = S4::new(v, 1, cpp);
                    let alone = rtt + ms * u64::from(cpp);
                    s.limit = alone * 2 + 10_000;
                    let a = s.run();
                    runs += 1;
                    let r = a.all_ms.map_or(99., |x| x as f64 / alone as f64);
                    worst = worst.max(r);
                    if r > 1.02 {
                        n_bad += 1;
                        if n_bad < 12 {
                            println!("BAD cpp {cpp} n {n} rtt {rtt} ms {ms}: {r:.2} {a:?}");
                        }
                    }
                }
            }
        }
    }
    println!("{runs} runs, worst ratio to the owner alone {worst:.2}, over: {n_bad}");
}

/// Six peers that never deliver hold the slots while the owner drips. A fast peer that comes
/// later takes one of theirs, though each chunk written lets them walk again.
#[test]
fn rv4_silent_helpers_do_not_keep_a_late_peer_out() {
    for own in [1000, 2000, 4000] {
        let mut v = vec![pc(own)];
        v.extend((0..6).map(|_| Pc {
            stall_after: 0,
            ..pc(1000)
        }));
        v.push(Pc {
            join: 5000,
            ..pc(20)
        });
        let o = S4::new(v, 1, 64).run();
        assert!(
            o.all_ms.is_some_and(|d| d < 10_000),
            "owner {own} ms: {o:?}"
        );
    }
}

/// Peers that deliver keep their slots, also when another one was faster with each chunk.
#[test]
fn rv4_delivering_helpers_are_rarely_displaced() {
    let v = vec![
        Pc {
            known: true,
            ..pc(100)
        };
        40
    ];
    let o = S4::new(v, 1, 64).run();
    assert!(o.displaced < 40, "{o:?}");
}

/// Equal peers share a piece's work instead of bringing the same chunks.
#[test]
fn rv4_equal_helpers_bring_different_chunks() {
    let alone = 64_000;
    let o = S4::new(vec![pc(1000); 7], 1, 64).run();
    assert!(o.all_ms.is_some_and(|d| d < alone / 4), "{o:?}");
}

/// Median of five runs: map order and a loaded machine change a run.
fn median(f: impl Fn() -> u64) -> u64 {
    let mut v: Vec<_> = (0..5).map(|_| f()).collect();
    v.sort_unstable();
    v[2]
}

/// Seven peers busy with pieces of their own: the whole download takes at most 10 % longer with
/// helpers (measured 4 % less to 4 % more). Two peers pay more, 13 to 41 % (`rv4_busy`).
#[test]
fn rv4_helping_does_not_slow_a_busy_swarm() {
    let v = (0..7)
        .map(|i| Pc {
            chunk_ms: 50 * (1 + i % 4),
            ..pc(50)
        })
        .collect();
    let mut s = S4::new(v, 24, 64);
    let with = median(|| s.run().all_ms.unwrap());
    s.help = false;
    let without = median(|| s.run().all_ms.unwrap());
    println!("BUSY {with} {without}");
    assert!(with <= without + without / 10, "{with} ms, {without} ms");
}

/// The reader's longest wait for a piece is no longer than without helpers.
#[test]
fn rv5_helping_makes_no_wait_longer() {
    for (cpp, pieces) in [(16, 60), (64, 24)] {
        let v = (0..7).map(|i| pc(50 * (1 + i % 4))).collect();
        let mut s = S4::new(v, pieces, cpp);
        let with = median(|| s.run().max_wait);
        s.help = false;
        let without = median(|| s.run().max_wait);
        assert!(with <= without + without / 10, "{with} ms, {without} ms");
    }
}

/// The owner and a full set of helpers on piece 0 of `cpp` chunks; every helper asked every chunk.
fn full(cpp: u32) -> (PieceTracker, FileInfos, ValidPieceIndex) {
    let (mut t, fi) = tracker_n(2, cpp);
    let AcquireResult::Reserved(p0) = acq(&mut t, &fi, peer(1), &[], None) else {
        panic!()
    };
    for w in 2..8 {
        walk(&mut t, &fi, p0, w);
    }
    (t, fi, p0)
}

/// One walk of the waited piece as the live loop does it; false: not let in.
fn walk(t: &mut PieceTracker, fi: &FileInfos, p: ValidPieceIndex, who: u8) -> bool {
    let AcquireResult::Helping(got) = acq(t, fi, peer(who), &[p], None) else {
        return false;
    };
    assert_eq!(got, p);
    let n = t.chunks().get_lengths().chunks_per_piece(p);
    for endgame in [false, true] {
        for c in 0..n {
            let _ = t.wants_chunk(p, c, peer(who), endgame);
        }
    }
    t.walk_ended(p, peer(who));
    true
}

/// Six helpers at a chunk a second, all bringing the same chunks, walking again at each. A peer
/// that needs less than a third of their time for a piece takes a slot, others do not.
#[test]
fn rv4_the_pace_of_helpers_is_measured_over_their_walks() {
    let (mut t, fi, p0) = full(64);
    for c in 0..10 {
        advance(&mut t, Duration::from_secs(1));
        for w in 2..8 {
            let _ = write_by(&mut t, 0, c, peer(w));
        }
        for w in 2..8 {
            walk(&mut t, &fi, p0, w);
        }
    }
    // 64 s a piece.
    let secs = |s| Some(Duration::from_secs(s));
    assert!(!t.may_help(p0, peer(9), true, None));
    assert!(!t.may_help(p0, peer(9), true, secs(23)));
    assert!(t.may_help(p0, peer(9), true, secs(20)));
    // The same between chunks of a piece of its own.
    let AcquireResult::Reserved(own) = acq(&mut t, &fi, peer(9), &[], None) else {
        panic!()
    };
    assert!(!t.could_help(&[p0], peer(9), |_| true, own, None));
    assert!(t.could_help(&[p0], peer(9), |_| true, own, secs(20)));
    assert_eq!(t.switch_to_help(&[p0], peer(9), |_| true, own, None), None);
    let to = t.switch_to_help(&[p0], peer(9), |_| true, own, secs(20));
    assert_eq!(to, Some(p0));
    let info = t.get_inflight(p0).unwrap();
    assert_eq!(info.slots_held(), MAX_HELPERS);
    assert!(info.is_contributor(peer(9)));
}

/// A helper with a slot is let in again after progress though every slot is held.
#[test]
fn rv4_a_slot_holder_needs_no_other_slot() {
    let (mut t, _fi, p0) = full(8);
    assert!(!t.may_help(p0, peer(2), true, None), "no progress");
    let _ = write_by(&mut t, 0, 0, peer(1));
    assert!(t.may_help(p0, peer(2), true, None));
    assert!(
        !t.may_help(p0, peer(9), true, None),
        "no slot for a new one"
    );
}

/// A helper that has nothing to deliver and walks again starts afresh: its pause is no silence.
#[test]
fn rv4_a_returning_helper_is_not_idle() {
    let (mut t, fi, p0) = full(8);
    let info = t.inflight.get_mut(&p0).unwrap();
    for w in 2..8 {
        info.drop_requests_of(peer(w)); // choked
    }
    advance(&mut t, Duration::from_secs(10));
    for w in 2..8 {
        assert!(walk(&mut t, &fi, p0, w));
    }
    assert!(!t.may_help(p0, peer(9), true, Some(Duration::from_secs(1))));
}

/// A displaced helper holds no slot to take again, comes back only after progress, and then
/// holds one.
#[test]
fn rv4_a_displaced_helper() {
    let (mut t, fi, p0) = full(64);
    for c in 0..2 {
        advance(&mut t, Duration::from_secs(1));
        for w in 2..8 {
            let _ = write_by(&mut t, 0, c, peer(w));
        }
    }
    let displaced = |t: &PieceTracker| {
        let i = t.get_inflight(p0).unwrap();
        (i.contributors.iter().filter(|c| c.displaced))
            .map(|c| c.peer)
            .collect::<Vec<_>>()
    };
    let fast = Some(Duration::from_secs(5));
    for (n, who) in [(1, 9), (2, 10)] {
        assert!(t.may_help(p0, peer(who), true, fast));
        t.join_help(p0, peer(who), fast);
        for c in 0..64 {
            let _ = t.wants_chunk(p0, c, peer(who), true);
        }
        t.walk_ended(p0, peer(who));
        assert_eq!(displaced(&t).len(), n, "one that holds a slot goes");
        assert_eq!(t.get_inflight(p0).unwrap().slots_held(), MAX_HELPERS);
    }
    let gone = displaced(&t)[0];
    assert!(!t.may_help(p0, gone, true, fast), "no progress since");
    let _ = write_by(&mut t, 0, 2, peer(1));
    assert!(t.may_help(p0, gone, true, fast));
    t.join_help(p0, gone, fast);
    t.walk_ended(p0, gone);
    assert!(!displaced(&t).contains(&gone));
    assert_eq!(t.get_inflight(p0).unwrap().slots_held(), MAX_HELPERS);
    let _ = fi;
}

/// Who is helping: peers asked for a chunk still missing, not for one written meanwhile.
#[test]
fn rv4_helping_leaves_out_requests_for_written_chunks() {
    let (mut t, _fi, p0) = full(2);
    let _ = write_by(&mut t, 0, 0, peer(1));
    assert_eq!(t.get_inflight(p0).unwrap().helping(), MAX_HELPERS);
    let _ = write_by(&mut t, 0, 1, peer(2));
    let info = t.get_inflight(p0).unwrap();
    assert_eq!((info.helping(), info.slots_held()), (0, 0));
}

/// A peer serves what it was asked in that order, chunks written by others meanwhile too.
#[test]
fn rv4_late_counts_every_request_before() {
    let (mut t, _fi, p0) = full(64);
    for c in 0..2 {
        advance(&mut t, Duration::from_millis(300));
        let _ = write_by(&mut t, 0, c, peer(2));
    }
    for c in 2..10 {
        let _ = write_by(&mut t, 0, c, peer(1));
    }
    let info = t.get_inflight(p0).unwrap();
    assert!(!t.too_late(info, peer(2), 5));
    assert!(t.too_late(info, peer(2), 10));
}

/// A helper that steals the piece was on it since it joined.
#[test]
fn rv4_a_stealer_that_helped_was_on_the_piece_since_it_joined() {
    let (mut t, fi, p0) = full(4);
    advance(&mut t, Duration::from_secs(20));
    let quick = Some(Duration::from_millis(1));
    let stolen = acq(&mut t, &fi, peer(2), &[], quick);
    assert!(matches!(stolen, AcquireResult::Stolen { .. }));
    for c in 0..4 {
        let _ = write_by(&mut t, 0, c, peer(2));
    }
    let taken = t.take_inflight(p0).unwrap();
    assert!(taken.owner_piece_time.unwrap() >= Duration::from_secs(20));
}

/// `who` walks the whole piece: how many chunks it asks.
fn asked(t: &mut PieceTracker, p: ValidPieceIndex, cpp: u32, who: u8) -> usize {
    (0..cpp)
        .filter(|&c| t.request_chunk(p, c, peer(who), false, false) == WantChunk::Request)
        .count()
}

/// The peer that completes an unshared piece is dropped if its hash fails: a stealer fetches every
/// chunk itself, also those the old owner wrote. The same on a refetch after a failed hash.
#[test]
fn rv5_a_stealer_of_an_unshared_piece_fetches_every_chunk() {
    for refetch in [false, true] {
        let (mut t, fi) = tracker_n(1, 8);
        let p0 = vp(&t, 0);
        if refetch {
            assert!(matches!(
                acq(&mut t, &fi, peer(7), &[], None),
                AcquireResult::Reserved(_)
            ));
            assert!(matches!(
                acq(&mut t, &fi, peer(8), &[p0], None),
                AcquireResult::Helping(_)
            ));
            for c in 0..8 {
                write_by(&mut t, 0, c, peer(7));
            }
            assert!(t.take_inflight(p0).unwrap().shared);
            t.mark_shared_piece_hash_failed(p0);
        }
        assert!(matches!(
            acq(&mut t, &fi, peer(1), &[], None),
            AcquireResult::Reserved(_)
        ));
        assert_eq!(asked(&mut t, p0, 8, 1), 8);
        for c in 0..3 {
            write_by(&mut t, 0, c, peer(1));
        }
        advance(&mut t, Duration::from_secs(60));
        let r = acq(&mut t, &fi, peer(2), &[], Some(Duration::from_secs(1)));
        assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
        assert_eq!(t.get_inflight(p0).unwrap().written, 0);
        assert_eq!(asked(&mut t, p0, 8, 2), 8, "refetch {refetch}");
        // It is in flight, not queued.
        let r = acq(&mut t, &fi, peer(3), &[], None);
        assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
        for c in 0..8 {
            let r = write_by(&mut t, 0, c, peer(2));
            assert_eq!(matches!(r, ChunkMarkingResult::Completed), c == 7);
        }
        let taken = t.take_inflight(p0).unwrap();
        assert!(
            !taken.shared && taken.contributors == [peer(2)],
            "{taken:?}"
        );
    }
}

/// A shared piece keeps its chunks when it is stolen: nobody is blamed for it.
#[test]
fn rv5_a_stealer_of_a_shared_piece_keeps_its_chunks() {
    let (mut t, fi) = tracker_n(1, 8);
    let p0 = vp(&t, 0);
    assert!(matches!(
        acq(&mut t, &fi, peer(1), &[], None),
        AcquireResult::Reserved(_)
    ));
    assert!(matches!(
        acq(&mut t, &fi, peer(2), &[p0], None),
        AcquireResult::Helping(_)
    ));
    for c in 0..3 {
        write_by(&mut t, 0, c, peer(1));
    }
    advance(&mut t, Duration::from_secs(60));
    let r = acq(&mut t, &fi, peer(3), &[], Some(Duration::from_secs(1)));
    assert!(matches!(r, AcquireResult::Stolen { .. }), "{r:?}");
    assert_eq!(asked(&mut t, p0, 8, 3), 5);
}

/// A piece whose file is deselected and selected again is handed out while still in flight: what
/// the last owner wrote after that is fetched again by the new one.
#[test]
fn rv5_a_piece_reserved_while_in_flight_starts_from_scratch() {
    let (mut t, fi) = tracker_n(1, 8);
    let p0 = vp(&t, 0);
    assert!(matches!(
        acq(&mut t, &fi, peer(1), &[], None),
        AcquireResult::Reserved(_)
    ));
    t.update_only_files(&fi, &HashSet::new()).unwrap();
    t.update_only_files(&fi, &HashSet::from([0])).unwrap();
    for c in 0..3 {
        write_by(&mut t, 0, c, peer(1));
    }
    let r = acq(&mut t, &fi, peer(2), &[], None);
    assert!(matches!(r, AcquireResult::Reserved(_)), "{r:?}");
    assert_eq!(asked(&mut t, p0, 8, 2), 8);
}
