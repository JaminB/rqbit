// Added by JaminB, 2026: tests of the local peer (a lender in this process) beside ordinary peers.
//
// The lender speaks over the real pipe, the strangers over TCP on 127.0.0.1; both are scripted
// here, with a given speed. `table` is the gate (ignored: some minutes):
//   cargo test --lib e2e_local_peer -- --ignored --nocapture
// RV_RUNS=5 runs each row five times, RV_ROWS=T1,T6 only those.
#![allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]

use std::{
    collections::{HashSet, VecDeque},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use anyhow::{Context, bail, ensure};
use librqbit_core::hash_id::Id20;
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, DuplexStream},
    sync::{mpsc, watch},
    time::{Instant, sleep_until, timeout},
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, LOCAL_PEER, LocalPace, LocalPeer,
    ManagedTorrent, PeerConnectionOptions, Session, SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_default_random_dir_with_torrents, setup_test_logging},
    torrent_state::peer::stats::snapshot::{PeerCounters, PeerStatsFilter, PeerStatsFilterState},
};

const KIB: usize = 1024;
/// Mote's.
const WINDOW: usize = 32;

/// They time a swarm: one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Copy, PartialEq, Debug)]
enum State {
    Runs,
    /// Connected, reads, sends nothing but keepalives.
    Silent,
    /// Closes its connections and takes no new one.
    Gone,
}

/// Who a scripted seeder is.
#[derive(Clone, Copy)]
struct Is {
    kib_per_sec: usize,
    round_trip: Duration,
    /// Sends a piece only once it has all of it (a lender).
    whole: bool,
    holds: fn(u32) -> bool,
    /// Never unchokes.
    chokes: bool,
}

const fn is(kib_per_sec: usize, ms: u64) -> Is {
    Is {
        kib_per_sec,
        round_trip: Duration::from_millis(ms),
        whole: false,
        holds: |_| true,
        chokes: false,
    }
}

const fn lends(kib_per_sec: usize, ms: u64) -> Is {
    Is {
        whole: true,
        ..is(kib_per_sec, ms)
    }
}

/// The whole pieces a lender fetches for the blocks asked of it, one after the other over its path.
/// The rule for cancelled ones, which the bridge follows too:
/// - a block cancelled is never sent;
/// - a piece with no block left is dropped at once if its bytes are not on their way yet;
/// - if they are, it is given up as soon as another piece is asked, and else fetched to its end;
/// - the last piece fetched is kept, so asked again it is not fetched again.
struct Fetches {
    round_trip: Duration,
    /// Piece, when asked, its time on the path.
    queue: VecDeque<(u32, Instant, Duration)>,
    /// The path carried something till then.
    free: Instant,
    here: HashSet<u32>,
    last: Option<u32>,
}

impl Fetches {
    fn new(round_trip: Duration) -> Self {
        Self {
            round_trip,
            queue: Default::default(),
            free: Instant::now(),
            here: Default::default(),
            last: None,
        }
    }

    /// The next piece is here at.
    fn next(&self) -> Option<Instant> {
        self.queue
            .front()
            .map(|(_, asked, takes)| self.free.max(*asked + self.round_trip) + *takes)
    }

    /// A block of the piece was asked. True: it is to be fetched.
    fn ask(&mut self, piece: u32, takes: Duration, now: Instant) -> bool {
        let new = !self.here.contains(&piece) && self.queue.iter().all(|q| q.0 != piece);
        if new {
            self.queue.push_back((piece, now, takes));
        }
        new
    }

    /// The pieces with a block asked are `wanted` now.
    fn wanted(&mut self, wanted: &HashSet<u32>, now: Instant) {
        self.here
            .retain(|p| wanted.contains(p) || self.last == Some(*p));
        let another = self.queue.iter().any(|q| wanted.contains(&q.0));
        let Some(&(front, asked, _)) = self.queue.front() else {
            return;
        };
        let under_way = self.free.max(asked + self.round_trip) <= now;
        let keep = (under_way && !another).then_some(front);
        self.queue
            .retain(|q| wanted.contains(&q.0) || keep == Some(q.0));
        if under_way && self.queue.front().is_none_or(|q| q.0 != front) {
            self.free = now;
        }
    }

    fn arrived(&mut self) -> Option<u32> {
        self.free = self.next()?;
        self.last = self.queue.pop_front().map(|q| q.0);
        self.here.extend(self.last);
        self.last
    }
}

#[test]
fn a_cancelled_piece_makes_way() {
    let ms = Duration::from_millis;
    let t0 = Instant::now();
    let set = |p: &[u32]| p.iter().copied().collect::<HashSet<_>>();
    let mut f = Fetches::new(ms(100));
    f.free = t0;
    assert!(f.ask(1, ms(1000), t0) && f.ask(2, ms(1000), t0));
    f.wanted(&set(&[1, 2]), t0);
    // 1 is under way when both are cancelled; then 9 is asked.
    let t = t0 + ms(500);
    f.wanted(&set(&[]), t);
    assert_eq!(f.queue.len(), 1, "2 had not begun");
    assert!(f.ask(9, ms(1000), t));
    f.wanted(&set(&[9]), t);
    assert_eq!(f.next(), Some(t + ms(1100)), "it waits for nothing");
    assert_eq!(f.arrived(), Some(9));
    assert!(f.ask(1, ms(1000), t + ms(1100)), "1 was given up");
}

#[test]
fn a_cancelled_piece_asked_again_is_not_fetched_again() {
    let ms = Duration::from_millis;
    let t0 = Instant::now();
    let mut f = Fetches::new(ms(100));
    f.free = t0;
    let one: HashSet<_> = [1].into();
    assert!(f.ask(1, ms(1000), t0));
    f.wanted(&HashSet::new(), t0 + ms(500));
    // Still under way.
    assert!(!f.ask(1, ms(1000), t0 + ms(600)));
    assert_eq!(f.next(), Some(t0 + ms(1100)));
    f.wanted(&HashSet::new(), t0 + ms(700));
    assert_eq!(f.arrived(), Some(1));
    // And once it is here.
    f.wanted(&HashSet::new(), t0 + ms(1200));
    assert!(!f.ask(1, ms(1000), t0 + ms(1300)));
    f.wanted(&one, t0 + ms(1300));
    assert!(f.here.contains(&1) && f.queue.is_empty());
}

struct Seed {
    is: Is,
    data: Arc<Vec<u8>>,
    piece: usize,
    state: watch::Sender<State>,
    /// Whole pieces: those it set out to fetch, in order, and those it has fetched.
    asked: Mutex<Vec<u32>>,
    fetched: Mutex<Vec<u32>>,
    conns: AtomicU32,
}

impl Seed {
    fn new(is: Is, data: &Arc<Vec<u8>>, piece: usize) -> Arc<Self> {
        Arc::new(Self {
            is,
            data: data.clone(),
            piece,
            state: watch::channel(State::Runs).0,
            asked: Default::default(),
            fetched: Default::default(),
            conns: Default::default(),
        })
    }

    fn set(&self, s: State) {
        self.state.send_replace(s);
    }

    fn asked(&self) -> Vec<u32> {
        self.asked.lock().unwrap().clone()
    }

    fn takes(&self, bytes: usize) -> Duration {
        Duration::from_secs_f64(bytes as f64 / (self.is.kib_per_sec * KIB) as f64)
    }

    fn piece_len(&self, piece: u32) -> usize {
        self.piece
            .min(self.data.len() - piece as usize * self.piece)
    }

    async fn serve<T: AsyncRead + AsyncWrite + Send + 'static>(
        self: Arc<Self>,
        io: T,
    ) -> anyhow::Result<()> {
        struct Abort(tokio::task::JoinHandle<()>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }

        let (mut r, mut w) = tokio::io::split(io);
        let mut hs = [0u8; 68];
        r.read_exact(&mut hs).await?;
        let id = 1 + self.conns.fetch_add(1, SeqCst);
        hs[20..28].fill(0); // no extensions
        hs[48..68].copy_from_slice(b"-XX0000-aaaaaaaaaaaa");
        hs[56..64].copy_from_slice(&(Arc::as_ptr(&self) as u64).to_be_bytes());
        hs[64..68].copy_from_slice(&id.to_be_bytes());
        w.write_all(&hs).await?;

        let pieces = self.data.len().div_ceil(self.piece);
        let mut bf = vec![0u8; pieces.div_ceil(8)];
        for i in (0..pieces).filter(|i| (self.is.holds)(*i as u32)) {
            bf[i / 8] |= 0x80 >> (i % 8);
        }
        w.write_all(&(bf.len() as u32 + 1).to_be_bytes()).await?;
        w.write_all(&[5]).await?;
        w.write_all(&bf).await?;
        if !self.is.chokes {
            w.write_all(&[0, 0, 0, 1, 1]).await?;
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let _reader = Abort(tokio::spawn(async move {
            while let Ok(len) = r.read_u32().await {
                let mut m = vec![0u8; len as usize];
                if r.read_exact(&mut m).await.is_err() || tx.send(m).is_err() {
                    break;
                }
            }
        }));

        let mut state = self.state.subscribe();
        let mut queue: VecDeque<([u32; 3], Instant)> = VecDeque::new();
        let mut fetches = Fetches::new(self.is.round_trip);
        let mut free = Instant::now();
        let mut alive = tokio::time::interval(Duration::from_secs(3));
        loop {
            // The next block that can go, and when. None of it: when the next piece is here.
            let (block, at) = match *state.borrow_and_update() {
                State::Gone => return Ok(()),
                State::Silent => (None, None),
                State::Runs if self.is.whole => {
                    let b = queue.iter().position(|b| fetches.here.contains(&b.0[0]));
                    (b, b.map(|_| Instant::now()).or(fetches.next()))
                }
                State::Runs => {
                    let at = queue.front().map(|(q, asked)| {
                        free.max(*asked + self.is.round_trip) + self.takes(q[2] as usize)
                    });
                    (at.map(|_| 0), at)
                }
            };
            tokio::select! {
                m = rx.recv() => {
                    let Some(m) = m else { return Ok(()) };
                    if m.len() != 13 || !matches!(m[0], 6 | 8) {
                        continue;
                    }
                    let n = |i: usize| u32::from_be_bytes(m[i..i + 4].try_into().unwrap());
                    let q = [n(1), n(5), n(9)];
                    let now = Instant::now();
                    if m[0] == 8 {
                        queue.retain(|x| x.0 != q);
                    } else {
                        queue.push_back((q, now));
                    }
                    if self.is.whole {
                        if m[0] == 6 && fetches.ask(q[0], self.takes(self.piece_len(q[0])), now) {
                            self.asked.lock().unwrap().push(q[0]);
                        }
                        fetches.wanted(&queue.iter().map(|b| b.0[0]).collect(), now);
                    }
                }
                _ = state.changed() => {}
                _ = alive.tick() => w.write_all(&[0; 4]).await?,
                _ = sleep_until(at.unwrap_or_else(Instant::now)), if at.is_some() => {
                    let Some(i) = block else {
                        self.fetched.lock().unwrap().extend(fetches.arrived());
                        continue;
                    };
                    let ([piece, begin, len], _) = queue.remove(i).unwrap();
                    free = at.unwrap();
                    let from = piece as usize * self.piece + begin as usize;
                    let mut m = Vec::with_capacity(13 + len as usize);
                    m.extend((9 + len).to_be_bytes());
                    m.push(7);
                    m.extend(piece.to_be_bytes());
                    m.extend(begin.to_be_bytes());
                    m.extend(&self.data[from..from + len as usize]);
                    w.write_all(&m).await?;
                    if self.is.whole {
                        let left = queue.iter().map(|b| b.0[0]).collect();
                        fetches.wanted(&left, Instant::now());
                    }
                }
            }
        }
    }

    /// As a stranger: listens on 127.0.0.1.
    async fn listen(self: &Arc<Self>) -> anyhow::Result<SocketAddr> {
        let l = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = l.local_addr()?;
        let me = self.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                if *me.state.borrow() != State::Gone {
                    tokio::spawn(me.clone().serve(s));
                }
            }
        });
        Ok(addr)
    }
}

/// The seed as a local peer that declares this pace.
struct Lender(Arc<Seed>, Option<LocalPace>);

impl LocalPeer for Lender {
    fn connect(&self) -> Option<DuplexStream> {
        if *self.0.state.borrow() == State::Gone {
            return None;
        }
        let (ours, theirs) = tokio::io::duplex(1024 * KIB);
        tokio::spawn(self.0.clone().serve(theirs));
        Some(ours)
    }

    fn pace(&self) -> Option<LocalPace> {
        self.1
    }
}

fn lender(seed: &Arc<Seed>) -> Arc<dyn LocalPeer> {
    Arc::new(Lender(
        seed.clone(),
        Some(LocalPace {
            bytes_per_sec: (seed.is.kib_per_sec * KIB) as u64,
            round_trip: seed.is.round_trip,
        }),
    ))
}

struct Film {
    data: Arc<Vec<u8>>,
    torrent: Vec<u8>,
    piece: usize,
}

impl Film {
    async fn new(kib: usize, piece_kib: usize) -> anyhow::Result<Self> {
        setup_test_logging();
        let files = create_default_random_dir_with_torrents(1, kib * KIB, Some("test_local"));
        let piece = piece_kib * KIB;
        let torrent = create_torrent(
            files.path(),
            CreateTorrentOptions {
                name: None,
                piece_length: Some(piece as u32),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        Ok(Self {
            data: Arc::new(std::fs::read(files.path().join("0.data"))?),
            torrent: torrent.as_bytes()?.to_vec(),
            piece,
        })
    }

    /// The same with `private` in its info dict.
    fn private(&self) -> Vec<u8> {
        let key = b"6:pieces";
        let t = &self.torrent;
        let at = t.windows(key.len()).position(|w| w == key).unwrap() + key.len();
        let colon = at + t[at..].iter().position(|b| *b == b':').unwrap();
        let len: usize = std::str::from_utf8(&t[at..colon]).unwrap().parse().unwrap();
        let end = colon + 1 + len;
        [&t[..end], b"7:privatei1e", &t[end..]].concat()
    }

    fn seed(&self, is: Is) -> Arc<Seed> {
        Seed::new(is, &self.data, self.piece)
    }

    async fn client(
        &self,
        torrent: Vec<u8>,
        strangers: Vec<SocketAddr>,
        o: SessionOptions,
    ) -> anyhow::Result<Client> {
        let dir = TempDir::with_prefix("test_local_client")?;
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                ..o
            },
        )
        .await?;
        let t = session
            .add_torrent(
                AddTorrent::from_bytes(torrent),
                Some(AddTorrentOptions {
                    initial_peers: Some(strangers),
                    peer_opts: Some(PeerConnectionOptions {
                        max_request_window: Some(WINDOW),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("no handle")?;
        t.wait_until_initialized().await?;
        Ok(Client {
            t,
            session,
            _dir: dir,
        })
    }
}

struct Client {
    t: Arc<ManagedTorrent>,
    session: Arc<Session>,
    _dir: TempDir,
}

impl Client {
    /// Bytes fetched: of the lender, of everybody.
    fn fetched(&self) -> anyhow::Result<(u64, u64)> {
        self.bytes(|c| c.fetched_bytes)
    }

    fn bytes(&self, which: fn(&PeerCounters) -> u64) -> anyhow::Result<(u64, u64)> {
        let live = self.t.live().context("not live")?;
        let all = live.per_peer_stats_snapshot(PeerStatsFilter {
            state: PeerStatsFilterState::All,
        });
        let of = |a: &str| all.peers.get(a).map_or(0, |p| which(&p.counters));
        Ok((
            of(&LOCAL_PEER.to_string()),
            all.peers.values().map(|p| which(&p.counters)).sum(),
        ))
    }

    async fn completed(&self, secs: u64) -> anyhow::Result<()> {
        timeout(Duration::from_secs(secs), self.t.wait_until_completed())
            .await
            .context("did not complete")?
    }
}

#[derive(Debug, Clone, Copy)]
struct Run {
    first: f64,
    /// The longest wait for a later piece past the time it is due.
    longest: f64,
    wasted: f64, // pieces
    share: f64,
    all: f64,
}

/// One play from the start at `read` KiB/s to the end.
async fn play(
    film: &Film,
    strangers: &[Arc<Seed>],
    local: Option<&Arc<Seed>>,
    read: usize,
    at: Option<(f64, &[Arc<Seed>], State)>,
) -> anyhow::Result<Run> {
    let mut addrs = vec![];
    for s in strangers {
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    let start = Instant::now();
    c.t.set_local_peer(local.map(lender))?;

    let mut stream = c.t.clone().stream(0).await?;
    let pieces = film.data.len().div_ceil(film.piece);
    let mut buf = vec![0u8; film.piece];
    let (mut first, mut longest) = (0f64, 0f64);
    let mut due = start;
    for i in 0..pieces {
        if let Some((share, who, state)) = at
            && i == (share * pieces as f64) as usize
        {
            who.iter().for_each(|s| s.set(state));
        }
        sleep_until(due).await;
        let from = i * film.piece;
        let want = &film.data[from..(from + film.piece).min(film.data.len())];
        let t = Instant::now();
        timeout(
            Duration::from_secs(120),
            stream.read_exact(&mut buf[..want.len()]),
        )
        .await
        .with_context(|| format!("piece {i} never came"))??;
        ensure!(buf[..want.len()] == *want, "piece {i} differs");
        let waited = t.elapsed().as_secs_f64();
        if i == 0 {
            first = start.elapsed().as_secs_f64();
        } else {
            longest = longest.max(waited);
        }
        // A player that waited goes on from there.
        due = due.max(Instant::now() - Duration::from_millis(5))
            + Duration::from_secs_f64(film.piece as f64 / (read * KIB) as f64);
    }
    let (of_lender, fetched) = c.fetched()?;
    c.completed(120).await?;
    let run = Run {
        first,
        longest,
        wasted: fetched.saturating_sub(film.data.len() as u64) as f64 / film.piece as f64,
        share: of_lender as f64 / fetched as f64,
        all: start.elapsed().as_secs_f64(),
    };
    c.session.stop().await;
    Ok(run)
}

const fn odd_eighths(piece: u32) -> bool {
    (piece / 8) % 2 == 1
}

struct Row {
    name: &'static str,
    /// Film and pieces (KiB), reader KiB/s.
    film: (usize, usize, usize),
    strangers: (usize, Is),
    lender: Is,
    /// At this share of the film the strangers (true: the lender) become so.
    then: Option<(f64, bool, State)>,
    /// First piece, longest wait (s). With the time of the same play without the lender added?
    waits: (f64, f64, bool),
    /// Wasted pieces.
    wasted: f64,
    share: (f64, f64),
}

/// play-from.md 2.5, at a quarter of its sizes and speeds (T5: a sixteenth), so with its times.
fn rows() -> Vec<Row> {
    let film = (16 * KIB, 256, 768);
    let five = 0.05 * 64.0;
    let row = |name, n, stranger, lender, waits, wasted, share| Row {
        name,
        film,
        strangers: (n, stranger),
        lender,
        then: None,
        waits,
        wasted,
        share,
    };
    let fast = lends(5 * KIB, 2);
    let any = (0.0, 1.0);
    vec![
        row(
            "T1",
            8,
            is(KIB, 20),
            fast,
            (1.0, 1.0, false),
            2.0 + five,
            (0.25, 0.55),
        ),
        row(
            "T2",
            2,
            is(25, 20),
            fast,
            (1.0, 1.5, false),
            2.0,
            (0.9, 1.0),
        ),
        row("T3", 0, is(1, 0), fast, (1.0, 1.0, false), 0.0, (1.0, 1.0)),
        row(
            "T4",
            4,
            is(256, 20),
            lends(64, 150),
            (0.5, 0.5, true),
            2.0 + five,
            (0.0, 0.15),
        ),
        Row {
            film: (8 * KIB, KIB, 192),
            ..row(
                "T5",
                4,
                is(64, 20),
                lends(16, 150),
                (0.5, 0.5, true),
                1.0,
                any,
            )
        },
        row(
            "T6",
            4,
            is(256, 20),
            Is {
                holds: odd_eighths,
                ..fast
            },
            (1.0, 0.0, true),
            2.0 + five,
            (0.4, 0.55),
        ),
        Row {
            then: Some((0.3, true, State::Gone)),
            ..row("T7", 2, is(512, 20), fast, (1.0, 3.5, false), 4.0, any)
        },
        Row {
            then: Some((0.0, true, State::Silent)),
            ..row(
                "T8",
                2,
                is(512, 20),
                fast,
                (3.0, 3.0, true),
                0.0,
                (0.0, 0.0),
            )
        },
        Row {
            then: Some((0.3, false, State::Gone)),
            ..row("T9", 2, is(512, 20), fast, (1.0, 1.0, false), 2.0, any)
        },
    ]
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "the gate: some minutes"]
async fn table() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let runs: usize = std::env::var("RV_RUNS").map_or(1, |v| v.parse().unwrap());
    let only = std::env::var("RV_ROWS").ok();
    let wanted = |r: &Row| (only.as_ref()).is_none_or(|o| o.split(',').any(|n| n == r.name));
    let mut bad = vec![];
    for r in rows().iter().filter(|r| wanted(r)) {
        let film = Film::new(r.film.0, r.film.1).await?;
        let strangers = || -> Vec<_> {
            (0..r.strangers.0)
                .map(|_| film.seed(r.strangers.1))
                .collect()
        };
        for _ in 0..runs {
            let base = if r.waits.2 {
                play(&film, &strangers(), None, r.film.2, None).await?
            } else {
                Run {
                    first: 0.0,
                    longest: 0.0,
                    wasted: 0.0,
                    share: 0.0,
                    all: 0.0,
                }
            };
            let (s, l) = (strangers(), vec![film.seed(r.lender)]);
            let then = r
                .then
                .map(|(at, lender, state)| (at, if lender { &l[..] } else { &s[..] }, state));
            let run = play(&film, &s, Some(&l[0]), r.film.2, then).await?;
            println!(
                "LOCAL {} {:.1} s, {run:.2?} without {base:.2?}",
                r.name, run.all
            );
            // T6 allows a timer's worth of noise on "no longer than without".
            let ok = [
                ("first", run.first <= base.first + r.waits.0),
                ("longest", run.longest <= base.longest + r.waits.1.max(0.1)),
                ("wasted", run.wasted <= r.wasted + 0.01),
                ("share", (r.share.0..=r.share.1).contains(&run.share)),
                (
                    "asked only what it holds",
                    l[0].asked().iter().all(|p| (r.lender.holds)(*p)),
                ),
            ];
            for (what, _) in ok.iter().filter(|x| !x.1) {
                bad.push(format!("{} {what}: {run:.2?}, without {base:.2?}", r.name));
            }
        }
    }
    ensure!(bad.is_empty(), "\n{}", bad.join("\n"));
    Ok(())
}

/// The path to a lender does not go idle between pieces: a whole film from it alone takes about as
/// long as its bytes, also with a round trip as long as a relayed path's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "part of the gate"]
async fn table_round_trip() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(16 * KIB, 256).await?;
    let mut bad = vec![];
    // KiB/s, round trip, the most it may take over the bytes' time. The last: 50 ms a piece, four
    // on their way in 250 ms, so 80 % of the path at best.
    for (kib, ms, most) in [
        (512, 100, 1.1),
        (512, 200, 1.1),
        (2048, 200, 1.15),
        (5120, 200, 1.4),
    ] {
        let seed = film.seed(lends(kib, ms));
        let c = film
            .client(film.torrent.clone(), vec![], Default::default())
            .await?;
        let start = Instant::now();
        c.t.set_local_peer(Some(lender(&seed)))?;
        c.completed(120).await?;
        let took = start.elapsed().as_secs_f64();
        let bytes = seed.takes(film.data.len()).as_secs_f64();
        println!("ROUND TRIP {kib} KiB/s {ms} ms: {took:.1} s for {bytes:.1} s of bytes");
        // The completion is polled once a second.
        if took > bytes * most + 1.2 {
            bad.push(format!(
                "{kib} KiB/s, {ms} ms: {took:.1} s, bytes {bytes:.1} s"
            ));
        }
        c.session.stop().await;
    }
    ensure!(bad.is_empty(), "\n{}", bad.join("\n"));
    Ok(())
}

/// Twelve strangers that all choke us do not hold a slow lender back from the play head.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_lender_starts_at_the_play_head_beside_choking_strangers() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(8 * KIB, 256).await?;
    let mut addrs = vec![];
    for _ in 0..12 {
        let s = film.seed(Is {
            chokes: true,
            ..is(KIB, 0)
        });
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    // 4 s a piece.
    let seed = film.seed(lends(64, 150));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut buf = vec![0u8; 2 * film.piece];
    timeout(Duration::from_secs(12), stream.read_exact(&mut buf))
        .await
        .context("two pieces of 4 s took over 12 s")??;
    ensure!(buf[..] == film.data[..buf.len()]);
    let asked = seed.asked();
    ensure!(asked[..3] == [0, 1, 2], "{asked:?}");
    Ok(())
}

/// The reader jumps to a piece a slow stranger holds, while the lender fetches others: it cancels
/// those and helps, and the piece does not wait behind them. Each peer's bytes used are told, late
/// and duplicate ones not.
#[tokio::test(flavor = "multi_thread")]
async fn a_waited_piece_does_not_queue_behind_cancelled_ones() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(12 * KIB, KIB).await?;
    // 16 s for its only piece.
    let stranger = film.seed(Is {
        holds: |p| p == 10,
        ..is(64, 0)
    });
    let c = film
        .client(
            film.torrent.clone(),
            vec![stranger.listen().await?],
            Default::default(),
        )
        .await?;
    timeout(Duration::from_secs(20), async {
        while c.fetched().is_ok_and(|f| f.1 < 48 * KIB as u64) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    // 2 s a piece.
    let seed = film.seed(lends(512, 50));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut buf = vec![0u8; film.piece];
    timeout(Duration::from_secs(10), stream.read_exact(&mut buf)).await??;
    let had = seed.fetched.lock().unwrap().len();

    let from = 10 * film.piece;
    stream.seek(std::io::SeekFrom::Start(from as u64)).await?;
    timeout(Duration::from_secs(10), stream.read_exact(&mut buf)).await??;
    ensure!(buf[..] == film.data[from..from + film.piece]);
    let fetched = seed.fetched.lock().unwrap()[had..].to_vec();
    // The one under way may have come in before the lender was sent to piece 10, no other.
    let before = fetched.iter().position(|p| *p == 10);
    ensure!(before.is_some_and(|n| n <= 1), "{fetched:?}");

    c.completed(60).await?;
    let (lent, all) = c.bytes(|c| c.accepted_bytes)?;
    let len = film.data.len() as u64;
    ensure!(all == len, "used {all} of {len}");
    ensure!(lent < all && lent >= 11 * film.piece as u64, "{lent}");
    let live = c.t.live().context("not live")?;
    ensure!(live.stats_snapshot().accepted_bytes == all);
    ensure!(c.fetched()?.1 >= all);
    // Cancelled pieces were fetched when asked again, none of them twice to the end.
    let mut fetched = seed.fetched.lock().unwrap().clone();
    let n = fetched.len();
    fetched.sort_unstable();
    fetched.dedup();
    ensure!(fetched.len() == n && n == 12, "{n} {fetched:?}");
    Ok(())
}

/// Strangers that carry the film stop in the middle (still connected): the slow lender comes to
/// the play head from the end of the film.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "part of the gate"]
async fn a_slow_lender_comes_to_the_play_head_when_strangers_stop() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(32 * KIB, 256).await?;
    let strangers: Vec<_> = (0..4).map(|_| film.seed(is(256, 20))).collect();
    let mut addrs = vec![];
    for s in &strangers {
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut buf = vec![0u8; film.piece];
    let mut at = 0u32;
    let mut lent: Option<Arc<Seed>> = None;
    let mut waits = vec![];
    let start = Instant::now();
    while waits.len() < 3 {
        // 768 KiB/s of the strangers' 1024: the reader keeps behind them, so it does not wait.
        sleep_until(start + Duration::from_millis(333) * at).await;
        // The strangers' rate is known by piece 20: the lender joins then, they stop at 50.
        if at == 20 {
            let seed = film.seed(lends(64, 150));
            c.t.set_local_peer(Some(lender(&seed)))?;
            lent = Some(seed);
        }
        if at == 50 {
            let far = lent.as_ref().context("no lender")?.asked();
            ensure!(far.iter().any(|p| *p > 100), "it worked near: {far:?}");
            strangers.iter().for_each(|s| s.set(State::Silent));
        }
        let t = Instant::now();
        timeout(Duration::from_secs(60), stream.read_exact(&mut buf))
            .await
            .with_context(|| format!("piece {at} never came"))??;
        at += 1;
        if at > 50 && t.elapsed() > Duration::from_millis(500) {
            waits.push(t.elapsed().as_secs_f64());
        }
    }
    println!("STOPPED waits {waits:.1?}");
    // The piece it is on (4 s), one behind it, the silence of the owner (3 s), then its own.
    ensure!(
        waits[0] <= 16.0 && waits[1..].iter().all(|w| *w <= 9.0),
        "{waits:?}"
    );
    Ok(())
}

/// It is in no count, in no PEX message, under no limit, and cannot be named from outside.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_counts_as_no_peer() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * KIB, 256).await?;
    let choking = film.seed(Is {
        chokes: true,
        ..is(KIB, 0)
    });
    let addr = choking.listen().await?;
    // The one permit is the stranger's.
    let o = SessionOptions {
        peer_limit: Some(1),
        ..Default::default()
    };
    let c = film.client(film.torrent.clone(), vec![addr], o).await?;
    timeout(Duration::from_secs(20), async {
        while choking.conns.load(SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let live = c.t.live().context("not live")?;
    ensure!(!live.add_peer_if_not_seen(LOCAL_PEER)?);
    let seed = film.seed(lends(KIB, 2));
    c.t.set_local_peer(Some(lender(&seed)))?;
    timeout(Duration::from_secs(20), async {
        while c.fetched().is_ok_and(|f| f.0 < 1024 * KIB as u64) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let n = live.stats_snapshot().peer_stats;
    ensure!(
        (n.seen, n.live, n.live_seeders, n.queued, n.connecting) == (1, 1, 1, 0, 0),
        "seen {} live {} seeders {}",
        n.seen,
        n.live,
        n.live_seeders
    );
    ensure!(live.pex_peers() == [addr], "{:?}", live.pex_peers());
    c.completed(20).await?;
    ensure!(live.stats_snapshot().peer_stats.seen == 1);
    Ok(())
}

/// Its pipe closes in the middle of a piece: the pieces are free at once, and it is back when it
/// is set again. A pause keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_comes_and_goes() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(8 * KIB, 256).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let seed = film.seed(lends(KIB, 2));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let some = async |more: u64| {
        let from = c.fetched()?.0;
        timeout(Duration::from_secs(8), async {
            while c.fetched().is_ok_and(|f| f.0 < from + more) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("the lender brings nothing")
    };
    some(1).await?;
    seed.set(State::Gone);
    timeout(Duration::from_secs(5), async {
        while c.t.inflight_holder(0).is_some() || c.t.inflight_holder(1).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("a piece is held still")?;
    seed.set(State::Runs);
    c.t.set_local_peer(Some(lender(&seed)))?;
    some(1).await.context("set again")?;
    ensure!(seed.conns.load(SeqCst) == 2);

    c.session.pause(&c.t).await?;
    c.session.unpause(&c.t).await?;
    c.completed(60).await.context("after a pause")?;
    ensure!(seed.conns.load(SeqCst) == 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_torrent_takes_no_lender() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(KIB, 256).await?;
    let c = film
        .client(film.private(), vec![], Default::default())
        .await?;
    let seed = film.seed(lends(KIB, 0));
    if c.t.set_local_peer(Some(lender(&seed))).is_ok() {
        bail!("accepted");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    ensure!(seed.conns.load(SeqCst) == 0);
    Ok(())
}

/// What came from the lender is served to strangers.
#[tokio::test(flavor = "multi_thread")]
async fn a_lenders_pieces_are_uploaded() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(2 * KIB, 256).await?;
    let o = SessionOptions {
        listen: Some(crate::listen::ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 16371).into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let c = film.client(film.torrent.clone(), vec![], o).await?;
    let addr = c.session.listen_addr().context("no listen_addr")?;
    let stranger = film
        .client(film.torrent.clone(), vec![addr], Default::default())
        .await?;
    let seed = film.seed(lends(KIB, 2));
    c.t.set_local_peer(Some(lender(&seed)))?;
    stranger.completed(60).await?;
    ensure!(stranger.fetched()?.0 == 0, "it has no lender");
    let id: Id20 = c.t.info_hash();
    ensure!(id == stranger.t.info_hash());
    Ok(())
}
