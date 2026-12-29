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
        atomic::{AtomicU32, AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};

use anyhow::{Context, bail, ensure};
use librqbit_core::hash_id::Id20;
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, DuplexStream},
    net::TcpListener,
    sync::{mpsc, watch},
    time::{Instant, sleep_until, timeout},
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, LOCAL_PEER, LocalPace, LocalPeer,
    ManagedTorrent, PeerConnectionOptions, Session, SessionOptions, Tie, WayOut, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{StorageFactory, StorageFactoryExt, TorrentStorage},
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
    /// Goes on at a tenth of its pace, and a lender does not say so.
    Slows,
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
    /// Its copy of these pieces is wrong.
    bad: fn(u32) -> bool,
    /// The pace it declares goes up and down by a quarter, twice a second (a lender).
    swings: bool,
}

const fn is(kib_per_sec: usize, ms: u64) -> Is {
    Is {
        kib_per_sec,
        round_trip: Duration::from_millis(ms),
        whole: false,
        holds: |_| true,
        chokes: false,
        bad: |_| false,
        swings: false,
    }
}

const fn lends(kib_per_sec: usize, ms: u64) -> Is {
    Is {
        whole: true,
        ..is(kib_per_sec, ms)
    }
}

/// Without waiting for the next tick of the timer (15 ms on Windows) if that is now.
async fn until(at: Option<Instant>) {
    if let Some(at) = at.filter(|at| *at > Instant::now()) {
        sleep_until(at).await;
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
        let t = Duration::from_secs_f64(bytes as f64 / (self.is.kib_per_sec * KIB) as f64);
        match *self.state.borrow() {
            State::Slows => t * 10,
            _ => t,
        }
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
                State::Runs | State::Slows if self.is.whole => {
                    let b = queue.iter().position(|b| fetches.here.contains(&b.0[0]));
                    (b, b.map(|_| Instant::now()).or(fetches.next()))
                }
                State::Runs | State::Slows => {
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
                _ = until(at), if at.is_some() => {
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
                    if (self.is.bad)(piece) {
                        m[13] ^= 1;
                    }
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
        let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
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

/// The seed as a local peer.
struct Lender(Arc<Seed>, Instant);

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
        let is = &self.0.is;
        let by = match (is.swings, self.1.elapsed().as_millis() / 500 % 2) {
            (false, _) => 1.0,
            (true, 0) => 1.25,
            (true, _) => 0.8,
        };
        Some(LocalPace {
            bytes_per_sec: ((is.kib_per_sec * KIB) as f64 * by) as u64,
            round_trip: is.round_trip,
        })
    }
}

fn lender(seed: &Arc<Seed>) -> Arc<dyn LocalPeer> {
    Arc::new(Lender(seed.clone(), Instant::now()))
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
        self.client_on(Some(Memory::default()), torrent, strangers, o)
            .await
    }

    async fn client_on(
        &self,
        memory: Option<Memory>,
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
                    // Not the disk, which may take seconds for a read: these tests time the swarm.
                    storage_factory: memory.map(|m| m.boxed()),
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

/// The one file of the film in memory. The first write at this offset (0: none) takes 5 s.
#[derive(Default, Clone)]
struct Memory(Arc<Mutex<Vec<u8>>>, Arc<AtomicU64>);

impl StorageFactory for Memory {
    type Storage = Memory;

    fn create(
        &self,
        _: &crate::ManagedTorrentShared,
        _: &crate::TorrentMetadata,
    ) -> anyhow::Result<Memory> {
        Ok(self.clone())
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.clone().boxed()
    }
}

impl TorrentStorage for Memory {
    fn init(
        &mut self,
        _: &crate::ManagedTorrentShared,
        _: &crate::TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, _: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let from = offset as usize;
        let d = self.0.lock().unwrap();
        buf.copy_from_slice(d.get(from..from + buf.len()).context("not written")?);
        Ok(())
    }

    fn pwrite_all(&self, _: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let slow = offset > 0 && self.1.compare_exchange(offset, 0, SeqCst, SeqCst).is_ok();
        if slow {
            std::thread::sleep(Duration::from_secs(5));
        }
        let (from, mut d) = (offset as usize, self.0.lock().unwrap());
        let end = d.len().max(from + buf.len());
        d.resize(end, 0);
        d[from..from + buf.len()].copy_from_slice(buf);
        Ok(())
    }

    fn remove_file(&self, _: usize, _: &std::path::Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _: &std::path::Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(self.clone()))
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

#[derive(Debug)]
struct Run {
    first: f64,
    /// The longest wait for a later piece past the time it is due.
    longest: f64,
    /// The waits over 0.3 s: piece, how long. Printed after the play: a print can block on the disk.
    #[allow(dead_code, reason = "it is only printed")]
    waits: Vec<(usize, f64)>,
    /// Pieces fetched beyond the film, by all; and those of the lender that were not used.
    wasted: f64,
    /// Of these, not duplicates: brought, then given up with their piece (its peer went, say).
    dropped: f64,
    unused: f64,
    share: f64,
    /// When the whole film was here.
    whole: f64,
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
    let len = film.data.len() as u64;
    // By what was fetched, not read: the film may be whole long before its reader is far.
    let turn = async {
        if let Some((share, who, state)) = at {
            while c.fetched().map_or(0.0, |f| f.1 as f64) < share * len as f64 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            who.iter().for_each(|s| s.set(state));
        }
        anyhow::Ok(())
    };
    // (`wait_until_completed` looks once a second only.)
    let whole = async {
        while c.t.stats().progress_bytes < len {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        start.elapsed().as_secs_f64()
    };
    let read = read_all(film, &c, start, read);
    let ((), whole, (first, waits)) = tokio::try_join!(turn, async { Ok(whole.await) }, read)?;
    let (of_lender, fetched) = c.fetched()?;
    let (used, accepted) = c.bytes(|c| c.accepted_bytes)?;
    c.completed(120).await?;
    let run = Run {
        first,
        longest: waits.iter().fold(0.0, |m, w| w.1.max(m)),
        waits: waits.into_iter().filter(|w| w.1 > 0.3).collect(),
        wasted: fetched.saturating_sub(len) as f64 / film.piece as f64,
        dropped: accepted.saturating_sub(len) as f64 / film.piece as f64,
        unused: (of_lender - used) as f64 / film.piece as f64,
        share: of_lender as f64 / fetched as f64,
        whole,
        all: start.elapsed().as_secs_f64(),
    };
    c.session.stop().await;
    Ok(run)
}

/// Reads the film at `read` KiB/s, as a player does. The first piece's time and the wait for
/// each later one.
async fn read_all(
    film: &Film,
    c: &Client,
    start: Instant,
    read: usize,
) -> anyhow::Result<(f64, Vec<(usize, f64)>)> {
    let mut stream = c.t.clone().stream(0).await?;
    let pieces = film.data.len().div_ceil(film.piece);
    let mut buf = vec![0u8; film.piece];
    let (mut first, mut waits) = (0f64, vec![]);
    let mut due = start;
    for i in 0..pieces {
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
            waits.push((i, waited));
        }
        // A player that waited goes on from there.
        due = due.max(Instant::now() - Duration::from_millis(5))
            + Duration::from_secs_f64(film.piece as f64 / (read * KIB) as f64);
    }
    Ok((first, waits))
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
    /// Once this share of the film was fetched the strangers (true: the lender) become so.
    then: Option<(f64, bool, State)>,
    /// First piece, longest wait (s). With the time of the same play without the lender added?
    /// (With strangers the first is also held to [`FIRST_LATER`].)
    waits: (f64, f64, bool),
    /// Wasted pieces. Beyond those of the same play without the lender? (Slow strangers fetch
    /// some twice among themselves whenever the reader waits.)
    wasted: (f64, bool),
    share: (f64, f64),
    /// No single run may have more: first piece, longest wait (s), wasted pieces.
    worst: Option<(f64, f64, f64)>,
}

/// The lender may put the first piece off by this much, beside strangers (s).
const FIRST_LATER: f64 = 0.3;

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
        worst: None,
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
            (2.0 + five, false),
            (0.05, 1.0),
        ),
        row(
            "T2",
            2,
            is(25, 20),
            fast,
            (1.0, 1.5, false),
            (2.0, false),
            (0.9, 1.0),
        ),
        row(
            "T3",
            0,
            is(1, 0),
            fast,
            (1.0, 1.0, false),
            (0.0, false),
            (1.0, 1.0),
        ),
        Row {
            worst: Some((1.0, 1.5, 8.0)),
            ..row(
                "T4",
                4,
                is(256, 20),
                lends(64, 150),
                (0.5, 0.5, true),
                (2.0, true),
                any,
            )
        },
        // As T4, with 3 s a piece, now more, now less: it counts as slow, then not, and so on.
        Row {
            worst: Some((1.0, 1.5, 8.0)),
            ..row(
                "T20",
                4,
                is(256, 20),
                Is {
                    swings: true,
                    ..lends(90, 150)
                },
                (0.5, 0.5, true),
                (2.0, true),
                any,
            )
        },
        Row {
            film: (8 * KIB, KIB, 192),
            ..row(
                "T5",
                4,
                is(64, 20),
                lends(16, 150),
                (0.5, 0.5, true),
                (1.0, false),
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
            (2.0 + five, false),
            (0.4, 0.55),
        ),
        Row {
            then: Some((0.3, true, State::Gone)),
            ..row(
                "T7",
                2,
                is(512, 20),
                fast,
                (1.0, 3.5, false),
                (4.0, false),
                any,
            )
        },
        Row {
            then: Some((0.0, true, State::Silent)),
            worst: Some((1.0, 1.5, 4.0)),
            ..row(
                "T8",
                2,
                is(512, 20),
                fast,
                (3.0, 3.0, true),
                (2.0, true),
                (0.0, 0.0),
            )
        },
        Row {
            then: Some((0.3, false, State::Gone)),
            ..row(
                "T9",
                2,
                is(512, 20),
                fast,
                (1.0, 1.0, false),
                (2.0, false),
                any,
            )
        },
        // A lender that delivered, then stalls while the reader waits for every piece.
        Row {
            film: (16 * KIB, 256, 100 * KIB),
            then: Some((0.3, true, State::Silent)),
            ..row(
                "T19",
                2,
                is(512, 20),
                fast,
                (0.3, 1.5, true),
                (2.0, true),
                any,
            )
        },
        // A fast lender that goes on at a tenth of its pace from a third of the film on.
        Row {
            then: Some((0.3, true, State::Slows)),
            ..row(
                "T21",
                4,
                is(256, 20),
                fast,
                (0.3, 1.5, true),
                (2.0, true),
                any,
            )
        },
        // Many good strangers and a slow lender: it stays out of their way.
        Row {
            worst: Some((1.0, 1.5, 8.0)),
            ..row(
                "T18",
                12,
                is(256, 20),
                lends(64, 150),
                (0.5, 0.5, true),
                (2.0, true),
                (0.0, 0.05),
            )
        },
    ]
}

/// Only the first piece, of the rows RV_ROWS names, RV_RUNS times: without the lender, with it, and
/// without again, each time in another order. The third says what chance alone makes of it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn first_piece() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let runs: usize = std::env::var("RV_RUNS").map_or(3, |v| v.parse().unwrap());
    let only = std::env::var("RV_ROWS")?;
    for r in rows()
        .iter()
        .filter(|r| only.split(',').any(|n| n == r.name))
    {
        let film = Film::new(r.film.0, r.film.1).await?;
        for run in 0..runs {
            let mut took = [0f64; 3];
            for i in 0..3 {
                let kind = (run + i) % 3;
                let mut addrs = vec![];
                for _ in 0..r.strangers.0 {
                    addrs.push(film.seed(r.strangers.1).listen().await?);
                }
                let c = film
                    .client(film.torrent.clone(), addrs, Default::default())
                    .await?;
                let start = Instant::now();
                let l = film.seed(r.lender);
                c.t.set_local_peer((kind == 1).then(|| lender(&l)))?;
                let mut stream = c.t.clone().stream(0).await?;
                let mut buf = vec![0u8; film.piece];
                timeout(Duration::from_secs(120), stream.read_exact(&mut buf)).await??;
                took[kind] = start.elapsed().as_secs_f64();
                c.session.stop().await;
            }
            let [none, lender, again] = took;
            println!(
                "FIRST {} starts with {}: none {none:.2} lender {lender:.2} again {again:.2}",
                r.name,
                run % 3
            );
        }
    }
    Ok(())
}

/// RV_RUNS rounds of each row: without the lender, with it, and without again, each time in another
/// order, as in `first_piece`. One pair of plays says little: two without the lender differ as much.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "the gate: more than an hour; RV_ROWS names some rows"]
async fn table() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let runs: usize = std::env::var("RV_RUNS").map_or(5, |v| v.parse().unwrap());
    let only = std::env::var("RV_ROWS").ok();
    let wanted = |r: &Row| (only.as_ref()).is_none_or(|o| o.split(',').any(|n| n == r.name));
    let (mut bad, mut late) = (vec![], vec![]);
    for r in rows().iter().filter(|r| wanted(r)) {
        let film = Film::new(r.film.0, r.film.1).await?;
        let strangers = || -> Vec<_> {
            (0..r.strangers.0)
                .map(|_| film.seed(r.strangers.1))
                .collect()
        };
        let mut plays = [vec![], vec![], vec![]];
        for kind in (0..runs).flat_map(|run| (0..3).map(move |i| (run + i) % 3)) {
            if kind != 1 {
                if r.strangers.0 > 0 {
                    let run = play(&film, &strangers(), None, r.film.2, None).await?;
                    println!("WITHOUT {} {:.0} s {run:.2?}", r.name, run.all);
                    plays[kind].push(run);
                }
                continue;
            }
            let (s, l) = (strangers(), vec![film.seed(r.lender)]);
            let then = r
                .then
                .map(|(at, lender, state)| (at, if lender { &l[..] } else { &s[..] }, state));
            let run = play(&film, &s, Some(&l[0]), r.film.2, then).await?;
            let asked = l[0].asked();
            println!(
                "LOCAL {} {:.0} s {run:.2?} asked {asked:?}",
                r.name, run.all
            );
            if !asked.iter().all(|p| (r.lender.holds)(*p)) {
                bad.push(format!("{}: asked what it lacks", r.name));
            }
            plays[kind].push(run);
        }
        let [none, with, again] = &plays;
        let with: Vec<_> = with.iter().collect();
        let without: Vec<_> = none.iter().chain(again).collect();
        // Median, worst.
        let of = |runs: &[&Run], f: fn(&Run) -> f64| {
            let mut v: Vec<_> = runs.iter().map(|r| f(r)).collect();
            v.sort_by(f64::total_cmp);
            let at = |i: usize| v.get(i).copied().unwrap_or(0.0);
            let n = v.len();
            (
                (at(n.saturating_sub(1) / 2) + at(n / 2)) / 2.0,
                at(n.saturating_sub(1)),
            )
        };
        // What a play without the lender takes varies as much as the bounds that are relative to
        // it: medians are compared there. A bound of its own holds for each run.
        let mut check = |what: &str, f: fn(&Run) -> f64, most: f64, relative: bool| {
            let ((mid, worst), base) = (of(&with, f), of(&without, f));
            let ok = if relative {
                mid <= base.0 + most
            } else {
                worst <= most
            };
            let line = format!(
                "{} {what}: median {mid:.2} worst {worst:.2}, without {:.2} {:.2}, bound {most:.2}{}",
                r.name,
                base.0,
                base.1,
                if relative { " over without" } else { "" }
            );
            println!("ROW {}{line}", if ok { "" } else { "BAD " });
            if !ok {
                bad.push(line);
            }
        };
        check("first", |r| r.first, r.waits.0, r.waits.2);
        if r.strangers.0 > 0 {
            // Each kind of run against its like: the median, and the worst. The worst of as many
            // runs: more of them have a worse one.
            let few: Vec<_> = none.iter().collect();
            let a = of(&with, |r| r.first);
            let b = (of(&without, |r| r.first).0, of(&few, |r| r.first).1);
            let line = format!(
                "{} first later: median {:.2} worst {:.2}, bound {FIRST_LATER:.2}",
                r.name,
                a.0 - b.0,
                a.1 - b.1
            );
            let ok = (a.0 - b.0).max(a.1 - b.1) <= FIRST_LATER;
            println!("ROW {}{line}", if ok { "" } else { "BAD " });
            if !ok {
                late.push(line);
            }
        }
        let later = match r.name {
            "T1" | "T6" => of(&without, |r| r.whole).0 * 0.05,
            _ => f64::INFINITY,
        };
        check("whole film", |r| r.whole, later, true);
        if let Some((first, longest, wasted)) = r.worst {
            check("worst first", |r| r.first, first, false);
            check("worst longest", |r| r.longest, longest, false);
            check("worst wasted", |r| r.wasted, wasted + 0.01, false);
        }
        check("longest", |r| r.longest, r.waits.1.max(0.1), r.waits.2);
        check("wasted", |r| r.wasted, r.wasted.0 + 0.01, r.wasted.1);
        check("dropped of these", |r| r.dropped, f64::INFINITY, false);
        check("unused", |r| r.unused, 2.0, false);
        check("share", |r| r.share, r.share.1, false);
        check("less share", |r| -r.share, -r.share.0, false);
    }
    bad.append(&mut late);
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
    // The next piece is asked in full by then, so its requester waits for a free slot.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let from = 10 * film.piece;
    stream.seek(std::io::SeekFrom::Start(from as u64)).await?;
    let asked = Instant::now();
    timeout(Duration::from_secs(10), stream.read_exact(&mut buf)).await??;
    ensure!(buf[..] == film.data[from..from + film.piece]);
    let fetched = seed.fetched.lock().unwrap()[had..].to_vec();
    // Its own 2 s and no more: not the rest of the piece under way first (2 s more).
    let took = asked.elapsed();
    ensure!(took < Duration::from_millis(3_200), "{took:?}");
    // (The one under way may have come in at that very moment.)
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
    // Cancelled pieces were fetched when asked again; twice to the end only the one that had come
    // in just when it was cancelled, if any.
    let mut fetched = seed.fetched.lock().unwrap().clone();
    let n = fetched.len();
    fetched.sort_unstable();
    fetched.dedup();
    ensure!(fetched.len() == 12 && n <= 13, "{n} {fetched:?}");
    Ok(())
}

/// Several strangers on the piece the reader waits for: where their walks meet, a chunk comes
/// twice. It counts as fetched twice and as used once.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_that_comes_twice_is_used_once() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(2 * KIB, KIB).await?;
    let strangers: Vec<_> = (0..4).map(|_| film.seed(is(128, 20))).collect();
    let mut addrs = vec![];
    for s in &strangers {
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut read = vec![];
    timeout(Duration::from_secs(60), stream.read_to_end(&mut read)).await??;
    ensure!(read == *film.data, "the reader got something else");
    c.completed(60).await?;
    let len = film.data.len() as u64;
    let (fetched, used) = (c.fetched()?.1, c.bytes(|c| c.accepted_bytes)?.1);
    ensure!(fetched > len, "no chunk came twice: the test shows nothing");
    ensure!(used == len, "used {used} of {len}, fetched {fetched}");
    let live = c.t.live().context("not live")?;
    ensure!(live.stats_snapshot().accepted_bytes == len);
    Ok(())
}

/// Strangers that carry the film stop in the middle (still connected): the slow lender, out of
/// their way till then, comes to the play head.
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
            strangers.iter().for_each(|s| s.set(State::Silent));
        }
        let t = Instant::now();
        let had = lent.as_ref().map_or(0, |l| l.asked().len());
        timeout(Duration::from_secs(60), stream.read_exact(&mut buf))
            .await
            .with_context(|| format!("piece {at} never came"))??;
        // While the strangers bring the film it is asked only the piece the reader waits on.
        if let Some(l) = lent.as_ref().filter(|_| at < 50) {
            let asked = l.asked()[had..].to_vec();
            ensure!(asked.iter().all(|p| *p == at), "{asked:?} while at {at}");
        }
        at += 1;
        if at > 50 && t.elapsed() > Duration::from_millis(500) {
            waits.push(t.elapsed().as_secs_f64());
        }
    }
    println!("STOPPED waits {waits:.1?}");
    // The silence of the piece's owner (3 s), a second till it is asked again, its own 4 s.
    ensure!(waits.iter().all(|w| *w <= 9.0), "{waits:?}");
    Ok(())
}

/// The disk takes 5 s for a chunk of the piece the reader waits on: the lender has brought it, so
/// the stranger that has it too is not asked. Asked it is when the lender itself goes silent.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_disk_is_not_a_silent_lender() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * KIB, KIB).await?;
    for slow_disk in [true, false] {
        // 64 chunks a piece, in the order 0, 3, 1, 2. The fifth of piece 1, which the lender is
        // asked once it has delivered: a lender that never did is given no time.
        let from = film.piece;
        let memory = Memory::default();
        memory
            .1
            .store(if slow_disk { from + 64 * KIB } else { 0 } as u64, SeqCst);
        let c = film
            .client_on(
                Some(memory),
                film.torrent.clone(),
                vec![],
                Default::default(),
            )
            .await?;
        // 0.5 s a piece, so late after 1.5 s.
        let seed = film.seed(lends(2 * KIB, 2));
        c.t.set_local_peer(Some(lender(&seed)))?;
        let chunks = if slow_disk { 2 * 64 + 5 } else { 2 * 64 };
        timeout(Duration::from_secs(10), async {
            while c.fetched().map_or(0, |f| f.0) < chunks * 16 * KIB as u64 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        if !slow_disk {
            seed.set(State::Silent);
        }
        let stranger = film.seed(Is {
            holds: |p| p == 1,
            ..is(2 * KIB, 0)
        });
        let live = c.t.live().context("not live")?;
        ensure!(live.add_peer_if_not_seen(stranger.listen().await?)?);
        let mut stream = c.t.clone().stream(0).await?;
        stream.seek(std::io::SeekFrom::Start(from as u64)).await?;
        let mut buf = vec![0u8; film.piece];
        timeout(Duration::from_secs(9), stream.read_exact(&mut buf)).await??;
        ensure!(buf[..] == film.data[from..2 * from]);
        ensure!(seed.asked()[..3] == [0, 3, 1], "{:?}", seed.asked());
        let (lent, all) = c.fetched()?;
        ensure!(stranger.conns.load(SeqCst) > 0, "it never connected");
        ensure!((all == lent) == slow_disk, "{} of the stranger", all - lent);
        if slow_disk {
            c.completed(20).await?;
            // The lender did not rest (10 s), and nothing came twice.
            ensure!(c.fetched()? == (film.data.len() as u64, film.data.len() as u64));
        }
        c.session.stop().await;
    }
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
    ensure!(live.local_peer_bytes().is_none());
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
    // The stranger chokes: all of the film is the lender's.
    let (fetched, accepted) = live.local_peer_bytes().context("not there")?;
    ensure!(accepted == 4 * 1024 * KIB as u64, "{accepted}");
    ensure!(
        fetched == c.fetched()?.0 && fetched >= accepted,
        "{fetched}"
    );
    Ok(())
}

/// Once its first piece passed the check it gets the next at once. (Its requester was told there
/// is nothing for it, and nobody reads: it would ask again after 5 s.)
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_goes_on_once_it_proved_itself() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(8 * KIB, 256).await?;
    let mut addrs = vec![];
    let strangers: Vec<_> = (0..4).map(|_| film.seed(is(256, 0))).collect();
    for s in &strangers {
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    timeout(Duration::from_secs(20), async {
        while c.fetched().is_ok_and(|f| f.1 < 1024 * KIB as u64) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let seed = film.seed(lends(5 * KIB, 2));
    let start = Instant::now();
    c.t.set_local_peer(Some(lender(&seed)))?;
    // Seven MiB: 1.2 s of all together, 7 s of the strangers.
    c.completed(20).await?;
    let took = start.elapsed();
    ensure!(took < Duration::from_secs(4), "{took:?}");
    Ok(())
}

#[cfg(feature = "disable-upload")]
impl Client {
    fn state_of(&self, peer: SocketAddr) -> Option<&'static str> {
        let all = self.t.live()?.per_peer_stats_snapshot(PeerStatsFilter {
            state: PeerStatsFilterState::All,
        });
        all.peers.get(&peer.to_string()).map(|p| p.state)
    }
}

/// A film nothing is wanted of, its one peer let go: a new stream calls that peer back, also if the
/// peer is looked at between the two steps of `ManagedTorrent::stream`. With upload off:
/// `cargo test --features disable-upload`.
#[cfg(feature = "disable-upload")]
#[tokio::test(flavor = "multi_thread")]
async fn a_new_stream_calls_back_a_peer_let_go() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(KIB, 256).await?;
    let mut hung = vec![];
    for local in [true, false] {
        let o = SessionOptions {
            disable_upload: true,
            ..Default::default()
        };
        let c = Arc::new(film.client(film.torrent.clone(), vec![], o).await?);
        c.session
            .update_only_files(&c.t, &Default::default())
            .await?;
        let seed = film.seed(lends(5 * KIB, 2));
        let peer = if local {
            c.t.set_local_peer(Some(lender(&seed)))?;
            LOCAL_PEER
        } else {
            let addr = seed.listen().await?;
            let live = c.t.live().context("not live")?;
            ensure!(live.add_peer_if_not_seen(addr)?);
            addr
        };
        let let_go = || c.state_of(peer) == Some("not needed");
        wait_for("the peer let go", 10, let_go).await?;
        let (seen, watched) = (Arc::new(AtomicU32::new(0)), Arc::downgrade(&c));
        let calls = seen.clone();
        let between = move || {
            calls.fetch_add(1, SeqCst);
            // Until whoever connects it has looked at it, if it was called back already.
            let c = watched.upgrade().unwrap();
            let end = Instant::now() + Duration::from_secs(5);
            while c.state_of(peer) != Some("not needed") && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let streams = c.t.live().context("not live")?.streams.clone();
        ensure!(streams.between.set(Box::new(between)).is_ok());
        let mut stream = c.t.clone().stream(0).await?;
        ensure!(seen.load(SeqCst) == 1);
        let mut buf = vec![0u8; film.piece];
        match timeout(Duration::from_secs(10), stream.read_exact(&mut buf)).await {
            Ok(r) => ensure!(r? == buf.len() && buf == film.data[..film.piece]),
            Err(_) => hung.push((peer, c.state_of(peer))),
        }
        drop(stream);
        c.session.stop().await;
    }
    ensure!(hung.is_empty(), "nothing came of {hung:?}");
    Ok(())
}

/// The lender's share of what comes in each second, T1's peers and a film ten times as long.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn share_by_second() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(160 * KIB, 256).await?;
    let mut addrs = vec![];
    let strangers: Vec<_> = (0..8).map(|_| film.seed(is(KIB, 20))).collect();
    for s in &strangers {
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    let start = Instant::now();
    let seed = film.seed(lends(5 * KIB, 2));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let look = async {
        let (mut was, mut shares) = ((0, 0), vec![]);
        while c.t.stats().progress_bytes < film.data.len() as u64 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = c.fetched()?;
            let (l, all) = (now.0 - was.0, now.1 - was.1);
            shares.push(format!("{:.2}", l as f64 / all.max(1) as f64));
            was = now;
        }
        anyhow::Ok((was, shares))
    };
    let ((of_lender, all), shares) = tokio::select! {
        r = look => r?,
        r = read_all(&film, &c, start, 768) => { r?; anyhow::bail!("read before it was here") }
    };
    println!(
        "SHARE {:.2} of {:.1} s, wasted {:.2} pieces; by second {}",
        of_lender as f64 / all as f64,
        start.elapsed().as_secs_f64(),
        all.saturating_sub(film.data.len() as u64) as f64 / film.piece as f64,
        shares.join(" ")
    );
    c.session.stop().await;
    Ok(())
}

/// The way out is for what goes to somebody else. A lender is in this process: a shut one neither ends the pipe
/// that is open nor keeps a new one from opening, and no stranger is dialled meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_goes_on_while_the_way_out_is_shut() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    for shut_from_the_start in [true, false] {
        let film = Film::new(4 * KIB, 256).await?;
        let stranger = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let way = if shut_from_the_start {
            WayOut::shut(Tie::None)
        } else {
            WayOut::open(Tie::None)
        };
        let o = SessionOptions {
            way_out: Some(way.clone()),
            disable_local_service_discovery: true,
            ..Default::default()
        };
        let strangers = vec![stranger.local_addr()?];
        let c = film.client(film.torrent.clone(), strangers, o).await?;
        if !shut_from_the_start {
            let dialled = timeout(Duration::from_secs(5), stranger.accept()).await;
            ensure!(dialled.is_ok(), "the stranger is not dialled while open");
        }
        // 2 s in all
        let seed = film.seed(lends(2 * KIB, 5));
        c.t.set_local_peer(Some(lender(&seed)))?;
        wait_for("a first piece", 10, || {
            c.fetched().is_ok_and(|f| f.0 >= film.piece as u64)
        })
        .await?;
        way.set_shut();
        let len = film.data.len() as u64;
        ensure!(c.fetched()?.0 < len, "it was over before the shut");
        c.completed(20).await?;
        ensure!(c.fetched()?.0 == len);
        ensure!(seed.conns.load(SeqCst) == 1, "its pipe was cut");
        let dialled = timeout(Duration::from_millis(500), stranger.accept()).await;
        ensure!(dialled.is_err(), "a stranger was dialled while shut");
    }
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

/// Waits till `f` is true, `secs` at most.
async fn wait_for(what: &str, secs: u64, f: impl Fn() -> bool) -> anyhow::Result<()> {
    timeout(Duration::from_secs(secs), async {
        while !f() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .with_context(|| format!("not in {secs} s: {what}"))
}

/// The lender's copy of piece 2 is bad. It was dropped for it, a slow stranger is on the piece and
/// the reader waits: the lender, back again, is asked the others and not that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_the_lender_has_wrong_is_not_asked_of_it_again() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(8 * KIB, 256).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let seed = film.seed(Is {
        bad: |p| p == 2,
        ..lends(KIB, 2)
    });
    c.t.set_local_peer(Some(lender(&seed)))?;
    let live = c.t.live().context("not live")?;
    let ended = || {
        let all = PeerStatsFilter {
            state: PeerStatsFilterState::All,
        };
        let peers = live.per_peer_stats_snapshot(all).peers;
        (peers.get(&LOCAL_PEER.to_string())).is_some_and(|p| p.counters.errors > 0)
    };
    wait_for("the check fails", 10, ended).await?;
    // 4 s for the piece, the only one it has.
    let stranger = film.seed(Is {
        holds: |p| p == 2,
        ..is(64, 0)
    });
    let addr = stranger.listen().await?;
    ensure!(live.add_peer_if_not_seen(addr)?);
    let on_it = || (c.t.inflight_holder(2)).is_some_and(|h| h.owner == addr);
    wait_for("the stranger takes it", 5, on_it).await?;
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut read = vec![];
    timeout(Duration::from_secs(20), stream.read_to_end(&mut read)).await??;
    ensure!(read == *film.data, "the reader got something else");
    let asked = seed.asked();
    ensure!(
        asked.iter().filter(|p| **p == 2).count() == 1,
        "{asked:?} asked"
    );
    ensure!(seed.conns.load(SeqCst) == 2);
    // And nothing the stranger brought was thrown away.
    c.completed(20).await?;
    let used = c.bytes(|c| c.accepted_bytes)?.1;
    ensure!(used == (film.data.len() + film.piece) as u64, "{used} used");
    Ok(())
}

/// Nothing is selected any more while pieces are on their way: with the next piece the torrent is
/// finished and lets the lender go. Selected again, at once or once the piece left would be overdue
/// (3 s), the lender is asked again.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_let_go_with_a_piece_on_its_way_is_asked_again() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    for later in [true, false] {
        let film = Film::new(2 * KIB, 256).await?;
        let c = film
            .client(film.torrent.clone(), vec![], Default::default())
            .await?;
        // 0.5 s a piece.
        let seed = film.seed(lends(512, 2));
        c.t.set_local_peer(Some(lender(&seed)))?;
        let live = c.t.live().context("not live")?;
        wait_for("a piece", 10, || c.t.stats().progress_bytes > 0).await?;
        c.session
            .update_only_files(&c.t, &HashSet::new())
            .await
            .context("select nothing")?;
        let state = || {
            let all = PeerStatsFilter {
                state: PeerStatsFilterState::All,
            };
            let peers = live.per_peer_stats_snapshot(all).peers;
            peers.get(&LOCAL_PEER.to_string()).map(|p| p.state)
        };
        timeout(Duration::from_secs(10), async {
            while state() != Some("not needed") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .context("it was not let go")?;
        if later {
            tokio::time::sleep(Duration::from_secs(4)).await;
        }
        c.session
            .update_only_files(&c.t, &HashSet::from([0]))
            .await?;
        c.completed(20)
            .await
            .with_context(|| format!("later: {later}, asked {:?}", seed.asked()))?;
        c.session.stop().await;
    }
    Ok(())
}

/// A stranger with a bad copy of piece 2 spoils it, first together with the lender, whose copy is
/// good, then alone. Nobody else has it: the lender is asked for it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_a_stranger_spoiled_is_asked_of_the_lender_again() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(2 * KIB, 256).await?;
    let stranger = film.seed(Is {
        holds: |p| p == 2,
        bad: |p| p == 2,
        ..is(64, 0)
    });
    let addr = stranger.listen().await?;
    let c = film
        .client(film.torrent.clone(), vec![addr], Default::default())
        .await?;
    let on_it = || (c.t.inflight_holder(2)).is_some_and(|h| h.owner_delivered > 1);
    wait_for("the stranger is on it", 10, on_it).await?;
    let seed = film.seed(lends(KIB, 2));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut stream = c.t.clone().stream(0).await?;
    let mut read = vec![];
    timeout(Duration::from_secs(40), stream.read_to_end(&mut read)).await??;
    ensure!(read == *film.data, "the reader got something else");
    let twice = seed.asked().iter().filter(|p| **p == 2).count();
    ensure!(
        twice == 2,
        "asked for it {twice} times: they never shared it"
    );
    Ok(())
}

/// A lender that looks, whenever it is asked for its pace, whether the torrent can be asked.
struct Nosy(
    Lender,
    std::sync::OnceLock<std::sync::Weak<ManagedTorrent>>,
    AtomicU32,
);

impl LocalPeer for Nosy {
    fn connect(&self) -> Option<DuplexStream> {
        self.0.connect()
    }

    fn pace(&self) -> Option<LocalPace> {
        if let Some(t) = self.1.get().and_then(|t| t.upgrade()) {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                t.inflight_holder(0);
                let _ = tx.send(());
            });
            if rx.recv_timeout(Duration::from_secs(1)).is_err() {
                self.2.fetch_add(1, SeqCst);
            }
        }
        self.0.pace()
    }
}

/// Its pace is asked for under no lock, also when it helps with a piece the reader waits on.
#[tokio::test(flavor = "multi_thread")]
async fn the_lender_is_asked_for_its_pace_under_no_lock() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    // Three pieces: it is idle when the last is waited for. Eight: it leaves another for that one.
    for kib in [768, 2 * KIB] {
        let film = Film::new(kib, 256).await?;
        let stranger = film.seed(Is {
            holds: |p| p == 2,
            ..is(32, 0)
        });
        let addr = stranger.listen().await?;
        let c = film
            .client(film.torrent.clone(), vec![addr], Default::default())
            .await?;
        let on_it = || (c.t.inflight_holder(2)).is_some_and(|h| h.owner_delivered > 1);
        wait_for("the stranger is on it", 10, on_it).await?;
        let seed = film.seed(lends(KIB, 2));
        let nosy = Arc::new(Nosy(
            Lender(seed.clone(), Instant::now()),
            Default::default(),
            Default::default(),
        ));
        let _ = nosy.1.set(Arc::downgrade(&c.t));
        c.t.set_local_peer(Some(nosy.clone()))?;
        let mut stream = c.t.clone().stream(0).await?;
        let mut read = vec![];
        timeout(Duration::from_secs(30), stream.read_to_end(&mut read)).await??;
        ensure!(seed.asked().contains(&2), "it did not help");
        let locked = nosy.2.load(SeqCst);
        ensure!(locked == 0, "{locked} times under a lock");
    }
    Ok(())
}

/// Every piece the lender has is wrong. After three it is left alone, also over pauses and when it
/// is set again.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_with_bad_pieces_is_left_alone() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * KIB, 256).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let seed = film.seed(Is {
        bad: |_| true,
        ..lends(KIB, 2)
    });
    c.t.set_local_peer(Some(lender(&seed)))?;
    // The piece each connection failed with (its first), and what had been asked by its end.
    let mut failed: Vec<(u32, usize)> = vec![];
    for n in 1..=3 {
        wait_for("a connection", 5, || seed.conns.load(SeqCst) == n).await?;
        let gone = || Arc::strong_count(&seed) == 2;
        wait_for("it is dropped", 5, gone).await?;
        let asked = seed.asked();
        let before = failed.last().map_or(0, |f| f.1);
        failed.push((asked[before], asked.len()));
        c.session.pause(&c.t).await?;
        c.session.unpause(&c.t).await?;
    }
    c.t.set_local_peer(Some(lender(&seed)))?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    ensure!(seed.conns.load(SeqCst) == 3);
    // The next one may be asked twice: the first time while the one before it was being checked.
    let asked = seed.asked();
    for (piece, end) in failed {
        ensure!(
            !asked[end..].contains(&piece),
            "{piece} failed and was asked again: {asked:?}"
        );
    }
    Ok(())
}

/// The reader waits on a piece only the lender has, 4 s each, while strangers that lack it bring
/// the rest of the film for half a minute.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_lender_brings_what_only_it_has() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(32 * KIB, 256).await?;
    let mut addrs = vec![];
    for _ in 0..4 {
        let s = film.seed(Is {
            holds: |p| p != 100,
            ..is(256, 20)
        });
        addrs.push(s.listen().await?);
    }
    let c = film
        .client(film.torrent.clone(), addrs, Default::default())
        .await?;
    let enough = || c.fetched().is_ok_and(|f| f.1 > 2 * 1024 * KIB as u64);
    wait_for("the strangers deliver", 20, enough).await?;
    let seed = film.seed(lends(64, 150));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut stream = c.t.clone().stream(0).await?;
    let from = 100 * film.piece;
    stream.seek(std::io::SeekFrom::Start(from as u64)).await?;
    let mut buf = vec![0u8; film.piece];
    // A second till it is known that nobody else fetches it, one till it is asked, its own 4 s.
    timeout(Duration::from_secs(7), stream.read_exact(&mut buf))
        .await
        .with_context(|| format!("not in 7 s; asked {:?}", seed.asked()))??;
    ensure!(buf[..] == film.data[from..from + film.piece]);
    Ok(())
}

/// Taken away and another set at once: that one is connected, without the wait after an error.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_set_right_after_another_is_connected() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(16 * KIB, 256).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let seeds = [film.seed(lends(KIB, 2)), film.seed(lends(KIB, 2))];
    // The same one again too.
    for (i, n) in [(0, 1), (1, 1), (1, 2), (0, 2)] {
        c.t.set_local_peer(None)?;
        c.t.set_local_peer(Some(lender(&seeds[i])))?;
        let had = seeds[i].fetched.lock().unwrap().len();
        wait_for("it is connected and delivers", 4, || {
            seeds[i].conns.load(SeqCst) == n && seeds[i].fetched.lock().unwrap().len() > had
        })
        .await
        .with_context(|| format!("lender {i}, time {n}"))?;
    }
    Ok(())
}

/// As it is connected something else is set, or nothing: it is not used.
#[tokio::test(flavor = "multi_thread")]
async fn a_lender_taken_away_while_it_connects_is_not_used() -> anyhow::Result<()> {
    struct Fickle {
        seed: Arc<Seed>,
        t: Arc<ManagedTorrent>,
        next: Option<Arc<dyn LocalPeer>>,
    }
    impl LocalPeer for Fickle {
        fn connect(&self) -> Option<DuplexStream> {
            self.t.set_local_peer(self.next.clone()).unwrap();
            lender(&self.seed).connect()
        }
        fn pace(&self) -> Option<LocalPace> {
            lender(&self.seed).pace()
        }
    }

    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * KIB, 256).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let (old, new) = (film.seed(lends(KIB, 2)), film.seed(lends(KIB, 2)));
    for next in [None, Some(lender(&new))] {
        let another = next.is_some();
        c.t.set_local_peer(Some(Arc::new(Fickle {
            seed: old.clone(),
            t: c.t.clone(),
            next,
        })))?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        ensure!(old.asked().is_empty(), "{:?}", old.asked());
        ensure!(new.asked().is_empty() != another);
    }
    c.completed(20).await?;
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
    // Set before it was known to be private (a magnet link): past the check above.
    c.t.shared.local_peer.set(Some(lender(&seed)));
    c.t.live().context("not live")?.on_local_peer_set();
    tokio::time::sleep(Duration::from_millis(300)).await;
    ensure!(seed.conns.load(SeqCst) == 0);
    Ok(())
}

/// On real files, with a stranger beside the lender: what is on the disk at the end is the film,
/// to the byte. (No times: the disk may stall.)
#[tokio::test(flavor = "multi_thread")]
async fn a_film_from_both_is_right_on_the_disk() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(8 * KIB, 256).await?;
    let stranger = film.seed(is(KIB, 5));
    let addrs = vec![stranger.listen().await?];
    let c = film
        .client_on(None, film.torrent.clone(), addrs, Default::default())
        .await?;
    let seed = film.seed(lends(KIB, 5));
    c.t.set_local_peer(Some(lender(&seed)))?;
    let mut read = vec![];
    let mut stream = c.t.clone().stream(0).await?;
    timeout(Duration::from_secs(120), stream.read_to_end(&mut read)).await??;
    ensure!(read == *film.data, "the reader got something else");
    c.completed(120).await?;
    let (lent, all) = c.fetched()?;
    ensure!(lent > 0 && lent < all, "only one of them brought pieces");
    c.session.stop().await;
    let mut files = walkdir::WalkDir::new(c._dir.path())
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name() == "0.data");
    let file = files.next().context("no file")?;
    ensure!(
        std::fs::read(file.path())? == *film.data,
        "the file differs"
    );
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

/// A peer that says nothing by itself: what it has is told by the test, message by message. The blocks asked of
/// it are answered at once.
struct Told {
    data: Arc<Vec<u8>>,
    piece: usize,
    say: watch::Sender<Vec<Vec<u8>>>,
}

impl LocalPeer for Told {
    fn connect(&self) -> Option<DuplexStream> {
        let (ours, theirs) = tokio::io::duplex(1024 * KIB);
        let (data, piece, mut said) = (self.data.clone(), self.piece, self.say.subscribe());
        tokio::spawn(async move {
            let (mut r, mut w) = tokio::io::split(theirs);
            let mut hs = [0u8; 68];
            r.read_exact(&mut hs).await?;
            hs[20..28].fill(0); // no extensions
            hs[48..68].copy_from_slice(b"-XX0000-bbbbbbbbbbbb");
            w.write_all(&hs).await?;
            let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
            tokio::spawn(async move {
                while let Ok(len) = r.read_u32().await {
                    let mut m = vec![0u8; len as usize];
                    if r.read_exact(&mut m).await.is_err() || tx.send(m).is_err() {
                        break;
                    }
                }
            });
            let mut alive = tokio::time::interval(Duration::from_secs(3));
            let mut n = 0;
            loop {
                let new = said.borrow_and_update()[n..].to_vec();
                n += new.len();
                for m in new {
                    w.write_u32(m.len() as u32).await?;
                    w.write_all(&m).await?;
                }
                tokio::select! {
                    m = rx.recv() => {
                        let Some(m) = m else { break };
                        if m.first() != Some(&6) {
                            continue;
                        }
                        let n = |i: usize| u32::from_be_bytes(m[i..i + 4].try_into().unwrap()) as usize;
                        let from = n(1) * piece + n(5);
                        w.write_u32(9 + n(9) as u32).await?;
                        w.write_all(&[&[7], &m[1..9], &data[from..from + n(9)]].concat()).await?;
                    }
                    r = said.changed() => if r.is_err() { break },
                    _ = alive.tick() => w.write_u32(0).await?,
                }
            }
            Ok::<_, std::io::Error>(())
        });
        Some(ours)
    }

    fn pace(&self) -> Option<LocalPace> {
        None
    }
}

impl Told {
    /// Unchokes, and has nothing yet.
    fn new(film: &Film) -> Arc<Self> {
        Arc::new(Self {
            data: film.data.clone(),
            piece: film.piece,
            say: watch::channel(vec![vec![1]]).0,
        })
    }

    fn has(&self, piece: u32) {
        let have = [&[4], &piece.to_be_bytes()[..]].concat();
        self.say.send_modify(|s| s.push(have));
    }
}

/// Well under the 5 s after which a peer with nothing to do looks again by itself.
const SOON: Duration = Duration::from_secs(2);

/// A peer that had nothing for us is asked as soon as it says it has more, by a Have or a Bitfield, not only when its
/// requester looks again.
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_told_later_is_asked_at_once() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * 32, 32).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let peer = Told::new(&film);
    peer.has(0);
    c.t.set_local_peer(Some(peer.clone()))?;
    wait_for("the first piece", 20, || {
        c.fetched().is_ok_and(|f| f.0 == film.piece as u64)
    })
    .await?;
    for n in 1..=2 {
        // It has nothing to do by now.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let start = Instant::now();
        match n {
            1 => peer.has(1),
            _ => peer.say.send_modify(|s| s.push(vec![5, 0xf0])),
        }
        let all = if n == 1 { 2 } else { 4 };
        wait_for("what was told", 20, || {
            c.fetched().is_ok_and(|f| f.0 == all * film.piece as u64)
        })
        .await?;
        let took = start.elapsed();
        ensure!(took < SOON, "message {n}: asked after {took:?}");
    }
    c.session.stop().await;
    Ok(())
}

/// A torrent with nothing selected keeps a peer that has a part of it. That peer is asked as soon as a stream or a
/// selection needs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_connected_peer_is_asked_at_once_when_something_is_needed() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    for by_stream in [true, false] {
        let film = Film::new(4 * 32, 32).await?;
        let c = film
            .client(film.torrent.clone(), vec![], Default::default())
            .await?;
        c.session.update_only_files(&c.t, &HashSet::new()).await?;
        let peer = Told::new(&film);
        peer.has(0);
        c.t.set_local_peer(Some(peer.clone()))?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        ensure!(c.fetched()?.0 == 0, "it is not needed yet");
        let start = Instant::now();
        let mut stream = None;
        if by_stream {
            let s = stream.insert(c.t.clone().stream(0).await?);
            let mut b = vec![0u8; film.piece];
            timeout(Duration::from_secs(20), s.read_exact(&mut b)).await??;
        } else {
            c.session.update_only_files(&c.t, &[0].into()).await?;
            wait_for("the piece", 20, || {
                c.fetched().is_ok_and(|f| f.0 == film.piece as u64)
            })
            .await?;
        }
        let took = start.elapsed();
        ensure!(took < SOON, "by a stream {by_stream}: asked after {took:?}");
        c.session.stop().await;
    }
    Ok(())
}

/// However often a peer says what it has, that starts a look for a piece only every 200 ms, and the last it said is
/// not lost. A piece we have, or none of the torrent, starts none.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_says_much_starts_few_looks() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * 32, 32).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let peer = Told::new(&film);
    let live = c.t.live().context("not live")?;
    let looks = || live.looks.load(SeqCst);
    // The first ends the wait for the bitfield, whatever it is of.
    peer.has(200);
    c.t.set_local_peer(Some(peer.clone()))?;
    wait_for("the first look", 20, || looks() > 0).await?;
    peer.has(0);
    wait_for("the first piece", 20, || {
        c.fetched().is_ok_and(|f| f.0 == film.piece as u64)
    })
    .await?;
    let have = |piece: u8| vec![4, 0, 0, 0, piece];
    for (what, message, starts) in [
        ("a piece we have", have(0), false),
        ("a piece out of range", have(200), false),
        ("a bitfield", vec![5, 0x80], true),
    ] {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (before, start) = (looks(), Instant::now());
        for _ in 0..200 {
            peer.say.send_modify(|s| s.push(message.clone()));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (n, windows) = (looks() - before, start.elapsed().as_millis() / 200);
        let windows = if starts { windows + 1 } else { 0 };
        // And those by the timer.
        let timer = start.elapsed().as_secs() / 5 + 1;
        ensure!(
            n as u128 <= windows + u128::from(timer),
            "{what}: {n} looks in {windows} windows"
        );
        ensure!(!starts || n > 1, "{what}: {n} looks");
    }
    // Right after the last look, so it has to wait for its time.
    peer.say.send_modify(|s| s.push(vec![5, 0xf0]));
    wait_for("the last it said", SOON.as_secs(), || {
        c.fetched().is_ok_and(|f| f.0 == 4 * film.piece as u64)
    })
    .await?;
    c.session.stop().await;
    Ok(())
}

/// A stream whose start is here reads ahead at once from a peer that stayed connected, though no read waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_opened_here_reads_ahead_at_once() -> anyhow::Result<()> {
    let _serial = SERIAL.lock().await;
    let film = Film::new(4 * 32, 32).await?;
    let c = film
        .client(film.torrent.clone(), vec![], Default::default())
        .await?;
    let peer = Told::new(&film);
    peer.has(0);
    c.t.set_local_peer(Some(peer.clone()))?;
    wait_for("the first piece", 20, || {
        c.fetched().is_ok_and(|f| f.0 == film.piece as u64)
    })
    .await?;
    c.session.update_only_files(&c.t, &HashSet::new()).await?;
    // It looks once more, and then sleeps: nothing is selected and nothing read.
    peer.has(1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    ensure!(c.fetched()?.0 == film.piece as u64, "it is not needed yet");
    let _stream = c.t.clone().stream(0).await?;
    wait_for("the next piece", SOON.as_secs(), || {
        c.fetched().is_ok_and(|f| f.0 == 2 * film.piece as u64)
    })
    .await?;
    c.session.stop().await;
    Ok(())
}
