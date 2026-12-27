// Modified by JaminB, 2026: helpers on a piece a reader waits on, request tracking, hashing state, peers that send whole pieces.

//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::Mutex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// At most this many helpers hold a slot on a piece a reader waits on: those that walk it, and
/// those whose walk ended while it misses chunks they were asked. The cap bounds the holders, not
/// the requests: a helper that lost its slot still has its requests out, so a chunk may be asked
/// of more than `1 + MAX_HELPERS` peers.
pub const MAX_HELPERS: usize = 6;

/// About this many non-owner contributors are remembered per in-flight piece. Beyond it, the
/// oldest whose walk ended is forgotten, unless it still has requests out: its chunks would be
/// dropped as "not ours", and it would get no Cancel on completion.
pub const MAX_CONTRIBUTORS: usize = 16;

/// A helper of a waited piece that delivered none of its chunks for this long holds its slot
/// no more: a peer asking to help may take it. An owner idle this long has its asked chunks
/// re-askable by walkers. Compared only when a peer asks (no timer).
pub const HELPER_IDLE: Duration = Duration::from_secs(3);

/// At the cap, a peer that downloads pieces this many times faster than a helper takes its slot
/// (the ratio of the second steal step). Paces are measured over few chunks, so peers of the same
/// speed can displace each other now and then.
const FASTER: u32 = 3;

/// A peer that sends whole pieces ([`PieceTracker::declare_whole`]) and let one down gets no new
/// piece for this long, twice as long each time until it delivers.
const WHOLE_REST: Duration = Duration::from_secs(10);

/// The strangers' rate is measured over the last one to two of these.
const RATE_SPAN: Duration = Duration::from_secs(3);

/// When a peer that sends whole pieces, silent till then, should have sent one.
#[derive(Debug, Clone, Copy)]
struct Expected {
    eta: Instant,
    /// Past it the piece is not left to the peer any longer.
    late: Instant,
    /// Past it the peer counts as idle.
    due: Instant,
}

/// Its silence is expected still.
fn awaited(e: Option<Expected>) -> bool {
    e.is_some_and(|e| Instant::now() < e.due)
}

/// A peer that sends whole pieces: nothing, then all of one at once.
#[derive(Debug, Default)]
struct WholePeer {
    /// From asking a piece to having it, with nothing else asked.
    first: Duration,
    /// Each further piece asked with it.
    each: Duration,
    strikes: u32,
    /// It brought a piece that passed its check: until then it holds nobody back.
    proven: bool,
    /// The longest one took it, and when it brought the last.
    shown: Duration,
    done: Option<Instant>,
    rest_until: Option<Instant>,
}

/// How long a piece may take a peer that has shown it needs `t`.
fn grace(t: Duration) -> Duration {
    (t + PACE_HORIZON).max(t * 3 / 2)
}

/// A write that took less is not looked at: nothing here is judged that finely.
const SLOW_WRITE: Duration = Duration::from_millis(10);

/// The peers whose chunk came and is being written. Nothing more is read from such a peer, nor
/// asked of it, till that is done: however long the disk takes, it is not idle, and the time is not
/// its own. Has its own lock, taken last and held for a lookup only, so a chunk needs no other.
#[derive(Debug, Clone, Default)]
pub struct Writes(Arc<Mutex<HashMap<PeerHandle, Instant>>>);

/// See [`Writes::begin`].
pub struct Writing {
    writes: Writes,
    peer: PeerHandle,
}

impl Writes {
    /// A chunk of `peer` came. Till the returned value is dropped it is being written.
    pub fn begin(&self, peer: PeerHandle) -> Writing {
        self.0.lock().insert(peer, Instant::now());
        Writing {
            writes: self.clone(),
            peer,
        }
    }

    /// For how long the chunk of `peer` is being written. None: there is none.
    fn since(&self, peer: PeerHandle) -> Option<Duration> {
        self.0.lock().get(&peer).map(|t| t.elapsed())
    }

    /// The same, 0 if there is none.
    fn time(&self, peer: PeerHandle) -> Duration {
        self.since(peer).unwrap_or_default()
    }

    /// A peer that `which` accepts waits for the disk longer than [`PACE_HORIZON`].
    fn hang(&self, which: impl Fn(&PeerHandle) -> bool) -> bool {
        (self.0.lock().iter()).any(|(p, t)| t.elapsed() > PACE_HORIZON && which(p))
    }
}

impl Writing {
    /// How long it took, if that is worth telling [`PieceTracker::written_slowly`].
    pub fn slow(&self) -> Option<Duration> {
        self.writes.since(self.peer).filter(|d| *d >= SLOW_WRITE)
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.writes.0.lock().remove(&self.peer);
    }
}

/// Chunks a second over the last seconds.
#[derive(Debug)]
struct ChunkRate {
    since: Instant,
    now: u32,
    /// In the span before `since`; None: nothing was measured then.
    before: Option<u32>,
    /// The last chunk, a duplicate too.
    last: Option<Instant>,
}

impl ChunkRate {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            now: 0,
            before: None,
            last: None,
        }
    }

    fn add(&mut self) {
        let e = self.since.elapsed();
        if e >= 2 * RATE_SPAN {
            *self = Self {
                last: self.last,
                ..Self::new()
            };
        } else if e >= RATE_SPAN {
            self.before = Some(std::mem::take(&mut self.now));
            self.since += RATE_SPAN;
        }
        self.now += 1;
    }

    /// Nothing for a second.
    fn silent(&self) -> bool {
        self.last.is_none_or(|t| t.elapsed() > PACE_HORIZON)
    }

    fn per_sec(&self) -> f64 {
        let e = self.since.elapsed();
        if e >= 2 * RATE_SPAN {
            return 0.0;
        }
        let (n, over) = match self.before {
            Some(before) if e < RATE_SPAN => (before + self.now, RATE_SPAN + e),
            _ => (self.now, e.max(PACE_HORIZON)),
        };
        f64::from(n) / over.as_secs_f64()
    }
}

/// A non-owner peer that helped (or helps) fetch an in-flight piece.
#[derive(Debug, Clone)]
pub struct Contributor {
    pub peer: PeerHandle,
    /// Walking the piece's chunks right now (counts against [`MAX_HELPERS`]).
    pub walking: bool,
    /// The piece's written-chunk count when its last walk ended: it may walk again only once
    /// more chunks were written since (so a peer cannot loop on a piece that makes no progress).
    ended_at_written: u32,
    /// When it last delivered a chunk of this piece, or started a walk with none to deliver.
    pub last_chunk_at: Instant,
    /// Chunks of this piece it delivered, those another peer was faster with included.
    pub delivered: u32,
    /// When it last delivered a chunk of this piece, else when it first joined: whether it
    /// delivers ([`InflightPiece::delivers`]). Unlike `last_chunk_at` not reset by a new walk,
    /// so a stalled peer that walks again does not look delivering.
    delivered_at: Instant,
    /// Since when, and from which `delivered`, its pace is measured.
    pace_base: (Instant, u32),
    /// When it first joined.
    joined: Instant,
    /// Another helper took its slot: it holds one again only from its next walk.
    displaced: bool,
    /// It sends whole pieces: when this one.
    expected: Option<Expected>,
}

/// One request a peer has out for a chunk of an in-flight piece.
#[derive(Debug, Clone, Copy)]
struct Request {
    /// Position in the order the piece's chunks were asked: a peer serves them in this order.
    seq: u32,
    /// The chunk was written meanwhile (another peer was faster).
    written: bool,
}

/// The k-th chunk to look at of a piece of `n` chunks. The owner (None) walks forward, a helper
/// backward, each from another part of the piece: peers ask and serve in this order, so helpers
/// that all started at the end would bring the same chunks.
pub fn walk_index(n: usize, k: usize, helper: Option<usize>) -> usize {
    match helper {
        None => k,
        Some(h) => (2 * n - 1 - k - (h % MAX_HELPERS) * n / MAX_HELPERS) % n,
    }
}

/// Time per chunk since `base` (None before 2 chunks), without the last `writing`.
fn pace((since, from): (Instant, u32), delivered: u32, writing: Duration) -> Option<Duration> {
    let n = delivered.saturating_sub(from);
    (n >= 2).then(|| since.elapsed().saturating_sub(writing) / n)
}

impl Contributor {
    fn walker(peer: PeerHandle) -> Self {
        Self {
            peer,
            walking: true,
            ended_at_written: 0,
            last_chunk_at: Instant::now(),
            delivered: 0,
            delivered_at: Instant::now(),
            pace_base: (Instant::now(), 0),
            joined: Instant::now(),
            displaced: false,
            expected: None,
        }
    }

    fn idle(&self) -> bool {
        self.last_chunk_at.elapsed() > HELPER_IDLE && !awaited(self.expected)
    }

    /// Walk (again). A fresh idle clock and pace, unless it has chunks to deliver still (`busy`):
    /// a silent peer that walks again each time the piece progresses stays silent.
    fn start_walk(&mut self, busy: bool) {
        self.walking = true;
        self.displaced = false;
        if !busy {
            self.last_chunk_at = Instant::now();
            self.pace_base = (Instant::now(), self.delivered);
        }
    }
}

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    /// When the piece was reserved or last stolen (a steal looks at it). A helper promoted because
    /// the owner died takes it over as it is.
    pub started: Instant,
    /// When the piece was reserved: survives steals and promotions.
    pub in_flight_since: Instant,
    /// Non-owner peers that helped fetch the piece's missing chunks while a reader waited on it,
    /// in join order (see [`MAX_CONTRIBUTORS`] and [`MAX_HELPERS`]). Their late chunks are
    /// accepted, they get Cancel on completion.
    pub contributors: Vec<Contributor>,
    /// A helper joined at some point: the data may come from more than one peer.
    pub shared: bool,
    /// Who asked for each chunk last (lazily sized; None = nobody). Keeps the walkers' requests
    /// disjoint; a peer's entries are forgotten when its requests will not come (it died, was
    /// stolen from, displaced, or choked us), and an idle owner's are not honoured.
    asked: Vec<Option<PeerHandle>>,
    /// Every request for a chunk of this piece that is still out, by peer and chunk: what the
    /// peer's own queue holds of the piece. Unlike `asked`, the endgame's duplicates count too.
    requests: HashMap<PeerHandle, BTreeMap<u32, Request>>,
    next_seq: u32,
    /// Chunks of this piece written while it was in flight (only grows).
    written: u32,
    /// A peer that sends whole pieces wrote some of what is here.
    from_whole: bool,
    /// When the owner last delivered a chunk of this piece (when it got the piece if none).
    pub owner_last_chunk_at: Instant,
    /// Chunks of this piece the owner delivered, those another peer was faster with included.
    pub owner_delivered: u32,
    /// Since when, and from which `owner_delivered`, the current owner's pace is measured.
    owner_pace_base: (Instant, u32),
    /// When the current owner started on the piece, as its owner or before that as a helper.
    owner_since: Instant,
    /// The owner sends whole pieces: when this one.
    expected: Option<Expected>,
    /// The tracker's.
    writes: Writes,
}

/// A chunk of a waited piece whose asker delivers but would reach it only after this long (at its
/// pace so far) lets a finished walker in again: a slow asker is helped from its far end.
pub const PACE_HORIZON: Duration = Duration::from_secs(1);

impl InflightPiece {
    fn new(peer: PeerHandle, writes: Writes) -> Self {
        Self {
            peer,
            writes,
            started: Instant::now(),
            in_flight_since: Instant::now(),
            contributors: Vec::new(),
            shared: false,
            asked: Vec::new(),
            requests: HashMap::new(),
            next_seq: 0,
            written: 0,
            from_whole: false,
            owner_last_chunk_at: Instant::now(),
            owner_delivered: 0,
            owner_pace_base: (Instant::now(), 0),
            owner_since: Instant::now(),
            expected: None,
        }
    }

    /// How long until a peer that sends whole pieces has this one. None: no such peer is on it,
    /// or it is late.
    fn whole_left(&self) -> Option<Duration> {
        let helpers = self
            .contributors
            .iter()
            .filter(|c| c.walking || self.undelivered(c.peer))
            .map(|c| (c.peer, c.expected));
        std::iter::once((self.peer, self.expected))
            .chain(helpers)
            .filter_map(|(p, e)| Some((Instant::now() - self.writes.time(p), e?)))
            .filter(|(now, e)| *now < e.late)
            .map(|(now, e)| e.eta.saturating_duration_since(now))
            .min()
    }

    /// The peer sends whole pieces, and is overdue with some of this one.
    fn let_down(&self, peer: PeerHandle) -> bool {
        let expected = if peer == self.peer {
            self.expected
        } else if let Some(c) = self.contributors.iter().find(|c| c.peer == peer) {
            c.expected
        } else {
            return false;
        };
        expected.is_some()
            && !awaited(expected)
            && self.writes.since(peer).is_none()
            && self.requests.contains_key(&peer)
    }

    /// Time per chunk of the owner, or of a contributor's current walk, so far.
    fn pace_of(&self, peer: PeerHandle) -> Option<Duration> {
        let writing = self.writes.time(peer);
        if peer == self.peer {
            return pace(self.owner_pace_base, self.owner_delivered, writing);
        }
        let c = self.contributors.iter().find(|c| c.peer == peer)?;
        pace(c.pace_base, c.delivered, writing)
    }

    /// Nobody wrote a chunk of the piece, or started a walk on it, for [`HELPER_IDLE`].
    fn quiet(&self) -> bool {
        self.owner_idle() && self.contributors.iter().all(|c| self.is_idle(c))
    }

    /// The owner wrote nothing of this piece for [`HELPER_IDLE`].
    pub fn owner_idle(&self) -> bool {
        self.owner_last_chunk_at.elapsed() > HELPER_IDLE
            && !awaited(self.expected)
            && self.writes.since(self.peer).is_none()
    }

    fn is_idle(&self, c: &Contributor) -> bool {
        c.idle() && self.writes.since(c.peer).is_none()
    }

    /// The disk held up a chunk of `peer` for `d`: its clocks stood still.
    fn stood_still(&mut self, peer: PeerHandle, d: Duration) {
        let now = Instant::now();
        let on = |t: &mut Instant| *t = (*t + d).min(now);
        let later = |e: &mut Option<Expected>| {
            if let Some(e) = e {
                for t in [&mut e.eta, &mut e.late, &mut e.due] {
                    *t += d;
                }
            }
        };
        if self.peer == peer {
            on(&mut self.started);
            on(&mut self.owner_last_chunk_at);
            on(&mut self.owner_pace_base.0);
            on(&mut self.owner_since);
            later(&mut self.expected);
        } else if let Some(c) = self.contributors.iter_mut().find(|c| c.peer == peer) {
            on(&mut c.last_chunk_at);
            on(&mut c.delivered_at);
            on(&mut c.pace_base.0);
            on(&mut c.joined);
            later(&mut c.expected);
        }
    }

    /// Hand the piece to a new owner (steal or promotion), which helped with it since `since` and
    /// wrote `delivered` of its chunks: its idle clock starts now.
    fn set_owner(&mut self, peer: PeerHandle, delivered: u32, since: Instant) {
        self.peer = peer;
        self.owner_since = since;
        self.owner_last_chunk_at = Instant::now();
        self.owner_delivered = delivered;
        self.owner_pace_base = (Instant::now(), delivered);
        self.expected = None;
    }

    /// The owner or a remembered contributor: may write a received chunk of this piece.
    pub fn is_contributor(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.contributors.iter().any(|c| c.peer == peer)
    }

    fn may_walk(&self, peer: PeerHandle) -> bool {
        self.peer == peer
            || self
                .contributors
                .iter()
                .any(|c| c.peer == peer && c.walking)
    }

    /// Helpers walking the piece right now.
    #[cfg(test)]
    pub fn walking(&self) -> usize {
        self.contributors.iter().filter(|c| c.walking).count()
    }

    fn remember(&mut self, c: Contributor) {
        self.contributors.retain(|x| x.peer != c.peer);
        self.contributors.push(c);
        while self.contributors.len() > MAX_CONTRIBUTORS {
            let done = |x: &Contributor| !x.walking && !self.requests.contains_key(&x.peer);
            match self.contributors.iter().position(done) {
                Some(i) => {
                    self.contributors.remove(i);
                }
                None => break,
            }
        }
    }

    /// The peer has a request out for a chunk of the piece that is still missing.
    fn undelivered(&self, peer: PeerHandle) -> bool {
        self.requests
            .get(&peer)
            .is_some_and(|r| r.values().any(|r| !r.written))
    }

    /// Non-owner peers asked for chunks the piece still misses.
    pub fn helping(&self) -> usize {
        self.contributors
            .iter()
            .filter(|c| self.undelivered(c.peer))
            .count()
    }

    fn has_request(&self, peer: PeerHandle, chunk: u32) -> bool {
        self.requests
            .get(&peer)
            .is_some_and(|r| r.contains_key(&chunk))
    }

    /// The helper counts against [`MAX_HELPERS`].
    fn holds_slot(&self, c: &Contributor) -> bool {
        c.walking || (!c.displaced && self.undelivered(c.peer))
    }

    fn slots_held(&self) -> usize {
        self.contributors
            .iter()
            .filter(|c| self.holds_slot(c))
            .count()
    }

    /// `peer` holds a slot already, or one is free.
    fn slot_for(&self, peer: PeerHandle) -> bool {
        self.contributors
            .iter()
            .any(|c| c.peer == peer && self.holds_slot(c))
            || self.slots_held() < MAX_HELPERS
    }

    /// Asked by a peer whose request still counts: not by an idle owner.
    fn is_asked(&self, chunk: u32) -> bool {
        match self.asked.get(chunk as usize).copied().flatten() {
            None => false,
            Some(p) => !(p == self.peer && self.owner_idle()),
        }
    }

    fn set_asked(&mut self, chunk: u32, peer: PeerHandle) {
        let i = chunk as usize;
        if self.asked.len() <= i {
            self.asked.resize(i + 1, None);
        }
        self.asked[i] = Some(peer);
        let seq = self.next_seq;
        self.next_seq += 1;
        self.requests.entry(peer).or_default().insert(
            chunk,
            Request {
                seq,
                written: false,
            },
        );
    }

    /// `peer` delivered the chunk; `first`: nobody had before.
    fn on_chunk(&mut self, chunk: u32, peer: PeerHandle, first: bool) {
        if let Some(r) = self.requests.get_mut(&peer) {
            r.remove(&chunk);
            if r.is_empty() {
                self.requests.remove(&peer);
            }
        }
        if first {
            // Were it to become missing again (its file selected anew), nobody was asked it.
            if let Some(a) = self.asked.get_mut(chunk as usize) {
                *a = None;
            }
            for r in self.requests.values_mut() {
                if let Some(r) = r.get_mut(&chunk) {
                    r.written = true;
                }
            }
        }
    }

    /// The peer is the owner or a contributor and wrote a chunk of this piece (or started on it)
    /// within [`HELPER_IDLE`].
    fn delivers(&self, peer: PeerHandle) -> bool {
        if peer == self.peer {
            return !self.owner_idle();
        }
        self.contributors.iter().any(|c| {
            c.peer == peer
                && (c.delivered_at.elapsed() <= HELPER_IDLE
                    || awaited(c.expected)
                    || self.writes.since(peer).is_some())
        })
    }

    /// The peer's requests are gone (it died or choked us, or they were cancelled): its chunks are
    /// re-askable at once.
    fn drop_requests_of(&mut self, peer: PeerHandle) {
        self.requests.remove(&peer);
        self.forget_asked_by(peer);
        if peer == self.peer {
            self.expected = None;
        }
        for c in self.contributors.iter_mut().filter(|c| c.peer == peer) {
            c.expected = None;
        }
    }

    /// The peer's requests are not counted on any more, though they are still out.
    fn forget_asked_by(&mut self, peer: PeerHandle) {
        for a in self.asked.iter_mut().filter(|a| **a == Some(peer)) {
            *a = None;
        }
    }

    /// The helper with a slot that delivered nothing of this piece for the longest, if past
    /// [`HELPER_IDLE`].
    fn idlest_helper(&self) -> Option<usize> {
        self.contributors
            .iter()
            .enumerate()
            .filter(|(_, c)| self.is_idle(c) && self.holds_slot(c))
            .min_by_key(|(_, c)| c.last_chunk_at)
            .map(|(i, _)| i)
    }

    /// The helper that gives its slot up to a peer with this mean piece time: the idlest, else
    /// the slowest that would take [`FASTER`] times as long for a piece of `chunks`. Without it a
    /// few slow helpers, asked every missing chunk, would keep fast peers out to the end.
    fn displaceable(&self, avg: Option<Duration>, chunks: u32) -> Option<usize> {
        self.idlest_helper().or_else(|| {
            let least = avg? * FASTER;
            self.contributors
                .iter()
                .enumerate()
                .filter(|(_, c)| self.holds_slot(c))
                .filter_map(|(i, c)| Some((i, self.pace_of(c.peer)? * chunks)))
                .filter(|(_, t)| *t >= least)
                .max_by_key(|(_, t)| *t)
                .map(|(i, _)| i)
        })
    }
}

/// What [`PieceTracker::take_inflight`] hands back for a piece whose chunks are all in.
#[derive(Debug, Clone)]
pub struct TakenPiece {
    /// Time since the piece was reserved or last stolen.
    pub elapsed: Duration,
    /// Owner and helpers at completion (the completer among them).
    /// The owner is the first.
    pub contributors: Vec<PeerHandle>,
    /// What the whole piece would have taken its owner at its pace, at least the time it was on
    /// the piece (None: under 2 chunks).
    pub owner_piece_time: Option<Duration>,
    /// Whether more than one peer may have written its chunks.
    pub shared: bool,
    /// A peer that sends whole pieces wrote some of it.
    pub from_whole: bool,
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// The peer helps fetch the missing chunks of a piece in flight with another owner
    /// (a reader waits on it), or walks again a piece it contributes to after a contributor left.
    Helping(ValidPieceIndex),
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// What a requester should do with the next chunk of a piece it is fetching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WantChunk {
    /// Request it.
    Request,
    /// Already written (or, with helpers, asked by another contributor): go to the next one.
    Skip,
    /// The piece is not ours to fetch any more: stop requesting its chunks.
    Stop,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// Pieces a reader is blocked on right now: in flight with another peer, they take helpers.
    pub waited_pieces: &'a [ValidPieceIndex],
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// Pieces that failed their hash after more than one peer wrote them: single-source until they
    /// complete.
    no_share: HashSet<ValidPieceIndex>,
    /// In-flight pieces whose requests were reset (a contributor left): the next contributor to
    /// ask for work walks them again.
    rewalk: HashSet<ValidPieceIndex>,
    /// Pieces whose chunks are all in, between take_inflight and the hash verdict: neither
    /// have nor in flight, so the stream priority loop must not hand them out again.
    hashing: HashSet<ValidPieceIndex>,
    /// Peers that send whole pieces.
    whole: HashMap<PeerHandle, WholePeer>,
    /// What a reader waits on and nobody fetches, since when a slow one of those peers saw it so.
    unfetched: HashMap<ValidPieceIndex, Instant>,
    /// What the other peers bring.
    strangers: ChunkRate,
    writes: Writes,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            no_share: HashSet::new(),
            rewalk: HashSet::new(),
            hashing: HashSet::new(),
            whole: HashMap::new(),
            unfetched: HashMap::new(),
            strangers: ChunkRate::new(),
            writes: Writes::default(),
        }
    }

    // === SLOW DISKS ===

    /// Where to note that a peer's chunk came, before it is written.
    pub fn writes(&self) -> Writes {
        self.writes.clone()
    }

    /// Writing a chunk of `peer`, and checking the piece if it was the last, took `d`: none of its
    /// time. Told after the write, while it still counts as being written.
    pub fn written_slowly(&mut self, peer: PeerHandle, d: Duration) {
        for info in self.inflight.values_mut() {
            info.stood_still(peer, d);
        }
        if d > PACE_HORIZON && !self.whole.contains_key(&peer) {
            // The rate of those seconds was the disk's.
            self.strangers = ChunkRate::new();
        }
    }

    // === PEERS THAT SEND WHOLE PIECES ===

    /// `peer` sends a piece only once it has all of it: `first` after it was asked, and `each`
    /// later for every piece asked before it. Its silence till then is not taken for idleness, and
    /// it is weighed against the other peers by these times. Said again whenever they change.
    pub fn declare_whole(&mut self, peer: PeerHandle, first: Duration, each: Duration) {
        let w = self.whole.entry(peer).or_default();
        (w.first, w.each) = (first, each);
    }

    /// A piece all of `peer`'s passed its check, `elapsed` after it was reserved.
    pub fn proved(&mut self, peer: PeerHandle, elapsed: Duration) {
        let Some(w) = self.whole.get_mut(&peer) else {
            return;
        };
        let took = w.done.map_or(elapsed, |d| elapsed.min(d.elapsed()));
        w.shown = w.shown.max(took);
        w.done = Some(Instant::now());
        w.proven = true;
    }

    /// `piece` is held by a peer that sends whole pieces, but the hold does not count for the
    /// ordinary `peer`, which takes the piece as if it were queued: the holder never brought one,
    /// or takes longer than it ever did, or `peer` has the piece sooner (`avg`: its mean piece
    /// time), or all ordinary peers together if a reader waits on it.
    fn lapsed(
        &self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
        avg: Option<Duration>,
        waited: bool,
    ) -> bool {
        let Some(info) = self.inflight.get(&piece) else {
            return false;
        };
        let Some(w) = self.whole.get(&info.peer) else {
            return false;
        };
        if self.whole.contains_key(&peer) {
            return false;
        }
        // Its chunk is being written.
        if self.writes.since(info.peer).is_some() {
            return false;
        }
        let now = Instant::now();
        let Some(e) = info.expected.filter(|e| w.proven && now < e.late) else {
            return true;
        };
        // Unless it is shared a take-over starts the piece anew.
        let chunks = match info.shared {
            true => self.missing(piece, info),
            false => self.chunks.get_lengths().chunks_per_piece(piece),
        };
        e.eta.saturating_duration_since(now) >= self.needed(piece, chunks, avg, waited)
    }

    /// How long an ordinary peer needs for so many chunks of the piece at its mean piece time, or
    /// if a reader waits on it all of them together, unless only one may fetch it.
    fn needed(
        &self,
        piece: ValidPieceIndex,
        chunks: u32,
        avg: Option<Duration>,
        waited: bool,
    ) -> Duration {
        let n = self.chunks.get_lengths().chunks_per_piece(piece).max(1);
        let alone = avg.map_or(Duration::MAX, |a| a * chunks / n);
        if !waited || self.no_share.contains(&piece) {
            return alone;
        }
        let all = Duration::try_from_secs_f64(self.strangers_bring(chunks));
        alone.min(all.unwrap_or(Duration::MAX))
    }

    /// Pieces asked of `peer` that it has not brought, but for `piece`.
    fn ahead(&self, piece: Option<ValidPieceIndex>, peer: PeerHandle) -> u32 {
        let n = (self.inflight.iter())
            .filter(|(p, i)| Some(**p) != piece && i.undelivered(peer))
            .count();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// How long `piece` asked of `peer` now would take. None: it does not send whole pieces.
    fn expected_in(&self, piece: Option<ValidPieceIndex>, peer: PeerHandle) -> Option<Duration> {
        let w = self.whole.get(&peer)?;
        Some(w.first + w.each * self.ahead(piece, peer))
    }

    /// `peer` starts on the piece: note when it should bring it, if it sends whole pieces.
    fn expect(&mut self, piece: ValidPieceIndex, peer: PeerHandle) {
        let Some(t) = self.expected_in(Some(piece), peer) else {
            return;
        };
        let ahead = self.ahead(Some(piece), peer);
        let Some(info) = self.inflight.get_mut(&piece) else {
            return;
        };
        let now = Instant::now();
        // One that never brought anything gets no extra time, and rests if others were faster than
        // that: else it would be given the next piece, and the next.
        let (late, due) = match self.whole.get(&peer).filter(|w| w.proven) {
            Some(w) => (grace(w.shown * (ahead + 1)), HELPER_IDLE.max(t * 3 / 2)),
            None => (Duration::ZERO, t * 3 / 2),
        };
        let e = Some(Expected {
            eta: now + t,
            late: now + late,
            due: now + due,
        });
        if info.peer == peer {
            info.expected = e;
        } else if let Some(c) = info.contributors.iter_mut().find(|c| c.peer == peer) {
            c.expected = e;
        }
    }

    /// A peer that sends whole pieces and is overdue with one, or let one down lately: whatever
    /// time it declares, it gets no new piece. The rest ends early when a reader waits and the
    /// others are silent.
    fn unfit(&self, peer: PeerHandle, a_reader_waits: bool) -> bool {
        self.whole.get(&peer).is_some_and(|w| {
            (w.rest_until.is_some_and(|t| Instant::now() < t)
                && !(a_reader_waits && self.strangers_silent()))
                || self
                    .inflight
                    .values()
                    .any(|i| i.undelivered(peer) && !i.delivers(peer))
        })
    }

    /// Others brought `info` or took it over: the peers that let it down rest.
    fn note_let_down(whole: &mut HashMap<PeerHandle, WholePeer>, info: &InflightPiece) {
        for (p, w) in whole.iter_mut() {
            if info.let_down(*p) {
                w.rest_until = Some(Instant::now() + WHOLE_REST * (1 << w.strikes.min(5)));
                w.strikes += 1;
            }
        }
    }

    /// The ordinary peers bring nothing. Connected ones that send nothing do not count.
    fn strangers_silent(&self) -> bool {
        // They bring more than the disk takes.
        if self.writes.hang(|p| !self.whole.contains_key(p)) {
            return false;
        }
        if self.strangers.last.is_some() {
            return self.strangers.silent();
        }
        // Nothing measured yet: those that just started on a piece may well deliver.
        !self.inflight.values().any(|i| {
            std::iter::once(i.peer)
                .chain(i.contributors.iter().map(|c| c.peer))
                .any(|p| !self.whole.contains_key(&p) && i.undelivered(p) && i.delivers(p))
        })
    }

    /// `peer` sends whole pieces, brought none yet, and others deliver: it is to prove itself on a
    /// piece out of their way.
    fn on_trial(&self, peer: PeerHandle) -> bool {
        self.whole.get(&peer).is_some_and(|w| !w.proven) && !self.strangers_silent()
    }

    /// A slow peer that sends whole pieces takes only pieces a reader waits on, and no other from
    /// the queue, while the others bring a piece sooner than it would. Measured from what they
    /// bring; with a reader waiting a second of silence is enough. A waiting reader alone is not:
    /// the piece it would take next is the one the reader waits on next.
    fn stays_out(&self, peer: PeerHandle, a_reader_waits: bool) -> bool {
        let Some(w) = self.whole.get(&peer).filter(|w| w.first > HELPER_IDLE) else {
            return false;
        };
        let silent = self.strangers_silent();
        let hang = self.writes.hang(|p| !self.whole.contains_key(p));
        if hang || self.strangers.last.is_none() {
            return !silent;
        }
        let piece = self.chunks.get_lengths().default_chunks_per_piece();
        !(a_reader_waits && silent) && self.strangers_bring(piece) < w.first.as_secs_f64()
    }

    /// In how many seconds the ordinary peers bring so many chunks, at their rate of late.
    fn strangers_bring(&self, chunks: impl Into<f64>) -> f64 {
        chunks.into() / self.strangers.per_sec().max(1e-9)
    }

    fn missing(&self, piece: ValidPieceIndex, info: &InflightPiece) -> u32 {
        let n = self.chunks.get_lengths().chunks_per_piece(piece);
        n.saturating_sub(info.written)
    }

    /// How long the peers on the piece need for the rest of it, together, at their paces. None:
    /// none has one (it just started, or brings nothing).
    fn time_left(&self, piece: ValidPieceIndex, info: &InflightPiece) -> Option<Duration> {
        let per_sec: f64 = std::iter::once(info.peer)
            .chain(info.contributors.iter().map(|c| c.peer))
            .filter(|p| info.delivers(*p))
            .filter_map(|p| info.pace_of(p))
            .map(|pace| 1.0 / pace.as_secs_f64().max(1e-6))
            .sum();
        (per_sec > 0.0)
            .then(|| Duration::from_secs_f64(f64::from(self.missing(piece, info)) / per_sec))
    }

    /// With a peer that sends whole pieces on either side: `peer` would finish the piece before
    /// those on it do. Always so between ordinary peers. `avg`: its mean piece time.
    fn outruns(
        &self,
        piece: ValidPieceIndex,
        info: &InflightPiece,
        peer: PeerHandle,
        avg: Option<Duration>,
    ) -> bool {
        if let Some(mine) = self.expected_in(Some(piece), peer) {
            return !self.unfit(peer, true)
                && match self.time_left(piece, info) {
                    Some(left) => mine < left,
                    None => info.owner_since.elapsed() >= mine.min(HELPER_IDLE),
                };
        }
        let Some(left) = info.whole_left() else {
            return true;
        };
        avg.is_none() && left > HELPER_IDLE
            || self.needed(piece, self.missing(piece, info), avg, true) < left
    }

    /// `peer`, helping with `piece`, should put it before all else it was asked: it sends whole
    /// pieces, so one before it takes as long again, or such a peer owns it and lets it wait.
    pub fn comes_first(&self, piece: ValidPieceIndex, peer: PeerHandle) -> bool {
        let whole = |p| self.whole.contains_key(p);
        self.inflight
            .get(&piece)
            .is_some_and(|i| i.peer != peer && (whole(&peer) || whole(&i.peer)))
    }

    /// The piece's chunks are all in and its hash is being checked.
    pub fn is_hashing(&self, piece: ValidPieceIndex) -> bool {
        self.hashing.contains(&piece)
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        // And the pieces being hashed: their verdict cannot land any more.
        for piece in self.hashing {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 0a. A piece this peer contributes to whose requests were reset: walk it again.
        // A contributor whose walk had ended rejoins only under the cap.
        let again = self.rewalk.iter().copied().find(|p| {
            self.inflight.get(p).is_some_and(|i| {
                i.may_walk(req.peer) || (i.is_contributor(req.peer) && i.slot_for(req.peer))
            })
        });
        if let Some(piece) = again {
            self.rewalk.remove(&piece);
            if let Some(i) = self.inflight.get_mut(&piece) {
                let busy = i.undelivered(req.peer);
                if let Some(c) = i
                    .contributors
                    .iter_mut()
                    .find(|c| c.peer == req.peer && !c.walking)
                {
                    c.start_walk(busy);
                }
            }
            self.expect(piece, req.peer);
            return AcquireResult::Helping(piece);
        }

        // A waited piece whose holder does not count.
        let lapsed = req.waited_pieces.iter().copied().find(|p| {
            self.lapsed(*p, req.peer, req.peer_avg_time, true) && (req.peer_has_piece)(*p)
        });
        if let Some(piece) = lapsed {
            return self.take_from_holder(piece, req.peer);
        }

        // 0b. Help with a piece a reader waits on that another peer holds. Only helpers that walk
        // it or were asked chunks it misses count against the cap (not the owner). A slot is
        // held by delivery: at the cap, the helper idle longest (past HELPER_IDLE), else one much
        // slower than the peer asking, is displaced;
        // its requests become re-askable, its walk stops at its next chunk, its late chunks are
        // still written. A peer whose walk on it ended (or was displaced) walks it again only
        // once more of its chunks were written since (re-entry needs progress: no spin).
        for &piece in req.waited_pieces {
            let has = (req.peer_has_piece)(piece);
            if self.may_help(piece, req.peer, has, req.peer_avg_time) {
                self.join_help(piece, req.peer, req.peer_avg_time);
                return AcquireResult::Helping(piece);
            }
        }

        // 0c. A shared piece nobody waits on any more, on which nobody makes progress: its owner,
        // or a past contributor, walks it again for the chunks a stalled peer was asked (or
        // nobody was). One at a time: the walk itself ends the silence.
        if let Some(piece) = self.quiet_shared_piece(req.peer) {
            if let Some(i) = self.inflight.get_mut(&piece) {
                if i.peer == req.peer {
                    i.owner_last_chunk_at = Instant::now();
                } else if let Some(c) = i.contributors.iter_mut().find(|c| c.peer == req.peer) {
                    c.start_walk(false);
                }
            }
            self.expect(piece, req.peer);
            return AcquireResult::Helping(piece);
        }

        // A peer that sends whole pieces fetches all of a piece it takes over: only one a reader
        // waits on that takes no helpers.
        let whole = self.whole.contains_key(&req.peer);
        let trial = self.on_trial(req.peer);
        if whole {
            if self.unfit(req.peer, !req.waited_pieces.is_empty()) {
                return AcquireResult::NoneAvailable;
            }
            let single = req.waited_pieces.iter().copied().find_map(|p| {
                let i = self.inflight.get(&p)?;
                (i.peer != req.peer
                    && self.no_share.contains(&p)
                    && (req.peer_has_piece)(p)
                    && self.outruns(p, i, req.peer, None)
                    && (req.can_steal)(p))
                .then_some((p, i.peer))
            });
            if let Some((piece, from)) = single.filter(|_| !trial) {
                return self.take_over(piece, from, req.peer);
            }
        }
        // On trial: one piece at a time.
        if trial && (self.inflight.values()).any(|i| i.peer == req.peer || i.undelivered(req.peer))
        {
            return AcquireResult::NoneAvailable;
        }
        let stays_out = self.stays_out(req.peer, !req.waited_pieces.is_empty());
        if trial || stays_out {
            // Unless nobody fetches what a reader waits on: it may be the only one to have it. Not
            // at once: others that have it start on it as soon as they are free.
            let mut free = req.waited_pieces.to_vec();
            free.retain(|p| self.is_free(*p) && (req.peer_has_piece)(*p));
            self.unfetched.retain(|p, _| free.contains(p));
            for p in free {
                let since = *self.unfetched.entry(p).or_insert_with(Instant::now);
                if since.elapsed() > PACE_HORIZON {
                    return self.reserve_piece(p, req.peer);
                }
            }
            let last = if stays_out {
                None
            } else {
                self.last_piece(&mut req)
            };
            return last.map_or(AcquireResult::NoneAvailable, |p| {
                self.reserve_piece(p, req.peer)
            });
        }

        // 1. Try steal with 10x threshold (very slow peer)
        if !whole && let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        let held: Vec<_> = (self.inflight.keys().copied())
            .filter(|p| self.lapsed(*p, req.peer, req.peer_avg_time, false))
            .collect();
        for piece in &mut req.priority_pieces {
            if !(req.peer_has_piece)(piece) {
                continue;
            }
            if self.is_free(piece) {
                return self.reserve_piece(piece, req.peer);
            }
            if held.contains(&piece) {
                return self.take_from_holder(piece, req.peer);
            }
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let queued: Vec<_> = self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos, &held)
            .collect();

        for piece in queued {
            // A piece being hashed is not handed out again (it may be queued by a re-selection).
            if (req.peer_has_piece)(piece) && !self.hashing.contains(&piece) {
                if held.contains(&piece) {
                    return self.take_from_holder(piece, req.peer);
                }
                return self.reserve_piece(piece, req.peer);
            }
        }

        if whole {
            return AcquireResult::NoneAvailable;
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    fn take_from_holder(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        match self.inflight.get(&piece).map(|i| i.peer) {
            Some(from) => self.take_over(piece, from, peer),
            None => AcquireResult::NoneAvailable,
        }
    }

    /// Of the free pieces `req.peer` has, the one the others come to last: to prove itself on
    /// ([`Self::on_trial`]).
    fn last_piece<I, P, S>(&self, req: &mut AcquireRequest<I, P, S>) -> Option<ValidPieceIndex>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let may = |p: &ValidPieceIndex| self.is_free(*p) && (req.peer_has_piece)(*p);
        let next = req.priority_pieces.by_ref().filter(may).last();
        next.or_else(|| {
            (self.chunks)
                .iter_queued_pieces(req.file_priorities, req.file_infos, &[])
                .filter(may)
                .last()
        })
    }

    /// Not here yet, and nobody fetches it.
    fn is_free(&self, piece: ValidPieceIndex) -> bool {
        !self.chunks.is_piece_have(piece)
            && !self.inflight.contains_key(&piece)
            && !self.hashing.contains(&piece)
    }

    /// Step 0c for `peer`: see there. A peer with undelivered asks of its own on the piece is not
    /// let in (it is, or was, what the piece waits for).
    fn quiet_shared_piece(&self, peer: PeerHandle) -> Option<ValidPieceIndex> {
        self.inflight
            .iter()
            .filter(|(_, i)| i.shared && i.is_contributor(peer) && i.quiet())
            .map(|(p, i)| (*p, i))
            .find(|(p, i)| !i.undelivered(peer) && self.has_work_for(*p, i, peer))
            .map(|(p, _)| p)
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        // Still in flight if its file was deselected and selected again: the last owner may have
        // written chunks since, and the new one alone is blamed if the hash fails.
        self.chunks.forget_chunks(piece);
        self.chunks.reserve_needed_piece(piece);
        self.rewalk.remove(&piece);
        self.inflight
            .insert(piece, InflightPiece::new(peer, self.writes.clone()));
        self.expect(piece, peer);
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer && !self.whole.contains_key(&info.peer))
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .filter(|(_, info)| info.whole_left().is_none_or(|left| left > my_avg))
            .map(|(p, info)| {
                let took = info.started.elapsed();
                let own = took.saturating_sub(self.writes.time(info.peer));
                (*p, info.peer, own)
            })
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }
        Some(self.take_over(piece, old_peer, req.peer))
    }

    /// `piece` goes from `old_peer` to `peer`: it stays in flight, with another owner.
    fn take_over(
        &mut self,
        piece: ValidPieceIndex,
        old_peer: PeerHandle,
        peer: PeerHandle,
    ) -> AcquireResult {
        let Some(info) = self.inflight.get_mut(&piece) else {
            return AcquireResult::NoneAvailable;
        };
        Self::note_let_down(&mut self.whole, info);
        let written = info.written;
        let (old_last, old_delivered) = (info.owner_last_chunk_at, info.owner_delivered);
        let old_since = info.owner_since;
        let (mine, since) = info
            .contributors
            .iter()
            .find(|c| c.peer == peer)
            .map_or((0, Instant::now()), |c| (c.delivered, c.joined));
        info.set_owner(peer, mine, since);
        info.started = Instant::now();
        info.contributors.retain(|c| c.peer != peer);
        if !info.shared {
            // The stealer alone is blamed if the hash fails, so it fetches every chunk itself.
            info.written = 0;
            info.from_whole = false;
            self.chunks.forget_chunks(piece);
            self.chunks.reserve_needed_piece(piece);
        } else {
            // The old owner's requests are cancelled (on_steal); a late chunk is still accepted.
            info.remember(Contributor {
                peer: old_peer,
                walking: false,
                ended_at_written: written,
                last_chunk_at: old_last,
                delivered: old_delivered,
                delivered_at: old_last,
                pace_base: (old_last, old_delivered),
                joined: old_since,
                displaced: false,
                expected: None,
            });
        }
        // The old owner's requests are cancelled (on_steal): its chunks are re-askable. Those the
        // stealer asked before, as a helper, are still out.
        info.drop_requests_of(old_peer);

        self.expect(piece, peer);
        AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        }
    }

    // === PIECE COMPLETION ===

    /// Asked by a peer's requester right before it requests one chunk of a piece it acquired
    /// (owner, or helper); records the request.
    ///
    /// `Stop`: the piece is no longer this peer's to fetch (stolen, completed, released), so
    /// the rest of its chunks must not be requested. `Skip`: the chunk is written, or another
    /// contributor asked for it. With `endgame` (a second pass, only for a piece that had
    /// helpers) chunks asked by others but not written yet are requested too, so one stalled
    /// contributor cannot hold the piece.
    ///
    /// `waited`: a reader waits on the piece now. If none does (it left), the endgame asks again
    /// only what a peer gone silent on the piece was asked.
    pub fn request_chunk(
        &mut self,
        piece: ValidPieceIndex,
        chunk_index: u32,
        peer: PeerHandle,
        endgame: bool,
        waited: bool,
    ) -> WantChunk {
        let r = self.peek_chunk(piece, chunk_index, peer, endgame, waited);
        if r == WantChunk::Request
            && let Some(info) = self.inflight.get_mut(&piece)
        {
            info.set_asked(chunk_index, peer);
        }
        r
    }

    /// [`Self::request_chunk`] for a waited piece.
    #[cfg(test)]
    fn wants_chunk(
        &mut self,
        piece: ValidPieceIndex,
        chunk_index: u32,
        peer: PeerHandle,
        endgame: bool,
    ) -> WantChunk {
        self.request_chunk(piece, chunk_index, peer, endgame, true)
    }

    /// [`Self::request_chunk`] without recording anything (asked before waiting for a slot).
    pub fn peek_chunk(
        &self,
        piece: ValidPieceIndex,
        chunk_index: u32,
        peer: PeerHandle,
        endgame: bool,
        waited: bool,
    ) -> WantChunk {
        let info = match self.inflight.get(&piece) {
            // Only the owner and walking helpers fetch; a contributor whose walk ended (or that
            // choked us, or was stolen from) stops, though its late chunks are still written.
            Some(info) if info.may_walk(peer) => info,
            _ => return WantChunk::Stop,
        };
        if endgame && !info.shared {
            return WantChunk::Stop;
        }
        if self.chunks.is_chunk_downloaded(piece, chunk_index) {
            return WantChunk::Skip;
        }
        // Its own request is still out (its queue would refuse another).
        if info.has_request(peer, chunk_index) || (!endgame && info.is_asked(chunk_index)) {
            return WantChunk::Skip;
        }
        // Endgame of a waited piece: every chunk still missing, whoever else asked it. Leaving it
        // to an asker that "still delivers" cost seconds at the play head: a peer that just joined
        // counts as delivering while its requests wait behind its own full window.
        if endgame
            && !waited
            && let Some(Some(asker)) = info.asked.get(chunk_index as usize)
            && info.delivers(*asker)
        {
            return WantChunk::Skip;
        }
        WantChunk::Request
    }

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<TakenPiece> {
        let inflight = self.inflight.remove(&piece)?;
        Self::note_let_down(&mut self.whole, &inflight);
        self.rewalk.remove(&piece);
        self.hashing.insert(piece);
        let mut contributors: Vec<PeerHandle> =
            inflight.contributors.iter().map(|c| c.peer).collect();
        contributors.insert(0, inflight.peer);
        let writing = self.writes.time(inflight.peer);
        Some(TakenPiece {
            elapsed: inflight.started.elapsed().saturating_sub(writing),
            owner_piece_time: inflight
                .pace_of(inflight.peer)
                .map(|p| p * self.chunks.get_lengths().chunks_per_piece(piece))
                // Chunks asked long ago may land together: a pace of a few such says nothing.
                .map(|t| t.max(inflight.owner_since.elapsed().saturating_sub(writing))),
            contributors,
            shared: inflight.shared,
            from_whole: inflight.from_whole,
        })
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.no_share.remove(&piece);
        // A verified piece is never in flight, whatever reserved it meanwhile.
        self.inflight.remove(&piece);
        self.rewalk.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Whether `peer`, walking `current` (not waited on), could help a waited piece now.
    pub fn could_help(
        &self,
        waited: &[ValidPieceIndex],
        peer: PeerHandle,
        has: impl Fn(ValidPieceIndex) -> bool,
        current: ValidPieceIndex,
        avg: Option<Duration>,
    ) -> bool {
        !waited.contains(&current)
            && (waited.iter()).any(|&w| {
                self.may_help(w, peer, has(w), avg) || self.may_take(w, peer, has(w), avg)
            })
    }

    fn may_take(
        &self,
        w: ValidPieceIndex,
        peer: PeerHandle,
        has: bool,
        avg: Option<Duration>,
    ) -> bool {
        has && self.lapsed(w, peer, avg, true)
    }

    /// Join a waited piece as a walking helper, leaving `current` to be walked again later. Or take
    /// it over, if its holder does not count: then `peer` owns it.
    pub fn switch_to_help(
        &mut self,
        waited: &[ValidPieceIndex],
        peer: PeerHandle,
        has: impl Fn(ValidPieceIndex) -> bool,
        current: ValidPieceIndex,
        avg: Option<Duration>,
    ) -> Option<ValidPieceIndex> {
        if waited.contains(&current) {
            return None;
        }
        let w = waited.iter().copied().find(|&w| {
            self.may_help(w, peer, has(w), avg) || self.may_take(w, peer, has(w), avg)
        })?;
        if self.may_take(w, peer, has(w), avg) {
            self.take_from_holder(w, peer);
        } else {
            self.join_help(w, peer, avg);
        }
        // Its own piece: the rest of its chunks are asked by it once its walk on `w` ends.
        self.rewalk.insert(current);
        Some(w)
    }

    /// `peer` switched to a waited piece: its asks on the pieces it owns that nobody waits on are
    /// forgotten, and those pieces walked again later. The caller sends Cancel for its requests
    /// of the returned pieces, so the waited chunks are next in line at the peer.
    pub fn leave_unwaited(
        &mut self,
        peer: PeerHandle,
        waited: &[ValidPieceIndex],
    ) -> Vec<ValidPieceIndex> {
        let mut left = Vec::new();
        // A peer that sends whole pieces brought nothing of one it has not sent: given back. Kept
        // to be walked again, it would come before the next waited piece, seconds each.
        let whole = self.whole.contains_key(&peer);
        let mut back = Vec::new();
        for (p, info) in self.inflight.iter_mut() {
            if info.peer != peer || waited.contains(p) {
                continue;
            }
            if whole && !info.shared {
                back.push(*p);
            } else if info.requests.contains_key(&peer) {
                info.drop_requests_of(peer);
                left.push(*p);
            }
        }
        self.rewalk.extend(left.iter().copied());
        for p in back {
            self.inflight.remove(&p);
            self.rewalk.remove(&p);
            self.chunks.mark_piece_broken_if_not_have(p);
            left.push(p);
        }
        left
    }

    /// Step 0b for one waited piece: `peer` may walk it as a helper now (under the cap, or by
    /// displacing a helper, see [`InflightPiece::displaceable`]; a peer whose walk ended only
    /// after progress). `avg`: its mean piece time.
    fn may_help(
        &self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
        has: bool,
        avg: Option<Duration>,
    ) -> bool {
        if !has || self.chunks.is_piece_have(piece) || self.no_share.contains(&piece) {
            return false;
        }
        let Some(info) = self.inflight.get(&piece) else {
            return false;
        };
        if self.lapsed(piece, peer, avg, true) || self.on_trial(peer) {
            return false;
        }
        // Work nobody else does (stale asks) lets in again only a peer with no undelivered asks
        // of its own on the piece: a stalled one would take a walking slot for nothing.
        let fresh_work = || !info.undelivered(peer) && self.has_work_for(piece, info, peer);
        // The owner walks its waited piece again only for such work.
        if info.peer == peer {
            return fresh_work();
        }
        if let Some(c) = info.contributors.iter().find(|c| c.peer == peer)
            && (c.walking || (info.written <= c.ended_at_written && !fresh_work()))
        {
            return false;
        }
        if !info.is_contributor(peer) && !self.outruns(piece, info, peer, avg) {
            return false;
        }
        let chunks = self.chunks.get_lengths().chunks_per_piece(piece);
        info.slot_for(peer) || info.displaceable(avg, chunks).is_some()
    }

    /// `asker` delivers, but at its pace so far reaches `chunk` only after [`PACE_HORIZON`]: its
    /// chunks come in the order it asked them, those written by others meanwhile included.
    fn too_late(&self, info: &InflightPiece, asker: PeerHandle, chunk: u32) -> bool {
        let (Some(pace), Some(requests)) = (info.pace_of(asker), info.requests.get(&asker)) else {
            return false;
        };
        let Some(this) = requests.get(&chunk) else {
            return false;
        };
        let before = requests.values().filter(|r| r.seq < this.seq).count();
        pace * u32::try_from(before).unwrap_or(u32::MAX) >= PACE_HORIZON
    }

    /// A chunk of the piece not written and that `peer` would ask now: not asked, or asked by
    /// another peer that no longer delivers it or reaches it late.
    fn has_work_for(&self, piece: ValidPieceIndex, info: &InflightPiece, peer: PeerHandle) -> bool {
        // Over the chunks some walk reached (a walk asks every chunk it does not skip): a None
        // there is an ask forgotten since (its asker died, choked, was displaced).
        info.asked.iter().enumerate().any(|(i, a)| {
            let i = u32::try_from(i).unwrap_or(u32::MAX);
            !self.chunks.is_chunk_downloaded(piece, i)
                && match *a {
                    None => true,
                    Some(a) => a != peer && (!info.delivers(a) || self.too_late(info, a, i)),
                }
        })
    }

    /// Which helper of the piece `peer` is, for [`walk_index`]. Peers that send whole pieces do not
    /// count: does one own the piece, the first helper walks it forward as an owner does, or one
    /// helper alone would fetch the first half.
    pub fn helper_number(&self, piece: ValidPieceIndex, peer: PeerHandle) -> Option<usize> {
        let whole = |p| self.whole.contains_key(p);
        let Some(info) = self.inflight.get(&piece).filter(|_| !whole(&peer)) else {
            return Some(0);
        };
        let mut ordinary = info.contributors.iter().filter(|c| !whole(&c.peer));
        let n = ordinary.position(|c| c.peer == peer).unwrap_or(0);
        if whole(&info.peer) {
            n.checked_sub(1)
        } else {
            Some(n)
        }
    }

    /// Make `peer` a walking helper of `piece` (checked with [`Self::may_help`]). At the cap the
    /// idlest or a much slower helper is displaced: its asks are re-askable, its late chunks still written.
    fn join_help(&mut self, piece: ValidPieceIndex, peer: PeerHandle, avg: Option<Duration>) {
        let chunks = self.chunks.get_lengths().chunks_per_piece(piece);
        let Some(info) = self.inflight.get_mut(&piece) else {
            return;
        };
        // The owner always may walk its piece: no slot taken.
        if info.peer == peer {
            return;
        }
        let written = info.written;
        if !info.slot_for(peer)
            && let Some(i) = info.displaceable(avg, chunks)
        {
            let gone = &mut info.contributors[i];
            gone.walking = false;
            gone.displaced = true;
            gone.ended_at_written = written;
            let gone = gone.peer;
            info.forget_asked_by(gone);
        }
        let busy = info.undelivered(peer);
        match info.contributors.iter().position(|c| c.peer == peer) {
            Some(i) => {
                info.contributors[i].start_walk(busy);
            }
            None => info.remember(Contributor::walker(peer)),
        }
        // Faster than a peer that asked for the whole piece at once (`outruns`): its chunks are
        // shared out among the helpers.
        if !self.whole.contains_key(&peer) {
            for w in self.whole.keys() {
                info.forget_asked_by(*w);
            }
        }
        info.shared = true;
        self.expect(piece, peer);
    }

    /// The hash check of a piece ended without a verdict (an error): give the piece back.
    pub fn abort_hashing(&mut self, piece: ValidPieceIndex) {
        if self.hashing.remove(&piece) {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// A piece more than one peer wrote failed its hash: nobody can be blamed, so it is
    /// requeued and fetched from a single peer from now on (that one is blamed if it fails again).
    pub fn mark_shared_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.no_share.insert(piece);
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// A piece it owned alone moves from IN_FLIGHT back to QUEUED. A piece with helpers stays in
    /// flight, its chunks kept: the first helper becomes the owner. A piece it helped with loses
    /// it as a helper. Either way the piece's requests are reset (the dead peer's will not come)
    /// and it is walked again. Returns the number of pieces released or changed.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        self.whole.remove(&peer);
        let mut requeue = Vec::new();
        let mut changed = 0;
        for (p, info) in self.inflight.iter_mut() {
            if info.peer == peer {
                if info.contributors.is_empty() {
                    if info.shared {
                        // Every peer that fetched it is gone: its written chunks are dropped.
                        tracing::info!(
                            piece = p.get(),
                            written = info.written,
                            held_ms = info.started.elapsed().as_millis(),
                            "shared in-flight piece requeued: its last peer died"
                        );
                    }
                    requeue.push(*p);
                    continue;
                }
                // One that delivered within HELPER_IDLE first, else a walking helper, else the
                // most recent contributor.
                let i = info
                    .contributors
                    .iter()
                    .position(|c| c.delivered_at.elapsed() <= HELPER_IDLE && c.delivered > 0)
                    .or_else(|| info.contributors.iter().position(|c| c.walking))
                    .unwrap_or(info.contributors.len() - 1);
                let c = info.contributors.remove(i);
                info.set_owner(c.peer, c.delivered, c.joined);
                info.expected = c.expected;
            } else if let Some(i) = info.contributors.iter().position(|c| c.peer == peer) {
                info.contributors.remove(i);
            } else {
                continue;
            }
            // Its requests will not come.
            info.drop_requests_of(peer);
            self.rewalk.insert(*p);
            changed += 1;
        }

        let count = requeue.len() + changed;
        for piece in requeue {
            self.inflight.remove(&piece);
            self.rewalk.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    /// A helper's walk on `piece` ended (both passes done, or stopped): it no longer counts
    /// against the cap; it stays a contributor.
    pub fn walk_ended(&mut self, piece: ValidPieceIndex, peer: PeerHandle) {
        if let Some(info) = self.inflight.get_mut(&piece) {
            let written = info.written;
            if let Some(c) = info.contributors.iter_mut().find(|c| c.peer == peer) {
                c.walking = false;
                c.ended_at_written = written;
            }
        }
    }

    /// The peer choked us: the remote dropped our requests (no fast extension, so no Reject
    /// comes). On every piece it owns or helps with, walking or not, its asked chunks are
    /// re-askable at once and the piece is walked again; a walker leaves its walk. Returns how
    /// many pieces it touched.
    pub fn on_choked(&mut self, peer: PeerHandle) -> usize {
        let mut n = 0;
        for (p, info) in self.inflight.iter_mut() {
            if !info.is_contributor(peer) {
                continue;
            }
            let written = info.written;
            for c in info
                .contributors
                .iter_mut()
                .filter(|c| c.peer == peer && c.walking)
            {
                c.walking = false;
                c.ended_at_written = written;
            }
            info.drop_requests_of(peer);
            self.rewalk.insert(*p);
            n += 1;
        }
        n
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded (written by `peer`). Returns the result indicating if the
    /// piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
        peer: PeerHandle,
    ) -> Option<ChunkMarkingResult> {
        let first_time = self
            .chunks
            .get_lengths()
            .validate_piece_index(piece.index)
            .and_then(|p| {
                let c = self.chunks.get_lengths().chunk_info_from_received_data(
                    p,
                    piece.begin,
                    piece.len().try_into().ok()?,
                )?;
                let first = !self.chunks.is_chunk_downloaded(p, c.chunk_index);
                Some((p, c.chunk_index, first))
            });
        if let Some(w) = self.whole.get_mut(&peer) {
            (w.strikes, w.rest_until) = (0, None);
        } else if let Some((_, _, first)) = first_time {
            self.strangers.last = Some(Instant::now());
            if first {
                self.strangers.add();
            }
        }
        let r = self.chunks.mark_chunk_downloaded(piece);
        if let Some((p, chunk, first)) = first_time
            && let Some(info) = self.inflight.get_mut(&p)
        {
            info.on_chunk(chunk, peer, first);
            // One another peer was faster with is written too.
            info.from_whole |= self.whole.contains_key(&peer);
            info.written += u32::from(first);
            if info.peer == peer {
                info.owner_last_chunk_at = Instant::now();
                info.owner_delivered += 1;
            } else if let Some(c) = info.contributors.iter_mut().find(|c| c.peer == peer) {
                c.last_chunk_at = Instant::now();
                c.delivered_at = c.last_chunk_at;
                c.delivered += 1;
            }
        }
        r
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        let r = self.chunks.update_only_files(file_infos, new_only_files)?;
        // A piece being hashed is not queued again: its verdict decides (a failure requeues it).
        for &piece in &self.hashing {
            self.chunks.reserve_needed_piece(piece);
        }
        Ok(r)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
#[path = "piece_tracker_review_tests.rs"]
mod review_tests;

#[cfg(test)]
#[path = "piece_tracker_review2_tests.rs"]
mod review2_tests;

#[cfg(test)]
#[path = "piece_tracker_whole_tests.rs"]
mod whole_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    #[test]
    fn test_wants_chunk_stops_once_the_piece_is_not_ours() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(5));
        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);
        let p0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            r => panic!("Expected Reserved, got {r:?}"),
        };
        assert_eq!(
            tracker.wants_chunk(p0, 0, peer(1), false),
            WantChunk::Request
        );
        // Not the owner: stop.
        assert_eq!(tracker.wants_chunk(p0, 0, peer(2), false), WantChunk::Stop);
        // A piece nobody holds: stop.
        let p3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        assert_eq!(tracker.wants_chunk(p3, 0, peer(1), false), WantChunk::Stop);
        // After a steal the old owner stops.
        std::thread::sleep(Duration::from_millis(5));
        let r = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            waited_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == p0,
            can_steal: |_| true,
        });
        assert!(
            matches!(r, AcquireResult::Stolen { piece, .. } if piece == p0),
            "{r:?}"
        );
        assert_eq!(tracker.wants_chunk(p0, 0, peer(1), false), WantChunk::Stop);
        assert_eq!(
            tracker.wants_chunk(p0, 0, peer(2), false),
            WantChunk::Request
        );
        // A written chunk is skipped.
        let data = vec![0u8; 16384];
        let r = tracker.mark_chunk_downloaded(&Piece::from_data(0, 0, &data[..]), peer(2));
        assert!(matches!(r, Some(ChunkMarkingResult::Completed)));
        assert_eq!(tracker.wants_chunk(p0, 0, peer(2), false), WantChunk::Skip);
    }

    // === Helpers on a waited piece ===

    const PL: u32 = 4 * 16384; // 4 chunks a piece

    fn multi_chunk_tracker(num_pieces: u32) -> (PieceTracker, FileInfos) {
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

    fn acquire(
        t: &mut PieceTracker,
        fi: &FileInfos,
        who: PeerHandle,
        waited: &[ValidPieceIndex],
        avg: Option<Duration>,
    ) -> AcquireResult {
        let fp = make_default_file_priorities(fi);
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

    fn write_chunk(t: &mut PieceTracker, piece: u32, chunk: u32) -> Option<ChunkMarkingResult> {
        write_chunk_by(t, piece, chunk, peer(1))
    }

    fn write_chunk_by(
        t: &mut PieceTracker,
        piece: u32,
        chunk: u32,
        by: PeerHandle,
    ) -> Option<ChunkMarkingResult> {
        let data = vec![0u8; 16384];
        t.mark_chunk_downloaded(&Piece::from_data(piece, chunk * 16384, &data[..]), by)
    }

    fn names(t: &PieceTracker, p: ValidPieceIndex) -> Vec<PeerHandle> {
        t.get_inflight(p)
            .unwrap()
            .contributors
            .iter()
            .map(|c| c.peer)
            .collect()
    }

    fn piece0(t: &mut PieceTracker, fi: &FileInfos) -> ValidPieceIndex {
        match acquire(t, fi, peer(1), &[], None) {
            AcquireResult::Reserved(p) if p.get() == 0 => p,
            r => panic!("Expected Reserved(0), got {r:?}"),
        }
    }

    #[test]
    fn test_helper_only_for_a_waited_piece() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        // Nobody waits: peer 2 gets a piece of its own.
        match acquire(&mut t, &fi, peer(2), &[], None) {
            AcquireResult::Reserved(p) => assert_ne!(p, p0),
            r => panic!("Expected Reserved, got {r:?}"),
        }
        // A reader waits on piece 0: peer 3 helps.
        assert!(
            matches!(acquire(&mut t, &fi, peer(3), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        // The owner is not its own helper; a helper is not added twice.
        assert!(!matches!(
            acquire(&mut t, &fi, peer(1), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert!(!matches!(
            acquire(&mut t, &fi, peer(3), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert_eq!(names(&t, p0), vec![peer(3)]);
        // A waited piece nobody holds is not "helped": it is reserved as usual.
        let p4 = t.chunks().get_lengths().validate_piece_index(4).unwrap();
        let (mut t2, fi2) = multi_chunk_tracker(5);
        assert!(matches!(
            acquire(&mut t2, &fi2, peer(1), &[p4], None),
            AcquireResult::Reserved(_)
        ));
    }

    #[test]
    fn test_helpers_capped() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        for i in 0..u8::try_from(MAX_HELPERS).unwrap() {
            assert!(
                matches!(acquire(&mut t, &fi, peer(2 + i), &[p0], None), AcquireResult::Helping(p) if p == p0)
            );
        }
        match acquire(&mut t, &fi, peer(9), &[p0], None) {
            AcquireResult::Reserved(p) => assert_ne!(p, p0),
            r => panic!("Expected Reserved elsewhere, got {r:?}"),
        }
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
    }

    #[test]
    fn test_wants_chunk_keeps_owner_and_helpers_disjoint() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        // Owner forward, helper backward.
        assert_eq!(t.wants_chunk(p0, 0, peer(1), false), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 2, peer(2), false), WantChunk::Request);
        // Asked by the other: skipped.
        assert_eq!(t.peek_chunk(p0, 2, peer(1), false, true), WantChunk::Skip);
        assert_eq!(t.wants_chunk(p0, 0, peer(2), false), WantChunk::Skip);
        assert_eq!(t.wants_chunk(p0, 1, peer(1), false), WantChunk::Request);
        // Written: skipped, in both passes.
        assert!(matches!(
            write_chunk(&mut t, 0, 3),
            Some(ChunkMarkingResult::NotCompleted)
        ));
        assert_eq!(t.wants_chunk(p0, 3, peer(1), true), WantChunk::Skip);
        // Endgame: asked by the owner, not written: the helper asks too, once.
        assert_eq!(t.wants_chunk(p0, 0, peer(2), true), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 0, peer(2), true), WantChunk::Skip);
        // Not a contributor: stop.
        assert_eq!(t.wants_chunk(p0, 1, peer(7), false), WantChunk::Stop);
        // A piece that never had helpers has no endgame pass.
        let p_other = match acquire(&mut t, &fi, peer(5), &[], None) {
            AcquireResult::Reserved(p) => p,
            r => panic!("{r:?}"),
        };
        assert_eq!(t.wants_chunk(p_other, 0, peer(5), true), WantChunk::Stop);
        assert_eq!(
            t.wants_chunk(p_other, 0, peer(5), false),
            WantChunk::Request
        );
    }

    #[test]
    fn test_owner_death_promotes_a_helper_and_keeps_chunks() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert!(matches!(
            acquire(&mut t, &fi, peer(3), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert_eq!(t.wants_chunk(p0, 0, peer(1), false), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
        write_chunk(&mut t, 0, 3);
        assert_eq!(t.release_pieces_owned_by(peer(1)), 1);
        let info = t.get_inflight(p0).unwrap();
        assert_eq!(info.peer, peer(2));
        assert_eq!(names(&t, p0), vec![peer(3)]);
        // The written chunk is kept; the dead owner's request is forgotten.
        assert!(t.chunks().is_chunk_downloaded(p0, 3));
        assert_eq!(
            t.peek_chunk(p0, 0, peer(2), false, true),
            WantChunk::Request
        );
        // The next contributor asking for work walks the piece again, once.
        assert!(
            matches!(acquire(&mut t, &fi, peer(3), &[], None), AcquireResult::Helping(p) if p == p0)
        );
        assert!(!matches!(
            acquire(&mut t, &fi, peer(2), &[], None),
            AcquireResult::Helping(_)
        ));
        // A helper dying leaves the owner alone.
        assert_eq!(t.release_pieces_owned_by(peer(3)), 1);
        assert!(names(&t, p0).is_empty());
        // The last one dying requeues the piece (chunks forgotten, as before), and the piece
        // peer 2 reserved just above.
        assert_eq!(t.release_pieces_owned_by(peer(2)), 2);
        assert!(!t.is_inflight(p0));
        assert!(!t.chunks().is_chunk_downloaded(p0, 3));
    }

    #[test]
    fn test_take_inflight_names_contributors() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        let taken = t.take_inflight(p0).unwrap();
        assert_eq!(taken.contributors, vec![peer(1), peer(2)]);
        assert!(taken.shared);
        let p1 = match acquire(&mut t, &fi, peer(1), &[], None) {
            AcquireResult::Reserved(p) => p,
            r => panic!("{r:?}"),
        };
        let taken = t.take_inflight(p1).unwrap();
        assert_eq!(taken.contributors, vec![peer(1)]);
        assert!(!taken.shared);
    }

    #[test]
    fn test_shared_hash_failure_makes_the_piece_single_source() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        for c in 0..4 {
            write_chunk(&mut t, 0, c);
        }
        let taken = t.take_inflight(p0).unwrap();
        assert!(taken.shared);
        t.mark_shared_piece_hash_failed(p0);
        assert!(!t.chunks().is_piece_have(p0));
        assert!(!t.chunks().is_chunk_downloaded(p0, 0));
        // Requeued: reserved again first, but nobody may help with it now.
        assert!(
            matches!(acquire(&mut t, &fi, peer(1), &[p0], None), AcquireResult::Reserved(p) if p == p0)
        );
        assert!(!matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
    }

    #[test]
    fn test_steal_with_helpers() {
        let (mut t, fi) = multi_chunk_tracker(1);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert_eq!(t.wants_chunk(p0, 0, peer(1), false), WantChunk::Request);
        std::thread::sleep(Duration::from_millis(5));
        // A third peer steals from the owner: the helper stays, the old owner stops, the old
        // owner's requests are forgotten.
        match acquire(&mut t, &fi, peer(3), &[], Some(Duration::from_millis(1))) {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, p0);
                assert_eq!(from_peer, peer(1));
            }
            r => panic!("Expected Stolen, got {r:?}"),
        }
        let info = t.get_inflight(p0).unwrap();
        assert_eq!(info.peer, peer(3));
        // The helper stays; the old owner is remembered (late chunks accepted) but walks nothing.
        assert_eq!(names(&t, p0), vec![peer(2), peer(1)]);
        assert!(info.is_contributor(peer(1)));
        assert_eq!(t.wants_chunk(p0, 1, peer(1), false), WantChunk::Stop);
        assert_eq!(
            t.peek_chunk(p0, 0, peer(3), false, true),
            WantChunk::Request
        );
        // A helper that steals becomes the owner, and is not its own helper.
        std::thread::sleep(Duration::from_millis(5));
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[], Some(Duration::from_millis(1))),
            AcquireResult::Stolen { from_peer, .. } if from_peer == peer(3)
        ));
        let info = t.get_inflight(p0).unwrap();
        assert_eq!(info.peer, peer(2));
        assert!(!names(&t, p0).contains(&peer(2)));
    }

    #[test]
    fn test_a_piece_being_hashed_is_not_handed_out_by_priority() {
        let (mut t, fi) = multi_chunk_tracker(3);
        let p0 = piece0(&mut t, &fi);
        t.take_inflight(p0).unwrap();
        let fp = make_default_file_priorities(&fi);
        let r = t.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: vec![p0].into_iter(),
            waited_pieces: &[p0],
            file_priorities: &fp,
            file_infos: &fi,
            peer_has_piece: |p| p == p0,
            can_steal: |_| true,
        });
        assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
        t.mark_piece_hash_failed(p0);
        assert!(
            matches!(acquire(&mut t, &fi, peer(2), &[], None), AcquireResult::Reserved(p) if p == p0)
        );
    }

    #[test]
    fn test_cap_counts_only_walkers_and_a_fourth_joins_after_one_finishes() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        fill_cap(&mut t, &fi, p0);
        // Cap reached: one more gets a piece of its own.
        assert!(!matches!(
            acquire(&mut t, &fi, peer(30), &[p0], None),
            AcquireResult::Helping(_)
        ));
        // One walk ends: the cap frees, a new peer joins.
        t.walk_ended(p0, peer(3));
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS - 1);
        assert!(
            matches!(acquire(&mut t, &fi, peer(31), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
        assert_eq!(names(&t, p0).len(), MAX_HELPERS + 1);
        // A choking walker leaves the walk too.
        assert_eq!(t.on_choked(peer(2)), 1);
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS - 1);
        assert_eq!(t.wants_chunk(p0, 0, peer(2), false), WantChunk::Stop);
    }

    #[test]
    fn test_a_finished_helpers_late_chunk_is_accepted() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
        t.walk_ended(p0, peer(2));
        // It requests nothing more, but what it asked for is still written.
        assert_eq!(t.wants_chunk(p0, 2, peer(2), false), WantChunk::Stop);
        assert!(t.get_inflight(p0).unwrap().is_contributor(peer(2)));
        assert!(matches!(
            write_chunk(&mut t, 0, 3),
            Some(ChunkMarkingResult::NotCompleted)
        ));
        let taken = t.take_inflight(p0).unwrap();
        assert_eq!(taken.contributors, vec![peer(1), peer(2)]);
    }

    #[test]
    fn test_reentry_needs_progress_so_it_cannot_spin() {
        let (mut t, fi) = multi_chunk_tracker(5);
        let p0 = piece0(&mut t, &fi);
        assert!(matches!(
            acquire(&mut t, &fi, peer(2), &[p0], None),
            AcquireResult::Helping(_)
        ));
        // Walking: not handed the same piece again.
        assert!(
            !matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        t.walk_ended(p0, peer(2));
        // Ended, nothing written since: asking again and again never gets it.
        for _ in 0..5 {
            assert!(
                !matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
            );
        }
        // A chunk written since: it may walk once more, then not until the next one.
        write_chunk(&mut t, 0, 1);
        assert!(
            matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        t.walk_ended(p0, peer(2));
        assert!(
            !matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        // A written chunk written again (duplicate) is not progress.
        write_chunk(&mut t, 0, 1);
        assert!(
            !matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
    }

    #[test]
    fn test_rewalk_keeps_the_cap() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        // peer(2) and peer(40) help and end their walks, then others fill the cap.
        for i in [2, 40] {
            assert!(matches!(
                acquire(&mut t, &fi, peer(i), &[p0], None),
                AcquireResult::Helping(_)
            ));
            t.walk_ended(p0, peer(i));
        }
        for i in 3..3 + CAP {
            assert!(matches!(
                acquire(&mut t, &fi, peer(i), &[p0], None),
                AcquireResult::Helping(_)
            ));
        }
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
        // A finished contributor dies: the piece is to be walked again, but the cap is full.
        t.release_pieces_owned_by(peer(40));
        assert!(
            !matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
        // A walker ends: now the finished contributor may walk again.
        t.walk_ended(p0, peer(3));
        assert!(
            matches!(acquire(&mut t, &fi, peer(2), &[p0], None), AcquireResult::Helping(p) if p == p0)
        );
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
    }

    // === A walking slot is held by delivery ===

    fn ago(secs: u64) -> Instant {
        Instant::now() - Duration::from_secs(secs)
    }

    fn backdate(t: &mut PieceTracker, p: ValidPieceIndex, who: PeerHandle, secs: u64) {
        let info = t.inflight.get_mut(&p).unwrap();
        if info.peer == who {
            info.owner_last_chunk_at = ago(secs);
        }
        for c in info.contributors.iter_mut().filter(|c| c.peer == who) {
            c.last_chunk_at = ago(secs);
            c.delivered_at = ago(secs);
        }
    }

    fn is_walking(t: &PieceTracker, p: ValidPieceIndex, who: PeerHandle) -> bool {
        t.get_inflight(p)
            .unwrap()
            .contributors
            .iter()
            .any(|c| c.peer == who && c.walking)
    }

    fn helping(r: &AcquireResult, p0: ValidPieceIndex) -> bool {
        matches!(r, AcquireResult::Helping(p) if *p == p0)
    }

    #[allow(clippy::cast_possible_truncation)]
    const CAP: u8 = MAX_HELPERS as u8;

    /// Walkers peer(2) .. peer(2 + CAP - 1).
    fn fill_cap(t: &mut PieceTracker, fi: &FileInfos, p0: ValidPieceIndex) {
        for i in 2..2 + CAP {
            assert!(helping(&acquire(t, fi, peer(i), &[p0], None), p0));
        }
    }

    #[test]
    fn test_eviction_only_past_helper_idle() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        fill_cap(&mut t, &fi, p0);
        // All walkers started just now: nobody is displaced.
        assert!(!helping(&acquire(&mut t, &fi, peer(9), &[p0], None), p0));
        // Just under HELPER_IDLE: still not.
        backdate(&mut t, p0, peer(3), HELPER_IDLE.as_secs() - 1);
        assert!(!helping(&acquire(&mut t, &fi, peer(9), &[p0], None), p0));
        // Past it: the idle walker gives its slot up, and only it.
        backdate(&mut t, p0, peer(3), HELPER_IDLE.as_secs() + 1);
        assert!(helping(&acquire(&mut t, &fi, peer(9), &[p0], None), p0));
        assert!(!is_walking(&t, p0, peer(3)));
        assert!(is_walking(&t, p0, peer(9)));
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
    }

    #[test]
    fn test_never_evicts_a_walker_that_delivered_within_helper_idle() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        fill_cap(&mut t, &fi, p0);
        for i in 2..2 + CAP {
            backdate(&mut t, p0, peer(i), 10);
        }
        // peer(2) started first but delivers a chunk now.
        write_chunk_by(&mut t, 0, 3, peer(2));
        assert_eq!(t.get_inflight(p0).unwrap().contributors[0].delivered, 1);
        for newcomer in 0..CAP - 1 {
            assert!(helping(
                &acquire(&mut t, &fi, peer(20 + newcomer), &[p0], None),
                p0
            ));
        }
        // The idle ones went; the one that delivered stays; nobody else is idle now.
        assert!(is_walking(&t, p0, peer(2)));
        assert!((3..2 + CAP).all(|i| !is_walking(&t, p0, peer(i))));
        assert!(!helping(&acquire(&mut t, &fi, peer(40), &[p0], None), p0));
    }

    #[test]
    fn test_displaced_walker_late_chunk_accepted_and_its_chunks_reaskable() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        // The owner asks for nothing (stalled before its first request); helpers walk backward.
        fill_cap(&mut t, &fi, p0);
        assert_eq!(t.wants_chunk(p0, 3, peer(2), false), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 2, peer(2), false), WantChunk::Request);
        // Another walker skips what peer(2) asked for.
        assert_eq!(t.peek_chunk(p0, 3, peer(3), false, true), WantChunk::Skip);
        backdate(&mut t, p0, peer(2), HELPER_IDLE.as_secs() + 1);
        assert!(helping(&acquire(&mut t, &fi, peer(9), &[p0], None), p0));
        // Displaced: its walk stops, its chunks are re-askable at once (first pass), ...
        assert_eq!(t.peek_chunk(p0, 3, peer(2), false, true), WantChunk::Stop);
        assert_eq!(
            t.peek_chunk(p0, 3, peer(3), false, true),
            WantChunk::Request
        );
        assert_eq!(
            t.peek_chunk(p0, 2, peer(9), false, true),
            WantChunk::Request
        );
        // ... and its late chunk is still written as a contributor's.
        let info = t.get_inflight(p0).unwrap();
        assert!(info.is_contributor(peer(2)));
        write_chunk_by(&mut t, 0, 3, peer(2));
        assert_eq!(t.peek_chunk(p0, 3, peer(3), false, true), WantChunk::Skip);
        let info = t.get_inflight(p0).unwrap();
        assert_eq!(
            info.contributors
                .iter()
                .find(|c| c.peer == peer(2))
                .unwrap()
                .delivered,
            1
        );
    }

    #[test]
    fn test_stalled_owner_not_counted_and_its_chunks_reaskable() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        // The owner asked for chunks 0 and 1, then stalled.
        assert_eq!(t.wants_chunk(p0, 0, peer(1), false), WantChunk::Request);
        assert_eq!(t.wants_chunk(p0, 1, peer(1), false), WantChunk::Request);
        // A full cap of helpers walks beside it: the owner does not take a walking slot.
        fill_cap(&mut t, &fi, p0);
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
        // While the owner delivers, its asked chunks are its own.
        assert_eq!(t.peek_chunk(p0, 1, peer(2), false, true), WantChunk::Skip);
        // Idle past HELPER_IDLE: walkers may ask for them in the first pass.
        backdate(&mut t, p0, peer(1), HELPER_IDLE.as_secs() + 1);
        assert!(t.get_inflight(p0).unwrap().owner_idle());
        assert_eq!(
            t.peek_chunk(p0, 1, peer(2), false, true),
            WantChunk::Request
        );
        assert_eq!(t.wants_chunk(p0, 0, peer(2), false), WantChunk::Request);
        // Re-asked by a live walker: skipped by the others again.
        assert_eq!(t.peek_chunk(p0, 0, peer(3), false, true), WantChunk::Skip);
        // The owner delivers again: its own asks count again.
        write_chunk_by(&mut t, 0, 3, peer(1));
        assert!(!t.get_inflight(p0).unwrap().owner_idle());
        assert_eq!(t.peek_chunk(p0, 1, peer(2), false, true), WantChunk::Skip);
    }

    #[test]
    fn test_displaced_walker_cannot_bounce_back_without_progress() {
        let (mut t, fi) = multi_chunk_tracker(8);
        let p0 = piece0(&mut t, &fi);
        fill_cap(&mut t, &fi, p0);
        backdate(&mut t, p0, peer(2), HELPER_IDLE.as_secs() + 1);
        assert!(helping(&acquire(&mut t, &fi, peer(9), &[p0], None), p0));
        // peer(2) asks at once, even with an idle walker to displace: no progress, no entry.
        backdate(&mut t, p0, peer(3), HELPER_IDLE.as_secs() + 1);
        for _ in 0..3 {
            assert!(!helping(&acquire(&mut t, &fi, peer(2), &[p0], None), p0));
        }
        assert!(is_walking(&t, p0, peer(3)));
        // A chunk was written since: now it may displace the idle walker.
        write_chunk_by(&mut t, 0, 0, peer(1));
        assert!(helping(&acquire(&mut t, &fi, peer(2), &[p0], None), p0));
        assert!(!is_walking(&t, p0, peer(3)));
        assert_eq!(t.get_inflight(p0).unwrap().walking(), MAX_HELPERS);
    }

    #[test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_contributors_bounded() {
        let (mut t, fi) = multi_chunk_tracker(40);
        let p0 = piece0(&mut t, &fi);
        for i in 0..(MAX_CONTRIBUTORS as u8 + 6) {
            let who = peer(10 + i);
            assert!(
                matches!(acquire(&mut t, &fi, who, &[p0], None), AcquireResult::Helping(p) if p == p0)
            );
            if i < MAX_CONTRIBUTORS as u8 + 4 {
                t.walk_ended(p0, who);
            }
        }
        let n = names(&t, p0);
        assert_eq!(n.len(), MAX_CONTRIBUTORS);
        // The oldest finished ones were forgotten; the two still walking are kept; the owner too.
        assert!(!n.contains(&peer(10)));
        assert!(n.contains(&peer(10 + MAX_CONTRIBUTORS as u8 + 5)));
        assert!(n.contains(&peer(10 + MAX_CONTRIBUTORS as u8 + 4)));
        let info = t.get_inflight(p0).unwrap();
        assert_eq!(info.walking(), 2);
        assert_eq!(info.peer, peer(1));
        assert!(!info.is_contributor(peer(10)));
    }
}
