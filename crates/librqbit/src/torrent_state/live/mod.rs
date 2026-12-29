// Modified by JaminB, 2026: helpers walk, switch to and complete a waited piece; the local peer.
//
// The main logic of rqbit is here - connecting to peers, reading and writing messages
// to them, tracking peer state etc.
//
// ## Architecture
// There are many tasks cooperating to download the torrent. Tasks communicate both with message passing
// and shared memory.
//
// ### Shared locked state
// Shared state is access by almost all actors through RwLocks.
//
// There's one source of truth (TorrentStateLocked) for which chunks we have, need, and what peers are we waiting them from.
//
// Peer states that are important to the outsiders (tasks other than manage_peer) are in a sharded hash-map (DashMap)
//
// ### Tasks (actors)
// Peer adder task:
// - spawns new peers as they become known. It pulls them from a queue. The queue is filled in by DHT and torrent trackers.
//   Also gets updated when peers are reconnecting after errors.
//
// Each peer has one main task "manage_peer". It's composed of 2 futures running as one task through tokio::select:
// - "manage_peer" - this talks to the peer over network and calls callbacks on PeerHandler. The callbacks are not async,
//   and are supposed to finish quickly (apart from writing to disk, which is accounted for as "spawn_blocking").
// - "peer_chunk_requester" - this continuously sends requests for chunks to the peer.
//   it may steal chunks/pieces from other peers.
//
// ## Peer lifecycle
// State transitions:
// - queued (initial state) -> connected
// - connected -> live
// - ANY STATE -> dead (on error)
// - ANY STATE -> not_needed (when we don't need to talk to the peer anymore)
//
// When the peer dies, it's rescheduled with exponential backoff.
//
// > NOTE: deadlock notice:
// > peers and stateLocked are behind 2 different locks.
// > if you lock them in different order, this may deadlock.
// >
// > so don't lock them both at the same time at all, or at the worst lock them in the
// > same order (peers one first, then the global one).

pub mod peer;
pub mod peers;
pub mod stats;

use std::{
    borrow::Cow,
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use buffers::{ByteBuf, ByteBufOwned};
use clone_to_owned::CloneToOwned;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, Lengths, ValidPieceIndex},
    spawn_utils::spawn_with_cancel,
    speed_estimator::SpeedEstimator,
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use peer_binary_protocol::{
    Handshake, Message, Piece, Request,
    extended::{
        self, ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
};
use tokio::sync::{
    Notify, OwnedSemaphorePermit, Semaphore,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};

use crate::{
    Error,
    chunk_tracker::{ChunkMarkingResult, ChunkTracker, HaveNeededSelected},
    file_ops::FileOps,
    limits::Limits,
    local_peer::{LOCAL_PEER, LocalPace, LocalPeer, is_local_peer},
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    piece_tracker::{
        AcquireRequest, AcquireResult, PieceTracker, TakenPiece, WantChunk, Writes, walk_index,
    },
    session::CheckedIncomingConnection,
    session_stats::SessionStats,
    stream_connect::ConnectionKind,
    torrent_state::{peer::Peer, utils::atomic_inc},
    type_aliases::{BF, FilePriorities, FileStorage, PeerHandle},
};

use self::{
    peer::{
        PeerRx, PeerState, PeerTx, RemoveInflightRequestResult,
        stats::{
            atomic::PeerCountersAtomic as AtomicPeerCounters,
            snapshot::{PeerStatsFilter, PeerStatsSnapshot},
        },
    },
    peers::PeerStates,
    stats::{atomic::AtomicStats, snapshot::StatsSnapshot},
};

use super::{
    ManagedTorrentShared, TorrentMetadata,
    paused::TorrentStatePaused,
    streaming::TorrentStreams,
    utils::{TimedExistence, timeit},
};

fn make_piece_bitfield(lengths: &Lengths) -> BF {
    BF::from_boxed_slice(vec![0; lengths.piece_bitfield_bytes()].into_boxed_slice())
}

pub(crate) struct TorrentStateLocked {
    // Coordinates piece state: what chunks we have, need, and what pieces are in-flight.
    // If this is None, the torrent was paused, and this live state is useless, and needs to be dropped.
    pub(crate) pieces: Option<PieceTracker>,

    // The sorted file list in which order to download them.
    file_priorities: FilePriorities,

    // If this is None, then it was already used
    fatal_errors_tx: Option<tokio::sync::oneshot::Sender<anyhow::Error>>,

    unflushed_bitv_bytes: u64,
}

impl TorrentStateLocked {
    pub(crate) fn get_chunks(&self) -> crate::Result<&ChunkTracker> {
        self.pieces
            .as_ref()
            .map(|p| p.chunks())
            .ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces(&self) -> crate::Result<&PieceTracker> {
        self.pieces.as_ref().ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces_mut(&mut self) -> crate::Result<&mut PieceTracker> {
        self.pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)
    }

    fn try_flush_bitv(&mut self, shared: &ManagedTorrentShared, flush_async: bool) {
        if self.unflushed_bitv_bytes == 0 {
            return;
        }
        trace!("trying to flush bitfield");
        if let Some(Err(e)) = self
            .pieces
            .as_mut()
            .map(|pt| pt.flush_have_pieces(flush_async))
        {
            warn!(id=?shared.id, info_hash = ?shared.info_hash, "error flushing bitfield: {e:#}");
        } else {
            trace!("flushed bitfield");
            self.unflushed_bitv_bytes = 0;
        }
    }
}

const FLUSH_BITV_EVERY_BYTES: u64 = 16 * 1024 * 1024;

pub enum AddIncomingPeerResult {
    Added,
    AlreadyActive,
    ConcurrencyLimitReached,
}

pub struct TorrentStateLive {
    peers: PeerStates,
    pub(crate) shared: Arc<ManagedTorrentShared>,
    metadata: Arc<TorrentMetadata>,
    _locked: RwLock<TorrentStateLocked>,
    /// The piece tracker's.
    writes: Writes,

    pub(crate) files: FileStorage,

    per_piece_locks: Vec<RwLock<()>>,

    stats: AtomicStats,
    pub(crate) lengths: Lengths,

    // Limits how many active (occupying network resources) peers there are at a moment in time.
    peer_semaphore: Arc<Semaphore>,

    // The queue for peer manager to connect to them.
    peer_queue_tx: UnboundedSender<SocketAddr>,
    // The local peer is to be connected (it does not queue with the others).
    local_peer_queued: Notify,

    finished_notify: Notify,
    new_pieces_notify: Notify,

    down_speed_estimator: SpeedEstimator,
    up_speed_estimator: SpeedEstimator,
    cancellation_token: CancellationToken,

    session_stats: Arc<SessionStats>,

    pub(crate) streams: Arc<TorrentStreams>,
    have_broadcast_tx: tokio::sync::broadcast::Sender<ValidPieceIndex>,

    ratelimit_upload_tx: tokio::sync::mpsc::UnboundedSender<(
        tokio::sync::mpsc::UnboundedSender<WriterRequest>,
        ChunkInfo,
    )>,
    ratelimits: Limits,

    // How often a requester looked for a piece.
    #[cfg(test)]
    pub(crate) looks: std::sync::atomic::AtomicUsize,
}

impl TorrentStateLive {
    /// Requests for the piece still outstanding with any peer.
    #[cfg(test)]
    pub(crate) fn outstanding_requests(&self, piece: ValidPieceIndex) -> usize {
        self.peers
            .states
            .iter()
            .filter_map(|p| {
                p.value().get_live().map(|l| {
                    l.inflight_requests()
                        .filter(|r| r.piece_index == piece)
                        .count()
                })
            })
            .sum()
    }

    /// The peer was credited with a completed piece's time.
    #[cfg(test)]
    pub(crate) fn has_piece_time(&self, peer: PeerHandle) -> bool {
        self.peers
            .with_peer(peer, |p| {
                p.stats.counters.average_piece_download_time().is_some()
            })
            .unwrap_or(false)
    }

    /// Wait until nobody writes to the piece.
    #[cfg(test)]
    pub(crate) fn wait_piece_lock(&self, piece: ValidPieceIndex) {
        drop(self.per_piece_locks[piece.get() as usize].write());
    }

    /// The addresses PEX would tell of.
    #[cfg(test)]
    pub(crate) fn pex_peers(&self) -> Vec<SocketAddr> {
        self.peers
            .live_outgoing_peers
            .read()
            .iter()
            .copied()
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn peer_counters(
        &self,
        peer: PeerHandle,
    ) -> Option<Arc<peer::stats::atomic::PeerCountersAtomic>> {
        self.peers.with_peer(peer, |p| p.stats.counters.clone())
    }

    fn max_request_window(&self) -> usize {
        self.shared
            .options
            .peer_max_request_window
            .unwrap_or(DEFAULT_PEER_REQUEST_WINDOW)
            .max(1)
    }

    pub(crate) fn new(
        paused: TorrentStatePaused,
        fatal_errors_tx: tokio::sync::oneshot::Sender<anyhow::Error>,
        cancellation_token: CancellationToken,
    ) -> anyhow::Result<Arc<Self>> {
        let (peer_queue_tx, peer_queue_rx) = unbounded_channel();
        let session = paused
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let session_stats = session.stats.clone();
        let down_speed_estimator = SpeedEstimator::default();
        let up_speed_estimator = SpeedEstimator::default();

        let have_bytes = paused.chunk_tracker.get_hns().have_bytes;
        let lengths = *paused.chunk_tracker.get_lengths();

        // TODO: make it configurable
        let file_priorities = {
            let mut pri = (0..paused.metadata.file_infos.len()).collect::<Vec<usize>>();
            // sort by filename, cause many torrents have random sort order.
            pri.sort_unstable_by_key(|id| {
                paused
                    .metadata
                    .file_infos
                    .get(*id)
                    .map(|fi| fi.relative_filename.as_path())
            });
            pri
        };

        let (have_broadcast_tx, _) = tokio::sync::broadcast::channel(128);

        let (ratelimit_upload_tx, ratelimit_upload_rx) = tokio::sync::mpsc::unbounded_channel::<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>();
        let ratelimits = Limits::new(paused.shared.options.ratelimits);

        let pieces = PieceTracker::new(paused.chunk_tracker);
        let state = Arc::new(TorrentStateLive {
            writes: pieces.writes(),
            shared: paused.shared.clone(),
            metadata: paused.metadata.clone(),
            peers: PeerStates {
                session_stats: session_stats.peers.clone(),
                stats: Default::default(),
                states: Default::default(),
                live_outgoing_peers: Default::default(),
            },
            _locked: RwLock::new(TorrentStateLocked {
                pieces: Some(pieces),
                file_priorities,
                fatal_errors_tx: Some(fatal_errors_tx),
                unflushed_bitv_bytes: 0,
            }),
            files: paused.files,
            stats: AtomicStats {
                have_bytes: AtomicU64::new(have_bytes),
                ..Default::default()
            },
            lengths,
            peer_semaphore: Arc::new(Semaphore::new(
                paused.shared.options.peer_limit.unwrap_or(128),
            )),
            new_pieces_notify: Notify::new(),
            peer_queue_tx,
            local_peer_queued: Notify::new(),
            finished_notify: Notify::new(),
            down_speed_estimator,
            up_speed_estimator,
            cancellation_token,
            have_broadcast_tx,
            session_stats,
            streams: paused.streams,
            per_piece_locks: (0..lengths.total_pieces())
                .map(|_| RwLock::new(()))
                .collect(),
            ratelimit_upload_tx,
            ratelimits,
            #[cfg(test)]
            looks: Default::default(),
        });

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "speed_estimator_updater"),
            format!("[{}]speed_estimator_updater", state.shared.id),
            {
                let state = Arc::downgrade(&state);
                async move {
                    loop {
                        let state = match state.upgrade() {
                            Some(state) => state,
                            None => return Ok(()),
                        };
                        let now = Instant::now();
                        let stats = state.stats_snapshot();
                        let fetched = stats.fetched_bytes;
                        let remaining = state
                            .lock_read("get_remaining_bytes")
                            .get_chunks()?
                            .get_remaining_bytes();
                        state
                            .down_speed_estimator
                            .add_snapshot(fetched, Some(remaining), now);
                        state
                            .up_speed_estimator
                            .add_snapshot(stats.uploaded_bytes, None, now);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            },
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "peer_adder"),
            format!("[{}]peer_adder", state.shared.id),
            state.clone().task_peer_adder(peer_queue_rx),
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "local_peer"),
            format!("[{}]local_peer", state.shared.id),
            state.clone().task_local_peer(),
        );
        state.on_local_peer_set();

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "upload_scheduler"),
            format!("[{}]upload_scheduler", state.shared.id),
            state.clone().task_upload_scheduler(ratelimit_upload_rx),
        );
        Ok(state)
    }

    #[track_caller]
    pub(crate) fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = crate::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    pub fn down_speed_estimator(&self) -> &SpeedEstimator {
        &self.down_speed_estimator
    }

    pub fn up_speed_estimator(&self) -> &SpeedEstimator {
        &self.up_speed_estimator
    }

    pub(crate) fn add_incoming_peer(
        self: &Arc<Self>,
        checked_peer: CheckedIncomingConnection,
    ) -> anyhow::Result<AddIncomingPeerResult> {
        use dashmap::mapref::entry::Entry;
        let (tx, rx) = unbounded_channel();
        let permit = match self.peer_semaphore.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                debug!("limit of live peers reached, dropping incoming peer");
                self.peers.with_peer(checked_peer.addr, |p| {
                    atomic_inc(&p.stats.counters.incoming_connections);
                });
                return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
            }
        };

        let counters = match self.peers.states.entry(checked_peer.addr) {
            Entry::Occupied(mut occ) => {
                let peer = occ.get_mut();
                if let Err(e) = peer.incoming_connection(
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                ) {
                    match e {
                        peer::IncomingConnectionResult::AlreadyActive => {
                            debug!(
                                addr = %checked_peer.addr,
                                kind = %checked_peer.kind,
                                "peer already active, ignoring incoming connection"
                            );
                            return Ok(AddIncomingPeerResult::AlreadyActive);
                        }
                    }
                }
                peer.stats.counters.clone()
            }
            Entry::Vacant(vac) => {
                atomic_inc(&self.peers.stats.seen);
                let peer = Peer::new_live_for_incoming_connection(
                    *vac.key(),
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                );
                let counters = peer.stats.counters.clone();
                vac.insert(peer);
                counters
            }
        };
        atomic_inc(&counters.incoming_connections);

        self.spawn(
            debug_span!(
                parent: self.shared.span.clone(),
                "manage_incoming_peer",
                addr = %checked_peer.addr
            ),
            format!(
                "[{}][addr={}]manage_incoming_peer",
                self.shared.id, checked_peer.addr
            ),
            aframe!(
                self.clone()
                    .task_manage_incoming_peer(checked_peer, counters, tx, rx, permit)
            ),
        );
        Ok(AddIncomingPeerResult::Added)
    }

    async fn task_upload_scheduler(
        self: Arc<Self>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>,
    ) -> crate::Result<()> {
        while let Some((tx, ci)) = rx.recv().await {
            tokio::select! {
                _ = tx.closed() => {
                    continue;
                }
                res = self.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                    res?;
                }
            };
            if let Some(session) = self.shared.session.upgrade() {
                tokio::select! {
                    _ = tx.closed() => {
                        continue;
                    }
                    res = session.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                        res?;
                    }
                }
            }
            let _ = tx.send(WriterRequest::ReadChunkRequest(ci));
        }
        Ok(())
    }

    async fn task_manage_incoming_peer(
        self: Arc<Self>,
        checked_peer: CheckedIncomingConnection,
        counters: Arc<AtomicPeerCounters>,
        tx: PeerTx,
        rx: PeerRx,
        permit: OwnedSemaphorePermit,
    ) -> crate::Result<()> {
        let handler = PeerHandler {
            addr: checked_peer.addr,
            incoming: true,
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(self.max_request_window())),
            state: self.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: self.cancellation_token.child_token(),
            local: None,
            client_name_and_version: self.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();
        let options = PeerConnectionOptions {
            connect_timeout: self.shared.options.peer_connect_timeout,
            read_write_timeout: self.shared.options.peer_read_write_timeout,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            checked_peer.addr,
            self.shared.info_hash,
            self.shared.peer_id,
            &handler,
            Some(options),
            self.shared.spawner.clone(),
            self.shared.connector.clone(),
        );
        let requester = handler.task_peer_chunk_requester();

        let res = tokio::select! {
            r = requester => {r}
            r = peer_connection.manage_peer_incoming(
                rx,
                checked_peer,
                self.have_broadcast_tx.subscribe()
            ) => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        };
        drop(permit);
        Ok(())
    }

    async fn task_manage_outgoing_peer(
        self: Arc<Self>,
        addr: SocketAddr,
        permit: Option<OwnedSemaphorePermit>,
        // The local peer, the pipe to it, and which one it is (`LocalPeerSlot::get`).
        local: Option<(Arc<dyn LocalPeer>, tokio::io::DuplexStream, u64)>,
    ) -> crate::Result<()> {
        let state = self;
        let set = local.as_ref().map(|l| l.2);
        let (local, pipe) = local.map(|(peer, pipe, _)| (peer, pipe)).unzip();
        let (rx, tx) = state.peers.mark_peer_connecting(addr)?;
        // Taken away since it was looked up: `on_local_peer_set` found no connection to end.
        if set.is_some_and(|n| n != state.shared.local_peer.get().0) {
            let _ = tx.send(WriterRequest::Disconnect(Ok(())));
        }
        let counters = state
            .peers
            .with_peer(addr, |p| p.stats.counters.clone())
            .ok_or(Error::BugPeerNotFound)?;

        let handler = PeerHandler {
            addr,
            incoming: false,
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(state.max_request_window())),
            state: state.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: state.cancellation_token.child_token(),
            local,
            client_name_and_version: state.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();

        let options = PeerConnectionOptions {
            connect_timeout: state.shared.options.peer_connect_timeout,
            read_write_timeout: state.shared.options.peer_read_write_timeout,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            addr,
            state.shared.info_hash,
            state.shared.peer_id,
            &handler,
            Some(options),
            state.shared.spawner.clone(),
            state.shared.connector.clone(),
        );
        let requester = aframe!(
            handler
                .task_peer_chunk_requester()
                .instrument(debug_span!("chunk_requester"))
        );
        let conn_manager = aframe!(
            peer_connection
                .manage_peer_outgoing_over(pipe, rx, state.have_broadcast_tx.subscribe())
                .instrument(debug_span!("peer_connection"))
        );

        handler
            .counters
            .outgoing_connection_attempts
            .fetch_add(1, Ordering::Relaxed);
        let res = tokio::select! {
            r = requester => {r}
            r = conn_manager => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        }
        drop(permit);
        Ok(())
    }

    async fn task_peer_adder(
        self: Arc<Self>,
        mut peer_queue_rx: UnboundedReceiver<SocketAddr>,
    ) -> crate::Result<()> {
        let state = self;
        loop {
            let addr = peer_queue_rx.recv().await.ok_or(Error::TorrentIsNotLive)?;
            if state.shared.options.disable_upload() && state.is_finished_and_no_active_streams() {
                debug!(?addr, "ignoring peer as we are finished");
                state.peers.mark_peer_not_needed(addr);
                continue;
            }

            let session = state
                .shared
                .session
                .upgrade()
                .ok_or(Error::SessionDestroyed)?;

            if session.ipv4_only && addr.is_ipv6() {
                debug!(?addr, "skipping ipv6 peer (ipv4_only=true)");
                continue;
            }

            if addr.port() == 0 {
                debug!(?addr, "skipping peer with port 0");
                continue;
            }

            if session.blocklist.has(addr.ip()) {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the blacklist)");
                continue;
            }

            if session
                .allowlist
                .as_ref()
                .is_some_and(|l| !l.has(addr.ip()))
            {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the allowlist)");
                continue;
            }

            let permit = state.peer_semaphore.clone().acquire_owned().await?;
            state.spawn(
                debug_span!(parent: state.shared.span.clone(), "manage_peer", peer = ?addr),
                format!("[{}][addr={addr}]manage_peer", state.shared.id),
                aframe!(
                    state
                        .clone()
                        .task_manage_outgoing_peer(addr, Some(permit), None)
                ),
            );
        }
    }

    /// The local peer was set or taken away, or the torrent just went live.
    pub(crate) fn on_local_peer_set(&self) {
        if self.shared.local_peer.get().1.is_none() {
            self.peers.with_peer(LOCAL_PEER, |peer| {
                let tx = match peer.get_state() {
                    PeerState::Connecting(tx) => tx,
                    PeerState::Live(live) => &live.tx,
                    _ => return,
                };
                let _ = tx.send(WriterRequest::Disconnect(Ok(())));
            });
        } else if self.peers.queue_local_peer() {
            self.local_peer_queued.notify_one();
        }
    }

    /// Connects the local peer whenever it is queued: without a permit, so the limit of peers
    /// neither keeps it out nor counts it, and past the proxy and the block and allow lists.
    async fn task_local_peer(self: Arc<Self>) -> crate::Result<()> {
        loop {
            self.local_peer_queued.notified().await;
            let queued = |p: &Peer| matches!(p.get_state(), PeerState::Queued);
            if self.peers.with_peer(LOCAL_PEER, queued) != Some(true)
                || self.metadata.info.info().private
            {
                continue;
            }
            if self.shared.local_peer.given_up()
                || self.shared.options.disable_upload() && self.is_finished_and_no_active_streams()
            {
                self.peers.mark_peer_not_needed(LOCAL_PEER);
                continue;
            }
            let (set, peer) = self.shared.local_peer.get();
            let Some((peer, pipe)) = peer.and_then(|p| p.connect().map(|pipe| (p, pipe))) else {
                debug!("the local peer does not connect now");
                continue;
            };
            if let Err(e) = aframe!(self.clone().task_manage_outgoing_peer(
                LOCAL_PEER,
                None,
                Some((peer, pipe, set))
            ))
            .await
            {
                debug!("local peer: {e:#}");
            }
            // Set anew before that connection had ended, however it did: no wait.
            if self.shared.local_peer.get().0 != set {
                self.on_local_peer_set();
            }
        }
    }

    /// Have a queued peer connected.
    fn queue_peer(&self, addr: SocketAddr) -> crate::Result<()> {
        if is_local_peer(&addr) {
            self.local_peer_queued.notify_one();
            return Ok(());
        }
        self.peer_queue_tx
            .send(addr)
            .ok()
            .ok_or(Error::TorrentIsNotLive)
    }

    pub fn torrent(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    pub fn info(&self) -> &ValidatedTorrentMetaV1Info<ByteBufOwned> {
        &self.metadata.info
    }
    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }
    pub fn peer_id(&self) -> Id20 {
        self.shared.peer_id
    }
    pub(crate) fn file_ops(&self) -> FileOps<'_> {
        FileOps::new(&self.metadata.info, &*self.files, &self.metadata.file_infos)
    }

    pub(crate) fn lock_read(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockReadGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.read()), reason)
    }
    pub(crate) fn lock_write(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockWriteGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.write()), reason)
    }

    /// Wake the requesters that sleep because no piece was available (e.g. a read started
    /// waiting on a piece another peer holds: they may help with it).
    pub(crate) fn notify_new_pieces(&self) {
        self.new_pieces_notify.notify_waiters();
    }

    fn set_peer_live(&self, handle: PeerHandle, h: Handshake, connection_kind: ConnectionKind) {
        self.peers.with_peer_mut(handle, "set_peer_live", |p| {
            p.connecting_to_live(h.peer_id, &self.peers, connection_kind);
        });
    }

    pub fn get_uploaded_bytes(&self) -> u64 {
        self.stats.uploaded_bytes.load(Ordering::Relaxed)
    }
    pub fn get_downloaded_bytes(&self) -> u64 {
        self.stats
            .downloaded_and_checked_bytes
            .load(Ordering::Acquire)
    }

    pub fn get_approx_have_bytes(&self) -> u64 {
        self.stats.have_bytes.load(Ordering::Relaxed)
    }

    pub fn get_hns(&self) -> Option<HaveNeededSelected> {
        self.lock_read("get_hns")
            .get_chunks()
            .ok()
            .map(|c| *c.get_hns())
    }

    fn transmit_haves(&self, index: ValidPieceIndex) {
        let _ = self.have_broadcast_tx.send(index);
    }

    pub(crate) fn add_peer_if_not_seen(&self, addr: SocketAddr) -> crate::Result<bool> {
        if is_local_peer(&addr) {
            debug!(?addr, "refusing the local peer's address from outside");
            return Ok(false);
        }
        match self.peers.add_if_not_seen(addr) {
            Some(handle) => handle,
            None => return Ok(false),
        };

        self.queue_peer(addr)?;
        Ok(true)
    }

    pub fn stats_snapshot(&self) -> StatsSnapshot {
        use Ordering::*;
        let downloaded_bytes = self.stats.downloaded_and_checked_bytes.load(Relaxed);
        StatsSnapshot {
            downloaded_and_checked_bytes: downloaded_bytes,
            downloaded_and_checked_pieces: self.stats.downloaded_and_checked_pieces.load(Relaxed),
            fetched_bytes: self.stats.fetched_bytes.load(Relaxed),
            accepted_bytes: self.stats.accepted_bytes.load(Relaxed),
            uploaded_bytes: self.stats.uploaded_bytes.load(Relaxed),
            total_piece_download_ms: self.stats.total_piece_download_ms.load(Relaxed),
            peer_stats: self.peers.stats(),
        }
    }

    pub fn per_peer_stats_snapshot(&self, filter: PeerStatsFilter) -> PeerStatsSnapshot {
        PeerStatsSnapshot {
            peers: self
                .peers
                .states
                .iter()
                .filter(|e| filter.state.matches(e.value().get_state()))
                .map(|e| (e.key().to_string(), e.value().into()))
                .collect(),
        }
    }

    /// The bytes the local peer brought since the torrent went live: (fetched, accepted). None: it
    /// never joined.
    pub fn local_peer_bytes(&self) -> Option<(u64, u64)> {
        self.peers.with_peer(LOCAL_PEER, |p| {
            let c = &p.stats.counters;
            let of = |n: &AtomicU64| n.load(Ordering::Relaxed);
            (of(&c.fetched_bytes), of(&c.accepted_bytes))
        })
    }

    pub async fn wait_until_completed(&self) {
        if self.is_finished() {
            return;
        }
        self.finished_notify.notified().await;
    }

    pub fn pause(&self) -> anyhow::Result<TorrentStatePaused> {
        self.cancellation_token.cancel();

        let mut g = self.lock_write("pause");

        // It should be impossible to make a fatal error after pausing.
        g.fatal_errors_tx.take();

        let piece_tracker = g
            .pieces
            .take()
            .context("bug: pausing already paused torrent")?;
        // into_chunks() will requeue any in-flight pieces
        let chunk_tracker = piece_tracker.into_chunks();

        Ok(TorrentStatePaused {
            shared: self.shared.clone(),
            metadata: self.metadata.clone(),
            files: self.files.take()?,
            chunk_tracker,
            streams: self.streams.clone(),
        })
    }

    fn on_fatal_error(&self, e: anyhow::Error) -> anyhow::Result<()> {
        let mut g = self.lock_write("fatal_error");
        let tx = g
            .fatal_errors_tx
            .take()
            .context("fatal_errors_tx already taken")?;
        let res = anyhow::anyhow!("fatal error: {:?}", e);
        if tx.send(e).is_err() {
            warn!(id=self.shared.id, info_hash=?self.shared.info_hash, "there's nowhere to send fatal error, receiver is dead");
        }
        Err(res)
    }

    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let hns = self
            .lock_write("update_only_files")
            .get_pieces_mut()?
            .update_only_files(&self.metadata.file_infos, only_files)?;
        // With the state lock released. A dying peer holds its shard of the peer table
        // while it asks whether the torrent is finished (on_peer_died), so touching the
        // table under the state lock is the reverse order, and the two deadlock.
        if !hns.finished() {
            self.reconnect_all_not_needed_peers();
            // Those still connected.
            self.notify_new_pieces();
        }
        Ok(())
    }

    // If we have all selected pieces but not necessarily all pieces.
    pub(crate) fn is_finished(&self) -> bool {
        self.get_hns().map(|h| h.finished()).unwrap_or_default()
    }

    fn has_active_streams_unfinished_files(&self, state: &TorrentStateLocked) -> bool {
        let chunks = match state.get_chunks() {
            Ok(c) => c,
            Err(_) => return false,
        };
        self.streams
            .streamed_file_ids()
            .any(|file_id| !chunks.is_file_finished(&self.metadata.file_infos[file_id]))
    }

    // We might have the torrent "finished" i.e. no selected files. But if someone is streaming files despite
    // them being selected, we aren't fully "finished".
    fn is_finished_and_no_active_streams(&self) -> bool {
        self.is_finished()
            && !self.has_active_streams_unfinished_files(
                &self.lock_read("is_finished_and_dont_need_peers"),
            )
    }

    fn on_piece_completed(&self, id: ValidPieceIndex) -> anyhow::Result<()> {
        if let Err(e) = self.files.on_piece_completed(id) {
            debug!(?id, "file storage errored in on_piece_completed(): {e:#}");
        }
        let mut g = self.lock_write("on_piece_completed");
        let locked = &mut **g;
        let pieces = locked.get_pieces_mut()?;

        // if we have all the pieces of the file, reopen it read only
        for (idx, file_info) in self
            .metadata
            .file_infos
            .iter()
            .enumerate()
            .skip_while(|(_, fi)| !fi.piece_range.contains(&id.get()))
            .take_while(|(_, fi)| fi.piece_range.contains(&id.get()))
        {
            let _remaining = pieces.update_file_have_on_piece_completed(id, idx, file_info);
        }

        self.streams
            .wake_streams_on_piece_completed(id, self.metadata.lengths());

        locked.unflushed_bitv_bytes += self.metadata.lengths().piece_length(id) as u64;
        if locked.unflushed_bitv_bytes >= FLUSH_BITV_EVERY_BYTES {
            locked.try_flush_bitv(&self.shared, true)
        }

        let chunks = locked.get_chunks()?;
        if chunks.is_finished() {
            if chunks.get_selected_pieces()[id.get_usize()] {
                locked.try_flush_bitv(&self.shared, false);
                info!(id=self.shared.id, info_hash=?self.shared.info_hash, "torrent finished downloading");
            }
            self.finished_notify.notify_waiters();

            if !self.has_active_streams_unfinished_files(locked) {
                // prevent deadlocks.
                drop(g);
                // There is not point being connected to peers that have all the torrent, when
                // we don't need anything from them, and they don't need anything from us.
                self.disconnect_all_peers_that_have_full_torrent();
            }
        }
        Ok(())
    }

    fn disconnect_all_peers_that_have_full_torrent(&self) {
        for mut pe in self.peers.states.iter_mut() {
            if let PeerState::Live(l) = pe.value().get_state()
                && l.has_full_torrent(self.lengths.total_pieces() as usize)
            {
                let prev = pe.value_mut().set_not_needed(&self.peers);
                let _ = prev
                    .take_live_no_counters()
                    .unwrap()
                    .tx
                    .send(WriterRequest::Disconnect(Ok(())));
            }
        }
    }

    pub(crate) fn reconnect_all_not_needed_peers(&self) {
        self.peers
            .states
            .iter_mut()
            .filter_map(|mut p| p.value_mut().reconnect_not_needed_peer(&self.peers))
            .map(|socket_addr| self.queue_peer(socket_addr))
            .take_while(|r| r.is_ok())
            .last();
    }

    async fn task_send_pex_to_peer(
        self: Arc<Self>,
        this_peer_addr: SocketAddr,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        // As per BEP 11 we should not send more than 50 peers at once
        // (here it also applies to fist message, should be OK as we anyhow really have more)
        const MAX_SENT_PEERS: usize = 50;
        // As per BEP 11 recommended interval is min 60 seconds
        const PEX_MESSAGE_INTERVAL: Duration = Duration::from_secs(60);

        let mut connected = Vec::with_capacity(MAX_SENT_PEERS);
        let mut dropped = Vec::with_capacity(MAX_SENT_PEERS);
        let mut peer_view_of_live_peers = HashSet::new();

        // Wait 10 seconds before sending the first message to assure that peer will stay with us
        tokio::time::sleep(Duration::from_secs(10)).await;

        let mut interval = tokio::time::interval(PEX_MESSAGE_INTERVAL);

        loop {
            interval.tick().await;

            // This task should die with the cancellation token, but check defensively just in case.
            if tx.is_closed() {
                return Ok(());
            }

            {
                let live_peers = self.peers.live_outgoing_peers.read();
                connected.clear();
                dropped.clear();

                connected.extend(
                    live_peers
                        .difference(&peer_view_of_live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
                dropped.extend(
                    peer_view_of_live_peers
                        .difference(&live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
            }

            trace!(connected_len = connected.len(), dropped_len = dropped.len());

            let peer_ip_non_local = match this_peer_addr.ip() {
                IpAddr::V4(a) => !a.is_loopback() && !a.is_private(),
                IpAddr::V6(a) => !a.is_loopback() && !a.is_unique_local(),
            };

            let other_ip_is_local = |addr: &IpAddr| match addr {
                IpAddr::V4(a) => a.is_loopback() || a.is_private(),
                IpAddr::V6(a) => {
                    a.is_loopback() || a.is_unicast_link_local() || a.is_unique_local()
                }
            };

            let filter = |addr: &SocketAddr| !(peer_ip_non_local && other_ip_is_local(&addr.ip()));

            // BEP 11 - Dont send closed if they are now in live
            // it's assured by mutual exclusion of two  above sets  if in sent_peers_live, it cannot be in addrs_live_to_sent,
            // and addrs_closed_to_sent are only filtered addresses from sent_peers_live

            if !connected.is_empty() || !dropped.is_empty() {
                let pex_msg = extended::ut_pex::UtPex::from_addrs(
                    connected.iter().copied(),
                    dropped.iter().copied(),
                );
                if tx.send(WriterRequest::UtPex(pex_msg)).is_err() {
                    return Ok(()); // Peer disconnected
                }

                for addr in &dropped {
                    peer_view_of_live_peers.remove(addr);
                }
                peer_view_of_live_peers.extend(connected.iter().filter(|a| filter(a)).copied());
            }
        }
    }
}

const DEFAULT_PEER_REQUEST_WINDOW: usize = 128;

// A look for a piece walks all queued ones under the torrent's write lock: what a peer says it has
// starts one at most this often.
const HAS_MORE_EVERY: Duration = Duration::from_millis(200);

struct PeerFlowControl {
    i_am_choked: bool,
    request_window: usize,
}

impl PeerFlowControl {
    fn new(max_request_window: usize) -> Self {
        Self {
            i_am_choked: true,
            request_window: max_request_window,
        }
    }
}

// All peer state that would never be used by other actors should pe put here.
// This state tracks a live peer.
struct PeerHandler {
    state: Arc<TorrentStateLive>,
    counters: Arc<AtomicPeerCounters>,
    // Semantically, we don't need a lock here, as this is only requested from
    // one future (requester + manage_peer).
    //
    // However as PeerConnectionHandler takes &self everywhere, we need shared mutability.
    // RefCell would do, but tokio is unhappy when we use it.
    flow_control: Mutex<PeerFlowControl>,

    // This is used to unpause chunk requester once the bitfield
    // is received.
    on_bitfield_notify: Notify,

    addr: SocketAddr,
    incoming: bool,
    tx: PeerTx,

    first_message_received: AtomicBool,

    cancel_token: CancellationToken,

    client_name_and_version: String,

    // The peer in this process this is, if any.
    local: Option<Arc<dyn LocalPeer>>,
}

impl PeerConnectionHandler for &'_ PeerHandler {
    fn on_connected(&self, connection_time: Duration) {
        self.counters
            .outgoing_connections
            .fetch_add(1, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.counters
            .total_time_connecting_ms
            .fetch_add(connection_time.as_millis() as u64, Ordering::Relaxed);
    }

    async fn on_received_message(&self, message: Message<'_>) -> anyhow::Result<()> {
        // The first message must be "bitfield", but if it's not sent,
        // assume the bitfield is all zeroes and was sent.
        if !matches!(&message, Message::Bitfield(..))
            && !self.first_message_received.swap(true, Ordering::Relaxed)
        {
            self.on_bitfield_notify.notify_waiters();
        }

        match message {
            Message::Request(request) => {
                #[cfg(test)]
                crate::tests::test_util::upload_requested(
                    self.state.shared.peer_id,
                    request.index,
                    request.begin,
                );
                self.on_download_request(request)
                    .context("on_download_request")?;
            }
            Message::Bitfield(b) => self
                .on_bitfield(b.clone_to_owned(None))
                .context("on_bitfield")?,
            Message::Choke => self.on_i_am_choked(),
            Message::Unchoke => self.on_i_am_unchoked(),
            Message::Interested => self.on_peer_interested(),
            Message::Piece(piece) => self
                .on_received_piece(piece)
                .await
                .context("on_received_piece")?,
            Message::KeepAlive => {
                trace!("keepalive received");
            }
            Message::Have(h) => self.on_have(h),
            Message::NotInterested => {
                trace!("received \"not interested\", but we don't process it yet")
            }
            Message::Cancel(_request) => {
                #[cfg(test)]
                crate::tests::test_util::upload_cancelled(
                    self.state.shared.peer_id,
                    _request.index,
                    _request.begin,
                );
                trace!("received \"cancel\", but we don't process it yet")
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(
                metadata_piece_id,
            ))) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant ut_metadata message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.send_metadata_piece(metadata_piece_id)
                        .with_context(|| {
                            format!("error sending metadata piece {metadata_piece_id}")
                        })?;
                }
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant PEX message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.on_pex_message(pex);
                }
            }
            message => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    "received unsupported message {:?}, ignoring", message
                );
            }
        };
        Ok(())
    }

    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize> {
        let g = self.state.lock_read("serialize_bitfield_message_to_buf");
        let msg = Message::Bitfield(ByteBuf(g.get_chunks()?.get_have_pieces().as_bytes()));
        let len = msg.serialize(buf, &Default::default)?;
        trace!("sending: {:?}, length={}", &msg, len);
        Ok(len)
    }

    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()> {
        self.state.set_peer_live(self.addr, handshake, ckind);
        Ok(())
    }

    fn on_uploaded_bytes(&self, bytes: u32) {
        self.counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .stats
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
        self.state.file_ops().read_chunk(self.addr, chunk, buf)
    }

    fn on_extended_handshake(&self, hs: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
        if let Some(client_name) = hs.v.as_ref().and_then(format_peer_client_name) {
            self.state
                .peers
                .with_live_mut(self.addr, "update peer client name", |live| {
                    live.client_name = Some(client_name);
                });
        }

        if let Some(reqq) = hs.reqq.and_then(|reqq| usize::try_from(reqq).ok())
            && reqq > 0
        {
            let request_window = reqq.min(self.state.max_request_window());
            let mut flow = self.lock_flow_control("update request window");
            if flow.request_window != request_window {
                debug!(
                    reqq,
                    request_window, "updated peer request window from extended handshake"
                );
                flow.request_window = request_window;
                self.notify_request_slots_changed();
            }
        }

        if !self.state.metadata.info.info().private && hs.m.ut_pex.is_some() {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_pex_to_peer(self.addr, self.tx.clone()),
            );
        }
        // Lets update outgoing Socket address for incoming connection
        if self.incoming
            && let Some(port) = hs.port()
        {
            let peer_ip = hs.ip_addr().unwrap_or(self.addr.ip());
            let outgoing_addr = SocketAddr::new(peer_ip, port);
            self.state
                .peers
                .with_peer_mut(self.addr, "update outgoing addr", |peer| {
                    peer.outgoing_address = Some(outgoing_addr)
                });
        }

        Ok(())
    }

    fn should_send_bitfield(&self) -> bool {
        if self.state.torrent().options.disable_upload() {
            return false;
        }

        self.state.get_approx_have_bytes() > 0
    }

    fn should_transmit_have(&self, id: ValidPieceIndex) -> bool {
        if self.state.shared.options.disable_upload() {
            return false;
        }
        let have = self
            .state
            .peers
            .with_live(self.addr, |l| {
                l.bitfield.get(id.get_usize()).map(|p| *p).unwrap_or(true)
            })
            .unwrap_or(true);
        !have
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        let info_bytes = &self.state.metadata.info_bytes;
        if !info_bytes.is_empty()
            && let Ok(len) = info_bytes.len().try_into()
        {
            handshake.metadata_size = Some(len);
        }

        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

impl PeerHandler {
    fn on_peer_died(self, error: Option<crate::Error>) -> crate::Result<()> {
        let peers = &self.state.peers;
        let handle = self.addr;

        // Release all pieces owned by this peer (fixes the bug where pieces could be in both
        // queue_pieces AND inflight_pieces after peer death). Whatever its state is by now: it may
        // have been disconnected as not needed, and even queued again, with a piece on its way.
        let released = self
            .state
            .lock_write("release_pieces_of_dead_peer")
            .get_pieces_mut()
            .map(|p| p.release_pieces_owned_by(handle));
        if let Ok(n @ 1..) = released {
            trace!("peer dead, released {n} in-flight pieces back to queue");
            self.state.new_pieces_notify.notify_waiters();
        }

        let mut pe = match peers.states.get_mut(&handle) {
            Some(peer) => TimedExistence::new(peer, "on_peer_died"),
            None => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr=?handle,
                    "bug: peer not found in table. Forgetting it forever"
                );
                return Ok(());
            }
        };
        let prev = pe.value_mut().take_state(peers);

        match prev {
            PeerState::Connecting(_) => {}
            PeerState::Live(live) => {
                released?;

                // Also handle any active chunk-level inflight requests.
                let mut had_inflight = false;
                for req in live.inflight_requests() {
                    had_inflight = true;
                    trace!(
                        "peer dead, marking chunk request cancelled, index={}, chunk={}",
                        req.piece_index.get(),
                        req.chunk_index
                    );
                }

                if had_inflight {
                    self.state.new_pieces_notify.notify_waiters();
                }
            }
            PeerState::NotNeeded => {
                // Restore it as std::mem::take() replaced it above.
                pe.value_mut().set_state(PeerState::NotNeeded, peers);
                return Ok(());
            }
            PeerState::Queued => {
                // Not needed, then needed again before this connection had ended.
                pe.value_mut().set_state(PeerState::Queued, peers);
                return Ok(());
            }
            s @ PeerState::Dead => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr = ?handle,
                    "bug: peer was in a wrong state {s:?}, ignoring it forever"
                );
                // Prevent deadlocks.
                drop(pe);
                self.state.peers.drop_peer(handle);
                return Ok(());
            }
        };

        let _error = match error {
            Some(e) => e,
            None => {
                trace!("peer died without errors, not re-queueing");
                pe.value_mut().set_state(PeerState::NotNeeded, peers);
                return Ok(());
            }
        };

        // Not its fault: again at the opening, which the dial waits for.
        if matches!(_error, Error::Shut)
            && !self.incoming
            && !self.state.is_finished_and_no_active_streams()
        {
            pe.value_mut().set_state(PeerState::Queued, peers);
            // Prevent deadlocks.
            drop(pe);
            return self.state.queue_peer(handle);
        }

        self.counters.errors.fetch_add(1, Ordering::Relaxed);

        if self.state.is_finished_and_no_active_streams() {
            debug!("torrent finished, not re-queueing");
            pe.value_mut().set_state(PeerState::NotNeeded, peers);
            return Ok(());
        }

        pe.value_mut().set_state(PeerState::Dead, peers);

        if self.incoming {
            // do not retry incoming peers
            debug!(
                peer = handle.to_string(),
                "incoming peer died, not re-queueing"
            );
            return Ok(());
        }

        let backoff = pe.value_mut().stats.backoff.next();

        // Prevent deadlocks.
        drop(pe);

        if let Some(dur) = backoff {
            if cfg!(feature = "_disable_reconnect_test") {
                return Ok(());
            }
            let way = self.state.shared.connector.way().clone();
            let n = way.number();
            self.state.clone().spawn(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "wait_for_peer",
                    peer = ?handle,
                    duration = format!("{dur:?}")
                ),
                format!("[{}][addr={}]wait_for_peer", self.state.shared.id, handle),
                async move {
                    trace!("waiting to reconnect again");
                    // Its failure may have been that of an adapter: a change of the way out ends the wait.
                    let _ = way.race(n, tokio::time::sleep(dur)).await;
                    trace!("finished waiting");
                    let should_requeue = self
                        .state
                        .peers
                        .with_peer_mut(handle, "dead_to_queued", |peer| {
                            match peer.get_state() {
                                PeerState::Dead => {
                                    peer.set_state(PeerState::Queued, &self.state.peers);
                                    true
                                }
                                // Peer reconnected (e.g. via incoming connection) while we were
                                // waiting. No need to queue - it's already connected or queued.
                                PeerState::Live(_)
                                | PeerState::Connecting(_)
                                | PeerState::Queued => {
                                    trace!(
                                        state = peer.get_state().name(),
                                        "peer is no longer dead, skipping requeue"
                                    );
                                    false
                                }
                                // Don't need this peer anymore.
                                PeerState::NotNeeded => false,
                            }
                        })
                        .unwrap_or(false);
                    if should_requeue {
                        self.state.queue_peer(handle)?;
                    }
                    Ok::<_, Error>(())
                },
            );
        } else {
            debug!("dropping peer, backoff exhausted");
            self.state.peers.drop_peer(handle);
        };
        Ok(())
    }

    /// Acquire a piece for this peer: try steal (10x) → reserve → steal (3x).
    ///
    /// Returns the piece index to download, or None if no pieces are available.
    /// The bool is true when the peer helps with the piece (walk its chunks backward).
    fn acquire_next_piece(&self) -> crate::Result<Option<(ValidPieceIndex, bool)>> {
        #[cfg(test)]
        self.state.looks.fetch_add(1, Ordering::Relaxed);
        if self.is_choked() {
            debug!("we are choked, can't acquire piece");
            return Ok(None);
        }

        // Read outside the locks below; at most one piece per open stream.
        let waited: Vec<ValidPieceIndex> = self
            .state
            .streams
            .iter_waited_pieces(&self.state.lengths)
            .collect();

        // The local peer is asked for its pace under no lock.
        let pace = self.local_pace();
        let peer_avg_time = self.piece_time();
        let all_here_soon = self.all_here_soon();

        // Steal info to process after releasing the peer lock
        let mut steal_info: Option<(SocketAddr, ValidPieceIndex)> = None;

        let result = self
            .state
            .peers
            .with_live_mut(self.addr, "acquire_next_piece", |live| {
                let mut g = self.state.lock_write("acquire_next_piece");

                let bf = &live.bitfield;
                // Extract references to disjoint fields
                let TorrentStateLocked {
                    pieces,
                    file_priorities,
                    ..
                } = &mut **g;
                let pieces = pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)?;
                if let Some(p) = pace {
                    let len = self.state.lengths.default_piece_length();
                    pieces.declare_whole(self.addr, p.first(len), p.each(len));
                }
                let result = pieces.acquire_piece(AcquireRequest {
                    peer: self.addr,
                    peer_avg_time,
                    priority_pieces: self.state.streams.iter_next_pieces(&self.state.lengths),
                    waited_pieces: &waited,
                    file_priorities,
                    file_infos: &self.state.metadata.file_infos,
                    peer_has_piece: |p| {
                        bf.get(p.get() as usize).map(|v| *v) == Some(true) && self.trusted_with(p)
                    },
                    can_steal: |p| {
                        self.state.per_piece_locks[p.get_usize()]
                            .try_write()
                            .is_some()
                    },
                });

                match result {
                    AcquireResult::Reserved(piece) => {
                        trace!("reserved piece {}", piece);
                        Ok(Some((piece, false)))
                    }
                    AcquireResult::Stolen { piece, from_peer } => {
                        debug!("stole piece {} from {}", piece, from_peer);
                        // Store steal info to process after releasing peer lock to avoid deadlock
                        steal_info = Some((from_peer, piece));
                        Ok(Some((piece, false)))
                    }
                    AcquireResult::Helping(piece) => {
                        debug!("helping with piece {}", piece);
                        // Its chunks would queue behind all we asked before.
                        if waited.contains(&piece)
                            && !all_here_soon
                            && pieces.comes_first(piece, self.addr)
                        {
                            for p in pieces.leave_unwaited(self.addr, &waited) {
                                live.cancel_inflight_requests_for_piece(p);
                            }
                        }
                        Ok(Some((piece, true)))
                    }
                    AcquireResult::NoneAvailable => Ok(None),
                }
            })
            .transpose()
            .map(|r| r.flatten());

        // Process steal notification outside the peer lock to avoid deadlock
        if let Some((from_peer, piece)) = steal_info {
            self.state.peers.on_steal(from_peer, self.addr, piece);
        }

        result
    }

    fn on_download_request(&self, request: Request) -> anyhow::Result<()> {
        if self.state.torrent().options.disable_upload() {
            anyhow::bail!("upload disabled, but peer requested a piece")
        }

        let piece_index = match self.state.lengths.validate_piece_index(request.index) {
            Some(p) => p,
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (piece index is invalid). Ignoring.",
                    request
                );
            }
        };

        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            request.begin,
            request.length,
        ) {
            Some(d) => d,
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (chunk data is invalid). Ignoring.",
                    request
                );
            }
        };

        if !self
            .state
            .lock_read("is_chunk_ready_to_upload")
            .get_chunks()?
            .is_chunk_ready_to_upload(&chunk_info)
        {
            anyhow::bail!(
                "got request for a chunk that is not ready to upload. chunk {:?}",
                chunk_info
            );
        }

        self.state
            .ratelimit_upload_tx
            .send((self.tx.clone(), chunk_info))?;
        Ok(())
    }

    fn on_have(&self, have: u32) {
        let first = self
            .state
            .peers
            .with_live_mut(self.addr, "on_have", |live| {
                // If bitfield wasn't allocated yet, let's do it. Some clients start empty so they never
                // send bitfields.
                let first = live.bitfield.is_empty();
                if first {
                    live.bitfield = make_piece_bitfield(&self.state.lengths);
                }
                match live.bitfield.get_mut(have as usize) {
                    Some(mut v) => *v = true,
                    None => {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "received have {} out of range",
                            have
                        );
                        return first;
                    }
                };
                trace!("updated bitfield with have={}", have);
                self.state
                    .peers
                    .update_seeder_flag(live, self.state.lengths.total_pieces() as usize);
                if live.seeder {
                    debug!("peer has full torrent");
                }
                first
            });
        // The first ends wait_for_bitfield. After that a piece we have, or none of the torrent, is nothing to look for.
        let wanted = self
            .state
            .lengths
            .validate_piece_index(have)
            .is_some_and(|p| {
                self.state
                    .lock_read("on_have")
                    .get_chunks()
                    .is_ok_and(|c| !c.is_piece_have(p))
            });
        if first == Some(true) || wanted {
            self.on_bitfield_notify.notify_waiters();
        }
    }

    fn on_bitfield(&self, bitfield: ByteBufOwned) -> anyhow::Result<()> {
        if bitfield.as_ref().len() != self.state.lengths.piece_bitfield_bytes() {
            anyhow::bail!(
                "dropping peer as its bitfield has unexpected size. Got {}, expected {}",
                bitfield.as_ref().len(),
                self.state.lengths.piece_bitfield_bytes(),
            );
        }
        let bf = BF::from_boxed_slice(bitfield.0.to_vec().into_boxed_slice());
        if let Some(true) = bf
            .get(..self.state.lengths.total_pieces() as usize)
            .map(|s| s.all())
        {
            debug!("peer has full torrent");
        }
        self.state
            .peers
            .update_bitfield(self.addr, bf, self.state.lengths.total_pieces() as usize);
        self.on_bitfield_notify.notify_waiters();
        Ok(())
    }

    async fn wait_for_any_notify(&self, notify: &Notify, check: impl Fn() -> bool) {
        loop {
            // To remove possibility of races, we first grab a token, then check
            // if we need it, and only if so, await.
            let notified = notify.notified();
            if check() {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_bitfield(&self) {
        self.wait_for_any_notify(&self.on_bitfield_notify, || {
            self.state
                .peers
                .with_live(self.addr, |live| !live.bitfield.is_empty())
                .unwrap_or_default()
        })
        .await;
    }

    async fn wait_for_request_slot(&self) {
        loop {
            let Some(notify) = self.request_slots_changed() else {
                return;
            };
            let notified = notify.notified();
            if self.can_send_request() {
                return;
            }
            notified.await;
        }
    }

    /// Between chunks of `current` (a piece of our own): if a read waits on another piece this
    /// peer has and could help with under the cap, join it as a helper. Cheap when no read waits.
    /// Its unserved requests of its own unwaited pieces are cancelled (and asked again later): the
    /// waited chunks would queue behind them at the peer.
    fn switch_to_help(&self, current: ValidPieceIndex) -> crate::Result<Option<ValidPieceIndex>> {
        if self.all_here_soon() {
            return Ok(None);
        }
        let waited: Vec<ValidPieceIndex> = self
            .state
            .streams
            .iter_waited_pieces(&self.state.lengths)
            .filter(|w| *w != current)
            .collect();
        if waited.is_empty() {
            return Ok(None);
        }
        let has: Vec<ValidPieceIndex> = self
            .state
            .peers
            .with_live(self.addr, |l| {
                waited
                    .iter()
                    .copied()
                    .filter(|w| l.bitfield.get(w.get_usize()).map(|v| *v) == Some(true))
                    .filter(|w| self.trusted_with(*w))
                    .collect()
            })
            .unwrap_or_default();
        if has.is_empty() {
            return Ok(None);
        }
        let has_it = |w: ValidPieceIndex| has.contains(&w);
        let avg = self.piece_time();
        if !self
            .state
            .lock_read("could_help")
            .get_pieces()?
            .could_help(&waited, self.addr, has_it, current, avg)
        {
            return Ok(None);
        }
        let (to, left) = {
            let mut g = self.state.lock_write("switch_to_help");
            let pieces = g.get_pieces_mut()?;
            match pieces.switch_to_help(&waited, self.addr, has_it, current, avg) {
                Some(w) => (w, pieces.leave_unwaited(self.addr, &waited)),
                None => return Ok(None),
            }
        };
        // Outside the state lock (peers first, then state).
        self.state
            .peers
            .with_live_mut(self.addr, "cancel_on_switch", |live| {
                for p in left {
                    live.cancel_inflight_requests_for_piece(p);
                }
            });
        if self.local.is_some() {
            // What it left is free for the others.
            self.state.notify_new_pieces();
        }
        Ok(Some(to))
    }

    // The job of this is to request chunks and also to keep peer alive.
    // The moment this ends, the peer is disconnected.
    async fn task_peer_chunk_requester(&self) -> crate::Result<()> {
        let handle = self.addr;
        // A waited piece to help next, chosen between chunks of a piece of our own.
        let mut switch_to: Option<ValidPieceIndex> = None;
        // Not before this does a Have or a Bitfield start a look.
        let mut has_more_from = tokio::time::Instant::now();
        self.wait_for_bitfield().await;

        let mut update_interest = {
            let mut current = false;
            move |h: &PeerHandler, new_value: bool| -> crate::Result<()> {
                if new_value != current {
                    h.tx.send(if new_value {
                        WriterRequest::Message(Message::Interested)
                    } else {
                        WriterRequest::Message(Message::NotInterested)
                    })
                    .ok()
                    .ok_or(Error::PeerTaskDead)?;
                    current = new_value;
                }
                Ok(())
            }
        };

        loop {
            // Taken before the look, so that nothing told in between is lost.
            let needed_notify = self.state.new_pieces_notify.notified();
            // If we have full torrent, we don't need to request more pieces.
            // However we might still need to seed them to the peer.
            if self.state.is_finished_and_no_active_streams() {
                update_interest(self, false)?;
                if self
                    .state
                    .peers
                    .is_peer_not_interested_and_has_full_torrent(
                        self.addr,
                        self.state.lengths.total_pieces() as usize,
                    )
                {
                    debug!("nothing left to do, neither of us is interested, disconnecting peer");
                    self.tx
                        .send(WriterRequest::Disconnect(Ok(())))
                        .ok()
                        .ok_or(Error::PeerTaskDead)?;
                    // wait until the receiver gets the message so that it doesn't finish with an error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    return Ok(());
                } else {
                    // A read that starts waiting and a new selection of files are told, a change in peer interest is not.
                    let _ = tokio::time::timeout(Duration::from_secs(5), needed_notify).await;
                    continue;
                }
            }

            update_interest(self, true)?;
            aframe!(self.wait_for_request_slot()).await;

            // Acquire a piece using the strategy: try steal (10x) → reserve → steal (3x).
            let new_piece_notify = self.state.new_pieces_notify.notified();
            // What this peer has may be the reason there is nothing: a Have or a Bitfield ends the wait too.
            let has_more_notify = self.on_bitfield_notify.notified();
            let acquired = match switch_to.take() {
                Some(w) => Some((w, true)),
                None => self.acquire_next_piece()?,
            };
            let (next, helping) = match acquired {
                Some(next) => next,
                None => {
                    debug!("no pieces to request");
                    // While a read waits, ask again soon: a walking slot of the waited piece
                    // frees once its walker is idle past HELPER_IDLE, which nothing announces.
                    let retry = if self
                        .state
                        .streams
                        .iter_waited_pieces(&self.state.lengths)
                        .next()
                        .is_some()
                    {
                        Duration::from_secs(1)
                    } else {
                        // Half of default rw timeout not to race with it.
                        Duration::from_secs(5)
                    };
                    // One that comes too soon waits for its time, and the look then sees all told by then.
                    let has_more = async {
                        has_more_notify.await;
                        tokio::time::sleep_until(has_more_from).await;
                        has_more_from = tokio::time::Instant::now() + HAS_MORE_EVERY;
                    };
                    let told = async {
                        tokio::select! {
                            _ = new_piece_notify => {}
                            _ = has_more => {}
                        }
                    };
                    match aframe!(tokio::time::timeout(retry, told)).await {
                        Ok(()) => debug!("woken up, new pieces might be available"),
                        Err(_) => debug!("woken up by sleep timer"),
                    }
                    continue;
                }
            };

            // Which way: see walk_index. Each chunk is asked for only if nobody asked yet
            // (request_chunk). A piece that had helpers gets a second pass (endgame) for chunks
            // asked by others and still missing.
            let chunks: Vec<ChunkInfo> = self.state.lengths.iter_chunk_infos(next).collect();
            let helper = if helping {
                let g = self.state.lock_read("helper_number");
                Some(g.get_pieces()?.helper_number(next, handle))
            } else {
                None
            };
            'piece: for endgame in [false, true] {
                let n = chunks.len();
                for k in 0..n {
                    let chunk = chunks[walk_index(n, k, helper)];
                    // A read waits on another piece this peer could help with: switch to it now
                    // (what was asked of this piece is still coming), and walk this one later.
                    if !helping && let Some(w) = self.switch_to_help(next)? {
                        switch_to = Some(w);
                        break 'piece;
                    }
                    // A reader may leave (seek) while we walk: looked up for each chunk.
                    let is_waited = || {
                        endgame
                            && self
                                .state
                                .streams
                                .iter_waited_pieces(&self.state.lengths)
                                .any(|w| w == next)
                    };
                    let waited = is_waited();
                    // Cheap look before waiting for a slot and spending rate limit.
                    match self.state.lock_read("peek_chunk").get_pieces()?.peek_chunk(
                        next,
                        chunk.chunk_index,
                        handle,
                        endgame,
                        waited,
                    ) {
                        WantChunk::Request => {}
                        WantChunk::Skip => continue,
                        WantChunk::Stop => break 'piece,
                    }

                    let request = Request {
                        index: next.get(),
                        begin: chunk.offset,
                        length: chunk.size,
                    };

                    if self.local.is_some()
                        && !helping
                        && let Some(w) = aframe!(self.wait_for_slot_or_reader(next)).await?
                    {
                        switch_to = Some(w);
                        break 'piece;
                    }
                    aframe!(self.wait_for_request_slot()).await;

                    self.state
                        .ratelimits
                        .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                        .await?;

                    if let Some(session) = self.state.torrent().session.upgrade() {
                        session
                            .ratelimits
                            .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                            .await?;
                    }

                    aframe!(self.wait_for_request_slot()).await;

                    // The piece may have been stolen, completed or released while we waited
                    // for a slot; the chunk may be written or asked for by another helper.
                    //
                    // No await between request_chunk (the ask is recorded) and
                    // add_inflight_request, and both stay in this future, which shares one task
                    // with the reader: a Choke handled in between would forget the ask, then the
                    // request would enter our queue though the remote drops it, and nobody would
                    // ever ask the chunk again.
                    let waited = is_waited();
                    let want = self
                        .state
                        .lock_write("request_chunk")
                        .get_pieces_mut()?
                        .request_chunk(next, chunk.chunk_index, handle, endgame, waited);
                    match want {
                        WantChunk::Request => {}
                        WantChunk::Skip => continue,
                        WantChunk::Stop => break 'piece,
                    }

                    match self
                        .state
                        .peers
                        .with_live_mut(handle, "add chunk request", |live| {
                            live.add_inflight_request(chunk)
                        }) {
                        Some(true) => {}
                        // Our own queue refused it: the request is still outstanding with this
                        // peer (requests a choke dropped are cleared on choke), so the ask stays
                        // recorded as ours. Un-recording it made a stalled peer re-ask its own
                        // outstanding requests again and again.
                        Some(false) if endgame => continue,
                        Some(false) => {
                            // This request was already in-flight for this peer for this chunk.
                            // This might happen in theory, but not very likely.
                            //
                            // Example:
                            // someone stole a piece from us, and then died, the piece became "needed" again, and we reserved it
                            // all before the piece request was processed by us.
                            warn!(
                                id = self.state.shared.id,
                                info_hash = ?self.state.shared.info_hash,
                                addr = ?self.addr,
                                "we already requested {:?} previously",
                                chunk
                            );
                            continue;
                        }
                        // peer died
                        None => return Ok(()),
                    };

                    if self
                        .tx
                        .send(WriterRequest::Message(Message::Request(request)))
                        .is_err()
                    {
                        return Ok(());
                    }
                }
            }
            // A helper's walk ended: it no longer counts against the cap (no-op for the owner).
            self.state
                .lock_write("walk_ended")
                .get_pieces_mut()?
                .walk_ended(next, handle);
        }
    }

    fn on_i_am_choked(&self) {
        self.lock_flow_control("i_am_choked = true").i_am_choked = true;
        // The remote dropped our requests: forget them, so they are asked again.
        self.state
            .peers
            .with_live_mut(self.addr, "forget_requests_on_choke", |live| {
                live.forget_inflight_requests_on_choke()
            });
        // Its asked chunks are re-askable at once; a choking helper walks nothing now.
        let left = self
            .state
            .lock_write("on_choked")
            .get_pieces_mut()
            .map(|p| p.on_choked(self.addr))
            .unwrap_or(0);
        if left > 0 {
            self.state.new_pieces_notify.notify_waiters();
        }
        self.notify_request_slots_changed();
    }

    fn on_peer_interested(&self) {
        trace!("peer is interested");
        self.state.peers.mark_peer_interested(self.addr, true);
    }

    fn on_i_am_unchoked(&self) {
        trace!("we are unchoked");
        self.lock_flow_control("i_am_choked = false").i_am_choked = false;
        self.notify_request_slots_changed();
    }

    async fn on_received_piece(&self, piece: Piece<ByteBuf<'_>>) -> anyhow::Result<()> {
        let piece_index = self
            .state
            .lengths
            .validate_piece_index(piece.index)
            .with_context(|| format!("peer sent an invalid piece {}", piece.index))?;
        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            piece.begin,
            piece.len().try_into().context("bug")?,
        ) {
            Some(i) => i,
            None => {
                anyhow::bail!("peer sent us an invalid piece {:?}", piece,);
            }
        };

        // Peer chunk/byte counters.
        self.counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.counters.fetched_chunks.fetch_add(1, Ordering::Relaxed);

        let should_process = self
            .state
            .peers
            .with_live_mut(self.addr, "inflight_requests.remove", |h| {
                match h.remove_inflight_request(&chunk_info) {
                    RemoveInflightRequestResult::Expected => Ok(true),
                    RemoveInflightRequestResult::LateCanceled => {
                        trace!(?piece, "peer sent us a chunk we did not ask for");
                        Ok(false)
                    }
                    RemoveInflightRequestResult::Unexpected => anyhow::bail!(
                        "peer sent us a piece we did not ask. Inflight requests: {:?}. Got: {:?}",
                        h.inflight_requests_debug(),
                        piece,
                    ),
                }
            })
            .context("peer not found")??;

        if !should_process {
            return Ok(());
        }

        // This one is used to calculate download speed.
        self.state
            .stats
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);

        fn write_to_disk(
            state: &TorrentStateLive,
            addr: PeerHandle,
            counters: &AtomicPeerCounters,
            piece: &Piece<ByteBuf<'_>>,
            chunk_info: &ChunkInfo,
        ) -> anyhow::Result<()> {
            let index = piece.index;

            // If someone stole the piece by now, ignore it.
            // However if they didn't, don't let them steal it while we are writing.
            // So that by the time we are done writing AND if it was the last piece,
            // we can actually checksum etc.
            // Otherwise it might get into some weird state.
            // Ours to write: in flight with us as owner or contributor, and neither have nor
            // being hashed (a re-selection may have queued and handed out a piece meanwhile).
            let ours = |g: &TorrentStateLocked| -> crate::Result<bool> {
                let pieces = g.get_pieces()?;
                let p = chunk_info.piece_index;
                if pieces.chunks().is_piece_have(p) || pieces.is_hashing(p) {
                    debug!("piece {} is have or being hashed, ignoring", p);
                    return Ok(false);
                }
                Ok(match pieces.get_inflight(p) {
                    Some(inflight) if inflight.is_contributor(addr) => true,
                    Some(inflight) => {
                        debug!(
                            "in-flight piece {} was stolen by {}, ignoring",
                            p, inflight.peer
                        );
                        false
                    }
                    None => {
                        debug!(
                            "in-flight piece {} not found. it was probably completed by someone else",
                            p
                        );
                        false
                    }
                })
            };
            let piece_lock = state.per_piece_locks.get(piece.index as usize);
            // The per-piece read lock is never waited for under the state lock: a completer may
            // be queued for the write lock (to hash), and a reader queued behind it while holding
            // the state lock would block every state writer, among them a helper that holds the
            // piece read lock and wants the state write lock: a three-way deadlock. So try_read
            // under the state lock; if that fails, wait for the piece lock alone, then check again.
            let ppl_guard = {
                let g = state.lock_read("check_steal");
                if !ours(&g)? {
                    return Ok(());
                }
                piece_lock.map(|l| l.try_read())
            };
            let ppl_guard = match ppl_guard {
                Some(None) => {
                    let guard = piece_lock.map(|l| l.read());
                    if !ours(&state.lock_read("check_steal_again"))? {
                        return Ok(());
                    }
                    guard
                }
                Some(Some(guard)) => Some(guard),
                None => None,
            };

            // While we hold per piece lock, noone can steal it.
            // So we can proceed writing knowing that the piece is ours now and will still be by the time
            // the write is finished.
            //

            if !cfg!(feature = "_disable_disk_write_net_benchmark") {
                match state.file_ops().write_chunk(addr, piece, chunk_info) {
                    Ok(()) => {}
                    Err(e) => {
                        error!(
                            id = state.shared.id,
                            info_hash = ?state.shared.info_hash,
                            "FATAL: error writing chunk to disk: {e:#}"
                        );
                        return state.on_fatal_error(e);
                    }
                };
            }

            let full_piece_download_time = {
                let mut g = state.lock_write("mark_chunk_downloaded");
                // The piece lock keeps it from being stolen, not from being reserved again if its
                // file was deselected and selected meanwhile: then the new owner is to blame for
                // every chunk, and this one is not its.
                if !ours(&g)? {
                    return Ok(());
                }
                let pieces = g.get_pieces_mut()?;
                let first = !pieces
                    .chunks()
                    .is_chunk_downloaded(chunk_info.piece_index, chunk_info.chunk_index);
                let chunk_marking_result = pieces.mark_chunk_downloaded(piece, addr);
                if first && chunk_marking_result.is_some() {
                    for c in [&counters.accepted_bytes, &state.stats.accepted_bytes] {
                        c.fetch_add(piece.len() as u64, Ordering::Relaxed);
                    }
                }
                trace!(?piece, chunk_marking_result=?chunk_marking_result);

                match chunk_marking_result {
                    Some(ChunkMarkingResult::Completed) => {
                        trace!("piece={} done, will write and checksum", piece.index);
                        // Remove from inflight to prevent others from stealing it during hash check.
                        g.get_pieces_mut()?.take_inflight(chunk_info.piece_index)
                    }
                    Some(ChunkMarkingResult::PreviouslyCompleted) => {
                        // TODO: we might need to send cancellations here.
                        debug!("piece={} was done by someone else, ignoring", piece.index);
                        return Ok(());
                    }
                    Some(ChunkMarkingResult::NotCompleted) => {
                        // Progress on a helped piece lets its finished walkers in again (a walk
                        // takes over only a share of stale chunks): wake the idle requesters.
                        if g.get_pieces()?
                            .get_inflight(chunk_info.piece_index)
                            .is_some_and(|i| i.shared)
                        {
                            state.new_pieces_notify.notify_waiters();
                        }
                        None
                    }
                    None => {
                        anyhow::bail!(
                            "bogus data received: {:?}, cannot map this to a chunk, dropping peer",
                            piece
                        );
                    }
                }
            };

            // We don't care about per piece lock anymore, as it's removed from inflight pieces.
            // It shouldn't impact perf anyway, but dropping just in case.
            drop(ppl_guard);

            let taken = match full_piece_download_time {
                Some(t) => t,
                None => return Ok(()),
            };

            // From here the piece is in `hashing`: every exit without a verdict (an error below)
            // gives it back, queued again, so no reader waits on a piece nobody fetches.
            struct Verdict<'a> {
                state: &'a TorrentStateLive,
                piece: ValidPieceIndex,
                given: bool,
            }
            impl Drop for Verdict<'_> {
                fn drop(&mut self) {
                    if self.given {
                        return;
                    }
                    if let Ok(p) = self.state.lock_write("abort_hashing").get_pieces_mut() {
                        p.abort_hashing(self.piece);
                    }
                    self.state.new_pieces_notify.notify_waiters();
                }
            }
            let mut verdict = Verdict {
                state,
                piece: chunk_info.piece_index,
                given: false,
            };
            let full_piece_download_time = taken.elapsed;

            // Nobody's requests for this piece are needed any more, the completer's own leftovers
            // (endgame duplicates) included.
            state
                .peers
                .cancel_piece_requests(&taken.contributors, chunk_info.piece_index);

            // A helper may still be writing a chunk of this piece (it passed the in-flight check
            // before take_inflight): wait for every such write to end before hashing. New writers
            // see the piece is not in flight and drop their chunk.
            let checked =
                under_piece_write_lock(state.per_piece_locks.get(piece.index as usize), || {
                    state
                        .file_ops()
                        .check_piece(chunk_info.piece_index)
                        .with_context(|| format!("error checking piece={index}"))
                })?;

            // Before it can be handed out again.
            if !checked {
                let slot = &state.shared.local_peer;
                match (taken.from_whole, taken.shared) {
                    (true, shared) => slot.failed(chunk_info.piece_index, !shared),
                    (false, false) => slot.failed_without(chunk_info.piece_index),
                    (false, true) => {}
                }
            }

            match checked {
                true => {
                    {
                        let mut g = state.lock_write("mark_piece_downloaded");
                        let pieces = g.get_pieces_mut()?;
                        pieces.mark_piece_hash_ok(chunk_info.piece_index);
                        if taken.from_whole && !taken.shared && pieces.proved(addr) {
                            state.new_pieces_notify.notify_waiters();
                        }
                    }
                    verdict.given = true;

                    // Global piece counters.
                    let piece_len = state.lengths.piece_length(chunk_info.piece_index) as u64;
                    state
                        .stats
                        .downloaded_and_checked_bytes
                        // This counter is used to compute "is_finished", so using
                        // stronger ordering.
                        .fetch_add(piece_len, Ordering::Release);
                    state
                        .stats
                        .downloaded_and_checked_pieces
                        // This counter is used to compute "is_finished", so using
                        // stronger ordering.
                        .fetch_add(1, Ordering::Release);
                    state
                        .stats
                        .have_bytes
                        .fetch_add(piece_len, Ordering::Relaxed);
                    #[allow(clippy::cast_possible_truncation)]
                    state.stats.total_piece_download_ms.fetch_add(
                        full_piece_download_time.as_millis() as u64,
                        Ordering::Relaxed,
                    );

                    if let Some((who, t)) = piece_time_credit(&taken) {
                        state
                            .peers
                            .with_peer(who, |p| p.stats.counters.on_piece_completed(piece_len, t));
                    }
                    state.peers.reset_peer_backoff(addr);

                    trace!(piece = index, "successfully downloaded and verified");

                    state.on_piece_completed(chunk_info.piece_index)?;

                    state.transmit_haves(chunk_info.piece_index);
                }
                false if taken.shared => {
                    // More than one peer wrote it: nobody to blame. Requeue it, single-source.
                    warn!(
                        id = state.shared.id,
                        info_hash = ?state.shared.info_hash,
                        "checksum for shared piece={} did not validate, fetching it from one peer", index
                    );
                    state
                        .lock_write("mark_piece_broken")
                        .get_pieces_mut()?
                        .mark_shared_piece_hash_failed(chunk_info.piece_index);
                    verdict.given = true;
                    state.new_pieces_notify.notify_waiters();
                }
                false => {
                    warn!(
                        id = state.shared.id,
                        info_hash = ?state.shared.info_hash,
                        ?addr,
                        "checksum for piece={} did not validate. disconnecting peer.", index
                    );
                    state
                        .lock_write("mark_piece_broken")
                        .get_pieces_mut()?
                        .mark_piece_hash_failed(chunk_info.piece_index);
                    verdict.given = true;
                    state.new_pieces_notify.notify_waiters();
                    anyhow::bail!("i am probably a bogus peer. dying.")
                }
            };
            Ok(())
        }

        // From here, not from the write: it may wait for others' writes first.
        let writing = self.state.writes.begin(self.addr);
        let r = self
            .state
            .shared
            .spawner
            .block_in_place_with_semaphore(|| {
                write_to_disk(&self.state, self.addr, &self.counters, &piece, &chunk_info)
            })
            .await
            .with_context(|| format!("error processing received chunk {chunk_info:?}"));
        if let Some(d) = writing.slow()
            && let Ok(pieces) = self.state.lock_write("written_slowly").get_pieces_mut()
        {
            pieces.written_slowly(self.addr, d);
        }
        r
    }

    fn send_metadata_piece(&self, piece_id: u32) -> anyhow::Result<()> {
        let data = &self.state.metadata.info_bytes;
        let metadata_size = data.len();
        if metadata_size == 0 {
            anyhow::bail!("peer requested for info metadata but we don't have it")
        }
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;

        if piece_id as usize >= total_pieces {
            bail!("piece out of bounds")
        }

        let offset = piece_id * CHUNK_SIZE;
        let end = (offset + CHUNK_SIZE).min(data.len().try_into()?);
        let total_size: u32 = data
            .len()
            .try_into()
            .context("can't send metadata: len doesn't fit into u32")?;
        let data = data.slice(offset as usize..end as usize);

        self.tx
            .send(WriterRequest::UtMetadata(UtMetadata::Data(
                UtMetadataData::from_bytes(piece_id, total_size, data.into()),
            )))
            .context("error sending UtMetadata: channel closed")?;
        Ok(())
    }

    fn on_pex_message(&self, msg: UtPex<ByteBuf<'_>>) {
        msg.dropped_peers()
            .chain(msg.added_peers())
            .for_each(|peer| {
                self.state
                    .add_peer_if_not_seen(peer.addr)
                    .map_err(|error| {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            ?peer,
                            "failed to add peer: {error:#}"
                        );
                        error
                    })
                    .ok();
            });
    }

    /// A local peer's slots come free a whole piece at a time: wait for one, or for a read that
    /// starts waiting on a piece it could help with (then that piece).
    async fn wait_for_slot_or_reader(
        &self,
        current: ValidPieceIndex,
    ) -> crate::Result<Option<ValidPieceIndex>> {
        loop {
            let reader = self.state.new_pieces_notify.notified();
            if let Some(w) = self.switch_to_help(current)? {
                return Ok(Some(w));
            }
            tokio::select! {
                _ = self.wait_for_request_slot() => return Ok(None),
                _ = reader => {}
                // Its owner may become slow, or be known to be, later.
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    /// A fast local peer has all it was asked in a moment: cancelling would throw that away, its
    /// blocks being in the pipe already. It helps when it is done.
    fn all_here_soon(&self) -> bool {
        self.local_pace().is_some_and(|p| {
            p.all_under_way(self.state.lengths.default_piece_length()) < Duration::from_secs(1)
        })
    }

    /// Not a local peer that may have a bad copy of the piece.
    fn trusted_with(&self, piece: ValidPieceIndex) -> bool {
        self.local.is_none() || self.state.shared.local_peer.trusted_with(piece)
    }

    /// What a local peer declares.
    fn local_pace(&self) -> Option<LocalPace> {
        let p = self.local.as_ref()?;
        Some(p.pace().unwrap_or(LocalPace::UNKNOWN))
    }

    /// The peer's time for a piece: declared, else measured.
    fn piece_time(&self) -> Option<Duration> {
        match self.local_pace() {
            Some(p) => Some(p.first(self.state.lengths.default_piece_length())),
            None => self.counters.average_piece_download_time(),
        }
    }

    fn is_choked(&self) -> bool {
        self.lock_flow_control("is_choked").i_am_choked
    }

    fn requested_inflight_count(&self) -> Option<usize> {
        self.state
            .peers
            .with_live(self.addr, |live| live.requested_inflight_count())
    }

    fn can_send_request(&self) -> bool {
        let (i_am_choked, request_window) = {
            let flow = self.lock_flow_control("can_send_request");
            (flow.i_am_choked, flow.request_window)
        };

        if i_am_choked {
            return false;
        }
        let request_window = match self.local_pace() {
            Some(p) => p.request_window(
                self.state.lengths.default_piece_length(),
                self.state.lengths.default_chunks_per_piece(),
            ),
            None => request_window,
        };

        self.requested_inflight_count()
            .is_some_and(|requested| requested < request_window)
    }

    fn lock_flow_control(
        &self,
        reason: &'static str,
    ) -> TimedExistence<MutexGuard<'_, PeerFlowControl>> {
        TimedExistence::new(timeit(reason, || self.flow_control.lock()), reason)
    }

    fn request_slots_changed(&self) -> Option<Arc<Notify>> {
        self.state
            .peers
            .with_live(self.addr, |live| live.request_slots_changed())
    }

    fn notify_request_slots_changed(&self) {
        if let Some(notify) = self.request_slots_changed() {
            notify.notify_waiters();
        }
    }
}

fn format_peer_client_name(value: &ByteBuf<'_>) -> Option<String> {
    let client_name = String::from_utf8_lossy(value.as_ref()).trim().to_string();
    if client_name.is_empty() {
        return None;
    }

    Some(client_name)
}

/// Run `f` (the hash check) under the piece's write lock: a helper that passed the in-flight check
/// before the piece was taken may still be writing a chunk of it; wait for every such write.
fn under_piece_write_lock<R>(lock: Option<&RwLock<()>>, f: impl FnOnce() -> R) -> R {
    let _w = lock.map(|l| l.write());
    f()
}

/// Whose piece time a completed piece gives: its owner's. Of a shared piece the time is not one
/// peer's: the owner's pace over the whole piece counts, so a peer whose pieces are all helped
/// still has a piece time to steal with.
fn piece_time_credit(taken: &TakenPiece) -> Option<(PeerHandle, Duration)> {
    let t = if taken.shared {
        taken.owner_piece_time?
    } else {
        taken.elapsed
    };
    Some((*taken.contributors.first()?, t))
}

#[cfg(test)]
mod helper_seam_tests {
    use super::*;

    #[test]
    fn owner_walks_forward_helpers_backward_from_different_chunks() {
        let walk = |n, helper| (0..n).map(|k| walk_index(n, k, helper)).collect::<Vec<_>>();
        assert_eq!(walk(4, None), [0, 1, 2, 3]);
        assert_eq!(walk(4, Some(0)), [3, 2, 1, 0]);
        assert_eq!(walk(12, Some(1))[..3], [9, 8, 7]);
        let first: HashSet<_> = (0..6).map(|h| walk(64, Some(h))[0]).collect();
        assert_eq!(first.len(), 6);
        for n in 1..20 {
            for h in 0..20 {
                let mut all = walk(n, Some(h));
                all.sort_unstable();
                assert_eq!(all, (0..n).collect::<Vec<_>>(), "n {n}, helper {h}");
            }
        }
    }

    #[test]
    fn the_hash_check_waits_for_a_writer_of_the_piece() {
        let lock = std::sync::Arc::new(RwLock::new(()));
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = lock.read();
        let (l, r) = (lock.clone(), ran.clone());
        let t = std::thread::spawn(move || {
            under_piece_write_lock(Some(&l), || {
                r.store(true, std::sync::atomic::Ordering::SeqCst)
            })
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "hashed during a chunk write"
        );
        drop(writer);
        t.join().unwrap();
        assert!(ran.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn a_shared_piece_credits_its_owners_pace() {
        let owner: PeerHandle = "127.0.0.1:1".parse().unwrap();
        let mut taken = TakenPiece {
            elapsed: Duration::from_secs(1),
            contributors: vec![owner, "127.0.0.1:2".parse().unwrap()],
            owner_piece_time: Some(Duration::from_secs(8)),
            shared: false,
            from_whole: false,
        };
        assert_eq!(
            piece_time_credit(&taken),
            Some((owner, Duration::from_secs(1)))
        );
        taken.shared = true;
        assert_eq!(
            piece_time_credit(&taken),
            Some((owner, Duration::from_secs(8)))
        );
        taken.owner_piece_time = None;
        assert_eq!(piece_time_credit(&taken), None);
    }
}
