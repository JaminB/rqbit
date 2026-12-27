# Changes on this branch

This branch (`mote-helpers`) is rqbit at upstream commit
4309d38769ef93f6ee4f01a1ab147009a197fa8f (the commit librqbit 9.1.0 was published from)
with changes to `crates/librqbit` only. It is built by the Mote bridge
(https://github.com/JaminB/mote), which pins it by commit.

## What changed

Files under `crates/librqbit/src` were modified by JaminB (2026-12):

- `piece_tracker.rs`, `chunk_tracker.rs`, `peer_connection.rs`, `lib.rs`, `session.rs`,
  `stream_connect.rs`, `torrent_state/live/mod.rs`, `torrent_state/live/peer/mod.rs`,
  `torrent_state/live/peers/mod.rs`, `torrent_state/streaming.rs`, `torrent_state/mod.rs`, and the
  `stats` beside them
- new: `local_peer.rs`
- tests: `piece_tracker_review_tests.rs`, `piece_tracker_review2_tests.rs`,
  `piece_tracker_review3_tests.rs`, `piece_tracker_review4_tests.rs`,
  `piece_tracker_whole_tests.rs`, `tests/e2e_helpers.rs`, `tests/e2e_local_peer.rs`, `tests/e2e.rs`,
  `tests/mod.rs`, `tests/test_util.rs`

In short:

- The piece a stream's read is blocked on may be fetched by up to 6 more peers at a time
  beside the one that holds it; a silent or much slower one gives its place up. So one slow peer no longer stalls playback.
- A peer that takes a piece over from a slow one fetches all of it itself, so a failed hash check
  blames the right peer.
- A chunk is counted only if its peer still owns or helps the piece once it is on disk.
- Requests a peer dropped when it choked us are asked again.
- A piece is never handed out, queued or written again while it is being hash-checked, and a
  failed check always puts it back in the queue.
- `ManagedTorrent::inflight_holder` reports who holds a piece (read-only).
- `ManagedTorrent::set_local_peer` adds one more source of pieces that runs in this process (a
  `LocalPeer`), beside the ordinary peers. It sends whole pieces and says how long one takes it.
  - Its hold on a piece counts against ordinary peers only once it has brought a piece that passed its
    check, while it is not late by the pace it declares, and if it has the piece sooner than they
    would. Otherwise they take the piece in its turn, as if it were queued.
  - It is not asked again for a piece that failed its check with chunks of it, unless an ordinary
    peer then fails the same piece alone. After three bad pieces it brought alone it is asked for
    nothing more.
  - It is refused for a private torrent. It is in no peer count and no PEX message, and cannot be
    named from outside.
  - `TorrentStateLive::local_peer_bytes` tells what it brought.
- `accepted_bytes`, for a torrent and for each peer: the bytes used, without those that came twice.

With no stream waiting and no local peer, downloads behave as upstream.

## Known limits

- A peer that sends bad data for a shared piece is not identified; the piece is fetched
  again from a single peer.
- With only two peers a whole file takes longer while a stream waits, from chunks fetched twice:
  16 % in one local run, 13 to 41 % in a simulation. With seven peers it stayed within 4 %,
  measured with pieces of 1 MiB and more.
- If an ordinary peer takes over the first piece of a local peer that has proved nothing yet, the
  local peer is not woken: it tries another after 1 s, or after 5 s if no stream waits.
- If an ordinary peer has two connections that overlap, the end of the old one may still act on the
  state of the new one.
- When the hold of a local peer lapses because it is late, nobody is woken: an idle peer looks again
  after 1 s if a stream waits, else after 5 s.
- A free piece a stream waits for does not interrupt a peer: it comes after the piece that peer is on
  and up to 128 chunks (2 MiB) already asked of it. With one slow peer that is felt. The same upstream.
- `test_e2e_download_utp` and `test_e2e_download_tcp` may fail on a slow disk, when tasks are still
  alive after the 15 s they get to end. Alternating with the code before the local peer, on a disk
  that blocked for up to a minute: uTP failed 3 of 8 with it and 3 of 8 without, TCP 1 of 3 and 2 of 3.

## Measured (2026-12-27)

A film in memory and rate-limited peers in one process (`tests/e2e_local_peer.rs`), with the local
peer against without it:

| | runs | |
|---|---|---|
| T1: 8 peers of 1 MiB/s, local peer 5 MiB/s, film 16 MiB | 5 | median whole film 1.62 s against 2.12 s; share 26 to 27 %; at most 1.62 pieces wasted |
| T5: 4 peers of 64 KiB/s, local peer 16 KiB/s, film 8 MiB in pieces of 1 MiB | 5 pairs | whole film and first piece: median difference 0.0 s |
| T5, first piece, order rotated | 6 rounds | median 0.15 s sooner; one round 2.5 s later, one 1.1 s sooner; a control run with no local peer moved by up to 1.3 s |
| T21: 4 peers of 256 KiB/s, local peer 5 MiB/s, a tenth of it once 30 % is here | 1 pair | whole film 9.5 s against 17.9 s |
| T8: 2 peers of 512 KiB/s, a local peer that never sends anything | 3 pairs | at most 1.25 pieces wasted; first piece 0.01, 0.04 and 0.00 s later, within noise |

Runs beside a blocked disk were to be repeated at first. That rule was dropped after the first ten
numbers were seen, because the film is in memory and those runs showed no stall.

The licence is unchanged (Apache-2.0, see `LICENSE`).
