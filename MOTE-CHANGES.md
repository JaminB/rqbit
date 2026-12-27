# Changes on this branch

This branch (`mote-helpers`) is rqbit at upstream commit
4309d38769ef93f6ee4f01a1ab147009a197fa8f (the commit librqbit 9.1.0 was published from)
with changes to `crates/librqbit` only. It is built by the Mote bridge
(https://github.com/JaminB/mote), which pins it by commit.

## What changed

Files under `crates/librqbit/src` were modified by JaminB (2026-12):

- `piece_tracker.rs`, `chunk_tracker.rs`, `peer_connection.rs`, `lib.rs`, `torrent_state/live/mod.rs`,
  `torrent_state/live/peer/mod.rs`, `torrent_state/live/peers/mod.rs`,
  `torrent_state/streaming.rs`, `torrent_state/mod.rs`
- tests: `piece_tracker_review_tests.rs`, `piece_tracker_review2_tests.rs`,
  `piece_tracker_review3_tests.rs`, `piece_tracker_review4_tests.rs`, `tests/e2e_helpers.rs`, `tests/e2e.rs`, `tests/mod.rs`, `tests/test_util.rs`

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

Downloads with no stream waiting behave as upstream.

## Known limits

- A peer that sends bad data for a shared piece is not identified; the piece is fetched
  again from a single peer.
- With only two peers a whole file takes longer while a stream waits, from chunks fetched twice:
  16 % in one local run, 13 to 41 % in a simulation. With seven peers it stayed within 4 %.

The licence is unchanged (Apache-2.0, see `LICENSE`).
