# Changes on this branch

This branch (`mote-helpers`) is rqbit at upstream commit
4309d38769ef93f6ee4f01a1ab147009a197fa8f (the commit librqbit 9.1.0 was published from)
with changes to `crates/librqbit`, `crates/dht`, `crates/tracker_comms` and `crates/librqbit_lsd`, two dependencies in `Cargo.toml` and `Cargo.lock`, four feature names in
`crates/rqbit/Cargo.toml` and `desktop/src-tauri/Cargo.toml`, and one crate taken in, `crates/dualstack_sockets`. It is built by the Mote bridge
(https://github.com/JaminB/mote), which pins it by commit.

## What changed

Files under `crates/librqbit/src` were modified by JaminB (2026-12):

- `piece_tracker.rs`, `chunk_tracker.rs`, `peer_connection.rs`, `lib.rs`, `session.rs`,
  `stream_connect.rs`, `torrent_state/live/mod.rs`, `torrent_state/live/peer/mod.rs`,
  `torrent_state/live/peers/mod.rs`, `torrent_state/streaming.rs`, `torrent_state/mod.rs`, and the
  `stats` beside them
- new: `local_peer.rs`, `mozilla_roots.rs` (and the two dependencies it needs, `rustls` and
  `webpki-roots`, in `Cargo.toml`)
- tests: `piece_tracker_review_tests.rs`, `piece_tracker_review2_tests.rs`,
  `piece_tracker_review3_tests.rs`, `piece_tracker_review4_tests.rs`,
  `piece_tracker_whole_tests.rs`, `tests/e2e_helpers.rs`, `tests/e2e_local_peer.rs`, `tests/e2e.rs`,
  `tests/mod.rs`, `tests/test_util.rs`, `tests/not_built.rs`, `tests/proxy.rs`, `tests/way_out.rs`, `tests/certs/`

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
- A new stream is noted before the peers that were let go are called back. The other way round, with
  upload off and nothing selected missing, a peer could be let go again in between, and a read waited
  for what only that peer has until another stream opened.
- A peer that had nothing for us is asked at once when it says it has more (a Have or a Bitfield), and one we stayed connected
  to is asked at once when a selection or a stream needs it. Upstream such a peer looks again only every 5 seconds.
  What a peer says it has starts a look at most every 200 ms, and a piece we have starts none.
- `accepted_bytes`, for a torrent and for each peer: the bytes used, without those that came twice.

- On Android only, the session's HTTP client checks certificates against Mozilla's roots
  (`webpki-roots` 1.0.12) instead of asking Android through Java, which panics where Java is not set
  up: in Termux, at any https tracker and at an http tracker that redirects to an https address.
  Certificates are checked in full. The roots are as new as the build: one added or withdrawn on the
  device is not seen. Other platforms build the same client as before.

With no stream waiting and no local peer, downloads behave as upstream, but for those shorter waits.

## The socket crate

`crates/dualstack_sockets` is `librqbit-dualstack-sockets` 0.7.0 by Igor Katson, as published on crates.io
(Apache-2.0, https://github.com/ikatson/librqbit-dualstack-sockets, commit
e2f221ca745c25c7790abb593ed260ce5a499fa1): `src`, `LICENSE`, `README.md`, and its `Cargo.toml` as the author wrote it.
Its own lock file, workflow and `.gitignore` are left out. It came in unchanged; what was changed since says so in its first
line: `bind_device.rs`, `connect.rs`, `error.rs`, `lib.rs`, `multicast.rs`, `socket.rs`, `traits.rs` and `Cargo.toml`, and
`adapter.rs`, `cut.rs`, `resolve.rs` and `way_out.rs` are new.

`librqbit-utp` asks crates.io for the same crate, so the workspace also names it under `[patch.crates-io]`. That does
not reach a program that takes librqbit from here: it has to patch the crate itself, from the same commit, or its lock
file shows two copies.

## A way out that can be shut

`SessionOptions::way_out` takes a `WayOut`, which its holder shuts and opens. A session made while it is shut comes up as
always, with its sockets bound, and sends nothing until it is opened: no peer is dialled, directly or through the
proxy, no tracker, DHT node or local group is asked, and no name is looked up.

- Shut is a wait, not a failure: no back-off grows, no DHT node counts as bad, nothing is a warning. At each opening
  the bootstrap, the announces and the peers begin anew, also a peer that waits after a failed dial.
- What is under way when it is shut is dropped: a dial, a tracker's answer, a DHT query, and every connection to a peer,
  dialled or accepted, directly or through the proxy. So it is at every change, also from open to open. A dialled peer is dialled
  anew at the opening, at once and without a failure counted.
- This happens within moments: the system may send until then what it holds, under a tie only by its adapter.
- What the system has not sent yet of such a connection is thrown away. Closing it sends one last packet (RST) after the shut, and a name being looked up as the way is shut may still be asked for some seconds.
- A connection that had ended before the shut may still send what the system had taken for it.
- No connection to a tracker is kept after its answer.
- The way out also has a tie, `Tie`: any adapter, a certain one, or one not known yet. Each socket remembers the tie it was
  made with and sends nothing while the way out has another one. For the DHT, the UDP trackers and uTP a new socket is made at
  each new tie, and what they were about to receive comes by that one; at the same port if one was asked for and it is free, tried
  a second time once the old socket is let go. uTP's options, no fragments and a larger buffer, are set on each. The proxy is not
  asked under a tie to an adapter: `proxy_url` under such a tie finds no peer and says nothing.
- For HTTP there is a client for each tie. Held to an adapter it is bound to the adapter's address and, but on Windows, tied to
  the adapter; it reads no proxy from the environment. Without such a tie it reads one, as before. An HTTP connection is not checked for another
  address as a peer's is, so `aside` does not count it. On Windows it is held by its address only.
- Held to an adapter, on Windows, macOS and Linux, a socket is an IPv4 socket bound to the adapter's address and tied to the
  adapter itself (`IP_UNICAST_IF`, `IP_BOUND_IF`, `SO_BINDTODEVICE`), whatever address was asked for. IPv6 destinations are refused. The
  adapter's number is looked up by its name for each socket. A connection that turns out to have another address is closed and
  counted (`WayOut::aside`): a VPN program or a firewall can turn one round. On Linux this needs kernel 5.7 or `CAP_NET_RAW`;
  without it nothing is sent.
- **Names are held only by the caller's resolver** (`SessionOptions::resolver`): without one they are asked of the system, which
  may ask by another adapter. Nobody may offer a tie to an adapter as protection without giving a resolver.
- A socket that cannot be held to its adapter, or whose adapter is not known yet, sends nothing until the next change and is
  bound to loopback; so a listener made then is not reached from outside. `WayOut::not_held` counts those that could not be held: just
  after an adapter comes up its address may refuse a socket. Setting the tie again tries again.
- After an error the socket looks whether its adapter is still there under the same number, and if not it sends nothing until
  the next change, and is counted (`WayOut::gone`): whoever holds the way out has to read that and set the tie again with another
  `seen`: with the same one, a socket that has had no error yet is kept. A failed receive waits for the next change of the way out, or 5 seconds, and ends neither the DHT nor a loop.
- Local discovery is for the home network: under a tie to an adapter, or to one not known yet, it joins no group and sends
  nothing. Its list of adapters is read when its socket is made. So an adapter that comes up later, as a VPN's does, is not
  joined, and a session made anew reads the list anew: this socket alone does not follow the tie.
- At an opening each torrent announces to each of its trackers at once, unless that tracker answered it less than a minute
  ago: then when the minute is over. An announce without an answer is repeated at once one time; the next within the same
  minute waits for the minute too.
- A joined group is not left at a shut: the system may still tell the local router of it. Local discovery's searches and
  answers are not sent.
- `SessionOptions::resolver` looks up the names of trackers, of the DHT's bootstrap nodes and of web addresses. Without it the
  system does, as before, and that may ask by any adapter, also under a tie. The proxy's own name is always the system's to look up.
- A torrent from a web address is refused while it is shut, and so is a session with a blocklist or an allowlist from one.
- `bind_device_name` works as before, and not together with `way_out`. A session refuses it on Windows as before, though the
  socket crate can do it there now: trackers over HTTP would go by any adapter.
- A magnet added while it is shut waits for its peers without an end: its caller needs a way to give up.
- While it is shut there is no TCP listener, so the system answers no caller. (One is made for a moment in a session made shut,
  to learn the port.) At the opening it is made again at the same
  port, under the tie of then; if another program has taken the port, it is tried again every 10 seconds. The uTP socket stays and
  answers nothing. A port that the router forwards by UPnP stays so until the router forgets it.

Without `way_out` nothing is asked or waited for. Changed for this: `crates/dht`, `crates/tracker_comms`,
`crates/librqbit_lsd`, the session, the connector and the peer connection of `crates/librqbit`, and two fields in
`crates/rqbit/src/main.rs`. No longer public in the socket crate: `BindDevice::index`, `name` and `bind_sref`.

## Nothing beside the proxy

With `proxy_url` a session refuses a DHT, a listener and local service discovery as it is made, since none of them goes through
the proxy. It has no socket for UDP trackers and does not ask them. (`rqbit --socks-url` and the desktop app therefore need
those switched off too.) The login in the address is percent-decoded. Names of
trackers are looked up at the proxy, with `socks5://` as with `socks5h://`. No error or log of the engine names the address;
the debug log of `reqwest` names it, never the login.

## Features that can be left out

Four parts of `crates/librqbit` are now behind features. All four are in `default`, so a build with
the default features has what it had.

| feature | what it holds | refused without it |
|---|---|---|
| `file-regex` | choosing files by a regular expression | `only_files_regex` |
| `utp` | uTP, `librqbit-utp` | a listener mode with uTP |
| `upnp` | port forwarding by UPnP, `librqbit-upnp` | `enable_upnp_port_forwarding` |
| `blocklist` | the lists of addresses to block or to allow | `blocklist_url`, `allowlist_url` |

- An option whose feature is not in the build is refused with an error that names both. It is never
  passed over: a blocklist ignored in silence would let in whom it names.
- Without `utp` its types cannot be made, so `utp_opts` can only be `None`. No public field is gone.
- `http-api` brings the crate `regex` in by itself, for `CORS_ALLOW_REGEXP`.
- The example `simulate_traffic` needs `utp`.
- Who builds with `default-features = false` has to name the features they use, or a program that sets one of
  these options does not start. In this repository that is `crates/rqbit` and `desktop/src-tauri`, through
  the workspace: both name all four, so they have what they had.
- `only_files_regex` is refused as the torrent is added, before a magnet is resolved.
- `.github/workflows/mote.yml` tests this branch on Windows, macOS and Linux, with the default features and with
  all four off, as the Mote bridge builds it. Each one off alone was checked by hand.
- TCP, DHT, trackers, the SOCKS proxy and the local peer do not depend on any of the four.

New files: `utp.rs`, `ip_ranges_off.rs`, `tests/not_built.rs`. Changed for this: `Cargo.toml` (also of
`crates/rqbit` and `desktop/src-tauri`),
`error.rs`, `lib.rs`, `listen.rs`, `session.rs`, `stream_connect.rs`, `vectored_traits.rs`,
`tests/e2e.rs`, `tests/mod.rs`.

What each saves in the Mote bridge's Windows release build, left out alone (2026-12-28; bytes, source paths not
shortened): `file-regex` 939,008, `utp` 125,952, `upnp` 124,416, `blocklist` 23,552. All four: 1,218,048 of
6,879,744. `regex-automata` stays in the bridge's lock file, through `librqbit-lsd` and `bstr`.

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
- Peers are let go in two steps: a look whether a stream needs them, then the letting go. A stream opened just in
  between (as the last selected piece completes or, with upload off, a queued peer is looked at) may miss them until another opens.
- A free piece a stream waits for does not interrupt a peer: it comes after the piece that peer is on
  and up to 128 chunks (2 MiB) already asked of it. With one slow peer that is felt. The same upstream.
- `test_e2e_download_utp` and `test_e2e_download_tcp` may fail on a slow disk, when tasks are still
  alive after the 15 s they get to end. Alternating with the code before the local peer, on a disk
  that blocked for up to a minute: uTP failed 3 of 8 with it and 3 of 8 without, TCP 1 of 3 and 2 of 3.
  Beside builds on 2026-12-28, by other time limits too: one or both failed in 5 of 8 rounds with the features and
  the Android roots and in 5 of 8 before both; uTP alone in 3 of 10 with the roots and in 2 of 10 before.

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
| T18: 12 peers of 256 KiB/s, local peer 64 KiB/s, film 16 MiB | 5 rounds | longest wait, median 0.41 s against 0.36 s (worst 1.07 against 0.97 s); it brings nothing |
| T6: 4 peers of 256 KiB/s, local peer 5 MiB/s that has every second 2 MiB, film 16 MiB | 5 rounds | longest wait, median 0.98 s against 1.03 s; whole film 9.55 s against 17.49 s |

T18 and T6 had missed their bound for the longest wait three times each before that: 0.82, 1.22 and
1.66 s against 0.30, 0.29 and 0.60 s (T18, allowed 0.5 s more), 1.04, 1.03 and 1.06 s against 0.77,
0.64 and 0.91 s (T6, allowed as long as without it). Each was one pair of plays, always the one
without the local peer first. The way of judging was changed after that, not the bounds and not the
code: `table` now plays rounds of three, without it, with it and without it again, each round in
another order, and compares medians. The reason: two plays without a local peer differ by as much as
the misses did. In ten rounds of T18 the medians were 0.38, 0.33 and 0.26 s, and waits over 0.5 s came in
3, 2 and 2 of 10 plays; five of these rounds were added after the first five were seen, and only the
first five were rotated. In five of T6 the medians were 1.06, 1.05 and 0.95 s. No effect of the order
itself was found. A row can still miss by chance: T6 in about one of nine runs of 5 rounds, T18 in one
of sixteen, and T18 more often by its limit of 1.5 s for any single play, which 2 of 20 plays without a local
peer broke too.

That this way of judging catches a local peer that clings to its pieces was shown on 2026-12-29, on Linux runners of
GitHub's ([run](https://github.com/JaminB/rqbit/actions/runs/52441610733)). The local peer stops sending (T6 after a tenth of
the film, T18 from the start), 5 rounds, twice each; once with the engine as it is, once with holds that never lapse
and no help for the first 12 s:

| | the engine as it is | holds that never lapse |
|---|---|---|
| T6, longest wait in each of 10 plays | 0.61 to 1.07 s | 4.03 to 5.23 s |
| T18, first piece in each of 10 plays | 0.22 to 0.34 s | 12.3 s in 7, 0.22 to 0.26 s in 3 |

Both rows missed their bounds for it both times, T18 by the first piece and not by the longest wait. T6 always misses its share when
the local peer stops, and by the longest wait it missed once with the engine as it is too (0.96 against 0.76 s): the size tells them apart.

The other rows there, 5 rounds each: T9 missed one bound (2.31 pieces wasted in one play, allowed 2, without the
local peer up to 1.94), and T18 with a sound local peer missed by the longest wait, 1.69 against 0.55 s. So T18 was
played 50 rounds more, a number set beforehand ([run](https://github.com/JaminB/rqbit/actions/runs/52442799335)): median 0.79
against 0.64 s, mean 0.83 against 0.80 s (chance alone gives as much in 24 and 68 of 100), over 1.5 s in 8 of 50 plays
against 14 of 100. All ten medians kept their bound. The limit of 1.5 s for any single play does not hold on
these runners with or without a local peer; it is left as it is.

T1 wastes more there than the table above says: median 4.4 to 6.2 pieces in four runs of 5 rounds, against 1.1 to 2.4 without
the local peer, and in three of the four a play broke the bound of 5.2 (worst 7.56). `mote-helpers-4`, from before the sockets were
changed, does the same: 4.5 to 6.1, worst 7.88, one of three runs over ([run](https://github.com/JaminB/rqbit/actions/runs/52446143403)).
The whole film still came sooner in each run, 1.74 to 1.83 s against 2.15 to 2.24 s. Why the runners differ from the PC of the
table was not looked into. T2 to T5, T7, T8, T19 to T21 and the two other tests of the gate kept all bounds (T2 five times one round).

The whole workspace, `rqbit` and the desktop app included, was built and tested there with the default features on
Windows, macOS and Linux the same day ([run](https://github.com/JaminB/rqbit/actions/runs/52440916772)): 390, 389 and
398 tests passed, none failed; 21, 21 and 22 are ignored. On macOS three more were left out (see `mote.yml`).

A new stream, 60 starts each, before the fix: with 0, 20, 100 and 300 ordinary peers let go the local
peer was lost in 0, 2, 35 and 50 starts, of the ordinary ones about 3 % in each row. The local peer is woken while
the others are still being called back. The fix closes this; a much narrower gap is left (known limits).

Runs beside a blocked disk were to be repeated at first. That rule was dropped after the first ten
numbers were seen, because the film is in memory and those runs showed no stall.

The licence is unchanged (Apache-2.0, see `LICENSE`).
