# Changelog

All notable product changes are documented here. (Agent-workflow changes live
in `.agents/skills/` and are not tracked here.)

## [Unreleased]

### Added

- `mix torrent download` accepts magnet links (routing to the swarm metadata fetch) with repeatable `--peer HOST:PORT` for static peers.
- Magnet links plus BEP-9 metadata and BEP-6 fast extension: `magnet:?xt=urn:btih:` URIs resolve through a metadata fetch (sequential ut_metadata requests, SHA-1 verified against the info hash, first success wins) that synthesizes the .torrent and hands off to the normal download; peers holding metadata serve it, the fast bit is advertised with HaveAll/HaveNone/Suggest/Reject/AllowedFast handling (unknown ids still ignored, fast messages from legacy peers close the connection), and every connection offers its canonical allowed-fast set at arm. Pure `Magnet`/`Metadata`/`FastSet` codecs; the transfer core is untouched.
- BEP-10 extension-protocol bus: peers setting the reserved extension bit get our ext handshake (`m` map, empty until an extension lands) right after the BEP-3 greeting, and their handshake merges additively (zero ids disable) into per-connection state for ffa.8/8kw to route on; unknown extension ids are ignored, never fatal. Pure `Extension` handshake codec plus `%Extended{}` wire framing; handshake round-trips against Transmission-shaped bytes in loopback tests.
- Persistent peer connections: one worker holds one peer connection across many pieces (idle between assignments with keepalive/Have polling), so torrents cost handshakes per peer instead of per piece. The pure `PieceScheduler` prefers started pieces with known-remaining blocks, then rarest-first (connected holders break rarity ties without overruling rarity), then endgame duplication; progress reports batch (first block, every fourth, or after 1s of silence) instead of per-block chatter, and the default peer cap rises from 4 to 50.

- OTP Application with Registry plus session supervisor; per-identity addressing ends the named-singleton trap.
- Network, disk, and clock effect seams (behaviours + Mox doubles); workers take impls via start opts.
- BEP-3 peer wire codec: per-message structs, length-prefixed encode/decode with error envelopes, 16 KiB cap, IPv4/IPv6 compact parsing.
- Pure peer posture state with choke/interest transitions and a bitfield-to-index-set seam.
- Trust-boundary validators: tracker announce tiers, block-size bounds, path confinement, byte-identical re-encode fidelity per fixture.
- UDP tracker announces (BEP-15 codec, transport seam, supervised interval re-announcer with tier failover and exponential backoff); dictionary-model HTTP peers.
- Supervised peer worker: unnamed one-piece GenServer (handshake, bitfield, interest, choked-until-unchoked 16 KiB block requests, hash verify, disk write) under a bounded-intensity one-for-one supervisor; replaces the named singleton client.
- Block pipeline: up to 5 outstanding 16 KiB block requests per peer, per-piece deadline that publishes missing blocks for requeue and restarts within supervisor intensity; choke drops in-flight, unchoke re-requests.
- Bounded whole-announce fan-out: all trackers queried concurrently with peers merged as answers land (deduped, minimum interval kept); resolves within the timeout even when trackers black-hole.
- HTTP announces carry event/key parameters, honor tracker re-announce intervals, and fail closed on malformed bodies — at parity with the UDP path.
- Per-torrent coordinator: pure DownloadState plans rarest-first piece allocation, in-flight tracking, and endgame over worker reports (availability, block progress, completion); one supervised subtree per torrent with a stall watchdog (restarts stuck workers, gives up past the budget) and completion reporting; endgame duplicates race and the loser sends Cancel on first completion.
- Debug-level logging with a level-tagged file log (`log/torrent_client.log`, configurable) for post-mortems: lifecycle transitions at info, announce/resume detail at debug, fallbacks at warning, failures at error.
- Webseed (BEP-19) fallback: torrents carrying `url-list` fetch missing pieces over HTTP Range requests (dir-base plus name/path, or verbatim single-file URLs; unknown schemes skipped) with SHA1 verification through the existing piece path. The coordinator treats webseeds as a last resort — peers always win — so dead swarms still make progress and partially-seeded torrents fill their gaps; a torrent with webseed URLs no longer idles as exhausted when no peers answer.
- uTP transport (BEP-29) behind the socket seam: `Coordinator`/`Session` take `:transport` (`:tcp` default, `:utp` pairing `UtpNetwork`+`UtpSocket`; `PeerWorker` takes the pair via `:network`/`:sock` or its own `:transport`); SYN handshake, retransmission with BEP timeouts, SACK fast resend, LEDBAT congestion control. Verified against Transmission 4.1.3 (full piece download, byte-identical).
- Peer wire encryption (MSE/PE): `PeerWorker` takes `:encryption` (`:plaintext` default, `:prefer_mse` with plaintext fallback on a fresh connection, `:require_mse` fail-closed), threaded from session/coordinator opts; RC4-only offer, stream positions continuous across negotiation into payload.
- Message Stream Encryption (MSE/PE) handshake codec (`TorrentClient.MSE`): DH key exchange over the 768-bit spec prime, req1/req2/req3 sync hashes, VC plus crypto negotiation, and the RC4 stream (hand-rolled — OTP's OpenSSL ships without RC4). Transport-free and opt-in; the plaintext BEP-3 path is unchanged.
- Telemetry events (`:telemetry`) on the download path: per-piece complete/fail with duration and bytes for peer and webseed fetches, watchdog stall and give-up reports. No-op without attached handlers; provides the numbers future adaptive timeouts will tune against.
- Multi-torrent session plus CLI: `mix torrent download` runs the whole pipeline (parse, layout, announce, download with resume) and many torrents run concurrently; `mix torrent` also offers parse, status, pause, resume, forget (drop from the session, keep files), and remove (prompt-first data deletion with completeness-aware defaults, `--yes`, `--dry-run`). Restarts resume from per-torrent `.resume` files without re-downloading verified pieces; addressing is exact id, unique prefix, or torrent path; the session picks its listen port at startup (explicit, config file, or free OS pick with occupied-port fallback).

### Fixed
- Resume claims are re-hashed against disk on startup: pieces whose bytes don't match their hashes drop back to needed and re-download instead of shipping a corrupt "complete".

- Crash-restarted downloads keep the pieces they already published: the coordinator reseeds its verified set from the torrent's `.resume` file instead of the stale start opts, and give-up reports carry verified/total so `Session.status/1` and `mix torrent status` show the progress that survived. In-flight block loss (kog.33) is unchanged.
- A torrent whose supervisor keeps dying no longer slips out of session control: the session monitors every subtree, restarts a crashed one from resume state, and marks it exhausted after 3 restarts — so pause/forget always stop the live subtree and a crash loop ends in a terminal entry instead of spinning silently.
- Tracker HTTP queries carry their own 5s inner timeout: one blackholed tracker fails fast instead of eating the whole announce window (the fan-out timeout stays the outer bound).
- Peer downloads adapt to the link: the block pipeline grows past 5 on fast links (cap 16, ~35% faster on 100ms-RTT loopback) and backs off instead of dying on jitter, receive timeouts derive from observed block latency, and silent peers fail fast on a 5s first-byte deadline so poison peers are skipped in ~20s instead of minutes.
- Webseed slices fetch up to 4-wide instead of one at a time: a 4-slice 512 KiB piece from archive.org drops from ~11.5s to ~5.6s (SHA1-verified both ways); per-slice base failover and first-error-wins semantics are unchanged.

- Piece-hash slicing aligned to 20-byte boundaries past the first piece (every later piece verified against the wrong hash, so multi-piece downloads stalled on endless mismatches).
- HTTP tracker URLs percent-encode binary fields byte-wise (was space-as-`+`, corrupting info-hashes containing `0x20`).

- `info_hash` covers the full as-found info dict (was a `Map.take` subset, wrong swarm identity for torrents with extra keys); proven per fixture against raw info bytes.
- Integration-test timing flake (assert_receive window too tight under load).
- Tracker-supplied peers in loopback/unspecified/link-local/multicast ranges (IPv4 and IPv6, mapped forms judged by their embedded IPv4) are dropped before dialing; dictionary-model address text parses literally (dotted quad plus full, compressed, and mapped IPv6) and never triggers DNS resolution; dictionary-model ports outside 1..65535 reject the response, and compact peers with port 0 are dropped.
- Private (`info.private=1`) torrents stay tracker-only: their info-hash is never sent to DHT nodes, and DHT-discovered peers are never dialed for them (BEP-27). Public torrents are unchanged.
- A redundant unchoke no longer discards outstanding block requests: only a real choke-to-unchoke transition re-arms the pipeline, so duplicate requests (and their stale answers landing on the next piece) stop happening on persistent connections.
