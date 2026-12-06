# Torrent Client

BitTorrent downloading: fetching files piece by piece from a swarm of peers, verifying each piece against the torrent's hashes.

## Language

**Torrent**:
A download unit identified by its info hash, described by a .torrent file or magnet link.
_Avoid_: download, job, task

**Piece**:
A chunk of a torrent's content with the nominal piece length, except the final piece which is shorter when the content is not evenly divisible; verified by hash before it counts toward completion.
_Avoid_: block, chunk

**Verified piece**:
A piece whose on-disk bytes have passed hash check.
_Avoid_: completed piece, done piece

**Claimed piece**:
A piece index listed as done but not yet hash-checked against disk.
_Avoid_: verified piece, resumed piece

**Resume file**:
The persisted set of claimed pieces for a torrent, re-checked against disk before use.
_Avoid_: resume state, checkpoint, session state

**Swarm**:
The live set of peers known for one torrent.
_Avoid_: peer list, network

**Discovery**:
Finding swarm peers via trackers and DHT.
_Avoid_: announce (that is one tracker round, not the whole search), lookup, refill
