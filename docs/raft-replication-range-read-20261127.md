# Raft replication durable range read (2026-11-27)

The weighted leader previously opened one bbolt read transaction for each
already durable entry while assembling an Append request. `replicatePeer` now
reads the contiguous durable part of one request with `entriesRangeLocked` in a
single read transaction. Every entry still passes the existing raw/cache,
JSON, index, and checksum validation before it is put on the request.

The helper stops at the existing byte and entry limits, admits the first
oversized entry as before, and leaves the pending proposal group on its
original complete-range path. A missing or malformed entry fails the node
closed. Append wire fields, quorum acknowledgement, Sync, Apply, and WAL
format are unchanged. This is a local read-transaction reduction; no formal
throughput claim is made.
