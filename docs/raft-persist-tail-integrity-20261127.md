# Hard-state persistence tail integrity

2026-11-27 `persistStateLocked` now validates the bbolt log cursor's key
length and big-endian index, then runs the same entry semantic and checksum
validation used by ordinary reads before publishing a hard-state-only update.
Malformed JSON, valid JSON with a bad checksum, and key/index mismatches abort
the single bbolt transaction and fail the node closed; the hard state and
published tail remain unchanged.

This closes a durable integrity gap in the tail fast path. It does not change
the WAL buckets, JSON format, quorum, Sync, Apply, or confirmation boundary.
