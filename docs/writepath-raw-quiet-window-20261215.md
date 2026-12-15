# Raw foreground quiet window (2026-12-15)

The current GPU `/cpfs` path uses `compression.codec = raw`, but raw mode still
persists each sealed chunk in the local writeback cache and asynchronously
uploads it through the RAID0 backend. A foreground request can be smaller than
the 4 MiB chunk, so waiting for `sealStaged` to update the scheduling timestamp
allowed the staged uploader to run between two partial writes.

`Handle.writeBuffered` now refreshes the existing atomic raw-activity timestamp
for every non-empty staged foreground write, including partial-chunk writes.
The existing bounded 100 ms quiet window and 2 ms poll remain local scheduling
hints; `UnderPressure` still bypasses the delay so dirty pins cannot deadlock.
No namespace, CAS, Lease/Fencing, Sync, fsync, ACK, recovery or volume-format
boundary changed.

Validation on this step:

- `CGO_ENABLED=0 GOWORK=off go test ./fs/core` PASS (29.926s)
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/core` PASS (36.457s)
- focused regression `TestForegroundPartialWriteRefreshesCompactionQuietWindow` PASS

This is a source-level contention fix, not a new GPU throughput result. The
old single current-only FIO sample remains the only operational measurement;
another GPU diagnostic waits until the remaining raw/RAID0 duplicate-write
optimization is complete.
