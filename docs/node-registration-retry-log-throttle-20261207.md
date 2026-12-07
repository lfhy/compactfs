# Node registration retry diagnostics (2026-12-07)

`cmd/server.registerNode` must keep trying the configured Meta seeds while a
quorum leader or the current Authority gate is unavailable. With a short test
heartbeat, the old path printed one stderr line for every failed seed on every
round. That did not change the retry result, but it amplified startup I/O and
made the useful failure transition hard to see.

The retry loop now keeps a goroutine-local one-second diagnostic window. The
first failure is printed immediately; failures inside the window are counted;
the next printed failure includes the suppressed count. A successful register
or heartbeat resets the window, so a later failure after recovery is visible
immediately. Seed ordering, connection lifecycle, retry delay, Authority gate
installation, lease expiry and all RPC confirmation boundaries are unchanged.

The focused test checks first-failure reporting state, the one-second boundary,
suppressed-count aggregation and reset. This is a control-path diagnostic
overhead fix, not an end-to-end throughput or distributed durability result.
