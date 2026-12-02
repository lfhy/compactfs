# NativeRange A/B diagnostic stopped at baseline (2026-12-02)

The fixed six-case diagnostic was frozen against candidate `6ad4151b` and
baseline `84b1a778` with plan SHA
`a9622901473b37bb540219c4747c6dfa5891ecba305052ea4069be28e2b01c5c`.
It was intentionally stopped at the first case after the baseline's measured
K=8 stage did not satisfy its predeclared all-combined requirement. Candidate B
never ran, and no speed ratio or adoption conclusion is valid.

The case used the same pure-Go SDK ELF for both variants, fresh same-host
loopback clusters, 64 KiB bodies, scalar128 and K8×16 measured files, 64-file
scalar/batch warmups, and full readback. All 13 required product/client startup
records captured the actual `/proc` environment, command, PID identity and held
executable FD; all owned processes were reaped. The baseline scalar warmups and
measured scalar128 completed with full readback. The measured K8 stage completed
56 of 64 attempted files: request item 7 returned the existing
`create_lease_fallback` path, so the worker stopped before full readback and the
runner retained the raw case as `INCOMPLETE_DIAGNOSTIC`.

The worker evidence has 64 durable-closed files, 63 `combined` paths and one
`create_lease_fallback`; it has no RF3, mapping, rejection or unknown error. The
SDK assigns this path only when a returned file lacks a FirstWriteLease. The
source excludes canonical hits and final publish EAGAIN from this label. The
server's clean batch create can fall back when its bounded cleanup-slot batch
reservation cannot acquire all eight permits; the following scalar creates can
then consume seven permits and leave the eighth without one. Existing source
and `docs/create-lease-cleanup-fallback-20261202.md` establish this as an
expected bounded internal fallback with no durable proposal or data error. The
stopped logs do not record the transient branch, so cleanup-slot pressure is a
strong source-based inference, not a directly logged cause.
Offline Authority tail evidence (bound in the stopped audit) shows one
placement/namespace pair for the fallback item followed by seven
placement/namespace pairs for the remaining combined items. This proves the
mixed fallback shape, while the server still has no reason telemetry; cleanup
permit pressure remains a source-derived conclusion rather than a directly
logged branch.

Raw case SHA-256 bindings and the independent stopped audit are in
`/srv/compactfs-xfs/disk2/nr.RbJ9/independent-failure-audit-01-A.json`.
`campaign-status-v2.json` records the producer failure and no next case. The
runner and verifier remain frozen; no matrix, fallback assertion, timer or
result was changed to manufacture a comparison. Wall and Go-monotonic screens,
qualification and adoption remain unset/false because no pair exists.

This is a valid limitation of the declared workload, not a NativeRange
correctness failure. A future measurement can predeclare a cleanup-drain
boundary or a larger setup separation as a new matrix, but it must be frozen
and rerun from both variants; the current stopped evidence cannot be promoted.
All work used isolated disk2/disk4 paths and did not touch `/data1` or user
services.
