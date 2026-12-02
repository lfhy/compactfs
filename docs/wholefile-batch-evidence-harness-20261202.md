# Whole-file batch diagnostic evidence (2026-12-02)

The benchmark now distinguishes actual batch execution from SDK scalar
fallback. `write_batch` requires the immutable server capability before creating
any parent/file, records K, requested/attempted/successful/failed requests and
files separately, and rejects any result other than combined durable close.
A failed K-file request conservatively fails all K files; it does not claim
that no durable prefix exists.

Both measured branches of `batchcmp` perform complete byte-for-byte readback
after the final timed write. Readback uses no `op`/`opBytes`, so latency samples
and the write measurement window exclude verification; stage wall time and
resource samples still include it. A readback failure fails the run.

The producer reconstructs `actual_matrix` including K and checks actual stage
order, file/request counts, c=1, 64 KiB payload, full readback and capability
against the declared plan. Missing/extra/mismatched cells fail success. Defaults
remain K=8, 4,000 files per branch, scalar-first. Optional `--batchcmp-files`
is restricted to 8..4,000 divisible by 8; `--batchcmp-order batch-first`
explicitly reverses the measured branches. This is same-host diagnostic
plumbing, not the formal historical old/current verifier or qualification.

Work-root admission now defaults to disk2 and checks the existing real path
inside disk2/disk4 before any runner-created path. `/data1`, outside roots and
symlink escape are refused. No volume format or product wire protocol changes.
Batch accounting now charges K namespace files and their bytes per request.
Existing cumulative logical-operation fields exclude RF3 files, readback RPCs
and native/Authority/Raft records and cannot prove a total operation budget.

Validation: Python benchmark 69, compare-old 51 and formal verifier 65 tests
pass. The explicit Go helper's six top-level tests pass normally and under
race. Tests cover missing capability before mutation, post-write verification
timing/corruption, count/width/order/plan mismatch and root admission. The final
script tests used disk4 TMPDIR; an earlier unit-only pass used default temporary
paths and is not storage-cluster evidence. Pure-Go `go test ./...`, `go vet ./...`
and `go build -trimpath -o bin/compactfs .` exit 0 (repository tests cached from
the restored-K=8 proof gate). `gofmt` and `git diff --check` are clean.

Next measurement is declared before execution: three fresh same-host clusters,
1,000 scalar and 1,000 K=8 files per round, order scalar-first, batch-first,
scalar-first; 64-file warmup per branch per round. All use the same clean product
and client source, 64 KiB raw, RF3/backend durable close and full readback. Total
created workload files are 6,384. A planning allowance of 128 file/record events
per created file is 817,152; it is not a proven per-file bound. Each stopped
round must be audited for actual RF3/journal/native and logical records before
starting the next; stop if the remaining 1M budget cannot cover another round.
No retries or parameter changes will turn a failed round into a pass. No
proof-only gain, historical single-writer speedup, cross-host or power-loss
conclusion follows from this comparison.
