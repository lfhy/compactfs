# RAID/EC rebuild-window sustained-write benchmark (2026-12-09)

## Purpose and scope

`BenchmarkArrayRebuildSustainedWrite` measures a bounded, real-`backend.Local`
rebuild window while independent writers continue creating new objects. It
answers a narrower question than an online-fault qualification: does a
background rebuild plus concurrent `Put` traffic complete without corruption,
and what is the observed same-host cost?

This is a diagnostic on one host and one filesystem. The replacement member is
an empty directory, not a hot-swapped or failing physical device. It is not
evidence for physical EIO, torn writes, cross-host repair, power loss,
24-hour retention or a formal performance qualification. The per-layout
object count is capped at 100,000 and the writers at 32; the default run is
1,000 seeded plus 1,000 concurrent objects per layout.

## Method

- Real `backend.Local` members under an isolated `disk4` test root.
- Layouts: `raid10` (6 members) and `ec(k=4,m=2)` (6 members).
- Seed N objects with three payload sizes (0, 1, 4,097 bytes).
- Rename member 0 aside, replace it with an empty directory, start
  `Array.RunRebuild` with a durable state directory, and wait until the
  replacement superblock exists.
- Start W concurrent `Put` callers for N new keys while rebuild continues.
- Wait for rebuild completion, require `state=complete` and `Failed=0`, then
  read back every seeded and concurrent object byte-for-byte.
- Report concurrent files/s over the write window, seeded+concurrent files/s
  over the whole run, and rebuild seconds.

## Result (1,000 objects, 4 writers)

Root: `/srv/compactfs-xfs/disk4/mw-array-sustained-CLE0CP`.

| Layout | Write window | Concurrent files/s | Rebuild | Whole-run files/s | Rebuild status |
|---|---:|---:|---:|---:|---|
| raid10 | 1.1957 s | 836.3 | 3.156 s | 316.9 | complete, repaired=1000, failed=0 |
| ec(k=4,m=2) | 1.7215 s | 580.9 | 5.945 s | 168.2 | complete, repaired=1000, failed=0 |

All 2,000 objects per layout (1,000 seeded + 1,000 concurrent) were read back
byte-identically. No write failed, no member was declared unavailable, and
the state sidecar retained no pending repairs.

These numbers are single-run, same-host diagnostics. They are not a
regression threshold and must not be compared across machines, filesystems or
concurrency levels as a formal performance score.

## Reproduction

```bash
ROOT=$(mktemp -d /srv/compactfs-xfs/disk4/mw-array-sustained-XXXXXX)
CPFS_ARRAY_REBUILD_BENCH_ROOT=$ROOT \
CPFS_ARRAY_REBUILD_BENCH_OBJECTS=1000 \
CPFS_ARRAY_REBUILD_BENCH_WRITERS=4 \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^$' -bench 'BenchmarkArrayRebuildSustainedWrite' \
  -benchtime=1x -count=1 -v
```

## Harness update (2026-12-09)

The benchmark now runs seed setup and full readback with bounded
`CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS` (default 8, max 32) instead of serial
loops. Seed failures and writer failures cancel the rebuild context; the
benchmark joins the rebuild goroutine before returning so cleanup cannot race
live writers. It reports `seed-s`, `readback-s`, `rebuild-s` and
`concurrent-files/s` separately; the measured rebuild window is unchanged and
still requires every byte to be read back.

Same-host diagnostic at 1,000 objects with the original 4 writers and 8 setup
workers on disk4: raid10 seed 0.735 s, write 1.108 s, rebuild 2.965 s,
readback 0.223 s; ec seed 1.234 s, write 1.643 s, rebuild 5.458 s, readback
0.761 s; both `complete/Failed=0` with 2,000/2,000 readbacks. This is not an
A/B performance claim.

A prior 100,000-object ec run (`/srv/compactfs-xfs/disk4/mw-array-100k-HsYpeN`,
before this harness change) stopped at cursor `seed/076164` with a missing
member-1 part and left `failed=1`; the 100,000-object matrix has not yet been
re-qualified. The negative is retained until a bounded rerun completes or the
failure is reproduced under the joined harness.

## OPEN

- Physical EIO / hot-swap / torn-write injection and long steady-state runs.
- Degraded-write policy while rebuild and another member fault overlap.
- Cross-host rebuild coordination, power loss and formal performance.
- Commit-record primary-publish failure convergence after a sustained window.
