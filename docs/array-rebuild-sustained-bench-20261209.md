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

## Parallel repair and staging visibility (2026-12-09)

`ArrayRebuildOptions.Workers` (0..32, zero means one) repairs a bounded window
of keys concurrently. Only the successful contiguous prefix of each window
advances the durable `Cursor`/`Processed`; a failure still persists
`failed/Failed=1/LastError` at the previous successful key. Large scans publish
about 100 checkpoints instead of one state file per object, while cancellation
and failure always persist the exact in-memory cut. Every repaired object is
durable before its cursor advances, so a crash can only repeat idempotent
repairs.

The first eight-worker EC run failed at `seed/000004` with
`replacement member namespace contains foreign objects`. The replacement
member was genuinely being rebuilt, but `backend.Local.List` exposed its own
`.compactfs-put-*` / `.compactfs-import-*` staging files while sibling writers
were publishing records. `List` now hides those private staging names, and
`Array.initializeMember` serializes replacement initialization so only one
caller scans an empty namespace; an already published exact superblock is
accepted by the final conditional publication. Foreign committed objects are
still rejected.

Five-thousand-object single-run A/B on disk4, four concurrent writers, eight
setup workers (the earlier numbers are retained, not rerun):

| Layout | baseline `dbc341a5` rebuild | serial + checkpoints | workers=8 |
|---|---:|---:|---:|
| raid10 (6 members) | 15.05 s | 13.44 s | 10.37 s |
| ec(k=4,m=2) | 27.78 s | 25.95 s | 17.58 s |

The eight-worker EC run completed 5,000/5,000 repairs with `Failed=0` and
read back all 10,000 seeded plus concurrent objects. Retained roots:
`/srv/compactfs-xfs/disk4/rebuild-fix-raid10-20261209/` and
`/srv/compactfs-xfs/disk4/rebuild-fix-ec3-Xy7Qp2/`. The pre-fix failure root is
`/srv/compactfs-xfs/disk4/rebuild-ab-w8-itTZTC8K/`. These are same-host
directory-replacement diagnostics, not physical-device or formal performance
qualification; rebuild workers do not change the write acknowledgement or
Sync boundary.

## 100,000-object bounded matrix (2026-12-09)

Source `de834d07` (`ArrayRebuildOptions.Workers` and checkpoint changes), one
run per layout on disk4, 4 concurrent writers, 8 setup workers, 8 rebuild
workers, 120-minute rebuild wait:

| Layout | Seed | Write window | Rebuild | Readback | Concurrent files/s | Whole-run files/s |
|---|---:|---:|---:|---:|---:|---:|
| raid10 (6 members) | 74.87 s | 151.42 s | 210.20 s | 17.97 s | 660.4 | 475.7 |
| ec(k=4,m=2) | 118.04 s | 249.21 s | 357.00 s | 83.28 s | 401.3 | 280.1 |

Both layouts completed 100,000/100,000 repairs with `Failed=0`, no unavailable
members and no pending repairs. The benchmark read back all 200,000 objects
per layout (100,000 seeded + 100,000 concurrent) byte-for-byte. Total test
binary wall time was 760.548 s. Retained roots:
`/srv/compactfs-xfs/disk4/rebuild-100k-de834d07b/array-rebuild-sustained-raid10-4092388074`
and
`/srv/compactfs-xfs/disk4/rebuild-100k-de834d07b/array-rebuild-sustained-ec-3034995783`.

This rerun did not reproduce the earlier EC failure at `seed/076164`
(`/srv/compactfs-xfs/disk4/mw-array-100k-HsYpeN`). That old failure is retained
as an unexplained negative: the new run proves this bounded workload passes at
this source, not that every cause of the old missing-part failure is understood.
The result is still same-host directory replacement, not physical EIO,
hot-swap, torn write, cross-host, power loss or formal performance evidence.

## 100,000-object matrix at `d28dcf15` (8 concurrent writers)

Source `d28dcf15b`, one run per layout on disk4, 100,000 seeded plus 100,000
concurrent objects, 8 concurrent `Put` writers, 16 setup workers, 8 rebuild
workers and a 30-minute rebuild deadline:

| Layout | Seed | Write window | Rebuild | Readback | Concurrent files/s | Whole-run files/s | Total |
|---|---:|---:|---:|---:|---:|---:|---:|
| raid10 (6 members) | 62.96 s | 103.46 s | 234.3 s | 33.75 s | 966.5 | 426.9 | 297.27 s |
| ec(k=4,m=2) | 100.00 s | 183.77 s | 401.0 s | 94.33 s | 544.2 | 249.4 | 500.99 s |

Both layouts completed 100,000/100,000 repairs with `Failed=0`,
`Repaired=100000`, no unavailable members and no pending repairs. All 200,000
objects per layout were read back byte-for-byte; no write failed. Benchmark
binary wall time was 1,354.923 s. The retained log is
`/srv/compactfs-xfs/disk4/rebuild-100k-d28dcf15b.log`; member trees were cleaned
because `CPFS_ARRAY_REBUILD_BENCH_KEEP` was not set.

This is an 8-writer rerun, not a controlled comparison against the 4-writer
100,000-object section above. It remains a single-run same-host directory
replacement diagnostic: not physical EIO, hot-swap, torn write, cross-host
repair, power loss, 24-hour retention or a formal performance qualification.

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
