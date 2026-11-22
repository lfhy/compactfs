# bd7d4b6 multi-writer evidence run: failed qualification

This note fixes the interpretation of the formal `evidence` run started from
`bd7d4b6` under `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi`. The run **did not
complete**: it stopped while starting the 1M flat seed with

```text
RuntimeError('1M flat seed requires an empty namespace, files=0 dirs=416')
```

The saved report and summary are historical artifacts of that failed attempt.
They must not be cited as a completed 1M acceptance run or as the final
multi-writer performance report.

## Artifact identity

| Item | Value |
|---|---|
| Source commit | `bd7d4b6` (detached worktree under `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/src`) |
| Profile | `evidence` |
| Work root | `/data1` |
| Report | `/data1/cpfs-mw-evidence-bd7d4b6-Uh5vCi/evidence/report.json` |
| Report SHA-256 | `3b16f6b37f0e756f6f76e42731c891f7e5820fa9732dc4c39e88e8111ae65838` |
| Summary | `.../summary.json` |
| Summary SHA-256 | `394bb6894c957b97daea22bc47d09ee88af9aa6416a8f2ef8a48121b358ceadf` |
| Summary artifacts | `.../summary.json.artifacts.json` |
| Artifacts SHA-256 | `9397551a4afb3289376da1f90006b23a7ea1676d3af5a434e86121a80f715c90` |
| Finished UTC | `2026-11-22T15:01:24Z` |

## What the failed run still recorded

The report contains real measurements from the stages that executed before the
failure, including:

- three Meta processes forming an active Raft quorum and three registered Data
  processes;
- two independent writers updating disjoint ranges of one inode with a third
  process verifying the complete 32 MiB SHA-256 payload;
- RF3 seed-1000: 2000 new backend object paths and every SHA-256 digest identical
  across three Data backends;
- peak backend object files `1,788,192`, live benchmark directories `416`,
  cumulative measured operations `2,689,249`;
- per-cell `actual_matrix`, `not_run` and `matrix_reasons` entries up to 100k.

Those measurements are useful as individual observations, but they are a partial
matrix. Coverage may only be taken from `actual_matrix`; missing cells must not
be inferred from another scale or concurrency.

## Why the 1M seed failed

The measured create/delete stages left 416 benchmark directories in the flat
namespace. The 1M setup requires zero files and zero directories, so it failed
closed instead of mixing the cap proof with leftover state. This is a harness
lifecycle defect, not a data-consistency failure of CompactFS.

## Corrective commits

- `91cbf24` removes benchmark-created directories after measured deletes.
- `dca050b` makes evidence scopes explicit in the harness.
- `9298418` adds the dedicated `cap1m` profile.

The dedicated `cap1m` run is built from the corrected clean worktree and is
tracked separately. It is a 1M/32-writer namespace-cap run, not a replacement
for the full `evidence` matrix, and it must not be merged into the bd7d4b6
artifacts.

## Not proven by this run

- No completed 1M lookup/stat/list matrix.
- No timed 1M create/delete/rename matrix.
- No old single-writer CompactFS performance comparison.
- No cross-physical-machine network, power-loss or torn-write evidence.
- No completed snapshot-at-100k evidence in this failed run's final report path.

The original JSON and summary stay byte-for-byte unchanged; this note is the only
qualification for them.

