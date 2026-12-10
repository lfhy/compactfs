# Workload-aligned mixed runtime capture (2026-12-11)

## Problem

The first real mixed mount profile at `d0a172f0` captured 18/18 responses,
but only CPU was tied to the workload. Heap, allocation, goroutine, mutex, and
block requests started at cluster readiness. Those cumulative or snapshot
profiles therefore cannot be used to explain the real 82.66-second FUSE tail.

A sleep-based delay or an inferred stage duration would make the evidence
unverifiable. The benchmark and wrapper need a typed lifecycle event that marks
the actual end of a measured stage.

## Benchmark change

For the mixed profile, the benchmark now emits a bounded JSON marker on stderr
after both lanes finish and process/network samplers are closed, while the
servers and mount process are still alive for capture:

```text
stage finished: {"action":"mixed_write","data_io":true,"event":"stage-finish","finished_utc":"...","key":"...","started_utc":"..."}
```

The marker contains only:

- event type
- stage key
- action
- boolean Data-I/O classification
- start and finish UTC instants

It contains no work root, endpoint, credential, command line, payload, or
filesystem path. A stage that fails before its writers finish does not emit the
finish marker.

## Wrapper change

`profile-multiwriter.py` adds an opt-in:

```text
--runtime-trigger first-mixed-write-finish
```

This mode is accepted only with all of:

- `--profile mixed`
- `--mount-pprof-listen <literal-loopback>`
- `--pprof-runtime`

The CPU trigger remains independent. In the intended diagnosis:

```text
--cpu-trigger first-mixed-write
--runtime-trigger first-mixed-write-finish
```

the CPU request starts with the real mixed workload, while heap, allocs,
goroutine, mutex, and block are released only after the corresponding stage
finish marker.

The wrapper fail-closes on:

- malformed finish JSON or field sets
- non-boolean or inconsistent `data_io`
- invalid, reversed, or out-of-range timestamps
- a finish marker without a matching start
- a finish whose key/action/start instant disagrees with the start marker
- duplicate start or finish markers
- a selected runtime trigger that never arrives
- a correlated finish marker that fails to release a requested runtime capture

A finish marker with no matching start is counted as observed evidence but
cannot release capture.

Manifest version 4 records both `cpu_schedule` and `runtime_schedule`. The
runtime schedule records the requested mode, marker counts, validated trigger
event, release time, and started/requested runtime profile counts. The wrapper
version is `profile-multiwriter.py/6`.

## First real run and teardown correction

The first aligned run used clean source `f4a3597f`, clean runner-built ELF
`20730fcff8641bbb672feb28adcef74528fa61494f6a9aa07c62761fbf5b94f6`,
and completed the mixed workload with 0 failures and full readback. Evidence
remains at
`/srv/compactfs-xfs/disk4/compactfs-pprof-bdt93o76`. The runtime schedule was
`released_after_first_mixed_write_finish` with all 15 runtime targets started,
but only 15/18 total captures completed.

The three Meta-2 heap, allocs, and mutex downloads were canceled after about
8.43 seconds while still returning HTTP 200. Root cause was in the diagnostic
wrapper: immediately after the benchmark child exited, it canceled every
collector socket, including requests that the validated finish marker had just
started. Teardown was racing legitimate workload-aligned capture.

Wrapper version 6 separates two states. Once the child exits, an exit event
wakes only threads still waiting for a trigger that can no longer arrive. Active
HTTP downloads are allowed to finish up to their existing bounded timeout; only
still-live requests are canceled afterward. The fix does not change benchmark
success, workload timing, or pprof requests.

The incomplete run is retained as negative tooling evidence and is not counted
as a successful aligned profile. A clean-ELF rerun with 18/18 captures is still
required.

## Verification

Focused Python checks:

```text
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter_test.py
```

36 tests pass. They include strict finish parsing, ordered timestamps,
collector-level proof that no runtime HTTP request occurs before the finish
trigger, cancellation without a trigger, exit without triggering runtime
requests, a matching finish that releases all runtime captures, a missing finish
marker, and an unmatched finish marker that does not release capture.

The benchmark event tests also pass in
`scripts/benchmark-multiwriter_test.py` (89 tests).

The rerun must use a clean ELF and require 18/18 captures, matching
start/finish evidence, full readback, and clean teardown. Until that succeeds,
the existing `d0a172f0` readiness samples remain non-attributive, and no product
lock or queue change is justified.
