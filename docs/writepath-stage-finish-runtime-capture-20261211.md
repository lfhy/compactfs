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
version is `profile-multiwriter.py/5`.

## Verification

Focused Python checks:

```text
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter_test.py
```

35 tests pass. They include strict finish parsing, ordered timestamps,
collector-level proof that no runtime HTTP request occurs before the finish
trigger, cancellation without a trigger, a matching finish that releases all
runtime captures, a missing finish marker, and an unmatched finish marker that
does not release capture.

The benchmark event tests also pass in
`scripts/benchmark-multiwriter_test.py` (89 tests).

No real mixed workload was run in this implementation step. The next required
evidence is one clean-ELF bounded mixed d24/f8 profile using both triggers and
manifest v4. Until that run completes, the existing `d0a172f0` readiness
samples remain non-attributive, and no product lock or queue change is
justified.
