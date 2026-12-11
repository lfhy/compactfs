# All-target mixed write-path profile (2026-12-11)

## Scope

This is a same-host diagnostic profile of one real mixed workload. It is not a
formal performance qualification, an A/B, a crash test, a cross-host result or
a power-loss result.

The workload used 24 independent SDK writers and 8 independent kernel-FUSE
writer processes over one product mount. Direct writes used scalar
`CreateDataWriteClose`; FUSE writes used `O_EXCL`, `Write`, `fsync` and `close`.
Both lanes shared one start barrier, completed 10,000 x 4 KiB operations, and
performed full readback. Whole-file coalescing was off.

The source and runner-built product ELF were clean:

- source commit: `a22e7d1f9054bb7428bdc0124f7edb44863b7672`
- source modification flag: `false`
- binary SHA-256:
  `c13f7a0174b731de66d8a3e890f60f32743725ac0e1eea2bf831aaa6632f6895`
- runner: the checked-in `scripts/benchmark-multiwriter.py`
- profile wrapper: `profile-multiwriter.py/6`, manifest version 4

Evidence is retained under:

```text
/srv/compactfs-xfs/disk4/compactfs-pprof-125ope58
```

Artifact digests:

```text
README.txt                             286c659d3ef0343531eec9ddbcf38621f16452b0f80faeb9586626692372e0ff
manifest.json                          4d5c3c8e58383c190788065cebce55a7874f0c8282d7df7ee374d35a417703b2
benchmark-report.json                  0fec719b49e8c12fb7c880fe34172d12b8728c2c736b18e859ddc1a3e3683054
benchmark-summary.json                 c444b38257129b4621aaca005245536c69563a63cefe4630325bac82c31ec409
benchmark-summary.json.artifacts.json  857aa495e44ebca6ca5218d4c98ae4677d86402869868257225446881b2e545a
benchmark.stderr.log                   ec56c34f0fa005ceb7159bdd8dff299a000eb2c0e1f280fd811e6c3e665f972a
```

## Capture alignment

The manifest records:

- target mode `all`;
- three Meta, three Data and one mount targets;
- 42/42 complete profile files;
- mount captures 6/6;
- CPU requests 7/7, released after the real `mixed_write` start;
- runtime requests 35/35, released after the matching `mixed_write` finish;
- runtime state `released_after_first_mixed_write_finish`;
- benchmark exit 0 and no wrapper errors.

The mixed stage started at `2026-12-11T00:05:42.471495525Z` and finished at
`2026-12-11T00:07:13.823523895Z`. Runtime captures began only after the finish
marker and before benchmark teardown.

## Workload result

- requested/successful/verified: 10,000/10,000/10,000
- failures: 0
- direct: 7,500 operations, all `combined` and `durable_closed`
- FUSE: 2,500 operations, all read back
- global measured window: 82.46283853 s
- wall time: 91.35202 s
- throughput: 121.267 files/s
- owned processes at peak: 41; none remained
- cleanup errors: none
- RF3 checkpoint: 20,000 new object paths with per-object SHA-256 content
  correlation across all three Data roots

Exact nearest-rank latency:

| Lane | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| SDK direct | 141.112 ms | 277.493 ms | 348.758 ms | 510.129 ms |
| kernel FUSE | 87.353 ms | 1,884.125 ms | 2,506.350 ms | 3,066.597 ms |
| combined diagnostic | 125.369 ms | 324.736 ms | 2,021.745 ms | not applicable |

The combined percentile uses different client paths and is diagnostic only.

## Meta profile

The 20-second CPU captures contained approximately 25.34 CPU-seconds on the
leader (`meta-1`), 8.49 on `meta-2` and 8.18 on `meta-3`. These are sampling
totals, not wall-clock percentages.

On the leader:

- `raft.applyCommitted` cumulative: 5.20 s;
- `authority.applyWeightedBatch` cumulative: 4.84 s;
- bbolt `DB.Update` cumulative: 5.14 s;
- bbolt `Tx.Commit` cumulative: 4.42 s;
- bbolt `fdatasync` cumulative: 2.72 s;
- background GC cumulative: 3.95 s;
- `applyNativeRangeWALSuffix` cumulative: 2.00 s;
- `applyNativeWALSuffix` cumulative: 1.69 s.

This reproduces the earlier c8 finding on the mixed shape: the leader remains
busy in ordered Raft application and local Authority persistence, not in a
mount CPU spin. The block and mutex profiles contain heavily overlapping
goroutine waits, so their cumulative durations cannot be added into wall time.
The leader block capture nevertheless reaches create/prepare, publication,
view barrier and files handlers; the leader mutex capture reaches the Files
serialized paths. Neither is treated as proof that one mutex alone causes the
FUSE tail.

## Data profiles

The 20-second CPU captures contained only about 1.54, 1.85 and 1.55
CPU-seconds on data-1/data-2/data-3. Their block profiles are dominated by
idle `selectgo`; the largest visible product waiter is the inventory batching
loop. Mutex delay is under 100 ms per Data process. No Data-side CPU or mutex
hotspot competes with the Meta apply path in this run.

## Mount profile

The mount CPU capture contains 270 ms of samples over 20 seconds (1.35%). Its
mutex capture totals 501.87 ms and is dominated by runtime allocation/unlock
machinery; product call paths are in the low tens of milliseconds. The block
capture again shows remote RPC waits rather than a CPU loop.

This rejects the hypothesis that mount product CPU or one mount product mutex
alone explains the FUSE p99. It does not reject queueing or starvation imposed
by the saturated shared Meta path.

## Conclusion and next candidate

The all-target data supports one concrete next experiment rather than a lock
change: the mixed direct lane is scalar and has server publish-close
coalescing disabled. Existing scoped evidence shows adaptive publish-close
coalescing improves independent scalar direct writers at c8/c32 while
preserving per-item lease/fence/CAS, RF3 receipts, Sync and `durable_closed`.
The mixed shape is the missing cross-client/FUSE test.

The next independent step is therefore:

1. extend the mixed benchmark profile, with static fail-closed validation, to
   pass the existing adaptive publish-close option only to every Meta;
2. run one clean ELF in off/auto/auto/off order on fresh clusters;
3. require the same 10,000/10,000 readback, direct `durable_closed`, lane
   overlap, RF3 content correlation and clean teardown in every cell;
4. retain the result as a same-host diagnostic and reject any candidate that
   regresses the FUSE lane or changes the confirmation boundary.

No lock implementation change is justified by this profile alone. Cross-host,
physical power loss, torn write, 24-hour retention and formal performance
remain OPEN.

