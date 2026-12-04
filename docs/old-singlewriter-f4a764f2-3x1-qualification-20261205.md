# Current-head old/current 3×1,000 matrix (`6668b50d`)

The current detached source at commit `6668b50d384d11d1e5374991521a303d226ee30a`
(tree `59814303e09928fd1c7e3e7b0111db61db175914`) completed a bounded three
round × 1,000-object comparison against the exact pre-distributed
`f761ef6e81df0251e7d88975bea052b35d62916c` (tree
`12c5a669cb345c45d94996a6805a4b35e434297f`). Both sources were clean detached
worktrees. The run used one SDK writer, three Meta voters, three RF3 Data
processes, raw 1 MiB chunks, 4 KiB writes, 1 KiB appends, backend sync and no
cache/writeback. It ran with `CGO_ENABLED=0 GOWORK=off`, and all runtime data
was under disk4.

The producer report says `success=true`; the independent formal verifier also
returned `status=pass`, `success=true`, with all six raw reports rehashed and
zero failures. The matrix floor is 96,414 file/operation records, below the
1,000,000 per-matrix limit. The floor is only a lower bound and is not a full
physical-file budget.

| operation | current ops/s | legacy ops/s | current/legacy |
| --- | ---: | ---: | ---: |
| create | 684.036 | 15,723.314 | 0.04350 |
| write | 178.977 | 2,347.421 | 0.07624 |
| append | 97.571 | 1,895.382 | 0.05148 |
| random_write | 152.423 | 1,925.850 | 0.07915 |
| random_read | 415.741 | 71,818.737 | 0.00579 |
| list | 82,098.241 | 3,556,352.178 | 0.02308 |

The current write stage has median P50/P95/P99 latency 5,402/7,127/9,404 µs;
legacy is 377/623/708 µs. These are same-host loopback architectural
measurements, not cross-host scaling, power-loss, RAID/EC or formal production
performance qualification. The encoder reuse micro-optimization in
`f4a764f2` has no before/after end-to-end A/B here; this run is a current-head
baseline and the distributed confirmation gap remains open.

Evidence is retained only on disk4:

| artifact | path | SHA-256 |
| --- | --- | --- |
| producer report | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-f4a764f2-3x1/comparison.json` | `1a0a8907ba4cef59dc407c2fba12b6d7cf840364df5af9af77dd176accc94228` |
| independent verification | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-f4a764f2-3x1/verification-pass.json` | `1f718f7c67abe462263dec0273df5769890ef204ebc0cc3b220ba7cefe29ed33` |
| producer log | `/srv/compactfs-xfs/disk4/cpfs-oldcmp-f4a764f2-3x1/producer.log` | `dcd216c8ccd31d693dd763f874fad72400fa33082f281e3b8a69bb94fba180f7` |

The first two command attempts were rejected before build/workload: one used a
missing work directory and one invoked the coordinator from the main checkout
instead of the detached source. Those fail-closed logs remain in the same
disk4 root and are not counted as benchmark failures. A verifier invocation
with the parent `runs` directory was likewise rejected; the final invocation
used the exact report run root and produced the PASS above.
