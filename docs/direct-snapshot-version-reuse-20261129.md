# Direct snapshot version reuse (2026-11-29)

The direct immutable path used to hash the same metadata entry twice. Core computed `ExternalVersion` while establishing the single-use `ExternalSnapshotForDirect` proof, then `fs/cluster/files` recomputed it while building the direct plan. `ExternalSnapshotForDirectWithVersion` now returns the entry and the exact version produced for that entry. `direct.begin` and the legacy direct handler carry that value into `makeDirectPlanWithVersion`.

The optional interface is additive for test doubles and other `externalFile` implementations. Implementations without it retain the existing snapshot call and perform one fallback hash. The generic `ExternalSnapshot` path is unchanged. The version is still derived after the pre-drain and namespace read, and the existing direct commit compares the same proof, generation, lease, CAS, Authority, Data RF3, native Sync and confirmation state as before. No volume format, wire message, quorum rule, fencing rule or persistence boundary changed.

The focused tests passed before the commit:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/core ./fs/cluster/files
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files
```

A matched local screen used `BenchmarkDirectFixedRawWriteMiss/bytes=4096`, `-benchtime=100x -count=5`, with the baseline checked out and restored in the same worktree. Median time was 2,006,726 ns/op before and 1,849,705 ns/op after (about 7.8% observed improvement); allocations also fell in the candidate runs. This is a narrow same-host micro-screen, not an end-to-end or formal old/current qualification. The current formal 10k write gap remains open at roughly 20x, and no client-local Sync/Fsync shortcut is introduced.
