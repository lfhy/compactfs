# Validate first-start evidence before activation release — 2026-12-03

Based on `1df1c370`, target confirmation used to run first-start finalize before checking the proof's Meta/Auth/native evidence files. Finalize publishes a completed inventory, per-member conversion evidence and activation releases, then waits for activation. A bad proof digest was rejected before durable `serving`, but after the release had opened the runtime hold gate.

`MigrationRollout.Step` now validates these disk-bound evidence files before entering first-start finalize. The original check remains after final readback and before persisting `serving`. Nonfirst-start paths retain their previous number of checks. This is a local ordering repair; it does not make multiple files atomic or introduce a new distributed fence, format, lock, TTL, Sync bypass or quorum change.

The regression uses public initial/target-confirming `Step` and a real external test helper that writes canonical evidence then returns one stale but syntactically valid digest. Meta, Auth and native digest mismatches are tested separately. It retains the real weighted source fence/membership/native identity from the existing fixture; receipt payload, target Raft bytes and the activation observer are explicitly synthetic. The observer writes a callback sentinel only after a real coordinator release and uses public attempt/completion publishers to let the old coordinator reach its late error. These markers do not prove a real Node.Start or native activation callback.

Evidence is retained under `/srv/compactfs-xfs/disk2/cpfs-proof-evidence-order.rcJomb`:

- `current-order-result.txt`: 3/3 real regression FAILs with source byte-identical to `1df1c370`; each invalid digest still caused completed inventory, three-member conversion evidence/release and one synthetic callback sentinel before failing. Durable state stayed `target_confirming`.
- `main-normal.log`: fixed focused regressions pass; invalid proof digests publish no completed inventory, receipt, conversion inventory, release, attempt or completion marker, invoke no sentinel, and preserve `target_confirming` with no proof hash.
- `main-source-inputs.json` binds the current source/test SHA-256; `main-checks.json` records affected-package normal, related race, full repository normal, vet and pure-Go trimpath build results. All five checks completed with exit 0 (wall seconds 10.408 / 9.655 / 38.571 / 1.130 / 2.512 respectively); correctness-check durations are not throughput results.

Normal uses `CGO_ENABLED=0 GOWORK=off`, race uses `CGO_ENABLED=1 GOWORK=off`, with all current TMPDIR/test data under disk2/disk4. No `/data1` or user service is touched. There is no throughput result or full migration qualification.

Full external lifecycle remains OPEN. Auth same-fence retry and opened-root rollback ordering are source-reviewed follow-ups awaiting independent reproductions. The real operator Meta/Auth/native drain/fence seam, weighted-WAL/native conversion, cross-directory atomicity, cross-host networking and physical power loss are not established by these fixtures.

The source directory is an offline input: [CLI help](../cmd/server/migration_rollout.go) says stopped source, [bundle API](../cmd/cluster/native_migration.go) specifies offline preflight, and [controller documentation](migration-rollout-controller-20261125.md) orders preflight before Stop. Contention from an externally live source is outside that contract and is not counted as a confirmed defect.
