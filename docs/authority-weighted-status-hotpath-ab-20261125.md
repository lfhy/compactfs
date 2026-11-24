# Weighted Authority status hot-path A/B (2026-11-25)

This is a same-host diagnostic A/B for commit `e46363c` (`perf(authority):
remove duplicate weighted status check`). The change removes one redundant
`Authority.Status()` call before each weighted write proposal; it keeps the
leader/ready/active admission check, Raft proposal, FSM apply, native sync and
post-proposal confirmation unchanged.

Both sides used the clean `smoke` plan from
`scripts/benchmark-multiwriter.py`, `CGO_ENABLED=0 GOWORK=off`, one Gateway,
one Auth, three Meta weighted-Raft voters, three RF3 Data processes and
independent SDK writer processes. Each side used a fresh directory under
`/srv/compactfs-xfs/disk4`; no `/data1` path was used. The producer recorded:

| side | source commit | product SHA-256 | report SHA-256 | summary SHA-256 |
| --- | --- | --- | --- | --- |
| before | `cb592c3de9b0869b87292b7231c60e1cc8682bbc` | `5a8c79500c1cb876125449762788109a0a0f206cf77a5c658aa259d48ec06234` | `ddb3833069c01cef167c98c0d45d05b2f7c77360a53341ee4e39489cb56c78ed` | `96ef61799bbe793e2451db8d0b4f9ddcf87add2348fc2d988d7d554578469e02` |
| after | `e46363c4bec966a21cb5f470127360ae25028799` | `725c248978080e813e2818e49d1d3c9a3c7ec41ef9591b9e9ef9d41c070d78e6` | `f5784b4846b3dcea46a1aa05b6d42cf9e5843d6beb9df75f1dca7661b32371db` | `7772f3fcfc00065c29aa72b7ebaeb7076ae3d5d229035d40c263c9fd1672bf28` |

The artifact manifest SHA-256 values were
`abe6dbce3dedafd875357a3d808e486b371fabc36676a89b05337f64802923e3` and
`bece4bbab1ece5472b2516ebcf5c1aeda0374a8d8cb44954ea2496df2b722c13`.

Both reports returned `success=true`, all 33 stages completed with zero
failures, and both cleanup records reported `still_running_owned=[]`. Raw work
directories are retained at:

* `/srv/compactfs-xfs/disk4/cpfs-hotpath-ab-before-run/cpfs-multiwriter-benchmark-21lqw_jz`
* `/srv/compactfs-xfs/disk4/cpfs-hotpath-ab-after-run/cpfs-multiwriter-benchmark-dgs6h1iu`

Selected measured stages (wall seconds; latency values are the producer's
bounded histogram upper buckets) were:

| stage | before wall / P50 / P95 | after wall / P50 / P95 |
| --- | --- | --- |
| `smoke-randomwrite-c2` | 12.081 / 23850 / 27397 us | 12.080 / 23850 / 27397 us |
| `smoke-write-c1` | 15.285 / 15125 / 16699 us | 15.285 / 15125 / 16699 us |
| `smoke-write-c2` | 13.483 / 26859 / 32741 us | 13.533 / 26859 / 32741 us |
| `smoke-append-c1` | 13.982 / 13699 / 16372 us | 13.982 / 13699 / 15736 us |
| `smoke-append-c2` | 14.283 / 28503 / 32099 us | 14.384 / 29073 / 32741 us |
| `smoke-lookup-c1` | 0.464 / 420 / 624 us | 0.464 / 437 / 600 us |
| `smoke-stat-c1` | 0.864 / 824 / 1200 us | 0.915 / 840 / 1248 us |
| `smoke-open-c2` | 1.315 / 2495 / 3426 us | 1.415 / 2596 / 3782 us |

The result is **no measurable end-to-end improvement in this single diagnostic
pair**. Write stages remained within observed run-to-run noise while the
dominant work still includes per-operation Authority/Raft admission and apply,
RPC framing, RF3 backend confirmation and explicit sync. This A/B does not
justify a throughput claim, a formal qualification result, or a decision to
weaken any durability boundary. It establishes that the small duplicate
status-read removal is safe under the complete smoke correctness checks; a
larger gain requires a separately proven batching or confirmation design.

