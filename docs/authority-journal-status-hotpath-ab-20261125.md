# Authority journal-status hot-path A/B (2026-11-25)

This same-host diagnostic A/B measures `cf4c332` (`perf(authority): use
journal watermarks during apply`). That change makes weighted and HashiCorp
FSM replay checks use a lock-protected persisted-watermark snapshot instead of
decorating it with dynamic Raft role/term state. Admission, snapshots,
native Apply, bbolt transaction order and confirmation boundaries are
unchanged.

The clean `smoke` plan from `scripts/benchmark-multiwriter.py` ran with
`CGO_ENABLED=0 GOWORK=off`, one Gateway/Auth, three weighted Meta voters,
three RF3 Data processes and independent SDK writers. Each side used a fresh
directory under `/srv/compactfs-xfs/disk4`; `/data1` was not used.

| side | source commit | product SHA-256 | report SHA-256 | summary SHA-256 |
| --- | --- | --- | --- | --- |
| before | `e46363c4bec966a21cb5f470127360ae25028799` | `636629cc047659d4b4a4dde88bf9ef446a655f7c44e3d3be2370129571e412d3` | `07a353ef979a951da5d919a3ff6ae0e28b0c072fa22dc225f8cbb660932fad74` | `cb920021ae815e46b5ecc43f5c21844077731a22e47dca7af97c688644a27bb0` |
| after | `a882855fbcf70af11a96827ed218a8e20a182abe` | `f1058e88156d4315484ddff6302da3145a09f9acc4fdf73d2f4c43346b75acfc` | `a38eee6702dc19f42a8dbf4e11b5454aeb441098d8c676e8a20711937a9fb7e0` | `21c4ed47c26611ea2eb9f78785e890f5f7382a320a2ca334346fe1d06167ea91` |

The artifact manifest SHA-256 values were
`40bcb9adf0a23e0a439e538a7e19be138377ee3bbc98459187b58a08837e2986` and
`4db1fc92dfc875b41da484087b5e140a7e14a02189f8f320cde8ddffcb494302`.

Both reports returned `success=true`, all 33 stages completed with zero
failures, and both cleanup records reported `still_running_owned=[]`. Raw work
directories are retained at:

* `/srv/compactfs-xfs/disk4/cpfs-journal-hotpath-before-run/cpfs-multiwriter-benchmark-66t0v52y`
* `/srv/compactfs-xfs/disk4/cpfs-journal-hotpath-after-run/cpfs-multiwriter-benchmark-yz23eqsm`

| stage | before wall / P50 / P95 | after wall / P50 / P95 |
| --- | --- | --- |
| `smoke-randomwrite-c2` | 12.143 / 24327 / 27945 us | 11.930 / 23850 / 26859 us |
| `smoke-write-c1` | 15.084 / 14829 / 16372 us | 15.034 / 14829 / 16372 us |
| `smoke-write-c2` | 13.632 / 26859 / 33396 us | 13.532 / 26859 / 32741 us |
| `smoke-append-c1` | 13.982 / 13699 / 15736 us | 14.083 / 13699 / 16372 us |
| `smoke-append-c2` | 14.433 / 29073 / 32741 us | 14.233 / 28503 / 32099 us |
| `smoke-read-c1` | 4.970 / 4796 / 5620 us | 4.970 / 4796 / 5732 us |
| `smoke-lookup-c1` | 0.464 / 429 / 588 us | 0.464 / 412 / 588 us |
| `smoke-stat-c1` | 0.915 / 857 / 1176 us | 0.864 / 824 / 1248 us |

The small write-stage differences are within this single-run noise envelope;
the read and synchronization stages are unchanged. This is therefore a
**no-regression diagnostic**, not a throughput or latency qualification. The
change removes avoidable local status-lock work while preserving all durable
and integrity checks; further end-to-end improvement requires separately
proven batching/confirmation work and must not weaken the “confirmed means
durable” boundary.
