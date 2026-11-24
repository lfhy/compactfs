# Authority apply snapshot reuse A/B (2026-11-25)

This same-host diagnostic A/B measures `121d3d2` (`perf(authority): reuse
apply journal snapshot`) against its clean parent `f16b165`. The change passes
one persisted-watermark snapshot from journal commit through native Apply and
duplicate replay, cloning `DomainApplied` before mutation. It preserves
transaction order, quorum/Raft confirmation, native Apply and RF3 boundaries.

The clean `smoke` plan from `scripts/benchmark-multiwriter.py` ran with
`CGO_ENABLED=0 GOWORK=off`, one Gateway/Auth, three weighted Meta voters,
three RF3 Data processes and independent SDK writers. Each side used a fresh
directory under `/srv/compactfs-xfs/disk4`; `/data1` was not used.

| side | source commit | product SHA-256 | report SHA-256 | summary SHA-256 |
| --- | --- | --- | --- | --- |
| before | `f16b165b7334fbc8865ba3ae05cc94ee48257047` | `5f5819f6dcb48551583038ce497d094f8dac07278890fa803dd5e5ef7fc826fe` | `b7e89f402a25bf4f482c4d534b46ee16adcd451c2d32484a2b1622337ebe1b92` | `c6d5eee08da59a5a2bd6ebdf7cebc9fd305c6a8622defafe86fc9a56f7b42a79` |
| after | `121d3d2caf8e5bfefa70cad60da70d2e2b2eab42` | `533004950e251c77125b2e7b6f1739b707ae43336355f87ed2b10e209d5a4c73` | `93f1091f9e5575f1603f6f5a2b0ec42b9927fcdb8f0790e896cc6f9b7e8f7253` | `db2be1607b2bd73df22fc3a1b8b8752c802305e5e0089de54510f38f8e97c335` |

Artifact manifest SHA-256 values were
`71e10dcf47ecca490171be857fafceeb6f141503126bc30c298521f1d292eb5e` and
`900fbd43d990270faf560d13ba5538ad9cf6e4367bcf2e6b4c1ee0a64002af6c`.

Both reports returned `success=true`, all 33 stages completed with zero
failures, and both cleanup records reported `still_running_owned=[]`. Raw work
directories are retained at:

* `/srv/compactfs-xfs/disk4/cpfs-apply-reuse-before-run/cpfs-multiwriter-benchmark-0te30c9e`
* `/srv/compactfs-xfs/disk4/cpfs-apply-reuse-after-run/cpfs-multiwriter-benchmark-exbxgae1`

| stage | before wall / P50 / P95 | after wall / P50 / P95 |
| --- | --- | --- |
| `smoke-randomwrite-c2` | 11.994 / 23850 / 26859 us | 12.080 / 23850 / 27397 us |
| `smoke-write-c1` | 15.084 / 14829 / 16372 us | 15.185 / 14829 / 16372 us |
| `smoke-write-c2` | 13.483 / 26859 / 32741 us | 13.533 / 26859 / 32099 us |
| `smoke-append-c1` | 13.932 / 13699 / 15736 us | 13.932 / 13699 / 16051 us |
| `smoke-append-c2` | 14.240 / 28503 / 31470 us | 14.333 / 28503 / 32099 us |
| `smoke-read-c1` | 4.970 / 4796 / 5620 us | 5.020 / 4796 / 5847 us |
| `smoke-lookup-c1` | 0.464 / 420 / 566 us | 0.464 / 429 / 577 us |
| `smoke-stat-c1` | 0.864 / 792 / 1176 us | 0.915 / 857 / 1273 us |

The small differences are within a single-run noise envelope; no end-to-end
performance qualification or throughput claim follows. The optimization is
kept because its local ownership and race behavior are proven while durable
and integrity boundaries remain unchanged.
