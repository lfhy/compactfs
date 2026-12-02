# K=8 whole-file diagnostic at 8b1de811 (2026-12-02)

Three fresh same-host clusters compared the same clean product/client ELF's
scalar `CreateDataWriteClose` with explicit `CreateDataWriteCloseBatch` K=8.
The median paired throughput ratio is **2.552213x**. This validates the bounded
SDK batch path; it is not an isolated measurement of the membership snapshot
or post-commit proof, and does not make scalar FUSE/Afero/NBD writes this fast.
[Machine-readable summary](wholefile-k8-three-round-8b1de811-20261202-summary.json).

| Round | Measured order | Scalar files/s | K=8 files/s | Batch/scalar |
|---|---|---:|---:|---:|
| 1 | scalar, batch | 159.952 | 408.232 | 2.552213 |
| 2 | batch, scalar | 156.027 | 404.987 | 2.595626 |
| 3 | scalar, batch | 156.563 | 391.290 | 2.499245 |

Each branch created 1,000 fixed/raw 64 KiB files at c=1, with 64 warmup files
per branch. Every measured result was combined/durable_closed, with zero
failures and complete byte-for-byte post-write readback. The 6,384 created files
including warmup were all read back. Readback is outside the write timing window;
stage wall/resource observations include it. Batch latency samples cover eight
files; ops/s counts files. No host cache drop was performed.

Environment: Linux `6.12.0-211.73.1.el10_2.x86_64`, Go `go1.26.0 linux/amd64`,
two Intel Xeon Gold 6336Y sockets, 96 logical CPUs. One Gateway, one Auth,
three weighted Meta and three RF3 Data processes used loopback and separate
roots on the same disk2 XFS filesystem. `GOMAXPROCS=2 GOGC=200 CGO_ENABLED=0
GOWORK=off` were explicitly passed to each runner. Auxiliary environment
observers missed startup in rounds 1/2; their failures remain, and actual
per-PID environment for those rounds is unknown. Round 3 captured eight owned
product PIDs/starttimes and all four selected variables matched. The product
build independently records CGO disabled. Other live host workloads were not
stopped. This is neither cross-host nor physically independent RF3 storage.

Source commit: `8b1de81158819b5722aeed0f0ec1449ffc2d056a`, tree
`108387d0a47982d742788d66401fdf679450cb66`. Product SHA256:
`2fd54481c3577eaa9937e6c0018c82a6c862dd49cdf63c9a3608cef6c5d03d54`;
client SHA256: `8a624abd4fd38f8004861c52b2681a21562361a01e2a468ab8ff2a38aabbda09`.
All three rounds match. Raw reports, per-worker JSON, clients, journals, plans,
record counts and failed observers remain under `/srv/compactfs-xfs/disk2/bc.I3rh`.
A byte-identical `product-8b1de811` and clean detached `source-8b1de811` archive
preserve rehashable inputs after ordinary builds advance the main checkout.

The independent verifier reopens all worker results, checks actual counts,
capability/K/order/path/outcome/readback, reconstructs write throughput from
Unix timestamps, rehashes ELF/source/artifact bindings, checks all retained
RF3 backend paths and bytes, and probes current owned-process residuals. All
three replicas contain 4,256 equal final backend file paths including warmup.
The separate stopped-journal verifier validates complete Authority/Raft chains
and native namespace/placement watermarks for all three Meta in each round.
No API receipt-to-file transcript or power-loss guarantee is inferred.

The first independent verification exited 1: it incorrectly required Go's
monotonic elapsed and Unix wall span to agree within 10 ns; round-2 scalar
warmup differed by 11 ns. V2 checks each clock against its own producer field,
records the delta and keeps the original failure and raw data unchanged.
The six measured spans differ by at most 5 ns. V2's ten selftests include
clock-domain confusion and wrong/dirty archive negative controls. Final V2
exits 0 with `VALIDATED_DIAGNOSTIC`, `qualification=false`. Verifier SHA256:
`21c02dc8d3815a23b0259c1b992641dec2200b5f6043b3ffc883303b1cab5c1e`.

Budget observations: 6,384 workload files, 6,384 full readbacks; the three
stopped trees contain 50,724 regular files. All 21 bbolt databases per round
were counted: 219,114 retained KV records and Tx.ID sum 168,606 across rounds.
The overlapping ledger (files + KVs + Tx.IDs + logical writes/readbacks) is
451,212. The independent verifier additionally enumerates 61,287 Authority and
61,296 Raft records. These quantities overlap and are not added twice. Every
stopped round was audited before the next; the two-times-observed remaining
round allowance stayed below 1M. This is not a proof of all historical
rewrites/deletions or transient RPC records; the full cumulative-bound flag
remains false. The original 128-events/file planning allowance is not a proven
bound and is not a qualification gate.

Reproduce the read-only validation with the retained archives:

```bash
python3 -B /srv/compactfs-xfs/disk2/bc.I3rh/verify-batchcmp-readonly-v2.py \
  --expected-commit 8b1de81158819b5722aeed0f0ec1449ffc2d056a \
  --source-archive /srv/compactfs-xfs/disk2/bc.I3rh/source-8b1de811 \
  --product-archive /srv/compactfs-xfs/disk2/bc.I3rh/product-8b1de811 \
  --report /srv/compactfs-xfs/disk2/bc.I3rh/round1.json \
  --report /srv/compactfs-xfs/disk2/bc.I3rh/round2.json \
  --report /srv/compactfs-xfs/disk2/bc.I3rh/round3.json \
  --offline-journal /srv/compactfs-xfs/disk2/bc.I3rh/round1-journal.json \
  --offline-journal /srv/compactfs-xfs/disk2/bc.I3rh/round2-journal.json \
  --offline-journal /srv/compactfs-xfs/disk2/bc.I3rh/round3-journal.json \
  --count-root /srv/compactfs-xfs/disk2/bc.I3rh
```

Remaining: scalar latency and formal historical 4 KiB local-single-writer
comparison, automatic batching for ordinary exports, combined production
native-range/proof SIGKILL windows, cross-physical-host and actual power loss.
The existing eight RAID/EC functional results and older crash qualification
are unchanged; this run adds no new online rebuild or failure-window claim.
No volume or wire format changed. `/data1` was untouched.

Implementation validation for this step: Files normal/race 82.300/122.659s,
full pure-Go tests, vet and trimmed product build pass before `8b1de811`.
The documentation commit repeats full pure-Go tests (cached), vet/build,
local-link/summary invariant checks and `git diff --check`, all exit 0.
