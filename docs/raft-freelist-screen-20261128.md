# Weighted Raft freelist write screen: NOT_ADOPTED

Enabling bbolt `NoFreelistSync` only at runtime weighted Raft Open reduced
local WAL page writes, but did not meet the declared cluster-throughput gate.
The candidate has been fully withdrawn. Production still uses the previous
bbolt options and writes its freelist normally; no interface, option, record,
protocol or volume-format change is shipped by this step.

## Implementation and correctness evidence

The frozen two-Go-file patch and the new compatibility test remain in the
artifact directory below. The test is additionally retained under `parked/`;
`utils/raft/types.go` was restored byte-for-byte to `fb06520`.

The candidate retained `NoSync=false`, `NoGrowSync=false`, data/meta sync,
quorum, WAL checksum, Apply, native sync, RF3 receipts, fencing and confirmation
boundaries. Pinned bbolt v1.5.0 supports the missing-freelist sentinel and
reconstructs free pages from the committed B+tree. Default-option writable
reopen reconstructs and persists a freelist before normal operation. This
uses an existing bbolt layout; the compatibility evidence is the current
pinned dependency's old option set, not arbitrary old bbolt/binary versions.

The two new behavior tests covered old default options → candidate runtime
append/replay → old default read/write → repeated candidate reopen, and
alternating live/free overflow pages followed by actual Raft WAL reuse without
higher page high-water. They checked exact identity/checksums/committed
prefix, surviving/deleted scratch records, Tx.Check, replay order and retained
sync flags. The scratch bucket was exclusively test-owned. One first attempt
called Handle before Start and was correctly refused; the test order was
fixed and its original FAIL log retained.

Affected Raft/Authority normal tests passed (25.814/45.239s); final full tests
passed (Raft 26.710s, Authority 46.378s), as did two-package race
(29.941/58.882s), vet and pure-Go trimmed product build before timing. Existing
pending/batch/compaction SIGKILL and snapshot/replay tests were retained.
The candidate would increase open/recovery scanning and memory cost; it did
not qualify that tradeoff at 1M scale or physical power loss.

## Direct syscall evidence

A separate helper used real Initialize/Open/Start and 1,000 individual
ProposeInTermProof calls with deterministic 256-byte commands on a single
voter. Every Apply byte, proof frontier, index sum and payload SHA was checked.
One natural-churn seed was copied for both arms; no snapshot, compaction or
artificial large freelist was created. It had only four free pages in one run.

Full `strace` covered all Go threads. An independent parser joined interrupted
syscalls and selected the exact weighted-raft.db FD paths between fixed
BEGIN/END stdout markers. Startup/election/compatibility writes and Close
were outside that window. Observations were:

| 1,000 proposals | old options | candidate |
| --- | ---: | ---: |
| successful pwrite64 calls | 6,253 | 5,253 |
| successful pwrite64 bytes | 25,612,288 | 21,516,288 |
| successful fdatasync | 2,000 | 2,000 |
| successful growth fsync | 1 | 1 |

The 4,096,000-byte reduction is 15.9923% of these WAL writes. This proves a
local write-cost reduction with retained observed sync calls. It is not an
application throughput result or physical persistence qualification. Startup
old-option compatibility added one transaction outside the window (10 vs 8
fdatasync); final TxIDs differed by one (2011 vs 2010). The copied initial
files lacked published pre-run full-file SHA hashes; only their common-copy
command and equal offline stats are bound. Independent syscall audit passed
36/36 checks and records that limitation.

## Three-pair real-process screen

The declaration fixed three pairs in order
`base1, candidate1, candidate2, base2, base3, candidate3` before timing.
Baseline was clean detached `fb06520`; candidate was its frozen two-file
patch. Both used CGO_ENABLED=0, GOWORK=off, GOMAXPROCS=2, GOGC=200 and Go
1.26.0. Each fresh round used three weighted Meta processes, three RF3 Data
processes, external Auth and Gateway, raw codec, 1 MiB chunks, bbolt, backend
sync, disabled read cache/read-ahead/writeback, and continuing host workloads.

Each round had 64 setup writes, then 1,000 new 4 KiB files at c1 and c8.
Write included CreateData/WriteAt/File.Sync(true)/Close. Each worker sampled
one full readback per 64 writes; operation latency excluded that readback,
while throughput covered the worker loop. Every case then sequentially read
and byte-verified all 1,000 final files. All data stayed in isolated disk4.

The original gate required c1 median paired throughput improvement >=5%,
c8 median regression <=5%, zero errors, full verification and zero residue.

| Pair | base c1 ops/s | candidate c1 ops/s | base c8 ops/s | candidate c8 ops/s |
| --- | ---: | ---: | ---: | ---: |
| 1 | 112.222 | 112.153 | 144.889 | 142.051 |
| 2 | 111.195 | 119.423 | 137.015 | 148.297 |
| 3 | 117.075 | 115.056 | 143.449 | 144.346 |

Paired c1 changes were −0.0614852703%, +7.3996132920%, −1.7245355541%;
median **−0.0614852703%**. c8 changes were −1.9587408292%, +8.2341349487%,
+0.6253093434%; median **+0.6253093434%**. The gate is **NOT_MET** and the
candidate is **NOT_ADOPTED**. Local WAL savings do not override this result.

All six runs exited 0, with 12,000 measured writes, 12,000 final complete
reads, 192 sampled verifications and zero failures. Independent audit passed
889/889 evidence-consistency checks; a /proc scan covered 1,170 live processes
and found no references to the six owned run roots. These are small same-host
diagnostics, not formal old/current, 10k/1M, cross-host, power-loss or
multi-writer scaling qualification.

## Artifacts and remaining work

Root:
`/srv/compactfs-xfs/disk4/cpfs-raft-freelist-20261128.uotny18_/`.

- inputs.json SHA256: `93af6e1b1f24d58838881a23d890469edf912aa257eb9eb408f565dcd4770522`.
- A/B audit: `8fdf1af8123c60bc2a6bdcd5107cea58708a5aaef90b2062c3e1420a2ed6d66f`.
- A/B auditor: `d5f57ab6f8cf83ef9b89ee6584e5964cd47bd8ef02fd6cfb5020c43c52650029`.
- Syscall audit: `958cb961d71ff7d55a1a354dfa46595570cf763b2e9cc478a57d9f7da7125f86`.
- Helper source: `dc1ed0512daa403903df14da5ffdf00816f06c2a847b53bf068dcb07379660be`.

The baseline product ELF had no VCS settings even with explicit buildvcs=true;
recorded source/patch/ELF hashes do not establish independent compiler
provenance. The candidate carries its dirty-source stamp. Wrappers are frozen
separately from the underlying runner path recorded by the producer. Original
reports, worker outputs, summaries, manifests, traces and failures are retained.

The roughly 20.6× historical 10k write gap remains open. Read-only inspection
excluded 32 MiB physical preallocation and per-operation full-map placement
serialization: DataVolume is logical and placement changes only affected
records. The prior sampler retained only aggregated process I/O; it cannot
attribute the observed 2.313GB write counter to a role or database. The next
engineering step is bounded per-process I/O evidence, followed by file-specific
measurement at the actual dominant role. Do not infer a bottleneck from the
aggregate or apply this withdrawn option elsewhere. HashiCorp conversion,
operator fencing, online rebuild, cross-host and power-loss work remain open.
No /data1 data or live service was changed.

After withdrawal, restored Raft/Authority tests, root full tests, vet and
pure-Go trimmed build passed again. Logs use the `withdrawn-` prefix in the
same artifact root. New local links and `git diff --check` passed.
