# Files writer lease acquisition range screen

**NOT_ADOPTED.** The c8 paired median gain is 4.9902600961%, strictly below
the unchanged 5% gate. All candidate implementation and new tests are retained
in the artifact, and the shared tree is restored to `8986159`. Production Files
still uses scalar Acquire. The separately committed [WAL-only range kernel](authority-wal-range-apply-20261128.md)
remains available; this report adds no production Files callback, stats or RPC.

The candidate is an independent step on clean kernel baseline `8986159`.
It connects the actual direct.begin path to the explicit WAL-only batch
application implemented in that commit. It preserves the original individual
commands and confirmation boundaries.

## Candidate implementation

- `fs/cluster/files.ServerConfig.AcquireBatch` is an optional local composition
  callback. It must use the same durable lease manager, preserve input order
  and identities, honor every caller context, and return exact potentially
  committed tokens on an unknown result. Nil preserves scalar acquisition.
  Construction requires the existing batch release cleanup capability.
- The weighted Meta assembly supplies `leases.AcquireBatch` through the same
  immutable namespace generation scope for default and dynamic children.
  HashiCorp, paired and other assemblies retain their scalar paths. Append
  also remains scalar. FUSE, Afero and NBD reach this shared remote files path;
  there is no export-specific storage option, CLI/TOML or wire change.
- A per-server atomic count before fresh Gate is only a concurrency hint.
  Singleton requests take the original scalar path without a collection delay.
  Concurrent admitted owners enqueue into one MaxPlans-bounded queue. A worker
  outside Server.mu/file.mu/Authority gate collects at most 64 requests over
  one absolute, nonextending 1ms window; an earlier caller deadline/cancellation
  or a full group ends the wait. This is a scheduling window, not a lease TTL.
- Each original RPC retains its pending slot, mutation pin and pre-reserved
  cleanup permit until it receives its result, even after cancellation.
  Selected contexts constrain the whole batch. Unknown nonzero records are
  handed to the original owner's deferred exact cleanup before returning an
  error; no error causes scalar replay. Malformed results cannot install plans.
- Close joins RPC owners/reaper before sealing the collector and cleanup
  queues, then joins the independent worker outside the state lock. A timeout
  retains ownership for an explicit Close retry. Callback panics become errors
  so the sole worker cannot strand owners. Invalid extra records receive a
  synchronous cleanup attempt in chunks of 64 with one 5s total context before
  any owner result is published; this adds no overflow goroutine or WaitGroup
  producer. Malformed callbacks cannot promise successful durable cleanup.
- `(*files.Server).AcquireBatchStats()` exposes monotonic local callback
  attempts/requests/max batch. Weighted Meta prints a single summary only
  after successful service shutdown. Attempts, including failures, do not prove
  committed transactions. No write-path logging or new network RPC was added.

No volume, lease event, Authority Entry, Raft WAL, wire or snapshot format
changes. NoSync remains disabled; quorum, native Sync, Apply completion, RF3,
CAS, generation admission and fencing remain. Local scheduling resources do not implement
distributed consistency.

## Root checks and failure retained

Artifact root:
`/srv/compactfs-xfs/disk4/cpfs-files-acquire-range-20261128.p9uq_mlr/`.
Tests and workloads use isolated disk4 directories; no `/data1` content or
service was modified. Normal commands use CGO_ENABLED=0/GOWORK=off; race uses
CGO_ENABLED=1. Go is 1.26.0 on Linux/amd64.

| Final root gate | Result | Wall seconds |
| --- | --- | ---: |
| affected files/server | PASS | 27.555 |
| race files/server | PASS | 51.079 |
| go test ./... | PASS | 31.306 |
| go vet ./... | PASS | 1.544 |
| trimpath pure-Go product build | PASS | 3.223 |

Final `qa.json` binds 1,410 Go/module inputs unchanged before/after execution,
SHA-256 `5234c8eca6bfe3d5270fda558938f4af77c2cb4c03e8d7bfae69306238f23e2f`.
Candidate ELF SHA-256:
`b4a9811b53ae4e9e038d6522a22db67f7600ce2e78ae34cb9443be4c575e84db`.
Clean baseline ELF SHA-256:
`2e17dca14774cbba2384ec43681f38c7299c8df5c19a31249596891905e8b08f`.
It is explicitly a dirty candidate on parent `8986159`, separately bound from
the clean baseline ELF and the fixed baseline SDK.

Ten new top-level tests cover real authenticated WebSocket owner/cleanup
boundaries plus virtual-clock collection, earlier deadline/cancellation,
64-request bound and identity/order, singleton/nil/append compatibility,
callback panic, malformed records and Close with queued/canceled owners and
late expired/Fence0 unknown tokens. Controlled lease providers isolate Files
ownership; the production Authority durability proof belongs to the kernel
tests and the separate real cluster screen.

The first final QA passed normal but failed the new Close test under race:
the fixture assumed two requests would finish snapshot/queue arrival within
1ms after a Gate barrier. That scheduling assumption was invalid. Only the
tests changed: an idle worker joins, real RPC owners actually enqueue, then the
worker starts. All original assertions and the production window remain.
Both new test groups passed 20 normal/race repetitions before full QA reran.
`qa-v1/` retains the original failed log, command and source binding; successful
v2 results do not rewrite it. Candidate Go files and patch are separately
archived, including the new tests.

## Declared actual cluster screen

`plan.json` was written before execution. Three alternating candidate/baseline
pairs use exactly six fresh clusters. Each case warms 64 files once, writes
1,000 raw 4KiB files with one independent SDK writer, fully reads all 1,000,
then writes 1,000 with eight SDK writers and fully reads those 1,000.
Backend confirmation is unchanged. The topology is three equal weighted Meta
voters, three RF3 Data processes and external Auth/Gateway on one host.
The host has 96 logical CPUs on two Xeon Gold 6336Y sockets and kernel
6.12.0-211.73.1.el10_2.x86_64. This is a shared host. Storage uses 1MiB
chunks, raw CPU handling, no FPGA, no writeback/read cache/read-ahead or metadata
backup; Data volumes are 32MiB with 64 objects/64 slots. Voter weights are
1/1/1 and election priorities 100/80/60. OS caches were not dropped; reads follow
writes. GOMAXPROCS=2/GOGC=200; one fixed producer and clean-baseline SDK serve both
product ELFs. No owned build, test or other benchmark overlaps measurement.

The unchanged gates are c8 paired median throughput gain at least 5%, at least
two positive c8 pairs, c1 paired median change at least -2%, zero operation
failures, observed multiple-request cohorts and actual Authority transaction
reduction. Raw worker measurement envelopes determine throughput.

`methodology.json` froze before the first case. The baseline already includes
range Apply, so a catching-up baseline follower can merge lease applications;
baseline transaction savings are not assumed zero. The offline reader opens
only stopped databases, checks original Authority/Raft entries and local stable
cuts, and compares the exact common committed prefix across three replicas.
Each full tail is retained separately because ordinary sequential shutdown can
leave different legitimate tails. RF3 inventories, process identity sidecars
and ownership cleanup are independently checked.

For each actual closed DB, the original scalar cost upper bound is
U=2+2*native_commands+lease_commands. Native commands retain their original
two Authority transactions; only writerlease registers WAL-only range staging.
Estimated lease transactions are actual_TxID-2-2*native_commands. Both raw
transaction totals and this command-normalized lease transaction rate must
decrease over the pooled cases. They include warmup, reads, heartbeats and
shutdown and are not an exact c8-stage attribution. Callback attempt counters
are a separate observation.

## Measured result and withdrawal

| Pair | c1 baseline | c1 candidate | c1 change | c8 baseline | c8 candidate | c8 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 109.079 | 115.768 | +6.1315169842% | 132.492 | 146.244 | +10.3790753932% |
| 2 | 110.578 | 109.672 | -0.8191979605% | 137.464 | 141.504 | +2.9392174307% |
| 3 | 110.613 | 113.448 | +2.5634962133% | 139.140 | 146.083 | +4.9902600961% |

Rates are operations/second from unrounded raw SDK nanosecond windows. The c1
paired median is +2.5634962133%; c8 is +4.9902600961%, with 3/3 c8 pairs positive.
The candidate passes correctness/transaction evidence but fails the declared
throughput gate. The value is not rounded to 5%, the threshold/configuration
was not changed, and no selected case was rerun.

The six cases complete 12,000 measured writes, 12,000 full byte readbacks,
384 warmup files and 192 sampled checks, with zero operation failures. This
creates 12,384 workload files, below the 1M cap. Each case owns 20 processes
(8 servers plus 12 SDK workers); all 120 owned identities have exited.
Each case has 2,064 regular files/2,160 namespace entries and at most 1,000
records in a measured stage. Physical RF3 files at the final checkpoint are
12,384 per case; checkpoints do not measure a continuous peak.
Independent audit passes 740/740 checks: exact measurement windows, generated
payload identity, frozen shared SDK, process sidecars, complete RF3 inventories,
original Authority/Raft commands, stable cuts and common-prefix bytes. In this
run all three full tails also happen to agree at 10,487 entries per case; full
tail equality was not a precondition invented from the result.

The three candidate callback attempt summaries (calls/requests/max) are
239/565/5, 240/546/5 and 260/626/5. Offline closed-DB evidence separately shows
actual whole-case Authority transaction totals:

| Pair | Baseline three-Meta Tx.ID sum | Candidate sum | Reduction |
| --- | ---: | ---: | ---: |
| 1 | 50,541 | 49,563 | 978 |
| 2 | 50,541 | 49,623 | 918 |
| 3 | 50,541 | 49,443 | 1,098 |

Pooled totals are 151,623 versus 148,629 (2,994 fewer transactions), with identical
57,222 native and 37,161 original lease commands per side. The derived lease
Tx/command rate is 1 versus 0.9194316622265278. Baseline savings happen to be zero
in these cases, but were not assumed zero. These are whole-case observations,
not proof that every attempted callback committed or exact c8-stage attribution.
They demonstrate that real grouping/application transaction reduction alone did
not reach this screen's throughput gate. No wall-time percentage is attributed
to native Sync from these counts.

`matched-audit.json` SHA-256 is
`7a64a6485107ea17961af14045dc128727b189880e6746ada79aaec5f661b59e`.
The original producer report/summary/manifests, SDK/process sidecars, stopped
DBs, raw tails and ELF bindings remain in the artifact. A separate final ledger
passes 1,611/1,611 rehash/provenance checks; it does not create new performance
criteria. `final-evidence-audit.json` SHA-256 is
`1759a4289b5db314c47cb49d51d56535fac1022bbf82142a8e344ebe599401fc`.
The earlier overly strict baseline-zero audit draft was corrected and retained
before any case ran, with the final method frozen separately.

All five modified candidate files were restored; three new Go files, including
two new test files, were moved to `parked-source/`. No existing repository test
was removed. Exact candidate copies also remain in `candidate-source/`, and
`candidate-go-module-source.tar.gz` contains all 1,410 bound inputs (SHA-256
`441b0c6938cdf787f19c0b689d77960f740290e1a90168411adbb6fa821d91ff`).
`withdrawal.json` records only these owned paths.

After withdrawal, `restored-qa/` confirms the original 1,407 Go/module inputs
match clean `8986159`, SHA-256
`ffc816d47a6aac02f52ac86367c2cc11f4b5521fa504e954e41d1d5aca04e27b`.
Affected tests, full tests, vet and pure trimpath build pass again
(29.406s/29.610s/0.471s/1.328s). This commit changes documentation only; the
candidate's passing race results do not imply that its Files API was shipped.


## Qualification that remains open

This is a same-host diagnostic screen, not the formal old/new matrix or current
1M qualification. Historical approximately 20.6x single-writer write gap remains
open; this test cannot remove that gap by inference. Cross-physical-host,
physical power loss, HashiCorp WAL/native migration and operator fencing,
RAID/EC online rebuild writes and the remaining acceptance matrix items remain
unfinished. No process crash, unit test or loopback result supplies physical
failure evidence.
