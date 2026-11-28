# Multi-Writer per-process I/O diagnostic

The benchmark now retains identity-bound, per-process CPU/RSS/I/O evidence.
This fixes missing attribution and unsafe PID-only counter continuation; it is
not a throughput optimization or a new performance qualification. Production
Go code, distributed APIs, volume format, Sync/quorum/Apply and RF3 boundaries
are unchanged from parent `1b3a2e1`.

## Collector and evidence contract

`scripts/benchmark-multiwriter.py` assigns Gateway/Auth/Meta/Data/writer roles
at assembly. ProcSampler copies each owned PID/PGID/starttime, checks identity
before and after reading `/proc/<pid>/io`, and permanently quarantines identity
changes. Four required nonnegative counters cannot default to zero. Missing
observations remain unavailable; single observations and counter regressions
are explicit. Regressed CPU/I/O deltas are excluded from totals. Valid-prefix
observations survive process exit or identity change. CPU retains actual stat
observation bounds and ticks; aggregate CPU remains sum(ticks)/CLK_TCK.
RSS remains the sum of individual peaks, not a simultaneous aggregate peak.

At most 128 explicit processes are accepted (current matrix maximum: 40).
Only first/last observations and bounded error counts are kept, with no sample
history. Stage/timeout failure stops and joins the sampler; a still-running
thread cannot be summarized. Worker wait/reap precedes final sampling, so its
last fraction may be absent. These are sampled observations, neither exact
stage windows nor process lifetimes. Linux I/O counters are not physical-device
traffic; rchar/wchar also include non-storage I/O.

Each retained `results/<stage-key>/process-resources.json` holds full rows.
Report/summary retain the original numeric aggregates plus version, clock,
coverage counts and a `processes_file` path/bytes/SHA/row-count reference.
The runner stops processes but retains its work directory and sidecars.
The independent evidence verifier safely reopens sidecars, checks their
identity/arithmetic/aggregates and shares the original per-stage byte/token
budget with worker files. Historical raws are not rewritten or retroactively
attributed. The verifier still returns INCOMPLETE without full qualification.

The first no-load full-matrix construction found that embedding rows alone
would use 828,418/841,800 structural tokens for evidence/full, exceeding the
unchanged 300,000 limit before other report fields. The original rejected
construction is retained. The actual publisher/no-load v2 model reduces the
resource subgraph to 15,278/15,560 tokens; its largest 40-row sidecar is 59,117
bytes/3,767 tokens and every sidecar passes independent semantic validation.
Other report/worker fields are excluded from that model, so it does not qualify
a full profile or combined stage budget. Sidecars avoid duplicating these
thousands of rows in report/summary; this is a reporting bound, not a workload
change. The unit tests separately retain combined-stage budget rejection.

## Actual run

Artifacts are retained in
`/srv/compactfs-xfs/disk4/cpfs-process-io-20261128.34l43lki/`.
`v2/` contains the successful run; first-attempt failures remain alongside it.
The frozen producer SHA is
`f8b13b043a0688a477b0e5acd8ff5a3d2f5f1c8c69a125e20fc4c26c05424473`;
product ELF SHA is
`f927ddc4687f9cd947365421c5d8168851287206e823fb1a949a5d0e66bb0556`.
The ELF reports Go 1.26.0, parent `1b3a2e1` and modified=true. Inputs/patches
explicitly bind dirty instrumentation; all 1,397 tracked Go/module inputs
are separately hashed. This is not a clean-source formal A/B. Later test and
verifier additions have their own final validation, not the earlier run's hash.

The same-host loopback cluster had three weighted Meta voters (weights 1/1/1,
priorities 100/80/60), three RF3 Data processes, independent Auth and Gateway.
CGO_ENABLED=0, GOWORK=off, GOMAXPROCS=2, GOGC=200; isolated disk4, raw 4KiB,
backend Write/Sync/Close; existing workloads/page cache retained. One warmup
of 64 writes preceded 1,000 writes at each c=1/c=8, every 64th write sampled,
then all 1,000 final files per cell read back with exact content checks.

| Sampled counter | c=1 | c=8 |
| --- | ---: | ---: |
| Total write_bytes | 2,295,656,448 | 2,232,791,040 |
| Three Meta write_bytes | 2,163,978,240 | 2,095,476,736 |
| Meta share of sampled write_bytes | 94.264% | 93.850% |
| Three Data write_bytes | 131,678,208 | 137,306,112 |
| Three Meta CPU seconds | 13.03 | 13.13 |
| All sampled CPU seconds | 17.12 | 17.65 |

Observed throughput was 113.605/141.723 writes/s. Without a matched baseline
these are diagnostic observations, not a speedup. All 2,000 measured writes,
2,000 full readbacks and 32 sampled readbacks succeeded; RF3 checkpoints and
producer cleanup passed (20 owned processes, zero surviving owned groups).
All service rows have no sampling errors. Reaped writers have final
stat_unavailable errors as explicitly reported; their tail is not reconstructed.

These observations locate most sampled write traffic in Meta processes, not
in a particular DB or syscall. They do not retrospectively attribute prior
2.313GB aggregates. Next trace exact Meta database FDs and successful
pwrite/Sync calls while keeping the confirmation contract, before selecting
another implementation candidate.

## Validation and retained failures

Independent actual-run audit: 514/514 checks, including all five sidecars/52
PID rows, raw owner stat identities, full payload regeneration, three RF3
backends each with 4,128 matching paths/bytes, and a fresh process scan. Audit
JSON SHA: `87a78762fc7e24387ae384d8746b8549d27593154d2d6eb3b789ada8859ca898`;
script SHA: `ec39d3b6a46a0c8855ee74282b55cd30d6caa58c1464f7288e9680b12cf4fb6c`.
Its first version had one erroneous assumption about TimeoutExpired formatting;
the original 507 PASS/1 FAIL audit and inputs remain as `.v1` artifacts. V2
checks the actual repr and the separate human-readable timeout log. The new
independent evidence-verifier method also reopened all actual sidecars; it
still does not grant full-matrix qualification.

Benchmark tests: 55; comparison consumer: 46; formal verifier: 65; independent
evidence verifier: 129 in both default and PYTHONINTMAXSTRDIGITS=0 modes. Full Go
tests, vet and pure-Go trimmed product build passed. No Go files changed,
so no new Go race-instrumented run is claimed. Original Sync and crash tests
remain in the full suite.

The first benchmark test run exposed a FakeRangeProcess signature that did
not accept the new role; only the fixture signature/metadata was adapted,
without removing assertions. That first failure is described in
`first-unit-failure.txt` and its full tool transcript, rather than presented as
a captured successful test run. The first actual diagnostic timed out building
its SDK at 180 seconds and never started a cluster. V2 explicitly uses the
existing module cache and a fresh disk4 Go build cache; no global Go config
or proxy changed. The original failed report/summary/manifest/log remain.
The exact cause of the initial build delay was not isolated.

The first unchanged verifier suite failed its real UID65534 traversal test:
`/srv/compactfs-xfs` is 0700. The successful rerun used a private mount
namespace, binding a new isolated disk4 directory over `/tmp` only inside
that namespace. No global mounts or parent permissions changed, and all test
files remained on disk4. Original failure and namespace/mount records remain.
New local Markdown targets and diff whitespace checks passed; four existing
historical broken link targets are listed in `local-link-review.json`, not
reported as newly validated links.

Historical 10k current/legacy write gap (~20.6x), full group commit,
HashiCorp WAL/native migration and operator fencing, online rebuild writes,
cross-physical-host and physical-power-loss qualification remain OPEN.
