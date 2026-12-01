# Create-with-lease three-pair c=1 A/B

## Declaration and identity

This run used the fixed smoke workload: one independent SDK process at c=1,
1000 files, each with `CreateData`, a 64 KiB `WriteAt(0)`, `Sync(true)` and
`Close`. Every case created a fresh namespace and a fresh local cluster with
one Gateway, one Auth, three weighted Meta voters and three RF3 Data
processes. All data lived under `/srv/compactfs-xfs/disk4`; `/data1` and user
services were not touched.

- Baseline product: `ab640415890245f9a6673f38a0ec818ebf5eacdf`,
  ELF SHA-256 `1270cf24c7eab98c058210aa80637343ab37bffb289a71b937a3085f6835690d`.
- Candidate product and harness: `addeb166`,
  tree `5b6ebf538756dc94a6fea997024d6b60713b7224`,
  ELF SHA-256 `ab9e19795ad824bde62868adc8915506b59387b2525e2c2e2965dfdeab8d149e`.
- Runner client SHA-256
  `ecf944893b4db3668dbad9f284ace34b91da05749c6d3af677358516e97e903b`.
- Harness SHA-256
  `f8b13b043a0688a477b0e5acd8ff5a3d2f5f1c8c69a125e20fc4c26c05424473`.

The predeclared gate was at least two positive pairs, a paired c=1 median of
at least 5%, zero failures, and successful RF3 and cleanup checks.

## Result

| Pair | Baseline ops/s | Candidate ops/s | Candidate delta |
|---|---:|---:|---:|
| 1 | 104.480427 | 108.356969 | +3.710304% |
| 2 | 105.298017 | 108.815676 | +3.340669% |
| 3 | 106.533878 | 108.239943 | +1.601430% |

All three pairs were positive, but the paired median was **+3.340669%**.
The result therefore does **not meet** the 5% gate. It is not adopted as a
formal throughput result or as the production default.

All six complete smoke cases reported `success=true`, 33 stages, zero failures,
one RF3 checkpoint, and no still-running owned process. The baseline c=1 stage
recorded 1000 scalar creates. The candidate c=1 stage recorded 1000 actual
create-with-lease responses and no scalar fallback. At c=2, each candidate case
reported 995 with-lease and 5 scalar creates; the counters preserve that
distinction instead of inferring success from negotiated capability.

The optimization combines the namespace create and writerlease Acquire into
one ordered weighted Raft range. It reduces durable Raft ranges/proposals from
about three to two per file; it does **not** reduce the five application-domain
payloads. It preserves the ordered native Apply plus Sync for each domain and
is not cross-domain transaction atomicity.

## Rejected predecessor runs

The two earlier rounds remain INVALID rather than being silently retried:

- `e2e-20261202a` routed 32-way seed setup through create-with-lease and hit
  EAGAIN; setup now remains scalar.
- `e2e-20261202b` completed c=1 but hit a cleanup-permit EAGAIN at c=2 after
  502 operations; the handler now falls back before proposal when cleanup
  capacity is unavailable.

One pair2 baseline attempt in the final round failed before workload startup
because an isolated temporary HOME lacked `GOMODCACHE` and dependency download
timed out. Its original failure is retained. Only that pre-workload baseline
was continued with the already frozen runner client and explicit disk4 caches;
the workload, ordering, binaries and thresholds were unchanged.

The machine-readable result and original evidence are
`/srv/compactfs-xfs/disk4/cpfs-perf-createlease-20261202a/e2e-20261202c/RESULT_FINAL.json`
and `.../RESULT_FINAL.md`. This is a same-host loopback diagnostic at the
1,000-file bound. It says nothing about cross-host performance or physical
power loss, and the historical 20.54x old/current gap remains OPEN.
