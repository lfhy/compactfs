# Native placement batch/proof SIGKILL recovery (2026-12-02)

This step closes four outer process-crash windows for the native placement
range plus exact whole-file batch proof. It adds Linux tests and test-fixture
hooks only; production code, volume/WAL formats and confirmation boundaries are
unchanged. Main-tree baseline: `b2f3a340`; private overlay baseline: `8517af32`.
The preceding [normal integration](files-native-batch-proof-integration-20261202.md)
is now complemented by actual abrupt process termination.

Each K=3 case launches an owned child containing three authenticated network
weighted Authority voters and three HTTP Data services with independent Local
object directories. The parent checks the exact child PID, calls Process.Kill,
and verifies SIGKILL wait status. No child Close runs. All three voters die in
one child: this is not three independently killed product processes, cross-host
or physical-power-loss evidence. SIGKILL leaves the host kernel/cache running.

| Kill boundary | Authority cold Last/Applied | Placement marker | Namespace marker |
|---|---|---|---|
| Before leader Store.ApplyBatch | N-1 / C, Pending | previous P | previous namespace |
| After real native Apply/Sync, before Applied | N-1 / C, Pending | N-1 | previous namespace |
| After real proof Confirm returns used=true | N / N | N-1 | N |
| After SDK receives three durable_closed results | at least N / at least N | N-1 | N |

N is the namespace tail of the four-command final range; C is the preceding
applied cut. In the focused fixture N=14, C=10, previous placement=10 and
previous namespace=6. Cleanup may advance the SDK-return cut (observed 15/15),
so that case checks a lower bound rather than inventing an exact final head.
There is no cleanup flush, product Sync, Close or cut-equality wait between SDK
return and the witness/kill. The witness itself is written/synced in its own
file; it is diagnostic evidence, not a product durability operation.

Before reopening anything, the parent opens the original leader databases
read-only. It checks the complete Authority journal hash chain and native
markers, and independently validates weighted hard-state/log checksums and the
entire original committed final Raft range. In the first two cases the namespace
command is still only in Raft: the cold check explicitly requires that tail,
not merely the shorter Authority journal.

The reopen fixture validates all original Authority, placement, namespace and
Raft databases exist and never calls Initialize on them. Fresh RAM, sessions
and network endpoints use the original IDs/incarnations. Ordinary activation
FenceAll remains. Recovery asserts all names/mappings, exact original canonical
references/descriptors, every individual RF3 Local object's complete bytes/hash,
all record-derived volume Objects/EncodedBytes, and converged placement,
namespace and writerlease watermarks on all voters. A real ViewBarrier+Export
checks the recovered original payload/hash chain including the namespace tail.
A new scalar whole-file writer then commits and fully reads back successfully.

The race-enabled child uses halt_on_error=1. Since SIGKILL bypasses the normal
test-runner race-exit check, the parent additionally rejects any DATA RACE
report from the child output. A private deliberately racy overlay reached the
boundary, was actually SIGKILLed, and was then rejected by this parent check
(exit 1, 0.660s). That negative source is separate from the committed tests.

Artifacts remain under
`/srv/compactfs-xfs/disk4/cpfs-files-crash-3r83om6n`.
The frozen patch SHA-256 is
`ecb3b159f10bbecb7b48ce47bc8263029d042b73d44148da7cfa8540f26c4e92`.
The final focused ordinary count=3 run passed in 19.787s (12 kill subcases),
and race count=1 passed in 8.805s (4 kill subcases), each also running the native
proof/nil-proof and original scalar-fixture regressions. Their log SHA-256s are
`3a971c84d3542bd543220aebb52f5d7ef7c332fc52054f1999717287e034f028`
and `58ef0392248dbcaf46de888f1ba2bd33862d0f1fe16a69afc99aca1ec1f25b1c`.
The post-kill race negative log SHA-256 is
`0239f71bf3ad73eb49c1cd6077db24b98525755117d96da362a64ec02c81df93`.
Earlier compilation/fixture revisions and negative logs are retained separately.

Main-tree commands use short isolated TMPDIR
`/srv/compactfs-xfs/disk2/t.l0YS`, CGO disabled except race, and GOWORK=off:

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

All final main-tree commands exited zero: complete Files ordinary 89.573s,
complete Files race 131.214s, full repository test (result cache reused), vet and
pure trimmed build. `main-files-normal.log`, `main-files-race.log`,
`main-repository-test.log` and `main-gates.json` retain the integrated results
separately from the earlier frozen overlay evidence. Gofmt, new local links and
staged `git diff --check` are checked before commit.

All helper TMPDIRs are children of the parent-owned case directory so SIGKILL
cannot leave default fixture databases in a shared temporary directory.
No `/data1` writes, user-service stops or user-data cleanup occur.

Still OPEN: placement's private transaction-to-Sync interruption, separate
product-process failure/partition with this combined optimization, full
production migration/rollback, formal old/current and scalar/export performance,
cross-physical-host operation and physical power loss. This test supplies no
throughput result and does not extend the [K8 diagnostic](wholefile-k8-three-round-8b1de811-20261202.md)
to scalar FUSE/Afero/NBD.
