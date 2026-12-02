# Weighted Meta native-range wiring (2026-12-02)

Weighted Meta registers `placement -> namespace` through
`Authority.RegisterNativeRange` after both native domains and snapshot
participants exist, before writerlease and consensus start. The kernel is
`93b4a7ec`; the wiring source baseline is `c990d38a`, including the independent pending-tail
recovery fix. This opts ordinary scalar
whole-file publication and explicit K3/K8 whole-file batches into the same two
synchronous Authority journal transactions for their complete final range.
It keeps every original command, native Apply/Sync, quorum and exact proof gate.
Only the kernel's complete fresh exact-pattern ranges qualify; unmatched or
coalesced slices retain the original fallback.

The registration belongs in `cmd/server/meta_raft.go`, rather than the shared
`registerPlacement` helper: that helper also serves paired/standalone assembly
without a namespace domain. Selection uses the immutable Open-validated
weighted engine identity. HashiCorp and paired retain their original paths.
No new CLI/TOML, SDK/wire or volume-format fields are introduced.

The Files fixture keeps independent native-batch and native-range switches;
existing constructors default the new range off. Twelve focused cases compare
old/new registration, actual scalar K=1 and batches K=3/8, with a real exact
proof or deliberately revoked/nil proof. On each of three authenticated weighted
voters, the final Authority journal transaction delta changes from four to two.
Original Raft commands remain K+1 in two Raft transactions for this100/0/0
fixture (local append then hard Commit), in both lanes, placement and namespace
retain one native transaction each, and namespace retains one successful real
base.Sync call. Scalar K=1 retains Store.Apply; K>1 retains Store.ApplyBatch.
RF3 PUTs remain 3K. Final proof is consumed once; nil proof still takes the
ordinary post-range Sync fallback. Original journal payload/hash chains,
per-voter canonical references/native watermarks and full payload reads remain
verified. Placement callback/transaction observations are not private placement
Sync syscall counts; its internal Sync boundary remains covered by placement's
own tests.

The Linux SIGKILL gate runs all four existing stages for each old/new lane:
before leader native ApplyBatch, after its native Sync/before Authority Applied,
after actual proof consumption/before core publication returns, and after every
SDK result is combined/durable_closed. Each child owns all three voters and
three Local-backed HTTP Data services in one process. There is no extra product
flush/Close before the last kill. The parent verifies an actual SIGKILL, cold
original journal/Raft files and original RF3 bytes, then opens the same files
with fresh runtime state. Cold native accounting, all-volume object/byte totals,
original namespace mapping, complete recovered journal and a new writer/read
are checked. A race report before SIGKILL still fails the parent.

Before/after native in the new lane, leader Last=Committed=N already includes
the original namespace tail while Applied=C remains old and the whole range
is Pending. The old lane retains its N-1 journal boundary. Each node's own cold
full hash/sequence/domain/payload chain determines whether it already contains
the placement tail: such nodes must replay through scalar Apply. A follower
that never received the range may legitimately apply fresh catch-up as a batch;
leader Pending is not evidence about that follower. The post-proof cut is N/N;
SDK-ACK cut may be >=N as ordinary lease cleanup advances the journal.

A separate real `MetaServer.Run` gate starts one weighted Meta and three Data
services, invokes scalar CreateDataWriteClose and checks combined/durable_closed
plus full 64KiB backend readback. After owned services join, it verifies each
original added journal command and counts actual Authority Tx IDs. All native
commands retain two journal writes, WAL-only writerlease commands one, except
the one final placement/namespace pair saves exactly two. Cleanup commands are
counted rather than ignored. This one-voter test proves production registration;
the Files fixture supplies the separate three-voter integration evidence.

Post-fix artifacts are under
`/srv/compactfs-xfs/disk4/cpfs-range-postfix-kn1k7hsf`.
The five-source patch SHA-256 is
`7aa479a9bd7fc9f4ca74510665f9bec3467b81702fd0e91cc5914b8853ea94f8`.
Private focused Files normal/race exited zero in15.959/20.847s; the actual
MetaServer.Run scalar gate exited zero in1.179/2.344s normal/race. Its stopped
Authority Tx delta7 counted4native and1WAL-only commands plus the2-Tx saving.
Original development artifacts remain under disk4
`cpfs-native-range-wire-esdajzj1`: int64/int test compile failure, overbroad
all-follower scalar assertion failure and its per-node correction, five actual
mechanism negative failures (no Files registration, no production registration,
skipped namespace Sync, premature Applied, forged original namespace payload).
The fixture wrapper was corrected by review to embed the concrete Bolt engine,
preserving Snapshotter/Barrier/AsyncUpdater while counting its actual Sync.
These raw originals and their manifests are preserved, not replaced by later
passing logs.

Before this wiring completed its first main gate, the original100/0/0 crash
fixture exposed a genuine weighted pending-tail availability defect. It was
reproduced from full cold original WALs and fixed separately in `c990d38a`;
see [independent recovery record](raft-pending-noncampaigner-recovery-20261202.md).
The first main failure remains in the original artifact manifest. This record
uses the corrected Raft2 expectations and new post-fix source baseline.

Main post-fix affected normal exited zero: cmd/server31.588s and Files100.806s.
Affected race exited zero: cmd/server41.079s and Files145.725s. Full repository
normal (cached), vet and pure-Go trimmed build exited zero. The original main
logs and their SHA-256 values are bound in `main-gates.json` beside the post-fix
patch. Tests use `GOWORK=off`, CGO0 except raceCGO1 and short
`TMPDIR=/srv/compactfs-xfs/disk2/t.l0YS`.

```sh
CGO_ENABLED=0 GOWORK=off go test ./cmd/server ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

This remains same-host test-process/loopback evidence. Native-range throughput
is pending an exact-ELF three-pair A/B; these tests do not qualify cross-host,
physical power loss, independently failed product processes/partitions, or full
migration/rollback. The explicit SDK K8 result is not a measurement of default
FUSE/Afero/NBD create throughput. All artifacts are isolated on disk2/disk4;
no `/data1` contents or user services are changed.
