# Authority migration fence source and target engines (2026-12-02)

A weighted source could not install the same target-HashiCorp fence required by
the production rollout evidence and conversion receipt: InstallMigrationFence
compared Destination with the currently opened source engine. It also failed to
bind Source.Engine to that engine. A real weighted runtime reproduced both
failures in the old implementation. This step fixes the Authority primitive and
its snapshot/seed compatibility; it does not complete a product migration.
The main-tree baseline is `8517af32`.

Fresh installation now binds Source.Engine/EngineVersion to the actual current
engine. Destination remains the explicit target engine/version. Existing stable
cut, identity, quorum/native-watermark, exact-ID retry/clear, pending/error and
activation gates remain. Unknown engines/versions, mismatched source and stale
cuts fail closed. The volume, journal, control-command and snapshot formats keep
their existing versions; no journal rewrite or volume migration is introduced.

Cross-engine installation additionally requires every configured voter to
advertise `compactfs.authority.migration-fence-cross-engine` version 1. A majority
is insufficient. New weighted and HashiCorp nodes advertise that capability;
same-engine installation needs only the original engine/fence capabilities.
The new public `Node.AllVoterRequiredCapabilitiesBarrier` APIs in `utils/raft`
and `utils/hashicorpraft` permit additional advertisements while matching every
required name/version exactly. They retain the respective existing fresh
all-voter identity, term/configuration and lifecycle checks, and no result cache.
The original `AllVoterCapabilityBarrier` still requires exact set equality.
Malformed, duplicate, missing and wrong-version capabilities are rejected.

Rolling compatibility is deliberately limited: a new leader accepts old base
advertisements for a same-engine fence. An old leader still runs its old exact
comparison and can refuse a mixed set with new extra advertisements. Upgrade or
transfer to a new leader before those control operations; this is fail-closed
compatibility, not an uninterrupted old-leader rollout guarantee. Cross-engine
installation is refused before a control proposal whenever any voter lacks the
new capability, and definite refusal leaves the source runtime usable.

Snapshot fence control records retain the engine that owns their consensus
control entry. Neutral images require that owner to equal the source or the
legacy destination. Local restore accepts the control owner or the explicit
target, and rejects unrelated engines, versions, missing control and bad digests
before native Restore, including when an identical fence is already installed.
A restored target may retain source control provenance. This helper validates
compatibility and preserves fencing; it does not authorize fresh import or
serving. Existing authenticated engine envelopes, target manifests, receipts,
initializing markers and first-start sidecars remain separate checks where those
workflows require them. Ordinary pre-materialized runtimes do not acquire new
mandatory manifest/receipt/sidecar requirements from this fix.

The seed executor already supported legacy source-engine Destination through a
normalized copy used for the receipt digest. That path was usable and remains
supported. It now also accepts a newly installed target-engine Destination;
the durable fence then matches the receipt without changing any field. Source
cut and migration-ID bindings remain exact in both lanes.

Tests cover a real weighted source install/retry, fenced reads/writes, fenced
snapshot, unchanged durable fence passed into receipt validation, cold reopen,
explicit clear and a subsequent write. Three authenticated network voters test
mixed advertisements, zero control append on refusal, successful upgrade and
leader replacement with exact-ID clear. The generic HashiCorp API is exercised
with three real mTLS voters. The restore-order test uses real FSM hooks and
controlled native participants: a valid owner restores once per domain; an
unrelated owner restores zero participants and performs no Authority DB write.
All are same-host tests, not cross-host or physical-power-loss evidence.

Private counterexample and validation artifacts are retained under
`/srv/compactfs-xfs/disk2/mf.cATl` (credentials/raw logs stay outside Git).
The frozen implementation patch SHA-256 is
`c7fbda703bf655465543f597f58c70e3512a72253f87b7e5d9864621e5bea372`.
`old-counterexample.log` exited 1: target-HashiCorp fence rejected and mismatched
Source.Engine accepted by the old code. Its SHA-256 is
`cbbe268bdd17a3cd2a8fdb0a2c3a0f42b3ea0cc20e658d7f4e4207748617f804`.
Earlier focused fixture/capability-contract failures are retained alongside the
successful final private runs; they were fixed rather than hidden.

Main-tree validation uses `TMPDIR=/srv/compactfs-xfs/disk2/t.l0YS`, `GOWORK=off`,
CGO disabled except for race:

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./utils/raft ./utils/hashicorpraft
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority ./utils/raft ./utils/hashicorpraft
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

All final commands exited zero. Main-tree normal package times were Authority
75.862s, weighted Raft 29.005s and HashiCorp Raft 9.412s. Full repository tests
passed (Files 86.101s; some other packages cached), followed by vet and pure build.
The final serial race run passed: Authority 113.718s, the two utility packages
cached from their earlier successful race runs (30.549s and 12.228s).

The first main-tree race invocation actually exited 1 (Authority 102.076s):
existing admin_migration fixtures could not bind fixed `127.0.0.1:23001` while
normal/race suites overlapped in separate processes. Its bind errors remain in
the tool transcript; they are not relabeled PASS. All normal/private runs had
finished before the full affected race command was repeated serially, without
removing or narrowing tests. `main-race-serial.log` records the successful repeat
in the private artifact directory. Fixed-port test-suite interference remains a
harness limitation; avoid overlapping these suite processes.

Final gofmt, new local links and staged `git diff --check` were checked.

The private JSON runs report 9 Authority and 3 weighted-Raft skips in each mode:
helper-only entry points, the golden generator and opt-in netns/first-start/
materialize-restart gates. These are not counted as executed qualifications.
The final complete authenticated product rollout, external drain/fence and
rollback rehearsal remain OPEN, as do cross-host and physical power loss.
No throughput improvement is attributed to this correctness fix. Data and test
artifacts remain on isolated disk2/disk4 paths; `/data1` is untouched.
