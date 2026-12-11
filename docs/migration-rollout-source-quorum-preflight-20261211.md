# Migration rollout source quorum preflight (2026-12-11)

## Gap

The production rollout gate previously validated only static target runtime
configuration and TLS material before the first external Stop. A source Meta
cluster could therefore have already lost quorum while its HTTP endpoints were
still reachable. Stopping the old writer in that state would have made the
cutover non-reversible without a clean source drain.

## Change

`server migration-rollout preflight|step --hashicorp-target-production-preflight`
now also requires `--source-authority-config` (TOML
`[cluster.migration_rollout].source_authority_config`). The config must be an
admin identity. Its Meta seeds are probed through the existing serving-drain
status path, and the unique candidate leader is confirmed through the existing
`authority.serving_drain.status_quorum` fresh barrier.

The shared evaluator pins every observed status to the prepared migration
manifest's `Source.ClusterID` and `Source.Engine`, rejects zero endpoints,
leader ambiguity, identity/term drift, a non-stable applied cut, and any quorum
RPC failure. Active serving drains are returned as evidence but do not fail
this source-readiness query. No drain, migration hold, serving-generation,
Rollout-state, Authority or filesystem mutation is issued.

`cmd/cluster.MigrationRollout` calls the process-local callback:

- while establishing the first durable rollout state;
- again before the `prepared → stopping` transition that invokes StopCommand;
- in read-only `Preflight` with no state or with `prepared` state.

A production policy without the callback fails closed. Once Stop is durable,
resume paths intentionally do not require live source quorum; fencing evidence
and the rollout checkpoint are the authority for recovery. Non-production
rehearsals keep the prior opt-in behavior when no callback is configured.

No rollout-state version, RPC/wire field, volume format, Sync/RF3, lease,
fence, CAS or default-engine behavior changed. The new callback is explicitly
non-serialized because it carries operator credentials.

## Verification

Source commit: `23898a7d`. Product ELF SHA-256:

`c0c19ceffc62f432367bb9fc1f0868d41d9fcf868337f6809861023938d723e5`

Affected package tests:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server -count=1 -timeout=20m
ok  github.com/lfhy/compactfs/cmd/cluster  49.426s
ok  github.com/lfhy/compactfs/cmd/server   58.156s
```

Focused race tests:

```text
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster \
  -run '^TestMigrationRollout(SourceQuorumPreflightGuardsFirstStop|ProductionSourceQuorumPreflightCannotBeOmitted)$' -count=1
ok  github.com/lfhy/compactfs/cmd/cluster  2.181s

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^(TestServingDrainCLIPreflightGoAndRefusals|TestMigrationRolloutCLIParsesRequiredTargetRuntimeConfigs|TestMigrationRolloutCLIReadsTOML)$' -count=1
ok  github.com/lfhy/compactfs/cmd/server  1.346s
```

Full repository gates and pure build:

```text
TMPDIR=/srv/compactfs-xfs/disk4/v19903ee5-final-tmp \
CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout=30m   # PASS
CGO_ENABLED=0 GOWORK=off go vet ./...                         # PASS
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs . # PASS
git diff --check                                              # PASS
```

The coordinator regression proves that a source no-go before first state
creates no rollout file and invokes no external command; after the gate passes,
only the single StopCommand is observed. A separate regression proves that a
production configuration cannot omit the callback. Parser and TOML tests cover
the required new flag.

## Real network-partition evidence

Opt-in Linux test:

```text
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP=1 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=1 -v -timeout=10m
```

Result: PASS in 7.37s (package 7.385s), cluster
`8jF1VM0PAJCmi0FF6YN7mjxiVibUupSSCF6GLiJAEmo`. Three real product Meta
processes in separate network namespaces and three RF3 Data processes were
started from the final ELF. With both followers isolated by real iptables DROP
rules (10 observed DROP packets per follower), the source quorum probe failed
closed with `source Authority quorum preflight refused`. After all DROP rules
were removed, the same read-only probe passed.

The same run retained the existing distributed assertions: old leader write
rejected, replacement leader advanced, old writer fenced before lease expiry,
restarted old leader converged to
`last=52 committed=52 applied=52 head=5459c3316465cd004cd296492cea8413`.
Retained artifacts:
`/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-2103885566`.

## Boundaries

This is real same-host veth/netns/iptables multi-process evidence. It does not
prove cross-physical-host operation, separate failure domains, physical power
loss, torn writes, 24-hour retention, Kubernetes/operator behavior, HSM/KMS,
remote audit, or formal performance. The production default consensus engine
remains `weighted-raft`; HashiCorp remains explicit opt-in.

## In-process CLI chain guard

`TestMigrationRolloutProductionPreflightChainRejectsLoopbackTarget` parses the actual `migration-rollout` CLI flags, loads a live source-quorum response from the admin RPC, retains the canonical target runtime config map, and invokes `Preflight` on the constructed rollout. A loopback target is rejected before rollout state or any external lifecycle command is created. This is a product-assembly test fixture only; it is neither a built-binary operator rehearsal nor cross-host evidence.

