# Started-rollback control RPC during active Files retirement

Date: 2026-12-11

## Symptom

The real six-member started-rollback product lane failed once at `a3d32ab6`
during a retained `-count=3` run:

```text
read installed target fence: migration rollout rejected:
dial Authority operation RPC: failed to get reader:
failed to read frame header: EOF
```

The failing iteration stopped after 8.73s. The other two iterations of the same
`-count=3` run passed (the final one in 16.24s; package 41.273s). The retained
root is:

```text
/srv/compactfs-xfs/disk4/mw-six-current-a3d32ab-count3.Re4N3V
```

The failure occurred after the migration rollout had already reported
`checkpoint=owner_drained`. The rollout then dialed the old leader's
`/v1/control` endpoint to read the installed target fence and got EOF while the
serving Files generation was retiring.

A later rerun of the unmodified `a3d32ab6` product ELF passed all three
iterations, so this is a timing defect in the retirement window, not a
deterministic every-run failure. The original binary must not be described as
reliably failing.

## Cause

`MetaServer.Run` routes every HTTP path to the currently published
`metaPublishedFiles` generation while one exists. Retirement (`closeServices`)
closes that generation's Files RPC server. A mutation such as migration
`fence+begin` can start retirement while its own response is still being
consumed. A new authenticated `/v1/control` request that arrives after that
response, but before the published generation pointer is cleared, was still
delivered to the dying Files server and failed with a transport EOF.

Control-plane RPCs must remain answerable during the retirement window. The
files generation is no longer the right carrier for them once retirement has
started; the stable bootstrap RPC server still is.

## Fix

`cmd/server/meta_raft.go` adds a `controlBootstrap atomic.Bool`:

- `closeServices` sets it before any retirement work begins.
- Publishing a new Files generation clears it before the generation is
  installed.
- The root HTTP router keeps serving `/v1/control` from the Files generation
  while it is active, but sends `/v1/control` to the stable bootstrap handler
  as soon as retirement starts.
- Every other path keeps the existing Files routing. Serving admission and the
  applied migration fence still reject data work at the retired generation;
  this change only keeps the authenticated control endpoint reachable while
  that generation drains.

`metaControlUsesActiveFiles` contains the routing decision so the boundary is
covered without standing up a cluster. The helper is intentionally pure; it
does not alter authentication, fencing, leases, CAS, receipts, Sync or close
semantics.

## Verification

Focused unit and race:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaControlUsesActiveFilesOnlyOutsideRetirement$' -count=1
PASS

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^(TestMetaControlUsesActiveFilesOnlyOutsideRetirement|TestMigrationRolloutCLIStartedRollbackRequiresExplicitRuntimeInputs|TestValidateStartedRollback.*|TestLoadStartedRollback.*|TestStartedRollback.*|TestPrepareStartedRollback.*|TestClassifyStartedRollback.*|TestBindStartedRollback.*|TestResolveStartedRollback.*)$' -count=1
ok github.com/lfhy/compactfs/cmd/server 6.996s
```

Product ELF built from the fixed tree with
`CGO_ENABLED=0 GOWORK=off go build -trimpath`:

```text
a351d20a027804d22e5fbd50ff124c8477606012cf415c975774864a1c5e2c23
```

The same ELF completed the real six-member started-rollback lane three times
consecutively (`-count=3`, package 49.764s; observed 16.41s and 17.04s at the
ends of the run), plus one fresh run from a new root:

```text
PASS 17.02s
ok github.com/lfhy/compactfs/cmd/server 17.047s
```

Evidence roots:

```text
/srv/compactfs-xfs/disk4/mw-six-control-fallback.HLBcxR      (3/3)
/srv/compactfs-xfs/disk4/mw-six-control-fallback-final.oo1SK5 (1/1)
```

Each run completed the migrated AddVoter/InstallSnapshot cold restart,
fence+begin at cut 47, operator snapshot before prepare, both coordinator
SIGKILL windows, six target stops/proofs, six whole-root control copies,
control-only election, quarantine, exact End `closed`, post-closed readback and
a new write from the control roots, and left the weighted source byte-identical
and fenced.

Repository gates:

```text
CGO_ENABLED=0 GOWORK=off go test ./...   PASS
CGO_ENABLED=0 GOWORK=off go vet ./...    PASS
CGO_ENABLED=0 GOWORK=off go build -trimpath -o <isolated>/compactfs .
```

The isolated build produced the exact ELF hash above.

## Limits

This is same-host loopback evidence. External product child processes are not
race-instrumented. It is not cross-host, physical power loss, 24h retention or
formal performance evidence, and it does not change the production default
engine, which remains weighted.

