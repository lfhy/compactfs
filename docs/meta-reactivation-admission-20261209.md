# Meta re-election activation admission (2026-12-09)

Scope: same-host Linux netns/iptables real-process evidence. Cross-host,
physical power loss and formal performance remain OPEN.

## Symptom

The opt-in three-Meta/three-Data HashiCorp gate
`TestMetaHashiCorpIptablesNetworkIsolationNetNS` failed after its
two-follower DROP phase was fully removed:

```text
no active Meta leader: last=index=1 active but health=503 or census not converged:
Meta Files service is not published
```

`/replicaz` on the surviving process reported `role=leader`, `ready=true`,
`active=true`, `term=3`, `activation=2`, and all three members had
`last=committed=applied=19` with the same head hash. The Authority was active
and the quorum was healthy, but the Files service was never republished.

## Evidence

The leader's log contained 2,716,857 identical lines during the 200s diagnostic
wait (about 13.5k lines/s):

```text
compactfs Meta activation identity binding failed; retrying: stale file handle:
metadata authority requires recovery and activation:
Meta Files service generation unavailable or changed
(expected term=2 activation=1, current term=3 activation=2)
```

A SIGQUIT while wedged showed the owner loop at
`cmd/server/meta_raft.go` in
`store.BindAuthorityIdentity` -> placement `mutation` ->
`commitAdmitted` -> `Authority.Transact` -> `hashicorpTransact`. The Raft
engine itself was healthy: leader state, live followers, no lock or mutex wait.

The `expected term=2 activation=1` value is the retired generation left in the
placement store's publication admission. The error is the strict
`metaServiceGeneration.check` rejection, not a transport or quorum failure.

## Root cause

`BindAuthorityIdentity` is an ordinary placement commit:

```text
Store.BindAuthorityIdentity -> mutation -> commitPrepare
  -> publicationAdmission (old generation) -> generation.Admit
```

Activation installed `SetAdmission`/`SetSweepAdmission` only after the bind
succeeded. A node that had already served a previous activation therefore kept
the retired term/activation gate while trying to bind the new generation. The
new bind was correctly rejected as `ESTALE`, and the retry loop captured the
same new status while still holding the retired gate. Every re-election of a
previously active node wedged permanently: the service was never published and
`/healthz` stayed 503.

The retry path also spun hot because `continue` skipped the 100ms ticker.

## Fix

`cmd/server/meta_raft.go` now installs the new generation's admission before
binding:

```go
func activateMetaPlacementIdentity(ctx, store, scope, generation) error {
    store.SetAdmission(clusterstore.AdmissionFunc(scope.directCommitAdmission))
    store.SetSweepAdmission(generation.AdmitSweep)
    return store.BindAuthorityIdentity(ctx)
}
```

The activation attempt also backs off one second after a failed lease fence or
identity bind, so a persistent failure logs and retries at a bounded rate
instead of spinning.

No volume format, Sync boundary, RF3, Lease/Fencing or confirmation semantics
changed. The identity bind still runs under a fresh generation `ViewBarrier`
with the replicated deletion fence checked in the same prepare.

## Verification

- New unit test `TestMetaPlacementActivationBindsUnderNewGenerationAdmission`
  reproduces the retired gate (bind rejected with `ESTALE`) and then proves the
  helper installs the current generation and binds successfully.
- `CGO_ENABLED=0 GOWORK=off go test ./cmd/server`:
  `TestMetaHashiCorpIptablesNetworkIsolationNetNS -count=3` PASS
  7.71s / 8.74s / 8.77s (25.2s total), binary SHA-256
  `f63c016e6c7237e7624baef879055aa4597eb2e5d17eaed323d2f34210e437c1`.
  Before the fix the same phase failed after 203.59s at the 200s diagnostic
  deadline with the 2.7M retry lines above.
- `fs/cluster/placement` PASS 9.109s; `fs/cluster/authority` PASS 135.788s.
- `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run
  TestMetaPlacementActivationBindsUnderNewGenerationAdmission` PASS 1.048s.
- `cmd/server` full package PASS 53.646s. A first `go test ./...` run hit the
  already-recorded `testTCPAddr` probe-to-bind `EADDRINUSE` flake in
  `utils/hashicorpraft` (documented in
  [test-infra-parallel-port-retry-20261208.md](test-infra-parallel-port-retry-20261208.md));
  the package passed alone (11.558s) and the rerun of `go test ./...` PASSed
  (rc=0). `go vet ./...`, `git diff --check` and the pure-Go build PASS.

The unit test uses a real placement store and its real admission/commit path;
the bind is stopped at the admission boundary, so no local bbolt apply is
claimed. The netns run remains same-host only and does not qualify cross-host,
power loss, or production performance.

