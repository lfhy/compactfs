# MigrationRollout concrete quiesce proof binding

`MigrationRollout` previously required the Meta/Auth fence response to carry
non-empty valid JSON, but did not inspect the JSON emitted by the local
mutation barriers. A stale or manually constructed payload could therefore
look like a successful quiesce while the service proof was absent.

The rollout coordinator now decodes the concrete proof selected by the
evidence envelope. Meta evidence must be `files.QuiesceProof` v1 for the
source cluster, carry a non-empty Meta service identity, list at least one
namespace, use unique namespace IDs, carry a non-empty metadata instance, and
report `mutation_ops == 0` for every namespace. The physical Authority
replica ID and stable Meta service ID are separate identities. Auth evidence
must be `auth.QuiesceProof` v1 for the source cluster, the Auth node identity,
the source epoch/incarnation, and the exact `sequence` recorded in the
Authority response's `DomainApplied["auth"]` watermark. A same-generation
older Auth sequence therefore cannot be replayed as fresh fence evidence. Both proofs
must be canonical JSON with no duplicate or unknown fields. Opaque, stale,
cross-service, in-flight, or replay-shaped payloads fail closed before the
rollout can leave `fencing`.

The Authority migration handler remains package-independent and still accepts
callback-owned JSON; this check is at the operator rollout boundary where the
Meta and Auth concrete proof types are known. No wire, volume, journal, Sync,
quorum, Lease/Fencing, or migration format changed. The check is local
same-host evidence and does not provide operator drain/fence, weighted WAL or
native conversion, cross-host, or power-loss qualification.

Focused validation:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster
```
