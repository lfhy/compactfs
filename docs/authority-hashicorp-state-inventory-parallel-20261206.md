# HashiCorp state inventory bounded scan

2026-12-06 adds a bounded read pipeline to `InspectHashiCorpTargetState`.
Each validated member directory is inspected by at most four workers, while
records and errors are stored by manifest index. The function waits for every
worker before selecting the first manifest-order error, then runs the existing
canonical inventory validation and returns the same member ordering.

The scan remains read-only. File descriptor binding, size limits, SHA-256
content checks, inventory format, and all materialization/confirmation and
durability boundaries are unchanged. This is a local I/O scheduling change;
the package tests do not provide a formal throughput, cross-host, or power-loss
qualification.

Validation:

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run 'Test(InspectHashiCorpTargetState|MaterializeHashiCorpTargetState|QuarantineHashiCorpTargetState)' -count=1`
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run 'Test(InspectHashiCorpTargetState|MaterializeHashiCorpTargetState|QuarantineHashiCorpTargetState)' -count=1`

Both passed on isolated package test roots.
