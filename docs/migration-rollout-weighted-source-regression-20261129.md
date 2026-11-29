# MigrationRollout weighted source regression

`TestMigrationRolloutWeightedSourceMembershipGatesFirstStep` builds a complete
offline rollout bundle from a real single-node weighted Authority. The test
starts and stops the weighted Raft runtime, publishes a migration manifest with
the public planner, reopens the runtime to capture the membership sidecar,
installs the durable source fence, and then materializes Authority and native
destinations through their public migration executors.

The missing and tampered sidecar cases fail on the first `Step` before the
durable rollout state is created and before the external Stop/Fence helper is
invoked. The valid sidecar case reaches the durable `prepared` phase. Normal
and race runs passed on the isolated disk4 temporary root:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -run '^TestMigrationRolloutWeightedSourceMembershipGatesFirstStep$' -count=1  # PASS 1.302s
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster -run '^TestMigrationRolloutWeightedSourceMembershipGatesFirstStep$' -count=1  # PASS 2.559s
```

This is same-host single-node weighted evidence for the local operator gate. It
does not prove live multi-host fencing, weighted WAL/native conversion,
service drain, cross-host networking, or power-loss recovery.
