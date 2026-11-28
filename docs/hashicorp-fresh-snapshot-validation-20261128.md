# HashiCorp fresh snapshot read-only validation

`ValidateFreshStaticSnapshot` adds an offline, read-only acceptance boundary for
the staging directory produced by `PrepareFreshStaticSnapshot`.

It validates the v2 identity, the `initializing` bootstrap marker, the exact
term/index-1 static configuration log, and the single published snapshot. The
snapshot metadata, CRC64, identity-bound adapter v2 envelope, applied index/term,
payload length, and optional independently supplied SHA-256 are checked. The
validator uses `raftstore.OpenReadOnly`, parses the upstream snapshot files
without constructing the mutating `FileSnapshotStore`, and never starts a
Raft node or changes the marker.

This is staging evidence only. It does not convert weighted WAL, prove source
quorum equivalence, fence writers, publish a multi-member target, or qualify
cross-host, power-loss, or operator drain behavior. The marker remains
`initializing` until a real `Node.Start` restores the image and completes the
normal startup checks.

Validation uses a separate `FreshSnapshotValidationSpec` so callers provide an
expected digest rather than a mutable payload buffer. The returned evidence is
the target identity, snapshot baseline, and payload digest/size.

Validation completed with affected normal/race tests, root `go test ./...`,
`go vet ./...`, and `CGO_ENABLED=0 GOWORK=off go build -trimpath -o
bin/compactfs .`. Tests reject changed identity, a completed marker, an extra
log, a different voter configuration, temporary snapshots, incorrect external
digests and tampered state; the read-only store also rejects writes and leaves
database bytes unchanged.

Initial full-test attempts exposed an overlong Unix socket TMPDIR and transient
reserved-port conflicts in existing tests; those failures were retained in the
session output. A short disk4 TMPDIR run passed. This validation is not a
performance optimization or an explanation for the measured read/write gap.
