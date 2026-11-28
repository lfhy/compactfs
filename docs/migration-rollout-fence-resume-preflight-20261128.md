# MigrationRollout `fencing` resume preflight

## Change

`MigrationRollout.Step` now validates the durable bundle and, when configured,
the complete HashiCorp source inventory/member directories before repeating the
external Fence command in phase `fencing`. A process loss after Stop returned
but before Fence returned can therefore resume only when the source cut still
matches the durable rollout identity. The post-fence/start checks remain in
place.

The negative control mutates a source member `raft.db` while leaving the
inventory JSON unchanged. Resume returns `ErrMigrationRollout`, leaves the
durable phase at `fencing`, and does not append a Fence helper invocation. This
is local fail-closed crash-window hardening; it is not proof of external
operator fencing, cross-host isolation, power-loss recovery, or weighted to
HashiCorp WAL/native conversion.

## Validation

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster                         PASS
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster                  PASS (85.134s)
CGO_ENABLED=0 GOWORK=off go test ./...                                PASS
CGO_ENABLED=0 GOWORK=off go vet ./...                                 PASS
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .         PASS
```

The first full test attempt used an overlong disk4 `TMPDIR`; two Unix socket
fixtures failed with `bind: invalid argument`. Repeating with the short owned
root `/srv/compactfs-xfs/disk4/t` passed all packages. No source or test data
was written to `/data1`.
