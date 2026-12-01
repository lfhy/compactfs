# Authority HashiCorp netns evidence at `fa8f3065` (2026-12-01)

The current tree reran the real Linux netns/veth Authority gate with
`COMPACTFS_AUTHORITY_NETNS=1`:

```text
CGO_ENABLED=0 GOWORK=off ... go test ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -timeout=5m
exit 0, wall 17.915s

CGO_ENABLED=1 GOWORK=off ... go test -race ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -timeout=5m
exit 0, wall 17.601s
```

The tests use real same-host processes, veth/netns isolation and mTLS Raft
ports. They cover majority loss, fail-closed read/write admission, replacement
leadership, stale-leader rejection and recovery convergence. Temporary files
were under `/srv/compactfs-xfs/disk4`; no `/data1` path or user service was
used. This is same-host network evidence only. It does not establish
cross-physical-host behavior, physical power-loss recovery, external operator
drain/fencing, weighted-WAL/native conversion, or formal throughput.
