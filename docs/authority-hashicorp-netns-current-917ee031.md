# Current HashiCorp Authority netns gate

The clean HEAD `917ee031` was checked on the root Linux host using only owned
network namespaces, bridge/veth pairs and temporary directories under
`/srv/compactfs-xfs/disk4`. No `/data1` path was used. The normal and race runs
were separate and the test-owned processes and namespaces were cleaned after
each run.

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-917ee031-1795960977/tmp \
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off \
go test ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -v

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-917ee031-race-1795961050/tmp \
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off \
go test -race ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' \
  -count=1 -v
```

| Test | CGO=0 | CGO=1 race | Result |
| --- | ---: | ---: | --- |
| `TestAuthorityHashiCorpNetNSMajorityIsolation` | 1.30 s | 1.46 s | PASS |
| `TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry` | 12.52 s | 19.86 s | PASS |

The gate covered an isolated follower while the two-node majority committed,
rejection of a write without a majority, old-leader isolation and replacement
election, live stale-leader rejoin rejection at the replacement cut, catch-up,
and fresh read/fence barriers before the configured lease expired. The stale
rejoin probe returned no result and no sequence beyond the replacement cut.

This is real same-host Linux network isolation evidence. It does not qualify
cross-physical-host networking, physical power loss, operator drain/fence,
weighted WAL/native conversion or production cutover.
