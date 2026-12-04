# Authority HashiCorp netns evidence at `71d0d82d`

On the current clean HEAD `71d0d82d`, the real Linux Authority netns tests ran
with root and `iproute2` available. Each run created three private network
namespaces, one private bridge and one veth per Authority member. Partitions
were made by taking down only an owned namespace interface; the host firewall
and host routes were not changed.

Normal run:

```text
env CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-20261204 go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill)$' -count=1 -timeout=10m
ok github.com/lfhy/compactfs/fs/cluster/authority 2.574s
```

Race run:

```text
env CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-20261204 go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill)$' -count=1 -timeout=10m
ok github.com/lfhy/compactfs/fs/cluster/authority 3.645s
```

`TestAuthorityHashiCorpNetNSMajorityIsolation` proves a committed write with
one isolated follower, refusal without a majority, replacement leadership,
stale old-leader refusal after reconnection, and catch-up without advancing
past the replacement cut. `TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill`
proves a committed migration fence survives leader loss and is enforced by the
replacement before a fresh quorum clear.

The original logs are retained only in the isolated disk4 directory:
`authority-netns-normal-71d0d82d.log` SHA-256
`9f3f947ea774c1ff695842d39ef14f08f76cbed005cd0091b35cbaf67f4c152d` and
`authority-netns-race-71d0d82d.log` SHA-256
`985da760cea61187a33ad17fe79cf4b411e75ad23c744f7417152726e62be09a`. The
per-test temporary netns roots were cleaned by the test guardian. This is
same-host kernel network evidence; it does not prove cross-physical-host
partitions, physical power loss, operator migration drain, or formal
performance qualification.
