# Authority HashiCorp netns evidence at `5788e80a`

On the current clean HEAD `5788e80a`, the real Linux Authority netns tests ran
with root and `iproute2` available. Each run created three private network
namespaces, one private bridge and one veth per Authority member. Partitions
were made by taking down only an owned namespace interface; the host firewall
and host routes were not changed.

Normal run:

```text
env CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-20261204 go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -timeout=12m
ok github.com/lfhy/compactfs/fs/cluster/authority 17.494s
```

Race run:

```text
env CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1 TMPDIR=/srv/compactfs-xfs/disk4/cpfs-authority-netns-20261204 go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|MigrationFenceLeaderKill|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -timeout=12m
ok github.com/lfhy/compactfs/fs/cluster/authority 19.459s
```

`TestAuthorityHashiCorpNetNSMajorityIsolation`, `TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill` and `TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry` collectively prove a committed write with
one isolated follower, refusal without a majority, replacement leadership,
stale old-leader refusal after reconnection, and catch-up without advancing
past the replacement cut. `TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill`
proves a committed migration fence survives leader loss and is enforced by the
replacement before a fresh quorum clear.

The original logs are retained only in the isolated disk4 directory:
`authority-netns-all-normal-5788e80a.log` SHA-256
`c0ee9a377199b874ed01f6c2fa29f88ddcbf52618da7e113a1ddc443168c2601` and
`authority-netns-all-race-5788e80a.log` SHA-256
`4519564bb8c66e9d29015008a5626ce6c76780c19982be05eca779365b7e3174`. The
per-test temporary netns roots were cleaned by the test guardian. This is
same-host kernel network evidence; it does not prove cross-physical-host
partitions, physical power loss, operator migration drain, or formal
performance qualification.
