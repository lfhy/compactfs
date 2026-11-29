# Netns fixture unique kernel names (2026-11-29)

The opt-in Linux network tests created bridges, namespaces and veth interfaces using only `os.Getpid()`. A combined `-race` run exposed the resulting collision: the first Authority netns test passed, then the read-admission test failed during setup with `RTNETLINK answers: File exists`. The stale interface was gone after the test cleanup, so this was a harness naming race rather than a consensus result.

The Authority fixture, Auth product fixture and Meta product fixture now derive a short token from the current time and process ID. The token is included in every bridge, namespace and veth name, while the existing guardian and explicit cleanup remain responsible for removing those exact names. Names stay within Linux interface limits. No serving code, transport, Raft state, protocol, or fencing behavior changed.

Current validation used only owned temporary roots on disk4. The Meta product fixture uses the same token rule; its normal/race runs also passed (18.942s and 15.813s) while exercising real Meta/RF3 Data processes, lease fencing and restart readback.



```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-current-tmp \
  COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -v
PASS (15.977s)

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-netns-current-race-tmp \
  COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNS(MajorityIsolation|ReadAdmissionBeforeLeaseExpiry)$' -count=1 -v
PASS (17.969s)

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-current-tmp \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 CGO_ENABLED=0 GOWORK=off \
  go test ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
PASS (4.362s)

TMPDIR=/srv/compactfs-xfs/disk4/cpfs-auth-netns-current-race-tmp \
  CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
  COMPACTFS_AUTH_HASHICORP_NETNS=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./cmd/auth -run '^TestAuthHashiCorpNetworkIsolationNetNS$' -count=1 -v
PASS (7.827s)
```

These are real same-host Linux namespaces and veths. They demonstrate majority loss, stale-leader rejection and recovery behavior within the owned topology; they do not prove cross-physical-host networking, physical power loss, operator drain/fence, weighted WAL/native conversion or production engine cutover.
