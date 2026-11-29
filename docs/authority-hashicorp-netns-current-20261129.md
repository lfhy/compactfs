# Current HashiCorp Authority netns gate

From the source tree rooted at `45aa4924` with the live-stale-rejoin assertion
in this feature commit, the Linux root host ran the two opt-in Authority network
namespace tests against private bridge/veth resources and loopback mTLS child
processes. Each test was run separately so the harness's PID-derived veth
names could not collide between two back-to-back harness instances.

| Test | CGO=0 | CGO=1 race | Result |
| --- | ---: | ---: | --- |
| `TestAuthorityHashiCorpNetNSMajorityIsolation` | 1.37 s | 2.62 s | PASS |
| `TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry` | 15.26 s | 19.25 s | PASS |

The gate covered one isolated follower while the two-node majority committed,
no-majority write rejection, old-leader isolation, replacement election,
catch-up, and fresh read/fence barriers before the configured lease expired.
After the replacement committed sequence 3, the old leader stayed alive,
reconnected, and received a transaction probe; the probe was rejected with no
result and no sequence beyond 3 before catch-up.
The harness used only its own named namespaces, bridge, veths, temporary
directories and child processes; post-run namespace and bridge checks were
empty. Data and `TMPDIR` were under `/srv/compactfs-xfs/disk4`.

This is same-host Linux network evidence. It does not establish cross-physical-
host behavior, switch failure, physical power-loss durability, native/WAL
migration, operator drain/fence, or production engine cutover.

Commands (run one test per process):

```bash
TMPDIR=/srv/compactfs-xfs/disk4/<isolated-root> COMPACTFS_AUTHORITY_NETNS=1 \
  CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v
TMPDIR=/srv/compactfs-xfs/disk4/<isolated-root> COMPACTFS_AUTHORITY_NETNS=1 \
  CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry$' -count=1 -v
```
