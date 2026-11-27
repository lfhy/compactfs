# HashiCorp Authority netns gate at `9a78c5c`

The opt-in Linux namespace test was rerun from clean source `9a78c5c` on
2026-11-28. `TMPDIR` and all test-owned state were below
`/srv/compactfs-xfs/disk4`; the temporary roots were empty and removed after
each run.

| Run | Command | Result | Wall time |
|---|---|---|---:|
| normal | `TMPDIR=... COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v` | PASS | 1.204 s |
| race | `TMPDIR=... COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1 -v` | PASS | 2.479 s |

The test creates an owned bridge and three veth-backed namespaces, verifies a
single isolated follower while the majority commits, removes both followers
and waits for the old leader to become inactive before checking that a write is
rejected, then restores the links and verifies replacement election and catch-
up. Guardian cleanup and process ownership checks remain test-local.

This is same-host Linux network evidence. It does not prove cross-physical-host
network failures, shared-block fencing, physical power loss, WAL/native
conversion, operator drain/fence, or a default HashiCorp production cutover.
