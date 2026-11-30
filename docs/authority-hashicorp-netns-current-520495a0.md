# Authority HashiCorp netns/veth evidence at `520495a0`

On 2026-12-01 the Linux Authority netns harness ran from isolated roots below
`/srv/compactfs-xfs/disk4` with `GOWORK=off`. Normal runs used
`CGO_ENABLED=0`; race runs used `CGO_ENABLED=1` and `go test -race`. No
`/data1` path or user service was touched.

| gate | normal | race |
| --- | ---: | ---: |
| `TestAuthorityHashiCorpNetNSMajorityIsolation` | PASS, 1.280s | PASS, 2.498s |
| `TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry` | PASS, 15.610s | PASS, 14.588s |

The real bridge, network namespaces, veth pairs, per-member mTLS Raft ports,
and independent Authority state directories exercise follower isolation,
no-majority write/read rejection, stale-leader rejection, replacement
leadership, read fencing and catch-up convergence.

This is same-host Linux network evidence. It does not qualify
cross-physical-host partitions, physical power loss, operator drain/fence,
weighted WAL or native conversion, or production serving uptime.
