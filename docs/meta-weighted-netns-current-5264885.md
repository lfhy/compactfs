# Weighted Meta netns evidence at `5264885`

2026-11-27 the clean `5264885` source was rebuilt with pure Go and race
products and exercised by `TestMetaWeightedNetworkIsolationNetNS` using three
product Meta processes in owned Linux network namespaces and three Data
processes. All run directories were below
`/srv/compactfs-xfs/disk4/cpfs-netns-5264885-r1`; `/data1` was not used.

| run | result |
| --- | --- |
| normal product | PASS, 26.857s |
| race product + race harness | PASS, 36.046s |

Commands used `CPFS_META_RESTART_BINARY` pointing to the pure/race product
ELF and `CPFS_META_WEIGHTED_NETNS_WORK_ROOT` pointing to the isolated normal or
race directory, with `CGO_ENABLED=0/1 GOWORK=off` respectively.

The pure product SHA-256 is
`df1630f5a25fade13ab578f374025625f94232efc82cb1b5e83803014e4d9468`; the
race product SHA-256 is
`bed06f9732e3bcc70bd50f813ad6cb806118b87362bca3c53e028be45b3b3bc5`.

The gate covered follower veth loss with majority commit and catch-up, both
followers down with minority mutation rejection, isolated old-leader SIGKILL
and replacement commit, then restart and read-back. `ip netns list` was empty
after cleanup. This is real same-host Linux process/veth evidence only; it is
not cross-physical-host networking, physical power loss, shared-block fencing,
or production engine-switch qualification.
