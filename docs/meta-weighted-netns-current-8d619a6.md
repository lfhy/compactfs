# Weighted Meta netns evidence at `8d619a6`

2026-11-27 the current clean `8d619a6` source was rebuilt and exercised by
`TestMetaWeightedNetworkIsolationNetNS` using three product Meta processes in
owned Linux network namespaces and three Data processes. All run directories
were below `/srv/compactfs-xfs/disk4`; `/data1` was not used.

| run | command | result |
| --- | --- | --- |
| normal | `CGO_ENABLED=0 GOWORK=off go test ./cmd/server -run '^TestMetaWeightedNetworkIsolationNetNS$' -count=1 -timeout=10m` | PASS, 29.012s |
| race product + race harness | `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run '^TestMetaWeightedNetworkIsolationNetNS$' -count=1 -timeout=15m` | PASS, 29.897s |

The pure Go product binary SHA-256 is
`b560fe0d0dcc9a2038cefba0bbc221829637f049a690136ed718e056b8d5084a` and the
race product binary SHA-256 is
`e062f70d95c9cba9158f4f06c750c4f046b989cdbcb9005a9cafaa98f5558219`.

The gate covered one follower veth loss with majority commit and catch-up,
both follower veths down with minority mutation rejection, isolated old-leader
SIGKILL and replacement commit, then old-node restart and read-back. This is
real same-host Linux process/veth evidence only; it is not cross-physical-host
network, physical power-loss, shared-block fencing, or production engine
cutover qualification.
