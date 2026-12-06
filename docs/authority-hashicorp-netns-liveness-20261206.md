# Authority HashiCorp netns liveness guards

`5566ab91` adds process-liveness assertions to the real Linux veth/netns
Authority HashiCorp majority-isolation regression. The test now checks that
the isolated follower, the former leader without a majority, and the old
leader before and after rejoin are still running before interpreting stale or
rejected operations as network-partition evidence.

The focused normal test passed with
`CGO_ENABLED=0 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1`; the focused race test
passed with `CGO_ENABLED=1 GOWORK=off COMPACTFS_AUTHORITY_NETNS=1`. This remains
same-host kernel network evidence and does not qualify cross-host networking,
physical power loss, or production migration lifecycle.
