# Current-head HashiCorp iptables/netns gate

2026-12-05 the real product gate `TestMetaHashiCorpIptablesNetworkIsolationNetNS`
was rerun at HEAD `3f94c946` after the seed CLI changes. Each run started
three Meta and three RF3 Data product processes in owned Linux network
namespaces. Only the test-owned HashiCorp Raft ports were dropped with
iptables; HTTP and diagnostic paths stayed reachable.

- normal: 6.846s, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-2389080845`
- race: 9.600s, root `/srv/compactfs-xfs/disk4/compactfs-hashicorp-netns-2859813749`
- product binary: `/root/compactfs/bin/compactfs`, SHA-256
  `67c6480fd5d730736701599358388b81152ac1791129c469ddcb427ebb2364b9`

Both runs passed majority loss, replacement election, stale writer rejection,
pre-expiry native admission rejection, restart catch-up, and final
`Last=Committed=Applied=50` convergence. The artifacts and per-process logs
remain under disk4 for audit; `/data1` was not accessed.

This is same-host Linux namespace/iptables evidence. It does not qualify
cross-physical-host networking, physical power loss, operator drain, the
multi-member production migration executor, or formal performance.
