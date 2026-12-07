# Current-head started rollback and network isolation evidence (2026-12-07)

Source behavior commit `372a263f` was built as a pure-Go product binary with
SHA-256 `3e6cec5e713323c4b998a7bdc8bc771675e044f6ad27fee69dbcb11d5234a3d5`.
Real product processes ran in isolated Linux network namespaces on disk4.

| Gate | Normal | Race |
|---|---:|---:|
| Meta HashiCorp veth isolation | 20.18s | 19.85s |
| Meta HashiCorp iptables isolation | 8.35s | 8.93s |
| Auth HashiCorp product netns | 5.62s | 6.08s |

Both Meta gates covered a three-member HashiCorp Meta service with three RF3
Data processes, follower and majority isolation, minority write refusal, a
live old writer being fenced before expiry, stale live-writer rejection after
network restoration, restart/catch-up, and exact `Last=Committed=Applied=50`
convergence. The iptables run independently dropped only the configured Raft
ports and observed real packet counters while HTTP status stayed reachable.

The Auth product gate covered genuine Stop→batch inventory for all three
members, majority loss, a live stale writer rejection with unchanged durable
cut, replacement leader, restart, and exact inventory completion. Retained
target inventory digests were `7e76aca1...` (`f6b6a6f7...` under race) for
Meta and `d62c81c6...` (`525749a3...` under race) for Auth.

These gates use real same-host subprocesses, veth/netns or namespace-scoped
iptables, and the rebuilt product ELF. They do not establish cross-physical-
host behavior, physical power loss, remote peer receipt, a complete real
target-process started-rollback CLI rehearsal, or formal performance. Those
rows remain OPEN.
