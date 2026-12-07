# Current HEAD network isolation evidence (2026-12-07)

Source was `2ee1c541` and the rebuilt pure-Go product ELF was
`bin/compactfs`, SHA-256
`d96a9c83f641e8bd6e38c66ac23f8a74a7cf5214105668b7974a34c23d40c5e2`.
All work roots were under `/srv/compactfs-xfs/disk4`; `/data1` was not used.

Environment: Linux `6.12.0-211.73.1.el10_2.x86_64`, iproute2 `6.17.0`,
iptables `1.8.11 (nf_tables)`, root-owned Linux netns/veth and iptables.

The following real product-process gates passed, each in a fresh owned root:

| Gate | Normal | Race (`CGO_ENABLED=1`) |
| --- | ---: | ---: |
| Meta HashiCorp veth/netns | 15.811 s | 20.580 s |
| Meta HashiCorp iptables/netns | 8.652 s | 12.847 s |
| Auth HashiCorp product netns | 6.485 s | 6.536 s |

The Meta gates exercised majority loss, replacement election, stale-writer
fencing, restart convergence, reachable-member census and target-stop batch
inventory. The Auth gate exercised majority loss, replacement election,
stale-writer rejection, recovery and target-stop batch inventory. These are
same-host network/process results only. They do not qualify cross-physical-host
behavior, physical power loss, the complete started-rollback owner proof →
quarantine → End lifecycle, or formal performance.
