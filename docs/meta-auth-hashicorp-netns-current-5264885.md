# HashiCorp Meta/Auth netns evidence at `5264885`

2026-11-27 the clean `5264885` source was rebuilt with pure Go and race
products and rerun through the real same-host Linux network namespace gates.
All work roots were under `/srv/compactfs-xfs/disk4/cpfs-netns-5264885-r1`; no
`/data1` path was used.

| service | mode | result |
| --- | --- | --- |
| Meta + RF3 Data | normal product | PASS, 19.748s |
| Meta + RF3 Data | race product + race harness | PASS, 28.684s |
| Auth | normal product | PASS, 5.204s |
| Auth | race product + race harness | PASS, 7.895s |

The pure product SHA-256 is
`df1630f5a25fade13ab578f374025625f94232efc82cb1b5e83803014e4d9468`; the
race product SHA-256 is
`bed06f9732e3bcc70bd50f813ad6cb806118b87362bca3c53e028be45b3b3bc5`.

The gates cover real three-process majority commit, veth isolation, minority
mutation rejection, replacement election, and restart/catch-up. `ip netns
list` was empty after cleanup. They are same-host Linux namespace evidence
only and do not qualify cross-physical-host networking, physical power loss,
shared-block fencing, native/WAL conversion, or the production default engine
switch.
