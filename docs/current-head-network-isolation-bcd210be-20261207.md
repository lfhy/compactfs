# Current HEAD network-isolation evidence (2026-12-07)

The current committed product binary at `bcd210be` was exercised with owned
Linux namespaces and veth isolation on `/srv/compactfs-xfs/disk4`:

| Gate | Normal | Race harness | Result |
| --- | ---: | ---: | --- |
| Meta HashiCorp, three Meta + three RF3 Data | 15.769s | 17.340s | PASS |
| Auth HashiCorp product ELF, three Auth members | 4.798s | 7.015s | PASS |

The Meta gate covered follower isolation, majority loss, replacement leader,
stale writer fencing, restart/catch-up and authenticated target-stop batch
inventory. The Auth product gate covered majority loss, replacement/stale
writer rejection and three-member target-stop batch inventory. The tests used
their owned namespace/bridge resources and cleaned them after each run; no
`/data1` path was used.

This is same-host Linux network/process evidence. It does not prove
cross-physical-host behavior, power-loss recovery, complete started-rollback
owner-proof/quarantine/Authority-End lifecycle, or formal performance.
