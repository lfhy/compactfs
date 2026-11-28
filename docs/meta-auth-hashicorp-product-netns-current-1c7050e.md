# Product Meta netns gates at `1c7050e`

On 2026-11-28 the current pure-Go product binary was rebuilt from source
`1c7050e` (`bin/compactfs` SHA-256
`1a563839b0524c77bdf0242291946b25d5f84516f8ccc6183e83694791f270bb`) and
used by the two opt-in product namespace gates. All test roots were below
`/srv/compactfs-xfs/disk4`; the temporary roots were empty and removed after
each run, and `ip netns list` was empty.

| Gate | Normal | Race harness |
|---|---:|---:|
| HashiCorp Meta/Auth/Data product veth isolation | PASS, 15.665 s | PASS, 17.369 s |
| Weighted Meta/Auth/Data product veth isolation | PASS, 21.859 s | PASS, 23.999 s |

The gates run three product Meta processes and three RF3 Data processes in
owned Linux namespaces. They cover a live follower loss, no-majority write
rejection, replacement election, old-leader restart/catch-up, and the
HashiCorp paused-writer/native-admission checks. The `-race` run instruments
the test harness; the spawned product ELF remains the separately rebuilt
pure-Go binary above.

This is same-host Linux veth evidence. It does not qualify cross-physical-host
network failures, shared-block fencing, physical power loss, WAL/native
conversion, operator drain/fence, or default HashiCorp production cutover.
