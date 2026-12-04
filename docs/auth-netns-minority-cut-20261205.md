# Auth netns minority cut regression (2026-12-05)

The opt-in Auth HashiCorp and weighted Linux netns product tests now capture
`Last`, `Committed`, `Applied` and `HeadHash` before isolating both followers.
After the minority mutation is rejected and the veths are restored, the
status must match exactly. This closes the old evidence gap where a failed
mutation was checked only by its error result.

At source `43b39f57`, the combined real three-process product tests passed in
6.568s normal and 10.130s race. Roots were under
`/srv/compactfs-xfs/disk4`; no `/data1` or user services were touched. This is
same-host Linux veth evidence only. It does not qualify cross-host partitions,
power loss, operator fencing, WAL/native conversion or formal performance.
