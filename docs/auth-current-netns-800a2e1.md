# Current Auth netns gate on `800a2e1`

The current tree was exercised with the existing real three-process Linux
network-namespace harness, using only owned roots below
`/srv/compactfs-xfs/disk4` and no `/data1` paths:

| Engine | Normal | Race | Result |
| --- | ---: | ---: | --- |
| weighted Auth | 2.686s | 8.229s | PASS |
| HashiCorp Auth | 4.691s | 6.802s | PASS |

The weighted gate covers follower isolation with majority progress, no-majority
rejection, replacement election, old leader termination and restart catch-up.
The HashiCorp gate covers the same majority boundary with mTLS transport and
static-member identity checks. Both commands cleaned their owned processes,
network namespaces and temporary roots.

This is current-HEAD same-host Linux network evidence only. It does not prove
cross-physical-host networking, shared-block fencing, physical power loss,
weighted-to-HashiCorp WAL/native conversion, operator drain/fence, or a
production engine switch.
