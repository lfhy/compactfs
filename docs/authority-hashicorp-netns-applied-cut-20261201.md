# Authority HashiCorp netns applied-cut evidence (2026-12-01)

The real Linux Authority netns/veth harness now treats a recovered subset as
converged only when every member has the requested `Last`, `Committed`, and
`Applied` sequence, the same `HeadHash`, and an equal `DomainApplied` map.
This closes a test-evidence gap where the aggregate journal cut could match
while a domain watermark was not checked.

On the current source, the majority-isolation run passed at 1.35s normal and
2.42s with `-race`; the read-admission-before-lease-expiry run passed at
13.04s normal and 15.40s with `-race`. Runs used unique real Linux
namespaces/veths and mTLS processes under `/srv/compactfs-xfs/disk4`.

This is a stricter same-host recovery assertion. It does not qualify
cross-physical-host networking, power loss, operator drain/fence, weighted
WAL/native conversion, or formal throughput.
