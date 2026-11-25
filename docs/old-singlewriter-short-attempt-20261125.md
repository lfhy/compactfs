# Detached old/current short-matrix attempt

On 2026-11-25 a clean detached `5cccb9d` checkout was used for a bounded
attempt at the parameterized `2 × (1k, 10k)` old/current matrix. The run was
stopped before the 10k cells because the current distributed c=1 path was
taking about 123.6 seconds for the 1k workload; a linear 10k estimate was
about 20 minutes per current round. The run wrote no data to `/data1`.

The retained report is
`/srv/compactfs-xfs/disk4/cpfs-oldcmp-short-5cccb9d-20261125/compare-2x-1k-10k.json`
with SHA-256
`2d0862559bc335b88e299227b221174d15433f0cafad43925329a4dbea2abe33`.
Its terminal state is `status=fail`, `success=false`, with
`KeyboardInterrupt`; it is not a qualification result. The legacy 1k cell
took about 2.2 seconds. The current 1k cells measured approximately 11.979 s
random-write, 14.332 s append, 12.830 s write, and 12.931 s data seed.

Those current stages include `File.Sync(true)`, RF3 receipts, Meta mapping,
and Authority confirmation. The numbers identify the per-operation durable
confirmation chain as the immediate cost; they do not authorize removing Sync,
reducing replicas, or claiming a group-commit result. The formal verifier still
must run on a complete clean detached matrix before any old/current acceptance
claim.
