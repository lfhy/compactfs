# Create-with-lease actual-path counters

The negotiated `CreateWithLease` capability is not sufficient evidence that a
measured file received the new durable first-write lease. The server can return
an explicit pre-proposal fallback for an ineligible request or temporary cleanup
pressure, and an old server uses scalar create before sending any new mutation.

`File.HasFirstWriteLease` now reports whether the returned handle carries the
optional create lease. It is immutable response evidence and never substitutes
for fresh lease epoch/fence/CAS admission on a write. The multiwriter worker
counts every successful create by this distinction and publishes two raw checks:

- `create_data_with_lease_files`
- `scalar_create_data_files`

For the measured candidate `write` stage, the first counter must account for the
completed files that the A/B attributes to the new path. Baseline and setup
stages must use the scalar counter. The counters remain useful on a failed
worker because they are attached before the final error return.

This is evidence plumbing, not a throughput result. It also does not prove the
Authority range count; that separate deterministic three-voter test remains the
source for the durable range/proposal evidence.
