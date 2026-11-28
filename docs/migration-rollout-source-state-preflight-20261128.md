# HashiCorp source-state preflight before stop

When a `MigrationRollout` is configured to transfer already materialized
HashiCorp member state, the coordinator now loads the target manifest and
source inventory and re-inspects every source member before it persists the
first rollout intent or runs the stop command. A stale inventory, missing
member, changed `raft.db`, or identity mismatch therefore fails while the old
service is still serving.

The transfer still repeats the inventory check after the durable
`stopping`/`fencing` intent and before copying. The early read cannot freeze a
live writer; the second check remains the authoritative race check. This
change only avoids entering a known-invalid outage window. It does not create
or convert WAL, provide an operator fence, add a cross-directory transaction,
or qualify cross-host or power-loss recovery.

The regression mutates one source member after its inventory is published and
asserts that the first `Step` fails without writing rollout state or invoking
the stop helper. Existing transfer, retry, and rollback tests continue to
exercise the post-fence check.
