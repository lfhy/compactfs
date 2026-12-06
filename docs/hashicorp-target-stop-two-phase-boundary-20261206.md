# Two-phase target stop boundary

The current `HashiCorpTargetStopInventorySet.Run` performs each member's
accepted stop, cancel, wait, inventory and completion publication in sequence.
That ordering cannot prove that all members were stopped before inventory was
collected.

A safe all-members variant needs a versioned durable accepted/stopped receipt
for each member before inventory collection. Without that receipt, a crash
after one member exits but before its final completion marker is published
would cause a retry to redial a process that may already be gone. The
incomplete in-memory two-phase experiment was discarded; no production or
test claim is made for it. The next implementation must add receipt format,
recovery semantics and compatibility tests before wiring a full-member
product fixture.
