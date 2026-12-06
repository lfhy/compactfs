# Two-phase target stop boundary

The current `HashiCorpTargetStopInventorySet.Run` performs each member's
accepted stop, cancel, wait, inventory and completion publication in sequence.
That ordering cannot prove that all members were stopped before inventory was
collected.

A safe all-members variant needs a versioned durable accepted/stopped receipt
for each member before inventory collection. It also needs either a
target-owned durable stopped marker or a real `RecoverAccepted` callback that
queries the same target after a coordinator crash. A coordinator receipt
written only after `Wait` merely moves the crash window: a crash after one
member exits but before that write would still cause a retry to redial a
process that may already be gone. The incomplete in-memory two-phase
experiment was discarded; no production or test claim is made for it. The
next implementation must satisfy this recovery gate and add compatibility
tests before wiring a full-member product fixture.
