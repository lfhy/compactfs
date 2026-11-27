# Eventual snapshot lost-commit regression stability

The `EventualSnapshotRPCLostCommitResponseReconcilesReceiptBeforeEvents`
regression now waits for the receiver's durable snapshot install to return
before waiting for the intentionally lost commit response. The test still
uses a bounded snapshot deadline, so the exact ACK is lost and the sender must
probe the durable receipt before replaying events. A longer two-second
deadline prevents unrelated full-suite scheduling load from making the
receiver miss the install deadline; it does not weaken the receipt, sequence,
or cursor assertions.

The sender call runs in a goroutine with a five-second outer deadline. If it
returns before the install signal, or cannot install within that deadline, the
test fails and joins the call before cleanup. This distinguishes a real
installation failure from the expected lost response and avoids a flaky
`commit=0` result under full-suite load.

Validation for the change includes repeated normal and race execution of the
focused test, the `fs/replica` package, the full pure-Go test/vet suite, and a
pure-Go product build. This is a same-host test-harness stability fix; it is
not a cross-host or power-loss qualification.
