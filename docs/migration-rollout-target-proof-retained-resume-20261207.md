# Retained started-rollback target proof recovery (2026-12-07)

The target-proof stage can stop between retaining the canonical target proof
and writing the `target_stopped` checkpoint. A retry with the retained proof
previously entered target Stop/Wait again even though the proof already bound
the complete stopped inventory.

`AdvanceStartedRollbackRetainedTargetProofCheckpoint` now reloads the retained
proof, rebuilds the expected proof from current manifest-bound completion
files, requires every completion inventory digest to equal the durable intent
digest, and checks the rebuilt and retained canonical digest. Only then does
it advance the owner-drained checkpoint without invoking target helpers. A
drifted completion or mismatched retained proof fails closed before the
checkpoint changes.

The server target-proof action detects an existing retained proof before
constructing target admin clients or Cancel/Wait hooks, but still enters the
exact active Authority owner barrier for a fresh status response. This is a
same-host crash-recovery boundary only. Real product CLI rehearsal, target
processes, cross-directory atomicity, cross-host networking, physical power
loss and formal performance remain OPEN.
