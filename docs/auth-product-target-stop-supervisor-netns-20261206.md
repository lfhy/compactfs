# Auth product target-stop supervisor netns boundary (2026-12-06)

The product-ELF Auth netns gate now runs
`HashiCorpTargetStopSupervisor` after sending the authenticated
`authority.hashicorp.target.stop` request. The product process's accepted
callback has already entered `RunWithHashiCorpTargetStop` cleanup, so the
caller-owned `CancelTarget` hook returns the explicit
`ErrHashiCorpTargetStopAlreadyStopping` sentinel. The supervisor then waits for
the CLI process and publishes the canonical target-stop completion marker.

The test validates the marker binding and exit status on the owned disk4 root.
It intentionally supplies no synthetic target inventory and does not call
Authority End, quarantine, serving release or a cross-host transport. The
completion marker is therefore local supervisor evidence, not a complete
started-rollback target proof.
