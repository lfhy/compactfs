# HashiCorp startup restore poison (2026-11-27)

`Authority.StartHashiCorpRaft` now preserves a startup FSM restore failure as a
process-local poison after closing the single-use HashiCorp node. A later
`StartHashiCorpRaft` on the same `Authority` returns `ErrNotReady` with the
original error instead of reopening a partially restored native state. The
startup path also closes the pre-activation lifecycle channel on failure, so a
concurrent `Authority.Close` cannot wait forever for an activation loop that
was never started.

`TestHashiCorpStartupRestorePoisonRejectsRetry` creates a real single-member
TLS HashiCorp node in an isolated temporary directory, commits a snapshot and
tail, then reopens it with a participant that fails during startup restore. It
verifies the restore callback runs once, the failed restore does not publish a
native cut, and a retry is rejected without running restore again. This is a
same-host single-voter lifecycle regression; it does not prove cross-host
network, physical power-loss, native/WAL conversion, or production engine
cutover.
