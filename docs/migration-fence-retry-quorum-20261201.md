# Migration fence retry quorum gate (2026-12-01)

`Authority.InstallMigrationFence` no longer returns success solely because the
same canonical fence is present in the local durable database. A retry now
performs a fresh consensus read barrier, requires the caller to still be the
leader, compares the exact source cut, validates native domain watermarks, and
checks the leader and cut again before acknowledging the retry.

This closes the crash-after-persist/response-loss gap in which an old follower
could turn a local fence record into fresh operator evidence after leadership
had moved. A healthy retry remains idempotent. An isolated or closed runtime
fails closed, and a source-cut change is rejected.

The HashiCorp netns regression now checks that an identical retry is rejected
while followers are blocked and succeeds after quorum is restored. The unit
regression also covers source-cut drift and an unavailable runtime. These tests
exercise same-host and local runtime behavior only; they do not establish
operator drain/fence qualification across physical hosts or a power-loss
boundary. The post-check leadership race remains protected by the existing
durable fence and subsequent serving gates; this change does not claim an
atomic external operator cut.
