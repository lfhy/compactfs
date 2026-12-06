# Additional Authority HashiCorp netns liveness guards

The `MigrationFenceLeaderKill` and `ReadAdmissionBeforeLeaseExpiry` Linux
netns/veth regressions now assert that every process not intentionally killed
is still alive at fence replication, minority rejection, clear/reactivation,
old-leader isolation, replacement election, and rejoin checkpoints. A child
exit therefore cannot be mistaken for quorum loss, early read rejection, or
successful recovery.

Normal and race focused tests passed with `COMPACTFS_AUTHORITY_NETNS=1`.
These tests remain same-host kernel network evidence; they do not qualify
cross-host networking, physical power loss, or production rollout lifecycle.
