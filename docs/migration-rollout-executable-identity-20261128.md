# MigrationRollout executable identity recheck

`NewMigrationRollout` and every external rollout command now run the same
executable validation. The resolved path is checked for shell/proof stubs at
construction and again immediately before `Stop`, `Fence`, `Start`,
`Confirm`, or `Rollback` execution. A path replaced after construction by a
symlink to `sh` (or another blocked executable) fails closed and leaves the
durable phase unchanged.

This closes a local command-input replacement window. It is not an exec-FD
pin, a cross-host fence, a service drain proof, or a power-loss guarantee;
there remains a small check-to-exec race on platforms without descriptor-bound
execution. No lifecycle or confirmation boundary was weakened.
