# Migration rollout state stable-FD binding

`readMigrationRolloutState` now uses the bounded reader that opens the final component on a stable descriptor, rejects symlinks and non-regular/empty/oversized files, and verifies the size after reading. A missing state path still returns `exists=false` so first-run and resume behavior is unchanged.

Linux uses `O_NOFOLLOW|O_NONBLOCK`; non-Linux keeps the portable pre-open `Lstat` fallback. This closes a local final-path replacement window for the durable rollout state only. It does not perform service drain or fencing and does not prove cross-host, cross-directory, or physical power-loss recovery.
