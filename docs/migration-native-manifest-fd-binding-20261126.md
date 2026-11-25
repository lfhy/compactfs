# Native migration manifest stable-FD binding

`readNativeMigrationManifest` now uses the parameterized bounded reader shared with rollout evidence and state. Linux opens the final component with `O_NOFOLLOW|O_NONBLOCK`, checks the 256 KiB bound, and verifies the descriptor size after reading; non-Linux keeps the portable pre-open `Lstat` fallback. Missing paths still return `os.ErrNotExist` to preserve planning and resume behavior.

The canonical JSON schema and native manifest digest semantics are unchanged. This closes only a local final-path replacement window; it does not convert WAL/native state, execute service drain or fencing, or prove cross-host or physical power-loss recovery.
