# HashiCorp Raft bootstrap marker stable-FD binding

`utils/hashicorpraft.loadBootstrapMarker` now reads `bootstrap-state.json` through the bounded descriptor helper also used by `LoadIdentity`. Linux opens the final component with `O_NOFOLLOW|O_NONBLOCK`, enforces the existing 64 KiB limit, and checks the descriptor size after reading; non-Linux retains the portable fallback. A missing marker still returns `(zero, false, nil)`, so the bootstrap decision state machine is unchanged.

This closes the local final-path replacement window for the marker. It does not convert WAL, alter bootstrap semantics, perform service fencing, or prove cross-host or physical power-loss recovery.
