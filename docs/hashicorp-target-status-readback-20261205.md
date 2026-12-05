# HashiCorp target status readback (2026-12-05)

`server migration-authority-target-status` performs one bounded, authenticated
read-only status pass over the exact members in a HashiCorp target manifest. It
loads a canonical member-to-origin map and an operator admin config, sends the
existing empty `authority.migration.status` request to every member, and emits
canonical bounded JSON containing the target identity and typed member status.

The validator binds cluster/node/peer/incarnation/epoch, HashiCorp consensus,
leader/follower role, one known leader and one shared term across the complete
set, stable Last/Committed/Applied frontiers, domain watermarks, Ready and
VotingReady. `--require-active` defaults true and requires the elected leader to
report Active=true; followers normally report Active=false because Active is
local write admission. Operators may set it false only to observe a first-start
serving hold. Active status is never treated as a fence, quorum, conversion, or
serving grant. Missing, extra, unavailable, or drifted members fail the complete
pass.

The command uses existing RPC framing and control paths, so old servers remain
wire-compatible. This is same-host/status observation only; it does not start
Raft, convert WAL/native state, perform operator drain/fence, prove cross-host
or power-loss behavior, or authorize serving. Canonical output also checks the
`io.Writer` byte count and returns `io.ErrShortWrite` instead of treating a
truncated evidence stream as a successful observation.
