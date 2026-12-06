# Migration owner-drain local detach boundary

`MigrationOwnerDrainSession.Detach` is the retirement seam for a caller-owned
local barrier. It cancels the session's local Quiesce context and waits until
that callback has returned, but retains the exact authenticated migration
operation in the channel-owned session. A later `End` still validates the
immutable fence digest and can retry a lost End response without reacquiring the
retired local Files barrier.

Detach is not distributed End and does not clear the Authority token. Parent
shutdown or `Close` remains terminal and deliberately leaves an unended token
unclaimed. The session uses channels and callback-scoped contexts; it adds no
mutex, TTL, or synthetic lease. Completion-vs-detach ordering is fail-closed:
a completed End wins and a racing Detach reports that the session is closed.

Normal and race focused tests cover barrier release, detached End retry,
operation mismatch, caller cancellation and parent cancellation. This commit
does not wire a Meta generation registry or claim target Stop/inventory,
quarantine, cross-host, power-loss, or complete production rollback.
