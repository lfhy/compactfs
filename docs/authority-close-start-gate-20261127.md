# Authority Close/Start gate ordering

`fix(authority): serialize close with runtime start` fixes a lifecycle race in
the HashiCorp (and weighted) Authority shutdown path. Previously `Close` tried
to stop the runtime before acquiring the Authority gate. A concurrent
`StartHashiCorpRaft` could be between `Node.Open` and publishing its runtime;
`Close` observed nil, then closed `authority.db` after startup, leaving the
new Raft node alive.

`Close` now acquires the existing Authority gate first, marks the Authority
closed, then stops the consensus runtime and closes the database while the gate
remains held. New starts and operations therefore fail closed, and an in-flight
start must finish before shutdown proceeds. A deterministic test pauses the
start publication boundary and verifies Close waits, then observes the node's
closed state after both operations complete. This changes lifecycle ordering
only; it adds no lock, lease, TTL, wire, volume-format, or durability claim.
