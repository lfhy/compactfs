# Raw-first scanner scheduling

`AsyncCompactor` already delays representation replacement until its quiet
window, but the periodic recovery loop used to take a full namespace snapshot
even while a queued or in-flight compaction was active. On a large namespace
that snapshot is avoidable allocation and can compete with the foreground raw
write path.

The scanner now defers that periodic tick while its local `known` set contains
queued or running work. Once the task is forgotten, the next timer tick still
takes the normal recovery snapshot. Startup scanning, dropped-hint recovery,
placement expected-record CAS, namespace expected-reference CAS and all RF3,
Lease/Fencing and Sync boundaries are unchanged. The local `known` set is only
a scheduler hint; it is not a consistency or durability decision.

The focused regression blocks one compaction in its gate and proves that no
periodic snapshot occurs during the pending task, then releases it and proves
that periodic scanning resumes. Validation is limited to the affected
`fs/cluster/files` raw-first tests and race; no FIO, fixed-replica matrix or
long soak is part of this change.
