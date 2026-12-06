# Batch inventory after the stop-all boundary

`HashiCorpTargetStopInventorySet` now accepts an optional caller-owned
`InventorySHA256` batch reader. `RunAllStoppedThenInventory` first verifies the
stopped marker for every manifest member, then invokes that reader once and
uses its aggregate digest for each member's completion. Existing completion
markers remain idempotent and do not trigger another inventory read; a missing
completion on retry reuses stopped markers and performs one fresh batch read
without redialing a target.

`HashiCorpTargetStateInventoryReader` binds an exact HashiCorp manifest and
state-directory map, defers all filesystem inspection until its `Read` call,
and then runs the strict Authority `InspectHashiCorpTargetState` plus
`HashiCorpTargetStateInventorySHA256` path. Symlink, identity, bootstrap,
missing-file and map drift errors fail closed. This is local caller-owned
read-only evidence; it does not provide live post-stop RPC, owner drain,
quarantine, Authority End, cross-directory atomicity, cross-host networking,
power-loss recovery or formal performance qualification.

`NewHashiCorpTargetStopInventorySetWithStateDirectories` is the explicit
assembly seam for later Meta/Auth integration. It requires the caller to pass
the complete manifest, supervisor map and state-directory map; it never derives
state paths from an intent or process path and it does not own RPC, cancel,
wait, owner-drain, quarantine or End callbacks.

Focused tests cover one batch read after all members stop, retry without redial,
map binding, canceled contexts and state identity tampering. Test data stays
under `/srv/compactfs-xfs` and does not touch `/data1`.
