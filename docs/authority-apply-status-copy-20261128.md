# Authority apply status copy

`applyRaftEntryTxInternal` and `applyWeighted` already serialize FSM work with
`raftApplyMu`. Their first journal status read only validates scalar
watermarks; the existing `applyEntryTxWithStatus` and WAL-only paths clone
`DomainApplied` before publishing a changed map. The new private
`journalStatusApply` therefore borrows that map for the read-only interval and
removes one map allocation/copy per applied command. Public `journalStatus`
and `Status` keep their defensive deep-copy behavior.

The regression test checks that a borrowed map is not mutated by publishing a
new applied watermark. A local benchmark with 2/8/32/128 domains measured the
status snapshot alone at 277/325/1,887/5,139 ns and 256/256/1,880/6,618 B for
the deep copy, versus 38/43/31/31 ns and zero allocations for the apply
snapshot. These are allocation diagnostics, not an end-to-end throughput
qualification; bbolt Update/Sync, quorum, native Apply, replay, and
confirmation boundaries are unchanged.

Normal and race Authority tests, the repository test/vet/build gates, and the
real cluster gates remain required before treating this as a production
change.
