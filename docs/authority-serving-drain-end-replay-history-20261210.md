# Serving-drain exact-end replay history (2026-12-10)

## Scope

This fixes a restart-only replay defect exposed while exercising repeated
serving-drain begin/end cycles in the real HashiCorp three-Meta process lane.
It changes only the Authority drain bucket's additive history keys and the
older-log replay check. The public drain record, Raft command, snapshot image,
wire protocol, Sync/RF3/Lease/Fencing/CAS boundaries and volume format are
unchanged.

## Reproduction

The first process run used a pre-gate product ELF as one temporary voter and
completed two begin/end cycles before the normal serving-leader drain. After
the serving leader was restarted from the same root, its log contained:

```
compactfs Authority HashiCorp FSM poisoned:
authority raft fsm replay mismatch: older serving drain end did not remain cleared
```

The retained root is
`/srv/compactfs-xfs/disk4/hc-mixed-run-20261210.sc0guI/compactfs-hashicorp-drain-processes-669821154`;
the tested binary was SHA-256 `479b4987…` and the old pre-gate binary was
`43ff0f90…`. This run is retained as a failure, not counted as a PASS.

## Root cause

A begin command stored its canonical drain content in content-addressed
history, so an older retained begin could be proved applied even after a later
cycle was active. Ends had no equivalent history. An older retained end could
only be accepted while no drain was active and while the single `last/` record
for that node was still that exact end. A subsequent begin changed `last/`;
when the later begin was still active, restart replay rejected the earlier end
even though it had already been committed and applied.

## Fix

- Every successful exact end now writes a content-addressed key under the
  separate `history-end/` prefix in the same Authority transaction that clears
  the active record and persists the replay watermark.
- Replaying an older exact end first checks this end history and succeeds only
  for the byte-identical canonical command.
- A changed end command remains fail closed.
- Databases written before this history retain the old last-end fallback. They
  are not silently reinterpreted when a later active begin makes the old proof
  ambiguous.
- Begin history remains under `history/`, so end-history keys cannot make a
  different retained begin look like a matching begin.

The history is additive and ignored by older readers. No format, migration or
snapshot version is introduced.

## Tests

`TestServingDrainReplayRetainsExactEndAcrossLaterCycles` covers:

- begin 1, end 1, then begin 2 active;
- replay of exact begin 1 and end 1 while cycle 2 is active;
- rejection of a changed end identity;
- end 2, then replay of both exact ends;
- close/reopen, then replay of both exact ends from durable history;
- refusal to reuse the second epoch after reopen.

The focused Authority tests pass in `0.024s`:

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run 'TestServingDrain(ApplyStateMachineIsPerNode|ReplayRetainsExactEndAcrossLaterCycles)$' \
  -count=1
```

The reproduction above reaches the exact End after the normal test sequence but
fails at restart replay before the real mixed-version lifecycle can be counted.
The exact unit regression and the complete Authority package pass. The real
two-ELF lifecycle, including the all-voter End and restart sequencing that
exposed this defect, is recorded separately in
[mixed-version lifecycle](authority-hashicorp-mixed-version-lifecycle-20261210.md).

Cross-host, physical power loss, external operator, 24-hour retention and
formal performance remain OPEN.
