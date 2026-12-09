# Write-path group commit product wiring (2026-12-09)

## Scope

This step exposes the existing weighted-Authority cross-caller proposal
coalescer through `compactfs server meta`:

- `--authority-group-commit-window` / `meta.authority.group_commit.window`
  (default `0`, disabled; positive values are capped at `100ms`).
- `--authority-group-commit-callers` / `meta.authority.group_commit.callers`
  (default `8`, accepted range `2..32`).

`MetaServer.Run` installs the coalescer after opening Authority and before the
serving gate. A non-weighted (HashiCorp or paired) Authority rejects the
capability; a configured window on such a process therefore fails startup
closed instead of silently running without the requested behavior.

## What is shared and what is not

The window is scheduling-only. It may delay the first queued caller by at most
the configured window while independent callers are collected into one ordered
weighted-Raft range. The following remain per caller:

- prepare result and ordered command sequence;
- journal entry, `DomainApplied` transition, FSM Apply and native Sync for every
  command;
- lease/fence/epoch/CAS admission inside the command's prepare and apply;
- result, error and confirmation point.

The caller returns only after the whole shared range applied locally. A shared
range does not weaken "confirmed means durable": the caller-visible success
point and the per-command Sync boundary are unchanged.

## Shared-domain refusal and safe retry

Two callers that plan the same state-reading Authority domain cannot be merged:
both prepares read the same applied state, and applying the first caller's
commands would invalidate the second plan. `transactBatchMany` therefore refuses
the later caller before encoding or proposing any of its commands with
`ErrGroupCommitDomainConflict`.

The product coalescer now retries that definite, pre-proposal refusal as its own
single-caller range. The retry runs the caller's prepare again against the
newly applied state, so it cannot reuse a stale plan or duplicate a mutation.
Consequences:

- a batch containing two callers on one shared domain may create two proposals
  instead of one;
- the refused caller may observe one extra window/prepare latency;
- a failing or cancelled caller is still dropped alone.

This is correctness-preserving wiring, not a throughput result. The earlier
8-writer fixture measured no gain because `Namespace.mutationMu` serializes the
whole prepared-create window below Authority and every command retains its own
Sync. The existing negative A/B remains the attribution: a shared-domain
create/lease workload cannot be made faster merely by turning this flag on.

## Verification in this step

- `TestMetaAuthorityGroupCommitFlags` parses the CLI/TOML flags.
- `TestGroupCommitRetriesSharedDomainInOwnRange` drives two real single-voter
  weighted Authority callers, observes the pre-proposal conflict, and verifies
  both callers eventually commit the retry (`2` proposals, `2` entries).
- Existing group-commit tests cover independent-caller merge, failing-caller
  isolation and cancellation before prepare.
- Focused race: `CGO_ENABLED=1 GOWORK=off go test -race
  ./fs/cluster/authority -run GroupCommit -count=1`.
- Repository gates: `CGO_ENABLED=0 GOWORK=off go test ./...`, `go vet
  ./...` and `go build -trimpath -o bin/compactfs .` all passed; the built
  binary SHA-256 was `0d26f3ac526b86547b0ef7a57b3a54d555a736fa35d99352f42c945b93fa3bc0`.

No wire, journal, volume, Sync, RF3, lease or confirmation format changed.

## Boundaries

Same-host fixture only. This step does not establish product throughput, an
8/32-writer tail-latency result, a 100k/1M workload, cross-host behavior,
physical power loss or formal performance. A product multi-process A/B with the
flag off/on remains OPEN, and the shared `writerlease` domain is expected to
limit any scalar-create benefit.

