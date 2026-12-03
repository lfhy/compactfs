# HashiCorp first-start live re-election, 2026-12-03

A first-start Authority that had completed activation could lose and regain leadership in the **same process**, become a real higher-term Raft leader, yet remain unavailable forever. Its startup-time `firstStartHeld` flag remains true, so every activation attempted to publish another immutable Complete with a new term/time. The existing no-replace publisher correctly rejected that conflicting record.

This is independent of the still-open [coordinator post-activation inventory readback failure](migration-rollout-real-activation-readback-20261203.md). Restarting the affected process can hide the live re-election defect because startup rereads completion and no longer enters the pending-first-start lane. The new regression deliberately keeps the leader PID alive.

## Actual old-source failure

Baseline: `6f3e5431`. The old production ELF was built with pure Go and ran a genuine three-member mTLS Authority process fixture. After the original leader was stopped and its replacement completed activation and committed application sequence 5, that replacement's only remaining live peer was stopped. The surviving process left actual engine Leader state, Authority Active became false, and a fresh `Check` rejected the minority.

The peer then restarted with longer election timers while retaining the exact same static membership, identity and persistence rules. The original surviving process won a new real term. Old-source evidence records node `authority-2`, PID `772833`, term `3→4`, engine `Leader/Ready`, Authority `Active:false`, and the error:

```text
publish first-start activation completion: authority migration manifest conflicts with the published one
```

The old run exited 1 after 15.988 seconds. Application cut stayed `Last=Committed=Applied=5`; the activation-retry barriers advanced the Raft log, rather than creating an application write. The failed runtime root, complete source manifest, exact ELF and log hashes are retained in the artifact directory. No memory flag, term or fake transport was changed to manufacture re-election.

## Runtime correction

[hashicorp_authority.go](../fs/cluster/authority/hashicorp_authority.go) now consumes one strictly validated existing completion record after the original activation sequence. A matching historical Complete is retained byte for byte; a missing record is published only for legitimate first completion. A live process that already completed activation rejects a subsequently missing Complete, and a canonical matching-chain completion with a term greater than the real current term is rejected.

The private loader in [hashicorp_first_start_activation.go](../fs/cluster/authority/hashicorp_first_start_activation.go) returns the exact canonical record whose hold/release/completed-inventory chain was validated. The existing public `HashiCorpFirstStartActivationCompleted(directory) (bool,error)` uses that same implementation and retains its API and missing/error behavior; errors expose no partially validated record. The public publisher still rejects replacement with a different term or timestamp.

Every new term still performs the original VerifyLeader, joined ReadBarrier, complete applied-prefix checks, native/conversion validation, activation callback, final ReadBarrier and same-term/leader/Ready checks. After filesystem validation/publication, the runtime additionally rechecks cancellation, suspension, fencing, poison and current role/term/Ready before publishing its active term. A historical Complete supplies no fresh quorum, lease or fencing evidence. The startup-time first-start policy remains in force; the fix does not clear it to bypass later validation.

No exported distributed interface, CLI/TOML option, volume/journal/Raft/snapshot/marker format, durability acknowledgment or service-authorization protocol changes. Weighted behavior is unchanged. Existing [serving authorizations](hashicorp-first-start-serving-hold-20261203.md) can continue to refer to the historical completion bytes; a new Raft term does not rewrite that operator permission.

## Regression coverage and limits

The existing Linux `TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback` retains its root-set staging, actual snapshot restore, first activation, application writes, process restart, replacement election, full convergence and stopped whole-root rollback preservation checks. It now also proves genuine minority rejection, same-PID higher-term re-election, refusal of missing/future-term completion, exact historical-byte preservation, a new committed write and peer convergence. Test-only longer heartbeat/election timers control which real voter campaigns first; they do not change the production quorum rule.

The marker tests retain strict release/hold drift and malformed completion negatives, and additionally verify the loader returns the validated record or a zero record on error. Explicitly stopped process owners reject unexpected prior exits and scan stderr for data races before accepting intentional SIGKILL; every owned child is joined before offline root inspection. Failed runtime roots are retained for diagnosis.

The first old-source run demonstrates the basic positive re-election failure. Final tests additionally contain missing/future-term negative controls and stronger process-owner checks; the source manifests preserve this distinction rather than claiming identical old/new test bytes. One separate existing-marker invocation failed because the ELF was launched from the repository root while those tests load package-relative testdata. The same ELF was rerun from the correct package directory and passed; the incorrect-cwd log remains preserved and no source/test assertion was weakened.

Artifacts: `/srv/compactfs-xfs/disk2/cpfs-first-start-reelection-20261203-9zl7b2n5`. Temporary paths use `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`. All normal builds/tests use `CGO_ENABLED=0 GOWORK=off`; race uses `CGO_ENABLED=1 GOWORK=off`. The module minimum remains Go 1.25.0; the measured host uses Go 1.26.0 on Linux amd64. Full exact-source/ELF/argv/environment/exit/timing evidence is recorded in [JSON](hashicorp-first-start-live-reelection-20261203.json).

This is a same-host Authority-kernel mechanism regression. The source image and durable native domains are test fixtures, not actual Meta/Auth native services or an operator conversion. Intentional process SIGKILL is not physical power loss. This step adds no cross-host or throughput qualification and does not close the full production activation/proof/rollback lifecycle. The real AuthServer.Run first-start companion remains a separate implementation/qualification step.

## Final main-source verification

All 1596 Go/module inputs stayed unchanged through the five gates; 1592 baseline inputs are byte-identical and four Authority files changed.

| Gate | Exit | Wall seconds |
| --- | --- | --- |
| affected-normal | 0 | 81.201 |
| affected-race | 0 | 133.820 |
| repository | 0 | 118.225 |
| vet | 0 | 1.597 |
| build | 0 | 4.140 |

Source manifest SHA-256: `a0d988913c9b5c577e2b4b285f8c830e3f22dc8e919dc4c74d5ee23257a5c195`. Binary SHA-256: `88da5f1374a2dcdb89821ea272d5ba76378dcbfb53b19fd14536f4e0e4db4c1b`. Test/build timings are not throughput results. Focused manifests cover1594 inputs; the main manifest additionally covers both unchanged nested go-fuse module files.
