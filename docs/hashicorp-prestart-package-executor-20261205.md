# HashiCorp pre-start package plan/checkpoint

2026-12-05 adds `HashiCorpPreStartExecutorSpec` and the public package
functions in `fs/cluster/authority/hashicorp_prestart_executor.go`:

- `PrepareHashiCorpPreStartPlan` validates an already materialized weighted
  source fence, source membership evidence, target manifest, conversion
  receipt, initializing seed inventory, fresh Authority roots, state trees,
  restore sidecars and all-member restore bundle. It publishes one canonical,
  versioned plan with no-replace semantics.
- `InspectHashiCorpPreStartPlan` repeats those checks and compares exact source
  fence/membership digests, canonical artifact digests, member paths and
  initializing state records. A changed sidecar, root manifest, membership
  record, seed state or bundle fails closed.
- `CheckpointHashiCorpPreStartPlan` publishes an immutable `prepared`
  checkpoint bound to the plan SHA. `RollbackHashiCorpPreStartPlan` requires
  that checkpoint, rejects opened/complete/authorized members, quarantines the
  nested seed state before its Authority root, and never deletes bytes.

This package is a pre-start evidence/checkpoint boundary. It validates and
quarantines artifacts prepared by the existing root-set, seed and bundle
executors; it does not create roots or seeds, convert weighted WAL/native
history, install a distributed fence, call `Node.Start`, publish serving
authorization, or provide a cross-directory transaction. The focused Linux
normal test uses a real weighted source, CPFSAIM1 artifact, three initializing
members, sidecars and bundle, then exercises idempotent retry, plan/checkpoint
fork rejection, drift rejection and unopened rollback. Scope remains
same-host offline evidence; cross-host, power-loss, operator drain/fence and
started rollback stay open.
