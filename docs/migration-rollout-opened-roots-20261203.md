# First-start opened roots and sidecar ownership — 2026-12-03

Based on `d8f6a51d`, this step fixes two first-start path/phase defects. A fresh Authority stores its restore sidecar at the runtime root; its HashiCorp state lives below `root/hashicorp`. The coordinator formerly searched for the sidecar in the nested state directory. After `Node.Start`, finalize also reused the offline root validator, which correctly rejects the newly created `authority.db` and `authority-engine.json`.

`MigrationRollout` now shares immutable receipt/native/seed/bundle checks while keeping two root gates. Pre-start still requires manifest-only fresh roots. Finalize uses the new `authority.ValidateHashiCorpAuthorityRuntimeRootSet(target, authority, roots, states)` API. It validates canonical migration/target manifests, a canonical HashiCorp engine marker, a regular nonempty database, exact member maps and `root/hashicorp` paths, nested member/configuration identity, and completed bootstrap markers. Fresh sidecar loading uses runtime roots; nonfresh legacy sidecar directories remain compatible.

The runtime validator never opens bbolt and never scans mutable WAL/snapshot bytes. Its shared static helper is also used by existing inventory collection; finalize retains its original complete inventory/proof and post-release readback. Static files do not establish the Authority DB's cut, native correctness, or the identity of a running process. Runtime startup and activation/readback remain responsible for those boundaries. No wire, volume, journal or snapshot version changes; no new lock or Sync bypass.

Verification is retained under `/srv/compactfs-xfs/disk2/cpfs-opened-finalize-20261203`:

- `old-regression.log`: two deterministic FAILs with `d8f6a51d` rollout source overlaid: missing nested sidecar and `fresh Authority root contains authority.db`.
- `fixed-regression.log`: root-only sidecar accepted; nested-only sidecars and an otherwise valid detached state directory rejected; opened static roots reach the later completed-inventory mismatch gate without promoting target inventory, receipt or release. Receipt/Raft payloads in this fixture are synthetic and do not prove conversion.
- Runtime-root tests cover wrong/missing/noncanonical markers, missing/empty/symlink/directory DBs, root/ancestor/nested symlinks, missing/extra/overlapping roots, different valid manifests, exchanged nested members and unfinished bootstrap.
- `process-normal.log` / `process-race.log`: existing real three-process mTLS first-start restore/hold/readback/append/reopen/failover test now checks runtime roots while child DBs are open and verifies the offline validator still rejects them. Package times 0.858s / 2.039s. Same-host evidence only.
- Full repository normal (109.824s wall), full Authority race (126.506s wall), full cmd/cluster race (138.030s wall), vet and pure-Go trimpath build all exited 0; exact commands/results are retained in `checks.json`. These are correctness gates, not performance measurements.

Normal commands use `CGO_ENABLED=0 GOWORK=off`, race uses `CGO_ENABLED=1 GOWORK=off`; current verification TMPDIRs are short isolated disk2/disk4 directories. One preliminary affected-package run omitted the TMPDIR override and is not used as compliant storage-location evidence. No `/data1` or user service was touched. No throughput result is claimed.

Full external coordinator qualification remains OPEN. Review also found that target `proof.Evidence` files are currently checked after finalize can release activation; moving that check before finalize, with a no-release negative control, is the next independent repair. Weighted-WAL/native conversion, external drain/fence/rollback, cross-directory atomicity, cross-physical-host networking and physical power loss remain OPEN.

Source review additionally identifies two unqualified external seams, pending independent reproductions: post-start rollback first moves nested state then invokes manifest-only root rollback, and Auth same-fence operator retry reaches Quiesce admission before the admin idempotent fence branch. Neither is closed by this static runtime validator.
