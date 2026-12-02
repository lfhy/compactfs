# Files create-with-writerlease batch (2026-12-02)

## Scope

Files now exposes an opt-in fixed/raw batch create path for `K=1..8` same-parent files:

```text
Client.CreateDataWithLeaseBatch(ctx, parent, []CreateBatchItem)
    -> create_data_with_lease_batch
```

The wire addition and `VolumeInfo.CreateWithLeaseBatch` capability are optional. The server advertises the capability only when the existing fixed/raw, no-history, prepared-create, durable-writerlease and first-window prerequisites are all available. Reconnect requires the capability to remain equal to the session baseline; a capability withdrawal or upgrade is rejected instead of selecting a different path within one client session.

This is an optional control/Authority composition. It does not change the volume format, RF3 placement, first-window upload format, Lease/Fencing/CAS rules, native Sync requirements or final Close.

## Authority and data flow

After pre-proposal validation and local reservation, one weighted ordered Authority range contains:

```text
seq                 namespace create batch for all K names
seq+1 .. seq+K      one writerlease Acquire per batch member
```

The namespace batch keeps its original all-or-none admission. Lease entries remain ordered after the namespace command and are bound to their corresponding prepared file/name identities. The first matching fixed/raw window can adopt the returned durable create lease; a mismatch must synchronously release that lease before using the ordinary scalar first-window path.

The server reserves the complete batch before entering the range:

- `GrantFormat`, item count/name/size and fixed/raw/no-history eligibility are checked before durable mutation;
- lease-plan capacity and item conflicts are the only expected clean, pre-proposal fallbacks;
- session/close-ticket admission, `pendingHandles`, `pendingFiles` and cleanup-permit reservations are bounded and all-or-none for the batch;
- arbitrary planner, serialization, generation or internal errors fail closed rather than falling back;
- the namespace operation and every lease result must form the exact ordered prefix expected by the batch.

`pendingHandles` and `pendingFiles` reserve both ownership domains under `s.mu`. The handler releases `s.mu` before core `prepared.Publish(first)` and does not hold it across publication. The session close ticket remains held through local handle installation so `session.close` cannot snapshot the session before the published owners are installed. Capacity/conflict fallback and every definite pre-proposal refusal carry no published object or handle.

## Validation and Gate fold

`create_data_with_lease_batch` is classified as a mutation and is never reconnect-replayable. Its request has a method-specific strict wire shape containing only session, parent, items and grant format; known fields belonging to other Files RPCs, unknown fields and trailing JSON are rejected. The client uses a dedicated strict reply decoder and validates the batch envelope plus every item: exact count/sequence, handle/inode/lease uniqueness, file kind, zero first-window reference and leaves, version, lease epoch/fence, grant format, renewal and expiry.

The normal dispatcher Gate is omitted only when `EntryGateFold.CreateLeaseAdmission` is configured and all batch prerequisites are present. In that mode the callback performs two admissions: one before core preparation to avoid stale inode/quota/lease reservations, and one inside the ordered-range prepare callback before binding the namespace sequence. Any stale admission proposes nothing. Without the fold configuration, the original dispatcher/final publication Gates remain.

An unknown Authority result, panic after mutation became possible, malformed committed reply or lost response is never replayed or followed by scalar creation. The server installs its process-sticky recovery barrier and the client stops. A panic or response loss after durable publication can leave an ownerless durable name until namespace/lease recovery or restart; this implementation does not claim online rollback or cross-domain atomicity.

## Client fallback and ownership

Old peers without the capability use the ordinary per-item `CreateDataWithLease` path. A current server may return the explicit clean fallback for aggregate lease capacity, an item-specific conflict or unavailable bounded reservations before any proposal; the client then uses the same scalar path.

Scalar fallback retains explicit per-item refusals such as `EEXIST` and continues later items. It stops immediately for `ErrIndeterminate`, `ESTALE`, context cancellation/deadline or transport-unknown RPC results (`unavailable`, `canceled`, `deadline_exceeded`) because later creation could extend an unknown mutation sequence. A successful file returned beside a non-nil aggregate error remains caller-owned.

## Release-review hardening

A read-only release review found three blocking issues before the first commit;
all are fixed and covered by the focused suite:

1. Scalar fallback stopped advancing only after an explicit namespace admission
   refusal. `EACCES`, `EAGAIN`, `EBADF` and `EINVAL` can also be returned after
   a durable create (session-close epoch rotation, first-window mismatch, invalid
   core image), so they now stop the fallback. `create_data_operation_test.go`
   already proves the namespace name survives the `EBADF` path. A later item is
   never proposed after any of these errnos.
2. Installing an already-published native create batch must release the
   topology/quota barriers and the namespace/directory/mutation locks even when
   an injected durability hook panics. `PreparedCreateFileBatch.Publish` and
   `meta.PreparedCreateBatch.Publish` now use deferred unlocks, convert the
   panic to an error, conserve provisional quota and enter the sticky namespace
   recovery barrier. The durability hook is evaluated once before any handle is
   installed.
3. The method-specific decoder now rejects duplicate object keys at every depth
   and requires every key to match the reflected JSON schema exactly. This
   closes `{"session":...,"session":...}`, escaped duplicates and case aliases
   such as `Session`/`Create_Batch_Status`/`Name`, while still accepting
   arbitrary `map` keys and opaque `RawMessage` payloads.

The local-install wait is cancellable and observes server shutdown instead of an
unconditional one-millisecond sleep.

## Evidence and limits

The focused suite covers strict wire decoding and capability stability, clean capacity/conflict fallback, Gate-fold admission counts, K=1/K=8, close-ticket serialization, panic after a committed range, and real same-host three-voter normal/race operation. The partial native Apply/reopen test now covers a namespace prefix followed by a malformed first writerlease command, verifies no scalar replay and verifies restart recovery does not reuse the uncertain names.

This is same-host, three-voter/three-Data mechanism evidence only. Cross-host behavior, operator fencing, SIGKILL/power-loss qualification, full throughput A/B and a production performance claim remain OPEN. Online rollback of an ownerless durable prefix is not provided.

