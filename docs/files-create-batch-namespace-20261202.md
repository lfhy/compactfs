# Bounded multi-file namespace create preparation

Date: 2026-12-02

The Meta namespace now has a bounded multi-file create preparation primitive. It
is the namespace half of the planned create+lease group path; Files still uses
the existing single-file requests and this change makes no throughput claim.

`CreatePreparer.PrepareSizedBatch` accepts 1 through 8 regular files under one
parent. While it owns the existing namespace mutation reservation and the fixed
directory lock, it:

1. validates every name, mode and nonnegative size;
2. rejects duplicate names in the request and every name already present in the
   parent before allocating an inode;
3. allocates one contiguous prospective inode range;
4. runs admission for every entry; any refusal rolls back every completed
   admission in reverse order; and
5. encodes one deterministic namespace command containing all inode and dentry
   edits plus one shared parent timestamp update.

No dentry, inode, allocator advance or parent attribute is visible in Namespace
RAM before `Publish`. The returned `PreparedCreateBatch` binds the one exact
Authority position occupied by its single native namespace command. A repeated
identical `Bind` is idempotent. A different sequence is rejected while the plan
is still unpublished.

`Publish` is all-or-nothing. It requires the caller-supplied sequence to match
the binding, then installs every dentry, inode, parent attribute and allocator
high-water mark under the held reservation. A mismatch cannot prove the command
absent, so it publishes no namespace RAM, skips the complete prospective inode
range, conserves every admission and enters the existing sticky recovery
barrier. `Abort` rolls every provisional admission back and releases the
reservation without publication; `AbandonIndeterminate` and `FailClosed`
conserve every admission, skip every prospective inode and release the
reservation before entering recovery. A successful `Publish` transfers
admission ownership to the caller so each published entry can be committed.

The change journal represents a two-file group as one publication event. Groups
whose dentry/inode width exceeds its fixed record bound perform one generation
reset instead of emitting one transaction per member. This preserves the
"one logical RAM publication" contract and invalidates dependent caches
conservatively.

The shared payload is one native `namespace` command, but it does not assert
cross-domain atomicity. A later Files batch must keep each file's create before
its writerlease Acquire and bind every application command to its exact range
position. It must also preserve per-file RF3 receipts, Lease/Fencing/CAS,
native Sync edges, final mapping and Close semantics.

## Verification

The focused normal and race tests cover one-command apply, no RAM before exact
publish, reopen readback, duplicate and existing names, bad parents, admission
failure, single-use/bind/abort behavior, allocator advancement on indeterminate
outcome, and gate contention. The existing scalar `PrepareSized` path remains
unchanged.

This is same-process metadata mechanism evidence. It does not qualify a Files
endpoint, a real multi-file workload, cross-host behavior, physical power loss
or the historical old/current write gap.
