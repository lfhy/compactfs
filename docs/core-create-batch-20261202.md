# Bounded core file-create batch

Date: 2026-12-02

`FileSystem.PrepareCreateFileBatch` is the core quota and Handle layer for the
bounded Meta create command committed as `fb6a5241`. It accepts 1 through 8
sparse files under one parent, with the same mode (0600) and owner (0/0) as the
existing ordered `PrepareCreateFile` path.

The method acquires the normal create order once: topology read barrier, quota
barrier, then the namespace prepared-create reservation. Each prospective inode
receives its normal quota reservation. The Meta admission interface owns those
reservations during preparation:

- any validation, admission or payload failure rolls back every completed
  reservation in reverse order;
- `Abort` also rolls every reservation back;
- a sequence mismatch or unknown outcome conserves every reservation; and
- successful `Publish` transfers ownership to core, which commits every quota
  entry and opens every returned Handle.

The single deterministic namespace command is bound to one exact Authority
sequence. No dentry exists in Namespace RAM before that sequence is published,
and core returns no Handle before every member is published. `FailClosed`
releases an unpublished reservation, conserves quota, enters the existing
namespace recovery barrier and releases topology/quota ownership. Calling a
terminal method more than once is inert.

The Meta change journal emits one publication event for a two-file group. Wider
groups perform one generation reset rather than pretending that one native
command was several independent transactions.

## Verification

Core normal and race tests cover exact publication, contiguous inodes, Handle
identity, reopen-visible entries, quota exhaustion with reverse rollback,
duplicate refusal before admission, Abort idempotence, real
`quota.UsageBytes` conservation on sequence mismatch, and `FailClosed` gate
release. Repository test, vet, pure-Go build and Meta batch tests also pass.

Files has not adopted this API yet. This commit proves the local Meta/core
building block only; it does not reduce an existing production request count,
native Sync edge, RF3 PUT, Lease/Fencing check or final Close. No throughput,
cross-host or power-loss qualification is claimed.
