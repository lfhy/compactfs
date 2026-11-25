# HashiCorp state evidence stable-FD binding

The Authority target manifest and state-inventory readers now validate and
consume the same opened file descriptor. Linux opens the final path component
with `O_NOFOLLOW`, rejects non-regular or out-of-bound files, and rechecks the
descriptor size after the bounded read or hash. Snapshot-tree hashing streams
the original `relative-path\x00` plus file bytes, so the inventory digest format
is unchanged; its byte total is accumulated from the bytes copied through the
stable descriptor.

The bootstrap marker, per-member state hashes, and the HashiCorp
`engine-identity.json` loader use the same descriptor-bound approach. This
closes the `Lstat`/`ReadFile` path-replacement window for final components. The
non-Linux fallback retains the prior `Lstat` plus regular-file checks because
portable builds do not expose the Linux descriptor flag; it still bounds reads
and checks the opened descriptor where possible.

This is local evidence binding only. It does not prove manifest semantics,
operator drain or fencing, cross-directory atomicity, cross-host transfer,
physical power-loss recovery, or production HashiCorp cutover.
