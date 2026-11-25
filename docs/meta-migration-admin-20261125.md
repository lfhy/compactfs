# Authenticated Meta migration fence proof

2026-11-25 Meta's authenticated control RPC now routes
`authority.migration.fence`, `authority.migration.clear`, and `authority.migration.status` before the ordinary
client `Authority.Check` gate. The methods require an `admin` principal and strict single-object JSON. Fence requests
carry the complete canonical `MigrationFence`; clear requests carry the exact migration ID. Different IDs, malformed
cuts, missing roles, and trailing/duplicate JSON are rejected without changing the durable record.

The weighted and paired Meta assemblies bind the fence method to the currently published `Files.Server`. The handler
enters `Files.Quiesce`, obtains `Files.QuiesceProof` while every namespace barrier is held and mutations are drained,
then samples the active stable Authority cut, rechecks the current term quorum and registered native watermarks, and
installs the durable fence. The response includes the pre-fence Authority status, stable cut, `DomainApplied`, and
opaque versioned local Files evidence; its post-fence status is diagnostic. After fencing, Meta may retire the file
service, but authenticated clear/status remain reachable so a target cannot be permanently self-locked.

This proves one Meta process's local quiesce/flush callback plus its Authority barrier and native callbacks. It does
not prove Auth's native state, other Meta members, old-writer external fencing, cross-host network isolation, or
power-loss durability. Auth has no equivalent Files.Quiesce path yet, so this step is Meta-only and cannot qualify
the full Meta/Auth production migration.
