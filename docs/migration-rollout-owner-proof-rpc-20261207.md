# Started rollback owner-proof RPC

2026-12-07 adds `authority.migration.operation.proof` as an authenticated,
operation-bound evidence seam. Meta and Auth answer it only through the
channel-owned owner-drain session that still holds the local Files/Auth
quiesce barrier. The callback samples the service's existing callback-scoped
`QuiesceProof`; it never derives proof from Authority status or a process
exit code. The response carries the exact durable operation and fence,
`Quiesced`, the versioned evidence bytes, and is rejected when any token,
fence digest, or evidence field differs.

The session rejects proof after `Detach`/`End`, retains the operation for
explicit End retry, and has no mutex, TTL, or synthetic distributed lease.
This closes only the authenticated evidence transport seam. It does not
construct the final started-rollback owner envelope, stop targets, quarantine
roots, release Authority, or qualify cross-host, power-loss, or formal
performance behavior.
