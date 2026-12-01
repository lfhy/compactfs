# HashiCorp authenticated all-voter capability barrier

2026-12-01 adds an explicit capability probe to the authenticated HashiCorp
Raft transport. It is separate from the existing `CPFS-RFT1` hello so old
peers keep the old hello schema and ordinary Raft bytes remain unchanged.

After the mutual-TLS handshake and hello, the probe reserves marker byte
`0xc7`, followed by `CPFS-CAP1`, a bounded length, and canonical JSON. A lazy
accepted connection reads the first byte only when Raft consumes the stream:
the marker is handled as a probe and the response is returned on the same
authenticated connection; every other first byte is prefixed back to the
upstream Raft decoder. This keeps normal connections from waiting for a
capability client and preserves the existing transport protocol.

`Node.AllVoterCapabilityBarrier` covers every static member: it checks the
local configured capability set and probes every remote member concurrently,
then waits for every result. It requires the
expected current leader term, exact member identity, protocol version and
complete sorted capability set. Missing support, an old response, a timeout,
partition, malformed/non-canonical frame or term change fails closed with
`ErrCapabilityMismatch`/`ErrNotLeader`; there is no quorum shortcut, cache or
TTL. Authority's HashiCorp migration-fence path invokes this barrier after the
fresh quorum/native-watermark checks and before source-term retirement or the
control proposal.

Focused canonical/framing and real two-stream mTLS tests pass. The evidence is
same-host transport correctness only. The production HashiCorp ELF rollout,
offline migration executor/rollback, cross-host networking and physical
power-loss qualification remain open; this change does not convert weighted
WAL/native state or change snapshot, quorum, Lease/Fencing, Sync or Raft wire
formats.
