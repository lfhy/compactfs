# Authority CPFSAIM1 capture API

`Authority.CaptureAuthoritySnapshotImage` is the live, read-only producer for
the neutral image artifact. It runs through `ViewBarrier`, so weighted and
HashiCorp engines first complete their existing leader/read barrier and hold
the serialized FSM apply boundary while domains and the applied journal are
captured. It rejects an empty, pending or non-stable prefix and emits the
canonical `CPFSAIM1` bytes already used by the snapshot codec.

The result carries no Raft term/index, membership, quorum certificate or
fencing state. The method does not write a snapshot, change Authority state,
or acknowledge a client operation. Callers that need migration evidence must
publish the result through the versioned image artifact, which binds it to an
offline migration manifest and digest.
