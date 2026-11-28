# Fresh HashiCorp staging payload digest

`FreshSnapshotSpec.PayloadSHA256` is an optional, strict lowercase SHA-256
binding for the opaque payload passed to `PrepareFreshStaticSnapshot`. When
present, it is checked before identity markers, `raft.db`, snapshots or
bootstrap state are created. A mismatch, uppercase digest, malformed digest or
wrong length fails closed and leaves the staging directory empty.

This closes the local gap between validating a CPFSAIM1 artifact and handing
its bytes to the fresh staging primitive. The primitive still creates only an
`initializing` target baseline at term/index 1; it does not convert weighted
WAL, prove source quorum or membership equivalence, fence writers, publish
members, or authorize the existing multi-member non-empty-history startup.
