# HashiCorp transport certificate pin uniqueness (2026-11-28)

`SecureTransport.Validate` now places the local leaf certificate's SHA-256 fingerprint in the same duplicate set used for every static member pin. A configuration that pins the local certificate to another voter is rejected with `ErrTransportIdentity`; this closes a local certificate reuse path that could let a holder of the local key present another `NodeID`.

The change is validation-only. TLS mutual authentication, the canonical `CPFS-RFT1` hello, cluster/group/generation binding, quorum behavior, WAL, snapshots, and wire formats are unchanged. The regression uses the existing certificate authority fixture and asserts rejection of `{node-1: local, node-2: local}` in both normal and race package tests.

This is local configuration evidence. It does not prove certificate rotation/revocation, cross-physical-host networking, shared-block fencing, or power-loss durability.
