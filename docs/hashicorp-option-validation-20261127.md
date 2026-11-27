# HashiCorp option validation before marker publication (2026-11-27)

`Authority.Open` publishes `authority-engine.json` after `configuredConsensusEngine` accepts the requested engine. Previously, HashiCorp configuration checks did not resolve TCP addresses or validate the upstream Raft timing limits; those failures could wait until `StartHashiCorpRaft`, leaving a marker for a runtime that could not start.

The adapter now exposes side-effect-free `hashicorpraft.ValidateOptions`. It applies defaults, resolves bind and advertise addresses without listening, validates static members and mutual TLS, checks the identity digest and snapshot limit, and runs the same `raft.ValidateConfig` fields used by `Start`. `hashicorpraft.Open` calls it before `EnsureIdentity`, and Authority configuration validation calls it before engine-marker ownership is published.

The regression covers malformed bind and sub-millisecond commit timeout values and asserts that no Authority marker is created. It does not change the default weighted engine, require TLS for the generic adapter, or provide a production engine migration, cross-host, or power-loss qualification.
