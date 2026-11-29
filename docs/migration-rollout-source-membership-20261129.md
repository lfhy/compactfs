# MigrationRollout weighted source membership gate

`MigrationRollout` now accepts `hashicorp_source_membership` /
`--hashicorp-source-membership`. When the Authority manifest describes a
weighted source and the destination engine is HashiCorp Raft, the coordinator
loads that canonical sidecar and rereads the stopped source's durable fence and
weighted hard-state `ConfigHash` before creating rollout state, before Stop and
Fence retries, and before the Start phase can materialize or transfer target
state. A missing, tampered, or source-drifted sidecar fails closed without
running the external lifecycle command.

Paired or HashiCorp sources retain their existing path because this sidecar is
specific to weighted membership. The sidecar proves durable configuration
identity only; Meta/Auth evidence, operator drain/fence, WAL/native conversion,
cross-host networking, and power-loss behavior remain separate gates.
