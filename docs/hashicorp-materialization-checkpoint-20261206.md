# HashiCorp materialization checkpoint

The Authority package now publishes a versioned `HashiCorpMaterializationCheckpoint`
after the existing pre-start plan and checkpoint have revalidated every source,
root, seed, sidecar, and bundle byte. Exact retries reload the same marker;
changed package bytes fail closed.

This is an offline readiness marker only. It does not convert weighted WAL,
start a HashiCorp node, install a migration fence, grant serving, or provide
cross-directory, cross-host, or power-loss atomicity.
