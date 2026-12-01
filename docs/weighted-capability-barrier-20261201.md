# Weighted Raft capability barrier

`utils/raft.Node.AllVoterCapabilityBarrier` is the weighted source-side gate for
the migration-fence control command. The caller supplies an expected leader term
and an exact sorted set of `{name, version}` capabilities. The node probes every
configured positive-weight voter, including itself, and waits for every launched
request before deciding. A majority response is insufficient.

The response carries `capability_version` and an optional capability list. A
missing field, an old peer that rejects `capability_probe`, a timeout, a
partition, a non-voter response, a config hash or node identity mismatch, a
term change, or a different capability set fails closed with
`ErrCapabilityMismatch` (or the relevant leadership/context error). The method
does not cache results, extend a lease, change quorum arithmetic, or alter the
WAL, snapshot, or confirmation boundary. Existing append/probe traffic remains
wire-compatible because the new response fields are omitted when a node has no
configured capabilities.

Weighted Authority configuration advertises the versioned weighted-engine and
migration-fence capabilities on every new runtime. `InstallMigrationFence`
runs the all-voter barrier after its fresh quorum/native-watermark checks and
before retiring the local activation term. An old weighted voter therefore
blocks the fence before the control proposal is started; it cannot be counted
as a healthy majority, and this pre-proposal failure leaves the current source
term usable for an explicit retry. HashiCorp transport still needs a separate explicit
authenticated all-member capability probe, so this record does not claim a
production HashiCorp mixed-version gate.

The real HTTP three-voter tests cover all-voter success, a missing capability
with a delayed healthy peer (no early majority return), an old response,
partition with a healthy majority, and an expected-term mismatch. These are
same-host process tests and do not qualify cross-host networking or power-loss
behavior.
