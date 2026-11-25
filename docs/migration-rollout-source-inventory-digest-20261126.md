# Rollout source inventory digest binding

`MigrationRollout.hashiCorpTargetSourceDigest` now loads and validates the canonical HashiCorp target-state inventory once, then hashes `json.Marshal` of that validated object. The loader already requires canonical JSON, so the resulting SHA-256 is byte-compatible with the published inventory while avoiding a second `os.ReadFile` path lookup.

This closes the local window in which validation and digest calculation could observe different final-path files. It does not provide cross-directory atomicity, operator drain or fencing, cross-host transfer, physical power-loss recovery, or production cutover qualification.
