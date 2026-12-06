# HashiCorp started-rollback executor assembly

`NewHashiCorpStartedRollbackExecutor` is an explicit assembly boundary for
callers that already own the migration lifecycle. It requires the owner drain,
Authority Begin/Status/End callbacks, owner proof, target stop-and-inventory
callback, quarantine callback, and EndStatus recovery callback. It also loads
the configured HashiCorp target manifest and requires exact completion and
stop-intent directory keys for every target member.

The factory copies the directory maps and returns an executor with one
completion evidence source. At proof time it invokes the caller's target
stop-and-inventory callback, then loads the canonical markers and uses the
existing completion proof adapter. It does not create callbacks, invoke CLI
commands, own a target process, infer inventory, or change the legacy
`migration-rollout` command path. The caller must provide authenticated
supervisor and inventory behavior and keep the Authority operation hold around
the complete executor attempt.

Focused normal and race tests cover successful marker loading, callback/map
omissions, unknown or empty member paths, weighted destinations, and map-copy
isolation. This is an assembly and fail-closed validation boundary only; it is
not cross-host, power-loss, cross-directory atomicity, or formal performance
qualification.
