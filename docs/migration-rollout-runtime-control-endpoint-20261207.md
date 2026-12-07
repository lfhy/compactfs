# Started-rollback explicit control endpoint (2026-12-07)

The started-rollback runtime builder previously validated every endpoint as an
HTTP(S) origin. The authenticated `DialRPC` client does not append a service
path: Meta serves `/v1/control`, while Auth serves `/v1/auth/control`. A real
CLI descriptor containing only `http://host:port` therefore connected to the
wrong HTTP route before any migration RPC could run.

Runtime descriptors and the typed builder now require the complete endpoint,
including its explicit control path. Current product assembly accepts only
`/v1/control` and `/v1/auth/control`; unknown paths fail closed. The server
loader validates Authority and each target endpoint before loading credentials
or constructing clients; the builder applies the same check for programmatic
callers. It does not infer a path from `authority-service`, a state directory,
or a target identity. The live target-boundary fixture mounts its RPC server
only at `/v1/auth/control`, so a root or unknown endpoint cannot pass
accidentally.

Validation:

- `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./cmd/server`
- `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster ./cmd/server -run 'TestHashiCorpStartedRollbackRuntimeExecutorRunsAuthenticatedTargetStopBoundary|TestLoadStartedRollbackRuntimeRequiresExplicitControlPaths|TestNewHashiCorpStartedRollbackRuntimeExecutor' -count=1`

This closes endpoint assembly before dialing. It does not prove a complete
started-rollback lifecycle, Authority owner drain, quarantine, cross-host
delivery, physical power-loss recovery, or formal performance.
