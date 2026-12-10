# HashiCorp Meta process supervisor

Date: 2026-12-11  
Status: scoped PASS; production default and external qualification remain OPEN

## Implemented behavior

`compactfs server supervise-hashicorp -- <server meta arguments>` owns exactly
one HashiCorp-backed Meta child process. Before starting anything it loads the
child's cluster configuration, applies the same explicit consensus override as
`server meta`, and requires `role=meta` with `hashicorp-raft`. Weighted, paired
or control-only configurations are refused.

The supervisor is a process-liveness owner, not a consensus operator:

- It starts the current executable as `server meta` with the supplied child
  arguments and waits for that owned process to exit.
- It restarts the same configuration and identity after an unexpected exit.
  The initial backoff is 200 ms, doubles to a 30 s cap, and resets after the
  child has run continuously for 30 s. These values are configurable under
  `[meta.hashicorp_supervisor]`.
- On Linux, `Pdeathsig=SIGKILL` keeps the child tied to this supervisor. The
  command never searches for, adopts or signals a PID discovered elsewhere.
- `SIGINT`/`SIGTERM` stops the child and releases the supervisor; no restart is
  attempted after parent cancellation.
- Child stdout/stderr is retained on the supervisor's streams and restart
  attempts include the child PID and exit duration.

Example:

```bash
compactfs server supervise-hashicorp \
  -- \
  --cluster-config /etc/compactfs/meta-1.json \
  --listen 10.0.0.11:7410 \
  --advertise http://10.0.0.11:7410 \
  --authority-directory /var/lib/compactfs/meta-1/authority \
  --consensus-engine hashicorp-raft
```

The actual deployment should place the supervisor under the host service
manager. That service manager remains responsible for restarting the
supervisor itself, host-level health policy, and operator escalation.

## Real process validation

The opt-in Linux gate starts one supervised HashiCorp Meta plus three RF3 Data
processes on isolated `/srv/compactfs-xfs/disk4` storage. It waits for the
single voter to become active/ready, writes and backend-syncs a 64 KiB file,
SIGKILLs the Meta child, requires the supervisor to start a new owned child,
and then reads the original bytes and commits/reads a new 32 KiB file through
a fresh client.

- Product ELF SHA-256: `5740c6e875554a0bdd246ad25a855987ddd2c37f64efb891372b810ce86f2b15`.
- Normal `-count=3`: PASS `11.774s` (`4.15`, `3.58`, `4.03` s per iteration).
- Retained run: PASS `3.539s`, root
  `/srv/compactfs-xfs/disk4/compactfs-hashicorp-supervisor-272272745`.
- Initial status: `leader=meta-1 term=2 activation=1 applied=6`.
- Retained restart: child `1075816` was killed and child `1075866` was observed
  under the same supervisor; the supervisor log records `attempt=1`, the
  SIGKILL exit, and `attempt=2`.
- Focused supervisor unit tests pass under `-race -count=2` (`1.166s`).

## Evidence boundary

This closes the product-owned restart-on-exit gap for a HashiCorp Meta
process. It does not elect a leader, transfer leadership, fence another member,
change voter membership, or replace an external Kubernetes/operator control
loop. The real process gate is same-host loopback with one Meta voter and
three Data processes; it is not a multi-host test, physical power-loss test,
24-hour soak or formal performance result. The production default remains
`weighted-raft`.
