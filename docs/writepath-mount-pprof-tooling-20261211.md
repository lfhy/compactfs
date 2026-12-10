# Write-path FUSE mount pprof tooling

Date: 2026-12-11

## Scope

The previous mixed-write rotation localized a FUSE p99 tail that scaled with
the number of direct SDK writers, while FUSE p50 stayed near 86 ms. The Meta
profile did not explain the tail and the real mount process was not captured.
This change adds an opt-in, loopback-only profile listener to the product FUSE
mount and extends the existing benchmark/profile orchestrator to capture that
process only after the mount is ready.

This is diagnostic tooling. It does not change storage, lease, fencing, CAS,
RF3, Sync, close, wire or volume semantics, and it does not qualify a
performance improvement.

## Product listener

`utils/pprofserver` owns a standalone `net/http` profile server for processes
that do not own a storage diagnostics service. It:

- accepts only a literal loopback IP:port before binding;
- registers the runtime profile routes explicitly instead of using
  `http.DefaultServeMux`;
- optionally enables all-event Go block and mutex sampling for the lifetime of
  the listener;
- stops admission and joins admitted request handlers on close;
- restores the prior mutex sampling fraction and disables the block sampling
  rate it enabled. Go has no getter for the prior block rate, so the prior
  block rate is not claimed to be restored.

`compactfs mount` exposes:

```text
--pprof-listen   mount.pprof_listen
--pprof-block    mount.pprof_block
--pprof-mutex    mount.pprof_mutex
```

The listener starts after `OpenExport` succeeds and before the FUSE mount is
attempted. Its deferred close runs before storage close. Block or mutex
sampling without a listener is rejected. The listener is disabled by default.

## Benchmark and wrapper orchestration

`benchmark-multiwriter.py` accepts `--mount-pprof-listen` only for the `fuse`
and `mixed` profiles. It passes the exact address to the real mount command.
After `os.path.ismount` succeeds, it emits:

```text
mount pprof listener: <literal-loopback-ip:port>
```

`profile-multiwriter.py` separately captures the Meta/Data listeners and this
mount listener. The mount collector starts only after the readiness line, so
it cannot race the listener setup. A requested mount listener that is absent,
malformed, unrequested or different from the requested address makes the
diagnostic manifest incomplete. Captures remain under `profiles/`; the
manifest v3 records the requested/observed mount address and mount capture
count. Zero-sample profiles remain zero and are never replaced.

For `--targets leader`, a mixed run captures six profiles from the leader Meta,
six from the first Data process and six from the mount for 18 total captures.
`--targets all` captures 42. CPU capture can still be deferred to the real
`mixed_write` stage marker with `--cpu-trigger first-mixed-write`.

Example after committing this tooling:

```bash
python3 -B scripts/profile-multiwriter.py \
  --profile mixed \
  --source-root /root/compactfs \
  --build-binary \
  --mount-pprof-listen 127.0.0.1:39091 \
  --pprof-runtime \
  --cpu-trigger first-mixed-write \
  --cpu-seconds 30 \
  --targets leader \
  --work-root /srv/compactfs-xfs/disk4 \
  --evidence-root /srv/compactfs-xfs/disk4 \
  --min-free-gib 100
```

The evidence must be checked for the exact runner-built ELF, the real
10,000-file workload markers, all capture files, complete readback and clean
teardown before it is used for attribution.

## Verification for this tooling step

```text
CGO_ENABLED=0 GOWORK=off go test ./utils/pprofserver ./cmd/storage ./cmd/mount
ok

CGO_ENABLED=1 GOWORK=off go test -race ./utils/pprofserver ./cmd/storage ./cmd/mount
ok

python3 -B -m unittest scripts/profile-multiwriter_test.py scripts/benchmark-multiwriter_test.py
Ran 117 tests
OK
```

The full repository test, vet and pure-Go build gates are run before the
tooling commit. No real mixed profile has been run at the time this record is
written; the subsequent profile evidence is a separate record.

## Boundaries

- The listener is local diagnostic instrumentation, not a production metrics
  endpoint and not a substitute for remote audit.
- Profiling perturbs latency and CPU; these files cannot be used as a
  performance qualification.
- The mount listener is same-host loopback only.
- This does not establish causal attribution by itself. The actual lock,
  goroutine, block or scheduler conclusion must come from the real mixed-run
  profile and source inspection.
- Cross-host, physical power loss, 24-hour retention and formal performance
  qualification remain OPEN.
