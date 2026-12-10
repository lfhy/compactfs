# Server-side publish-close coalescing (2026-12-10)

## Purpose

The write-path profile showed that independently authenticated scalar
`direct.publish_commit_close` requests could wait behind one another in the
Files server even though the existing K-file publication range already supports
distinct files. This change adds an **opt-in local scheduling window** that
groups already-admitted scalar final requests into that existing range.

The default remains `0`, which preserves the legacy scalar path exactly. The
maximum accepted window is `5ms`.

## Configuration

- CLI: `--publish-close-coalesce-window <duration>`
- TOML: `[meta.files].publish_close_coalesce_window`
- Benchmark diagnostics:
  `--meta-publish-close-coalesce-window-us 0..5000` with
  `--profile writepath`

The option is server-side. It does not require a new client capability and does
not change the public RPC request or response shape.

## Ownership and outcome rules

The scheduler is only a local batching mechanism. Every queued item retains its
own:

- authenticated principal and session;
- handle and writer lease;
- object identity and RF3 receipts;
- lease/fence/generation and CAS validation;
- per-item close outcome and `durable_closed` decision.

Queue admission transfers processing ownership to the coalescer. Before
admission a caller may be refused locally. After admission:

- a caller cancellation while the item is still `Queued` wins a CAS to
  `Abandoned`, and the worker skips it;
- once the worker wins the `Queued -> Publishing` CAS, cancellation returns an
  unknown outcome and the item is never replayed;
- a malformed or missing batch reply enters the existing sticky create-lease
  recovery barrier and returns `unknown`;
- a group where every item is definitively rejected before the shared range may
  be retried once per exact item through the unchanged scalar lane;
- shutdown drains queued items with definite rejection and rejects new
  admission.

The shared publication still uses the existing ordered
`placement×K + namespace` range and the existing per-item RF3 receipt,
fresh-Sync and close checks. This change does not introduce a distributed lock,
a process-local mutex as a consistency proof, a TTL-based fence, or a weaker
confirmation boundary.

## Tests

The focused tests cover:

- cancellation before and after ownership transfer;
- malformed batch replies without scalar replay;
- all-rejected groups with independent scalar fallback;
- shutdown queue draining;
- two independent authenticated sessions coalesced and read back;
- one stale item not masking a valid item in the same group.

Observed in this implementation round:

```text
CGO_ENABLED=0 GOWORK=off go test ./cmd/server ./fs/cluster/files \
  -run 'TestMetaAuthorityGroupCommitFlags|TestScalarPublishCloseCoalescer|TestCreateDataWriteClose|TestPublishCloseBatch|TestWholeFile' \
  -count=1 -timeout=15m
ok cmd/server 0.021s
ok fs/cluster/files 68.291s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run 'TestScalarPublishCloseCoalescer|TestPublishCloseBatch|TestWholeFile' \
  -count=1 -timeout=20m
ok fs/cluster/files 42.231s
```

The Python benchmark parser tests also pass (80 tests). These are focused
correctness and wiring checks, not performance qualification.

## Limits

No performance claim is made here. This same-host lane still uses loopback
product processes and cannot establish cross-host performance, physical power
loss, 24-hour retention, FUSE/Afero/NBD benefits, or formal multi-writer
qualification. A separate same-ELF A/B and crash-prefix matrix is required before
recommending a non-zero default.

The first same-host A/B at `16bfd2c3` is recorded in
[writepath-publish-close-coalesce-ab-20261211.md](writepath-publish-close-coalesce-ab-20261211.md).
It shows a c8 benefit but a c1 regression when a nonzero window is enabled, so
the default stays `0`.
