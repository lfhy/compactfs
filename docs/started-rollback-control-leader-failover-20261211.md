# Started-rollback control-leader SIGKILL between quarantine and End

Date: 2026-12-11

## Problem

The six-member product fixture already killed the coordinator twice after
`owner_drained`, then exercised target stop/proof, control copies,
control-only election, quarantine and exact End. It did not kill the active
control-only consensus leader after the durable `quarantine_partial`
checkpoint. That left one real lifecycle window unexercised: an operator
resuming End must be able to recover from a control-cluster leader failure
without reopening the operation or regressing the quarantine checkpoint.

## Test change

After the control-bound quarantine command returns
`quarantine_partial` with all six completed members, the fixture now:

1. records the control-only leader and term;
2. sends a real `SIGKILL` to that leader child;
3. waits for exactly one replacement leader among the five surviving voters;
4. requires the replacement term to advance;
5. rereads the durable checkpoint and requires it to remain
   `quarantine_partial` with all six members complete;
6. restarts the killed copied root under the same identity, address and
   control-only configuration;
7. waits for one leader and exact convergence of `Term`, `LeaderID`, `Last`,
   `Committed` and `Applied` across all six members, with `Ready=true`,
   `Pending=false`, `Active=false`, and no cut behind the election;
8. only then invokes the existing product `started-rollback-end` command.

The failover evidence is written to
`started-rollback-control-leader-failover.json` and embedded in the existing
full-lifecycle record. This is test/composition coverage only. Product
routing, checkpoint formats, Authority commands, Raft state, leases, fences,
CAS, Sync and volume formats are unchanged.

## First retained run

- Base HEAD: `3679f31d`.
- Product ELF:
  `/srv/compactfs-xfs/disk4/mw-p1-regression-3679f31d-ZaDJ9i/compactfs`,
  SHA-256 `0ccc1f6ee003618ab48853651d0465cf50266ba0f40f96e0ce42a17fe9aa2994`.
- Evidence root:
  `/srv/compactfs-xfs/disk4/mw-started-control-failover-3679f31d-20261211`.
- Run log SHA-256:
  `f30c5f6fe67481d91670984c13d6ab650f2ab66d8a4d59eb53c6b66459f03019`.

The real chain passed in `22.11s`:

- control-only leader `meta-3` was term 5;
- after SIGKILL, `meta-5` was elected in term 6 among the five survivors;
- the durable checkpoint remained `quarantine_partial` with six completed
  members;
- `meta-3` restarted from its copied root and the final six-member control
  topology converged on `meta-5`, term 6;
- exact End reached `closed`;
- post-closed serving re-elected `meta-5` at term 7, cut 51, read the pre-cut
  files and completed a new write;
- the fenced weighted source stayed byte-identical at cut 6;
- the stopped HashiCorp control cut remained 57, epoch 9, with native domains
  `namespace=56`, `placement=55`, `writer-lease=57`;
- reverse weighted serving succeeded and a later leader SIGKILL was recovered
  at cut 71, epoch 10.

The focused failover record SHA-256 is
`7282ec9301ad26ebc440141100f3f905104a4e0e4c6b97bea6f98edeebb7c412`.

## Three-round lifecycle

The same fixture then ran three consecutive rounds from
`/srv/compactfs-xfs/disk4/mw-started-control-failover-count3-20261211`.
The package completed `66.065s`; all three rounds passed in
`21.60s`, `22.04s`, and `22.40s`. Run log SHA-256:
`95c195dfd4e997e6eb13e3cdf82e5de234638953d3c6ffe4f36aae6f966c4b63`.

Every round independently recorded `quarantine_partial`, six completed
members, a replacement term of 6 among five surviving voters, same-root
restart of the killed identity, and exact End to `closed`:

| run | killed leader / term | replacement / term | final |
| --- | --- | --- | --- |
| 1 | `meta-5` / 5 | `meta-6` / 6 | `meta-6` / 6 |
| 2 | `meta-1` / 5 | `meta-5` / 6 | `meta-5` / 6 |
| 3 | `meta-6` / 5 | `meta-2` / 6 | `meta-2` / 6 |

The retained failover-record SHA-256 values, in the same run order, are
`df69a9336c717f0beb96f750450cf9fb28313adf951f3146875d1fb6752681a6`,
`9ebe39008411a6f0869274b285801c0016eacc9aa0494f4c1924a8eb919f91cb`, and
`acfd08bd77cab854f015e0aa13eb8c028b878cae75fd6fa2bfc860a56c46f93a`.

## Focused race

The exact six-member fixture was rerun with the race toolchain from
`/srv/compactfs-xfs/disk4/mw-started-control-failover-race-20261211`.
An initial invocation failed before starting any product process because the
requested base directory did not exist; that fixture-precondition failure is
retained as
`run-preflight-missing-base.log` with SHA-256
`ce74092d5bbe020a239e5d6d48c2f5eccc9665dcb3b7e59631899d3ddf607b74`
and is not counted as a product result.

After creating the required empty base directory, the focused race run
passed in `57.25s` (package `58.323s`), with no panic or data-race report.
Run log SHA-256:
`b777772d3cf8ae402e19e4fd9fcb18e31d1dfd513cb1cc3beef2e688948b3a9d`.
It killed control leader `meta-4` at term 5, elected `meta-3` at term 6
among five survivors, retained the six-member `quarantine_partial`
checkpoint, restarted the killed root, converged all six members, completed
End and the post-closed/reverse lifecycle. Focused failover record SHA-256:
`a5a02520a8ab337baec6e2e51d731ac79b0cd4b43c93bdfcd59645f58b7a89e1`.
The race tool instruments the Go test process; separately launched product
children are ordinary binaries.

## Repository verification

The full repository gate ran with
`TMPDIR=/srv/compactfs-xfs/disk4/tfo`, `CGO_ENABLED=0`, and `GOWORK=off`:

```text
go test ./... -count=1
go vet ./...
go build -trimpath -o <evidence>/bin/compactfs .
```

All three commands exited 0. The test log SHA-256 is
`2bbaede5ebf711853c434dea519efbd4ca099d3b2bb73e2d987b7be19c9584a8`;
vet and build emitted no output. The built product SHA-256 is
`ba5fe0f485ab58699f3a2c5b82f09bca9f55db65a8ccae2ed1e7beaede6cc4ff`.

A first full-suite invocation used the longer evidence-root `tmp/` path and
was retained as
`go-test-long-tmpdir-fail.log`, SHA-256
`770283ded7ca017268e46da9bbc4704f4c154b81d1d8cf0ea82874c58547534d`.
It failed only on Unix socket path length (`bind: invalid argument`), while
the same source passed under the short TMPDIR; it is not a product failure.

## Boundaries

Same-host loopback and process SIGKILL only. This does not establish a real
multi-host control plane, physical power loss, torn writes, 24-hour retention,
Kubernetes/operator integration, HSM/KMS, remote audit or formal performance.
