# Auth HashiCorp first-start serving process qualification — 2026-12-03

Actual `AuthServer.Run` now has a Linux opt-in three-process regression for the
explicit v2 first-start serving quarantine. A real weighted/native Auth source is
imported at sequence 2. The target initializes while ordinary business stays
held; explicit operator authorization permits business; a replacement leader
commits sequence 4; loss of the majority rejects signing and mutation. Normal and
race process runs pass. This is same-host mechanism evidence, with the external
whole-transition proof-set digest explicitly supplied as a fixture.

The parent is `0fc1fd57894b0445ae1ff9cab33d75fbe140e609`, which fixes historical
first-start completion handling on live re-election. This step changes only two
test files and their documentation; no production API, CLI/TOML default, storage
format, Sync, quorum, lease or fencing boundary changes. Full migration rollout
remains **OPEN**.

Implementation and ownership:

- [Process test](../cmd/auth/first_start_serving_process_linux_test.go): the child
  calls actual `AuthServer.Run`, with its real native participant, activation
  callback, RPC/health gates and pinned mTLS Raft transport. Unexpected early
  return fails. Parent EOF cancels and joins the child; nonzero exit, forced
  termination, child race reports or retained HTTP/Raft listeners fail.
- [Source helper](../cmd/auth/native_snapshot_process_linux_test.go): the separate
  `fence-hashicorp` operation binds the actual native migration ID and
  cross-engine destination. The existing snapshot test's `fence` operation and
  all original tests remain unchanged.

The controlled preparation deliberately preserves an immutable native checkpoint.
Auth open writes its native header even on same-generation reopen. The test uses
the actual native planner/executor to make a verified copy for the source's
fence-only reopen, leaving the original manifest's file bytes, mode, size and SHA
unchanged. Before and after the actual source fence, native replication digest,
sequence, application Last/Committed/Applied/HeadHash and native watermark equal
the captured source cut. This tests checkpoint-to-runtime-copy assembly; it does
not qualify an external operator's drain/stop/handoff lifecycle.

The test uses real root-set staging, seed, conversion receipt and restore bundle,
then actual target startup with v2 holds. It polls `/replicaz` for initialized
consensus while `/healthz` and ordinary Catalog, Issue and namespace mutation
remain held. After publishing conversion evidence and activation release, the
leader must become Active and publish its real durable Complete; business must
still remain held. The explicitly named fixture proof digest is then passed to
`PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition` for each
member. Each grant is read back and checked against the same release,
completion, service, member and fixture digest before business is exercised.

Authorized checks cover the restored disabled identity returning the exact
unauthenticated error, cryptographic token verification against source signing
generation and grant fields, namespace creation and complete catalog contents.
After graceful leader stop, a strictly higher-term leader commits another
namespace. With two voters stopped, signing and mutation fail, health is 503 and
the application cut does not advance. Recovery checks the complete expected
catalog, absence of held/minority attempted writes, and unchanged per-member
authorization bytes. Children are joined and listeners released. These are
process-stop failures, not a live stale-leader network partition or SIGKILL test.

Evidence is retained under
`/srv/compactfs-xfs/disk2/cpfs-auth-first-start-serving-process-20261203-6kcraryi`.
Only sanitized [JSON](auth-hashicorp-first-start-serving-process-20261203.json)
is committed; credentials, native stores and raw child logs remain there.

| Run | Result | Wall seconds | Source qualification |
| --- | --- | ---: | --- |
| Initial normal v1 | FAIL | 0.859 | Target fixture lacked physical replica identity; no target child started |
| Corrected normal v2 | PASS | 6.236 | Earlier parent plus the four frozen core-fix files |
| Normal v3 | PASS | 6.344 | Actual `0fc1fd57` plus these two tests |
| Race v1 | PASS | 13.321 | Same complete inputs as normal v3 |

The initial failure and all prior logs are preserved. The fixture correction
clones the target identity map and supplies physical replica/transport keys;
source ordinary identities and signing generation are unchanged. The full 1,597
Go/module input hashes of normal v3, race v1 and main match exactly, including
nested module manifests. Main package/repository test, race, vet and pure trimpath
build results, log digests and binary identity are in the JSON. Ordinary package
tests skip this explicitly opted-in process scenario; the separate actual normal
and race runs above provide that evidence. Elapsed times are test durations,
not throughput measurements.

To reproduce on a new owned disk2/disk4 directory, set
`COMPACTFS_AUTH_FIRST_START_SERVING_ROOT` to that directory and run from the repo:

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk2/sp.ggqk5zpa \
  go test -count=1 -timeout=240s ./cmd/auth \
  -run '^TestAuthFirstStartServingWeightedToHashiCorpProcesses$' -v
CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk2/sp.ggqk5zpa \
  go test -race -count=1 -timeout=240s ./cmd/auth \
  -run '^TestAuthFirstStartServingWeightedToHashiCorpProcesses$' -v
```

The root must exist and be owned for this run; each invocation retains a fresh
child directory. The recorded Go toolchain is 1.26.0 linux/amd64; `go.mod` requires
1.25.0. All runtime/TMP data stayed on disk2. `/data1` and user services were not
touched. The separate authority-engine2 worktree was read-only and clean at
`7dd4e39d`.

Still **OPEN**: actual v2 Meta product startup (including post-activation
FenceAll/native binding/services), owner-produced whole-target initialization
transition proof and coordinator consumer, durable release-intent before
distributing serving grants, admitted-target fenced rollback, and the original
[actual activation/readback failure](migration-rollout-real-activation-readback-20261203.md).
The trusted operator grant API does not validate external proof-set contents;
this fixture does not change that fact. No cross-host, physical power-loss,
current-HEAD million-file, formal old/current or new throughput qualification is
claimed.
