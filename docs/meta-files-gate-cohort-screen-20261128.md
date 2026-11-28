# Meta Files fresh Gate cohorts

This candidate is adopted after the predeclared diagnostic gate passes:
c8 paired median +10.3548865741%, c1 -0.2645906961%, zero operation failures.
It is a new read-admission algorithm, separate from the withdrawn
[Acquire collector](files-acquire-range-screen-20261128.md). The earlier
NOT_ADOPTED record and its evidence remain unchanged.

The candidate on clean baseline `603b0da` groups only already-queued Files
admission calls before starting a new generation Gate. Every group still calls
the original `generation.Gate` and its real Authority ViewBarrier. A later
caller always needs another new round. No completed or in-flight proof is
reused by a late caller, and there is no TTL or collection delay.

## Implementation and lifetime

[`meta_file_gate.go`](../cmd/server/meta_file_gate.go) owns a private coordinator: queued <=64,
active <=64, at most 128 allocated requests total. Full-queue callers retain
their original RPC stacks and wait for a shared space notification or context
cancellation. No overflow task/goroutine or new overload error is introduced.
The scheduler lock only seals membership; it never spans the actual Gate.

Each selected caller can cancel independently. Its allocated slot remains with
the worker until consumed/completed. A round uses service lifetime, not the
first caller's Context; cancellation of all selected live callers cancels that
round. Every result rechecks caller/service cancellation. Errors and successes
are not cached. Callback panic rejects the round without killing the worker.

[`meta_raft.go`](../cmd/server/meta_raft.go) supplies this coordinator only to weighted Files services.
Default and dynamic namespace children share the same generation coordinator;
health continues calling the independent original generation Gate and checking
the published Files pointer. HashiCorp/paired assembly, Auth signing, replica
Engine.Sync and original generation/native admission checks retain their paths.
No lease acquisition, metadata mutation or durable ACK is batched here.

The Meta runtime explicitly owns the coordinator before opening Files. On
retirement it clears publication, cancels service lifetime, joins the gate,
then closes Files and runtime owners. A failed join/close retains its pointers
and prevents a replacement runtime until retry succeeds. Failed startup follows
the same path even when no Files owner was returned. Authority.Close also waits
on the existing Authority gate before DB release; this does not replace the
explicit worker join or turn a timed-out Close into success.

After both coordinator and Files/runtime Close succeed, Meta prints one local
`file-gate calls/requests/max_group` summary. Calls count actual generation.Gate
attempts, Requests the valid members assigned to those attempts, MaxGroup the
largest assigned group, including failed attempts. These are not successful
quorum counts or durability evidence. They omit health, signing, Engine.Sync
and every other Raft read path. There is no per-request logging or new RPC.

No public storage option, CLI/TOML, Entry, lease event, Raft/WAL/wire, snapshot
or volume format changes. NoSync stays disabled; native Sync, true quorum,
full-tail Apply, CAS, Lease/Fencing and RF3 confirmation boundaries remain.
The per-generation scheduler mutex supplies no distributed consistency.

## Validation before measurement

Artifact root:
`/srv/compactfs-xfs/disk4/cpfs-meta-file-gate-20261128.cc_e2z7s/`.
All tests and workloads use isolated disk4 directories, CGO_ENABLED=0/GOWORK=off
(race CGO_ENABLED=1). No `/data1` data or user service is modified.

| Root gate | Result | Wall seconds |
| --- | --- | ---: |
| affected files/server | PASS | 35.664 |
| race files/server | PASS | 54.746 |
| go test ./... | PASS | 34.165 |
| go vet ./... | PASS | 0.844 |
| trimpath pure-Go product build | PASS | 2.331 |

All 1,411 Go/module inputs are unchanged before/after execution, manifest SHA
`4a98078a6b49438c6620bdff74cd96d1c09dc7b565533e75649080a4d2b34a71`.
Candidate ELF SHA
`be6afd74f0ddc51c3e66d4b6716f3483a0119f6770c01d8ad194f5beb65395db`
is explicitly dirty on parent 603b0da. Clean baseline ELF SHA
`d48aa37af45f0fc2b0d39fa0de1e850ebc412b0f0f1afd3b724001c1aec15030`.
Two earlier detached-worktree builds lacked VCS stamps and were rejected by the
wrapper despite compiler exit 0. Both ELFs/logs remain. The final stamped ELF
comes from a clean standalone local clone with the same 1,407 inputs; the
detached source worktree is retained and independently matched.

Fourteen new top-level tests cover sealed membership, no linger or proof/error
cache, late arrival, independent/all-selected cancellation, queued-slot ownership,
bounded backpressure, automatic service cancellation, panic, Close timeout and
late callback, retry and owner-release order. The coordinator's ten and owner's
three focused groups each passed 20 normal/race repetitions before final QA.
Existing health replacement/generation tests remain unchanged.

The network regression uses three authenticated TCP/WebSocket voters and three
independent synchronous Authority DBs in one process. It obtains a real first
nonce proof, deliberately pauses after that proof, queues two later callers,
then releases the first result. Healthy later members share exactly one new
Gate/nonce. When authenticated Raft RPCs to/from the old leader are rejected,
those later callers attempt new nonce rounds and fail. This is message rejection
in a same-process network fixture, not a firewall/netns or physical-host fault.

An isolated Go overlay deliberately adds queued callers only after the actual
Gate returns. The unchanged network test fails with `late caller majority
loss=true err=<nil>`. Another overlay only removes the worker join; owner tests
detect closing resources while the callback still borrows them. Main Go source
hashes stay unchanged. Both expected FAIL logs/overlays are retained.

The network fixture's first run failed identity validation because its test
secret was shorter than 32 bytes; only that fixture constant changed. Its
original FAIL log remains. Final normal/race tests use the corrected source.

## Frozen diagnostic matrix

Three alternating pairs, six fresh clusters; each warms 64 files once then
writes 1,000 raw 4KiB files at c1, fully reads those 1,000, writes 1,000 at c8
and fully reads those 1,000. One fixed baseline SDK and producer drive both
product ELFs. Backend Sync, 1MiB chunks, no writeback/read cache/read-ahead,
three weighted Meta voters (1/1/1, priorities100/80/60), three RF3 Data and
external Auth/Gateway stay the same. GOMAXPROCS=2/GOGC=200, shared host, no
OS-cache drop, no FPGA or owned competing test/build/benchmark during measure.

The unchanged throughput gates are c8 paired median >=5%, at least 2/3 positive
c8 pairs, c1 paired median >=-2%, and zero operation failures. This separate
algorithm also requires sealed multiple-caller groups, fewer actual Files Gate
attempts than assigned members and the late-caller new-quorum proof. It does
not require Authority transaction reduction: read admission is the target.
Original SDK envelopes, RF3 inventories, process identities/sidecars, stopped
DBs and common committed journal prefixes are independently checked. All
transaction counts remain diagnostic whole-case data.

## Actual result

| Pair | c1 baseline | c1 candidate | c1 change | c8 baseline | c8 candidate | c8 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 111.488 | 110.906 | -0.5217351398% | 135.429 | 148.965 | +9.9953807032% |
| 2 | 113.242 | 112.942 | -0.2645906961% | 138.666 | 161.049 | +16.1417550489% |
| 3 | 109.000 | 111.586 | +2.3726098262% | 135.446 | 149.472 | +10.3548865741% |

Rates are operations/second, derived from original SDK nanosecond envelopes;
thresholds use unrounded values. All three c8 pairs improve; c1 has a small
negative median inside the declared -2% allowance, rather than a speedup.
No case, workload, threshold or configuration was changed or selected for rerun.
The shared host has 96 logical CPUs, two Xeon Gold 6336Y sockets and kernel
6.12.0-211.73.1.el10_2.x86_64. Storage is bbolt plus independent Local Data
objects, 32MiB routing volumes with 64 objects/64 slots; caches remain warm
from preceding writes. The test is CPU/raw and uses no FPGA.

Candidate whole-case Gate summaries (calls/requests/max_group) are
17,408/21,144/7, 17,369/21,144/7 and 17,390/21,144/7. These are real assigned
cohorts and fewer function invocations than members, including failed attempts;
they do not count successful quorum messages and do not cover all Raft reads.
Both variants have exactly 151,623 pooled Authority Tx.ID, 57,222 native and
37,161 original lease commands. There is no application transaction reduction
claim for this read-admission change.

The six cases finish 12,000 measured writes, 12,000 full byte readbacks,
384 warmup files and 192 sampled checks, all with zero operation failures.
All 120 owned identities (8 servers and 12 SDK workers per case) have exited.
There are 30 process resource sidecars/312 observed rows. Each case has 2,064
regular files, 2,160 namespace entries and at most 1,000 records per measured
stage; final RF3 checkpoint files are 12,384 per case. These are well below
1M and checkpoints are not claimed as continuous peaks. All three replica
journals agree on the 10,487-entry common prefix in every case, with no extra
tail in this run. Complete RF3 inventories are independently byte-hashed.

Frozen independent audit passes 772/772 checks (SDK envelopes, fixed source/ELF,
payloads, RF3, sidecar identity/arithmetic, owned cleanup, original stable
Authority/Raft cuts and late-quorum evidence). A separate source/provenance
ledger passes 1,653/1,653 rehash checks without adding adoption criteria. Another
reviewer independently recomputed the raw ns medians and checked the proof
references. The audit is explicitly a diagnostic screen, not formal old/new
or current-HEAD 1M acceptance.

Artifact bindings:

- `matched-audit.json` SHA-256:
  `dc336567772d1d305fe1009bdac8ac3de6c3d8cb982728602c7698e3d6d29b72`.
- `final-evidence-audit.json` SHA-256:
  `1db328b9ac789356172d13ae0044e63b8ba8954635e60d3d1920050b28daa0a4`.
- `final-observed-data.json` SHA-256:
  `7e697a325ba01072f72bf797314cfd810e2c426313e2ea82f2e2a9bb36732689`.

The artifact retains the original report/summary/manifests, raw SDK outputs,
sidecars, stopped databases, complete 1,411-input candidate archive, baseline
source/ELF and both negative controls. No generated credentials or raw workload identity logs are
published in the repository.

## Real product network gate

After all measurement ended, the existing opt-in
`TestMetaWeightedNetworkIsolationNetNS` passed with the frozen pure-Go candidate
and then with a separately built `-race` product plus race harness. It runs
three independent Meta and three RF3 Data processes with owned Linux
veth/netns. It covers single-follower isolation, majority loss/minority mutation
rejection, replacement after old-leader termination and original-state restart
catch-up. This provides same-host kernel network evidence beyond the synthetic
message-rejection fixture.

| Product gate | Result | Package seconds | Command wall seconds |
| --- | --- | ---: | ---: |
| pure-Go product / normal harness | PASS | 27.481 | 28.379 |
| race product / race harness | PASS | 36.376 | 37.714 |

Race product SHA-256:
`ca9e77b686214f90ecd1e64b3197950d854c334d67eddaf1d12f10214afcf016`.
This invocation instruments the actual spawned product, not just the harness.
`product-netns/manifest.json` retains argv, env, ELFs, logs and network snapshots;
The immediate `manifest.json` after-snapshot still contains two owned veth names
(`cfspvh155350`, `cfspvh155352`); its link-name set is not equal to the initial
snapshot. The later `cleanup-audit.json` observation finds both gone, all 14
owned process groups absent, owned namespaces absent and namespace/link name
sets equal to the initial snapshot. An independent later `ip` observation
confirms the same seven original link names. These are separate observation
cuts; the immediate snapshot is retained unchanged. Eighteen retained product
logs contain no DATA RACE reports. Raw test state remains in the two owned
disk4/tv32 roots recorded there; no existing network namespace or user workload
is removed.
This is not cross-physical-host or physical power-loss evidence.

## Deployment

Build/install normally with pure Go and GOWORK=off. Weighted `server meta`
automatically uses the coordinator; no new CLI/TOML knob or storage option is
needed. Auth, Data and old/new voters use their existing protocol. There is no
migration or persistent state format change; an operator can deploy/roll back
the binary through the existing quorum-preserving procedure. The closing
summary is a local diagnostic only. Health and nonweighted admission retain
their separate original Gate paths.

## Unfinished qualification

This same-host diagnostic does not qualify formal old/new performance, current
1M, cross-physical-host or physical power loss. Historical approximately 20.6x
single-writer write gap, HashiCorp WAL/native migration/operator fencing,
RAID/EC online rebuild writes and the other acceptance items remain open.
