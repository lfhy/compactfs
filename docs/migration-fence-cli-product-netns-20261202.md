# Product migration-fence CLI netns evidence (2026-12-02)

## What this gate executes

Opt-in Linux test `TestMigrationFenceCLIProductNetNS` in `cmd/server` starts
the same built `compactfs` ELF as four same-host network participants:

- a real `gw` process on `10.252.0.4`;
- three weighted-raft Meta voters, one per owned netns/veth member;
- three RF3 Data processes on the owned bridge host address;
- each `server migration-fence fence|status|clear`, `writerlease list|fence`,
  and `server init` invocation as another subprocess of that product ELF.

The test is skipped unless `COMPACTFS_MIGRATION_FENCE_CLI_NETNS=1`,
`CPFS_PRODUCT_BINARY=<product ELF>`, and root are present. Its work root must
be below `/srv/compactfs-xfs/disk4`; the child environment sets `HOME` inside
that root so the product gateway's own instance configuration is isolated too.
A failed run retains artifacts there and a successful run removes them unless
`CPFS_MIGRATION_FENCE_CLI_NETNS_KEEP=1` is set. It changes no `/data1` content
and owns and removes its bridge, veths, namespaces, and processes.

## Observed assertions

1. The authenticated authority fence writes a regular mode `0600` evidence
   wrapper. Its format/version/kind/phase and migration identities match the
   requested fence, its embedded response equals stdout, and its Files
   `QuiesceProof` names the configured Files node, has no duplicate namespace,
   and reports zero mutation operations for every namespace.
2. Product `migration-fence status` reads the same durable fence through the
   gateway. All three Meta voters and all three Data processes remain alive;
   three Meta status endpoints remain reachable while Authority is inactive.
3. With that majority alive, an already-open file handle and a new file create
   fail with `authority migration fence is active`; a writerlease fence CLI
   mutation fails with an explicit active-fence error. The Authority application
   cut and durable fence remain byte-for-byte equal to the fenced source.
4. A stale fence source cut is rejected before evidence publication, and an
   incorrect migration ID cannot clear the fence or advance its source cut.
5. The exact migration ID clears the fence. The clear response observes the
   same durable source cut; its subsequent activation may add control/native
   entries while reactivating. The fenced create remains absent, the baseline
   file remains readable, and a new backend-synced file writes and reads back,
   advancing the application cut.

## Actual commands and results

The final retained normal run used product binary
`/srv/compactfs-xfs/disk4/cpfs-fence-cli-product-20261202a/bin/compactfs`
(SHA-256 `0d5f6ec898e410cbf36df129f9102ef1a256477702ccf37b021938337986ce0b`,
49,266,068 bytes):

```bash
COMPACTFS_MIGRATION_FENCE_CLI_NETNS=1 \
CPFS_MIGRATION_FENCE_CLI_NETNS_KEEP=1 \
CPFS_PRODUCT_BINARY=$PWD/bin/compactfs \
CPFS_MIGRATION_FENCE_CLI_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMigrationFenceCLIProductNetNS$' -count=1 -v
```

Result: PASS, test duration `6.44s`; artifact root
`/srv/compactfs-xfs/disk4/compactfs-fence-cli-netns-1286423426`. Evidence mode
and size are `0600`, `2650` bytes, with SHA-256
`936bef25e6158fdd23ad0794ce79b5b688fd85aaabfb0a5c2e13ac3aeb432583`.
The report records `live_voters_during_fence: 3`, initial application cut
`12`, unchanged fenced cut `12` with `active=false`, and a successful
post-clear write cut `21`.
The three rejected operations record:

```text
authority migration fence is active: input/output error
authority migration fence is active: input/output error
internal: authority migration fence is active
```

The same test under the race-enabled harness passed with
`CGO_ENABLED=1 GOWORK=off go test -race`; the test duration was `6.58s`
(`7.612s` package wall). `-race` instruments the test harness only: the spawned
copies of the product ELF remain the separately built pure-Go binary.

The affected package suite passed with
`CGO_ENABLED=0 GOWORK=off go test ./cmd/server` (`31.115s`). A final three-run
repeat of the opt-in test passed in `6.45s`, `6.66s`, and `6.46s`. The opt-in
test skips normally when its environment is absent.

Final repository checks passed with
`CGO_ENABLED=0 GOWORK=off go test ./...`, `CGO_ENABLED=0 GOWORK=off go vet ./...`,
and `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`.

## Boundaries

This is one-host Linux process/netns evidence. It does not prove behavior
across physical hosts, a power loss, an externally implemented storage fence,
an operator drain protocol, Auth's migration-fence control path, or weighted
WAL/native conversion to HashiCorp. The test leaves quorum, backend Sync, and
RF3 enabled throughout. The gateway is the real product routing process in the
topology, while the migration controls themselves reach the current Meta leader
through the authenticated `/v1/control` RPC. The test does not exercise the
Auth migration control path.
