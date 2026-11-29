# HashiCorp Authority seed CLI

`compactfs server migration-authority-seed prepare` exposes the existing
offline `PrepareHashiCorpAuthoritySeed` executor to operators. It loads the
canonical Authority migration manifest from `--authority-source`, loads the
HashiCorp target manifest, reads a canonical member-directory map, and passes
the explicit source fence, optional weighted membership sidecar, CPFSAIM1 image,
quarantine, and optional seed inventory to the executor.

The command only stages fresh per-member HashiCorp state and prints an
inventory summary. It does not start Raft, stop or fence a serving process,
convert a weighted WAL, or authorize serving. A weighted source must provide
`--source-membership`; the executor rereads the durable source fence and
weighted hard-state ConfigHash before writing any target directory.

Example:

```bash
CGO_ENABLED=0 GOWORK=off compactfs server migration-authority-seed prepare \
  --authority-source /srv/compactfs-xfs/disk4/migration/source-authority \
  --target-manifest /srv/compactfs-xfs/disk4/migration/target.json \
  --source-fence-id 11111111111111111111111111111111 \
  --source-membership /srv/compactfs-xfs/disk4/migration/source-membership.json \
  --image-directory /srv/compactfs-xfs/disk4/migration/cpfsaim1 \
  --destination-state-dirs /srv/compactfs-xfs/disk4/migration/destinations.json \
  --quarantine /srv/compactfs-xfs/disk4/migration/quarantine \
  --inventory /srv/compactfs-xfs/disk4/migration/seed-inventory.json
```

This is operator wiring only. Same-host tests do not provide cross-host or
power-loss evidence, and weighted-to-HashiCorp WAL/native conversion remains a
separate open requirement.

Current-HEAD executor regression (`6257b9f6`) passed with the isolated disk4
temporary root:

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestPrepareHashiCorpAuthoritySeedStartsThreeMembers$' -count=1  # PASS 0.765s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestPrepareHashiCorpAuthoritySeedStartsThreeMembers$' -count=1  # PASS 1.753s
```

The test starts three same-host mTLS child processes, checks restored domains
and watermarks, appends after seeding, kills the leader, and verifies a higher
term replacement append and reconvergence. It remains same-host evidence.
