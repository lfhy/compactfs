# HashiCorp pre-start package CLI

`compactfs server migration-authority-first-start` exposes the offline
pre-start package boundary backed by `HashiCorpPreStartExecutorSpec`.

The command has three actions:

* `prepare` rereads the stopped source Authority, target manifest, conversion
  receipt, seed inventory, restore bundle, member root maps and sidecars, then
  publishes an immutable plan and checkpoint and prints both as JSON.
* `inspect` rereads the published plan and every bound artifact without
  writing a new plan.
* `rollback` requires the matching checkpoint and quarantines the nested seed
  state before the Authority roots. It refuses opened, completed, authorized,
  serving or started markers before any rename.

Example:

```bash
CGO_ENABLED=0 GOWORK=off compactfs server migration-authority-first-start prepare \
  --source /srv/compactfs-xfs/disk4/migration/source-authority \
  --target-manifest /srv/compactfs-xfs/disk4/migration/target.json \
  --receipt /srv/compactfs-xfs/disk4/migration/conversion-receipt.json \
  --source-membership /srv/compactfs-xfs/disk4/migration/source-membership.json \
  --seed-inventory /srv/compactfs-xfs/disk4/migration/seed-inventory.json \
  --restore-bundle /srv/compactfs-xfs/disk4/migration/restore-bundle.json \
  --authority-dirs /srv/compactfs-xfs/disk4/migration/authority-dirs.json \
  --state-dirs /srv/compactfs-xfs/disk4/migration/state-dirs.json \
  --authority-quarantines /srv/compactfs-xfs/disk4/migration/authority-quarantines.json \
  --seed-quarantine /srv/compactfs-xfs/disk4/migration/seed-quarantine \
  --plan /srv/compactfs-xfs/disk4/migration/pre-start-plan.json \
  --checkpoint /srv/compactfs-xfs/disk4/migration/pre-start-checkpoint.json
```

All member maps use the existing canonical JSON map format. A weighted source
must supply `--source-membership`; the command derives the source manifest
from the stopped source directory and binds its fence and membership digests
into the plan. `--source-membership` is optional only when the source is
already HashiCorp.

This command validates and checkpoints existing material. It does not create
roots or seeds, convert weighted WAL/native state, call `Node.Start`, stop or
fence a serving owner, grant serving authorization, or provide a
cross-directory transaction. The package tests use a real weighted source,
CPFSAIM1 image, and three initializing members; the server command regression
currently covers argument dispatch and action validation. Same-host tests do
not provide cross-host or power-loss evidence.
