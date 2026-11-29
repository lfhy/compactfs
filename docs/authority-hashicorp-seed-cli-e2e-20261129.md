# HashiCorp seed CLI weighted-source regression

The server test `TestMigrationAuthoritySeedCLIExecutesWeightedSeedAndFailsClosedWithoutMembership` runs the public `migration-authority-seed prepare` command against a real single-voter weighted Authority. It commits and applies one journal entry, exports a CPFSAIM1 snapshot, closes the runtime so the public migration planner reads the durable weighted `raft/` directory, reopens the source to capture membership evidence, installs the durable fence, and publishes the target manifest.

The positive invocation creates the fresh member directory and a seed inventory that loads successfully. The negative invocation omits the membership sidecar; it returns `ErrMigrationMismatch` and leaves the destination member absent. The normal run passed in 0.43s and the `CGO_ENABLED=1 GOWORK=off go test -race` run passed in 1.58s on the isolated disk4 temporary root.

This is a same-host process/CLI regression. It proves the local planner, source evidence, fence, artifact and path gates compose; it does not prove operator service drain, multi-member WAL/native conversion, cross-host transfer, physical power-loss recovery, or production engine cutover.
