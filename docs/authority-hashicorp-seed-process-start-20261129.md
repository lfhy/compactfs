# HashiCorp seed process startup evidence

`TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` is a Linux-only same-host
regression. It builds a three-domain CPFSAIM1 image matching the existing
Authority helper domains, runs `PrepareHashiCorpAuthoritySeed` for three static
members, starts each generated state directory as a real child process with
mTLS, waits for one active leader, verifies restored domain watermarks/values,
appends after restore, kills the leader, and verifies a higher-term replacement
can append and reconverge.

The test uses loopback listeners and inherited descriptors on one Linux host. Its source fence is a durable test fixture, so this run does not re-prove a live weighted quorum cut.
It demonstrates fresh seed materialization, real process restore/election and
leader failover only. It does not prove cross-host networking, physical
power-loss behavior, operator drain/fence, weighted WAL conversion, or a
production default-engine switch.

Validation:

* `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run TestPrepareHashiCorpAuthoritySeedStartsThreeMembers -count=1`
* `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run TestPrepareHashiCorpAuthoritySeedStartsThreeMembers -count=1`
