# Weighted source membership capture

`Authority.CaptureWeightedSourceMembershipEvidence` obtains the fixed weighted
member set and durable configuration hash after `ViewBarrier` has completed a
fresh quorum/read barrier and a stable native prefix check. It binds the
observation to an already planned migration manifest and the caller's fence
ID, then returns the same canonical evidence consumed by the independent
sidecar publisher.

The method does not install or publish a migration fence. The caller must keep
its native quiesce barrier held and call `InstallMigrationFence` immediately
after capture; the two operations are intentionally not advertised as one
atomic transaction. The source fence, operator drain, and any cross-service
rollout proof remain separate gates. `utils/raft.Node.Members` returns a copy
of the immutable validated member configuration, and never opens or mutates
the WAL.

The regression uses a real single-node weighted Authority and its fresh view
barrier, validates the captured member/hash binding, and rejects a changed
source cut. This is a source-runtime capture primitive, not a proof that every
physical voter stayed online, and it does not convert WAL or qualify
cross-host/power-loss behavior.

Focused validation:

* `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run TestCaptureWeightedSourceMembershipEvidenceUsesFreshView -count=1`
* `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run TestCaptureWeightedSourceMembershipEvidenceUsesFreshView -count=1`
