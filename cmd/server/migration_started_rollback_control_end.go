package server

// Ended hold binding for a retained control-copy cluster. After every target
// is stopped, the exact Authority roots are copied and reopened as
// --authority-control-only processes. End must therefore run on the current
// ready leader of those copies, not on the quarantined original endpoint: the
// original roots must stay byte-identical for the post-stop inventory the
// target proof already recorded.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// startedRollbackControlStatusReader reads one authenticated migration-admin
// status. It is injectable so the leader-selection contract can be exercised
// without a live Raft cluster.
type startedRollbackControlStatusReader func(context.Context, string, startedRollbackControlMemberDescriptor) (cm.MigrationAdminResult, error)

// bindStartedRollbackControlMembers binds the runtime's control endpoints and
// copied directories to the retained manifest. Every manifest member must have
// exactly one runtime entry that opens exactly the recorded copy; extra
// endpoints or a descriptor pointing somewhere else fail closed before any
// Raft call.
func bindStartedRollbackControlMembers(runtime startedRollbackRuntimeDescriptor, manifest clusterruntime.MigrationStartedRollbackControlManifest) (map[string]startedRollbackControlMemberDescriptor, error) {
	expected := make(map[string]string, len(manifest.Members))
	for _, member := range manifest.Members {
		expected[member.MemberID] = member.ControlRoot
	}
	if len(runtime.ControlMembers) != len(expected) {
		return nil, fmt.Errorf("started-rollback-end control runtime has %d members, control manifest has %d", len(runtime.ControlMembers), len(expected))
	}
	for memberID, directory := range expected {
		member, ok := runtime.ControlMembers[memberID]
		if !ok {
			return nil, fmt.Errorf("started-rollback-end control runtime is missing manifest member %q", memberID)
		}
		if member.Directory != directory {
			return nil, fmt.Errorf("started-rollback-end control runtime member %q opens %q, control manifest recorded %q", memberID, member.Directory, directory)
		}
	}
	if endpoint := runtime.Authority.Endpoint; endpoint != "" {
		for memberID, member := range runtime.ControlMembers {
			if member.Endpoint == endpoint {
				return nil, fmt.Errorf("started-rollback-end control member %q reuses the target Authority endpoint %s", memberID, endpoint)
			}
		}
	}
	for memberID, member := range runtime.Members {
		for controlID, control := range runtime.ControlMembers {
			if control.Endpoint == member.Endpoint {
				return nil, fmt.Errorf("started-rollback-end control member %q reuses stopped target member %q endpoint %s", controlID, memberID, member.Endpoint)
			}
		}
	}
	return runtime.ControlMembers, nil
}

// resolveStartedRollbackControlLeader polls the copied control-only cluster
// until exactly one member is a ready, non-pending, self-reported leader that
// still exposes the exact held operation. Every reachable member must agree on
// the same cluster, HashiCorp consensus, term and leader ID; two conflicting
// leaders, a follower-only view or a mismatched hold fail instead of choosing
// an endpoint by ordering.
func resolveStartedRollbackControlLeader(ctx context.Context, members map[string]startedRollbackControlMemberDescriptor, operation cm.MigrationOperation, clusterID string, timeout time.Duration, read startedRollbackControlStatusReader) (string, startedRollbackControlMemberDescriptor, cm.MigrationAdminResult, error) {
	var leaderID string
	var leaderMember startedRollbackControlMemberDescriptor
	var leaderResult cm.MigrationAdminResult
	if ctx == nil {
		return leaderID, leaderMember, leaderResult, errors.New("started-rollback-end control leader context is nil")
	}
	if read == nil {
		return leaderID, leaderMember, leaderResult, errors.New("started-rollback-end control leader status reader is nil")
	}
	if strings.TrimSpace(clusterID) == "" {
		return leaderID, leaderMember, leaderResult, errors.New("started-rollback-end control leader requires a target cluster identity")
	}
	if timeout <= 0 {
		return leaderID, leaderMember, leaderResult, errors.New("started-rollback-end control leader requires a positive timeout")
	}
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	deadline := time.Now().Add(timeout)
	var lastFailure error
	for {
		statuses := make(map[string]cm.MigrationAdminResult, len(ids))
		leaders := make([]string, 0, 1)
		var agreement error
		for _, id := range ids {
			result, err := read(ctx, id, members[id])
			if err != nil {
				lastFailure = fmt.Errorf("control member %q: %w", id, err)
				continue
			}
			statuses[id] = result
			status := result.Status
			if !status.Ready || status.Pending || status.Role != cm.Leader {
				continue
			}
			if status.LeaderID != status.NodeID || status.NodeID == "" {
				agreement = fmt.Errorf("control member %q reports leader %q for itself %q", id, status.LeaderID, status.NodeID)
				continue
			}
			if status.ClusterID != clusterID {
				agreement = fmt.Errorf("control member %q cluster %q differs from target cluster %q", id, status.ClusterID, clusterID)
				continue
			}
			if status.Consensus != string(cm.EngineHashiCorpRaft) {
				agreement = fmt.Errorf("control member %q consensus %q is not %q", id, status.Consensus, cm.EngineHashiCorpRaft)
				continue
			}
			if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
				agreement = fmt.Errorf("control leader %q does not expose the exact held operation: %v", id, err)
				continue
			}
			leaders = append(leaders, id)
		}
		switch len(leaders) {
		case 0:
			if agreement == nil {
				agreement = errors.New("no control member is a ready leader")
			}
			lastFailure = agreement
		case 1:
			id := leaders[0]
			leaderResult = statuses[id]
			if err := controlStatusAgreement(id, leaderResult, statuses); err != nil {
				lastFailure = err
			} else {
				return id, members[id], leaderResult, nil
			}
		default:
			lastFailure = fmt.Errorf("control cluster reported %d ready leaders: %s", len(leaders), strings.Join(leaders, ","))
		}
		if err := ctx.Err(); err != nil {
			return leaderID, leaderMember, leaderResult, err
		}
		if time.Now().After(deadline) {
			if lastFailure == nil {
				lastFailure = errors.New("control cluster did not converge to one ready leader")
			}
			return leaderID, leaderMember, leaderResult, fmt.Errorf("started-rollback-end control leader: %w", lastFailure)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// controlStatusAgreement requires every reachable follower view to point at the
// same committed term and the same leader. It tolerates an unreachable copy
// (the caller still needs a quorum-backed leader), but never a second leader.
func controlStatusAgreement(leaderID string, leader cm.MigrationAdminResult, statuses map[string]cm.MigrationAdminResult) error {
	for id, result := range statuses {
		if id == leaderID {
			continue
		}
		if result.Status.ClusterID != leader.Status.ClusterID {
			return fmt.Errorf("control member %q cluster %q differs from leader %q cluster %q", id, result.Status.ClusterID, leaderID, leader.Status.ClusterID)
		}
		if result.Status.Consensus != leader.Status.Consensus {
			return fmt.Errorf("control member %q consensus %q differs from leader %q consensus %q", id, result.Status.Consensus, leaderID, leader.Status.Consensus)
		}
		if result.Status.Term != leader.Status.Term {
			return fmt.Errorf("control member %q term %d differs from leader %q term %d", id, result.Status.Term, leaderID, leader.Status.Term)
		}
		if result.Status.LeaderID != leader.Status.NodeID {
			return fmt.Errorf("control member %q follows %q, not leader %q", id, result.Status.LeaderID, leader.Status.NodeID)
		}
		if result.Status.Role == cm.Leader {
			return fmt.Errorf("control member %q also reports itself as leader", id)
		}
	}
	return nil
}

// controlMemberStatusReader dials each copied control endpoint with that
// member's admin credential and reads the authenticated migration-admin
// status. Each call owns and closes its own connection.
func controlMemberStatusReader(configs map[string]cluster.RPCClientConfig) startedRollbackControlStatusReader {
	return func(ctx context.Context, memberID string, member startedRollbackControlMemberDescriptor) (cm.MigrationAdminResult, error) {
		config, ok := configs[memberID]
		if !ok {
			return cm.MigrationAdminResult{}, fmt.Errorf("control member %q has no validated admin config", memberID)
		}
		return clusterruntime.MigrationAuthorityOperationRPC{Endpoint: member.Endpoint, RPC: config}.Status(ctx)
	}
}

// resolveControlBoundAuthority loads the retained control manifest, binds the
// runtime's control members to it, validates every member's admin credential
// and resolves the single ready leader that still carries the exact held
// operation. Quarantine and End share it so both offline-preserving steps run
// on the same copied cluster instead of a stopped original endpoint.
func (c *migrationRolloutCommand) resolveControlBoundAuthority(ctx context.Context, runtime startedRollbackRuntimeDescriptor, targetProof clusterruntime.MigrationStartedRollbackProof, operation cm.MigrationOperation, targetManifest cm.HashiCorpTargetManifest) (clusterruntime.MigrationAuthorityOperationRPC, cm.MigrationAdminResult, error) {
	var authority clusterruntime.MigrationAuthorityOperationRPC
	var status cm.MigrationAdminResult
	manifest, err := clusterruntime.LoadMigrationStartedRollbackControlManifest(conf.ExpandUser(c.startedRollbackControlManifest))
	if err != nil {
		return authority, status, fmt.Errorf("started-rollback control manifest: %w", err)
	}
	controlMembers, err := bindStartedRollbackControlMembers(runtime, manifest)
	if err != nil {
		return authority, status, err
	}
	if err := clusterruntime.ValidateStartedRollbackControlManifestForEnd(manifest, targetProof, operation, targetManifest); err != nil {
		return authority, status, fmt.Errorf("started-rollback control manifest: %w", err)
	}
	configs := make(map[string]cluster.RPCClientConfig, len(controlMembers))
	for memberID, member := range controlMembers {
		config, err := loadStartedRollbackAdminRPC(member.AdminConfig)
		if err != nil {
			return authority, status, fmt.Errorf("started-rollback control member %q admin config: %w", memberID, err)
		}
		if err := validateStartedRollbackRPCCluster(config, targetManifest.ClusterID, "control "+memberID); err != nil {
			return authority, status, err
		}
		configs[memberID] = config
	}
	leaderID, leader, leaderStatus, err := resolveStartedRollbackControlLeader(ctx, controlMembers, operation, targetManifest.ClusterID, c.timeout, controlMemberStatusReader(configs))
	if err != nil {
		return authority, status, err
	}
	return clusterruntime.MigrationAuthorityOperationRPC{Endpoint: leader.Endpoint, RPC: configs[leaderID]}, leaderStatus, nil
}
