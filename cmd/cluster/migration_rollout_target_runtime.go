package clusterruntime

// This file validates the exact product runtime identity each HashiCorp target
// member will open before a rollout is allowed to stop or fence the old
// service. It is intentionally read-only: loading a config and assembling
// Authority identity must not create Authority state or publish an engine
// marker.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// validateHashiCorpTargetRuntimePreflight requires every effective target
// member to have a real product config and Authority runtime root. A live
// membership plan is the effective membership when configured; otherwise the
// target manifest is authoritative. The map is optional only for historical
// rollouts, unless the operator explicitly made it required.
func (r *MigrationRollout) validateHashiCorpTargetRuntimePreflight(target cm.HashiCorpTargetManifest) error {
	return r.validateHashiCorpTargetRuntimePreflightWithDestinations(target, r.cfg.HashiCorpAuthorityDestinationDirectories)
}

func (r *MigrationRollout) validateHashiCorpTargetRuntimePreflightWithDestinations(target cm.HashiCorpTargetManifest, destinations map[string]string) error {
	if r.cfg.Destination.Engine != cm.EngineHashiCorpRaft {
		if len(r.cfg.HashiCorpTargetRuntimeConfigPaths) != 0 || r.cfg.HashiCorpTargetRuntimeConfigsRequired || r.cfg.HashiCorpTargetProductionPreflight {
			return fmt.Errorf("%w: target runtime configs require a HashiCorp destination", ErrMigrationRollout)
		}
		return nil
	}
	paths := r.cfg.HashiCorpTargetRuntimeConfigPaths
	if len(paths) == 0 {
		if r.cfg.HashiCorpTargetRuntimeConfigsRequired || r.cfg.HashiCorpTargetProductionPreflight {
			return fmt.Errorf("%w: HashiCorp target runtime configs are required", ErrMigrationRollout)
		}
		return nil
	}
	if err := validateHashiCorpTargetRuntimeConfigSetWithProduction(target, destinations,
		r.cfg.HashiCorpMembershipPlanPath, paths, r.cfg.AuthorityService, r.cfg.HashiCorpTargetProductionPreflight); err != nil {
		return fmt.Errorf("%w: validate target runtime configs: %v", ErrMigrationRollout, err)
	}
	return nil
}

func (r *MigrationRollout) validateHashiCorpTargetRuntimePreflightForAuthority(authorityManifest cm.AuthorityMigrationManifest) error {
	if r.cfg.Destination.Engine != cm.EngineHashiCorpRaft {
		return r.validateHashiCorpTargetRuntimePreflight(cm.HashiCorpTargetManifest{})
	}
	if len(r.cfg.HashiCorpTargetRuntimeConfigPaths) == 0 && !r.cfg.HashiCorpTargetRuntimeConfigsRequired && !r.cfg.HashiCorpTargetProductionPreflight {
		return nil
	}
	target, err := r.loadHashiCorpTargetManifest(authorityManifest)
	if err != nil {
		return err
	}
	return r.validateHashiCorpTargetRuntimePreflight(target)
}

func (r *MigrationRollout) bindHashiCorpTargetRuntimeState(state *migrationRolloutState) error {
	paths := r.cfg.HashiCorpTargetRuntimeConfigPaths
	if state.HashiCorpTargetRuntimeConfigSHA256 == "" {
		if !r.cfg.HashiCorpTargetRuntimeConfigsRequired && !r.cfg.HashiCorpTargetProductionPreflight && len(paths) == 0 {
			return nil
		}
		if r.cfg.HashiCorpTargetProductionPreflight && (!r.cfg.HashiCorpTargetRuntimeConfigsRequired || len(paths) == 0) {
			return fmt.Errorf("%w: target production preflight requires required target runtime configs", ErrMigrationRolloutState)
		}
		digest, err := hashicorpTargetRuntimeConfigPathsDigest(paths)
		if err != nil {
			return err
		}
		state.HashiCorpTargetRuntimeConfigSHA256 = digest
		state.HashiCorpTargetRuntimeConfigsRequired = r.cfg.HashiCorpTargetRuntimeConfigsRequired
		state.HashiCorpTargetProductionPreflight = r.cfg.HashiCorpTargetProductionPreflight
		state.FormatVersion = migrationRolloutTargetRuntimeConfigVersion
		if state.HashiCorpTargetProductionPreflight {
			state.FormatVersion = migrationRolloutTargetProductionVersion
		}
		return nil
	}
	if len(paths) == 0 {
		return fmt.Errorf("%w: bound target runtime configs are missing", ErrMigrationRolloutState)
	}
	if r.cfg.HashiCorpTargetRuntimeConfigsRequired != state.HashiCorpTargetRuntimeConfigsRequired {
		return fmt.Errorf("%w: target runtime config required policy changed", ErrMigrationRolloutState)
	}
	if r.cfg.HashiCorpTargetProductionPreflight != state.HashiCorpTargetProductionPreflight {
		return fmt.Errorf("%w: target production preflight policy changed", ErrMigrationRolloutState)
	}
	if state.HashiCorpTargetProductionPreflight && state.FormatVersion != migrationRolloutTargetProductionVersion {
		return fmt.Errorf("%w: target production preflight requires state version 13", ErrMigrationRolloutState)
	}
	digest, err := hashicorpTargetRuntimeConfigPathsDigest(paths)
	if err != nil {
		return err
	}
	if digest != state.HashiCorpTargetRuntimeConfigSHA256 {
		return fmt.Errorf("%w: target runtime config paths changed", ErrMigrationRolloutState)
	}
	return nil
}

func hashicorpTargetRuntimeConfigPathsDigest(paths map[string]string) (string, error) {
	raw, err := json.Marshal(paths)
	if err != nil {
		return "", fmt.Errorf("%w: encode target runtime config paths: %v", ErrMigrationRollout, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func validateHashiCorpTargetRuntimeConfigSet(target cm.HashiCorpTargetManifest, destinations map[string]string, livePlanPath string, configPaths map[string]string, service string) error {
	return validateHashiCorpTargetRuntimeConfigSetWithProduction(target, destinations, livePlanPath, configPaths, service, false)
}

func validateHashiCorpTargetRuntimeConfigSetWithProduction(target cm.HashiCorpTargetManifest, destinations map[string]string, livePlanPath string, configPaths map[string]string, service string, productionPreflight bool) error {
	if err := cm.ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	if service != "meta" && service != "auth" {
		return fmt.Errorf("%w: target runtime configs require a meta or auth Authority service", ErrMigrationRollout)
	}
	if len(configPaths) == 0 {
		return fmt.Errorf("%w: target runtime config map is empty", ErrMigrationRollout)
	}

	livePlanPath = cleanExpandedPath(livePlanPath)
	var livePlan *hashicorpraft.MembershipPlan
	if livePlanPath != "" {
		loaded, err := hashicorpraft.LoadMembershipPlanFile(livePlanPath)
		if err != nil {
			return fmt.Errorf("load live membership plan: %w", err)
		}
		if loaded == nil {
			return fmt.Errorf("%w: live membership plan is missing", ErrMigrationRollout)
		}
		if loaded.ClusterID != target.ClusterID || loaded.GroupID != target.GroupID {
			return fmt.Errorf("%w: live membership plan does not match target cluster/group", ErrMigrationRollout)
		}
		if target.FormatVersion == 2 {
			if loaded.Revision != target.MembershipPlanRevision || loaded.Digest != target.MembershipPlanDigest {
				return fmt.Errorf("%w: live membership plan differs from the target revision/digest", ErrMigrationRollout)
			}
		}
		livePlan = loaded
	}

	effective := effectiveTargetRuntimeMembers(target, livePlan)
	if len(effective) == 0 {
		return fmt.Errorf("%w: target has no effective runtime members", ErrMigrationRollout)
	}
	if err := exactTargetRuntimeMap("Authority destination", destinations, effective); err != nil {
		return err
	}
	if err := exactTargetRuntimeMap("runtime config", configPaths, effective); err != nil {
		return err
	}

	ids := sortedTargetRuntimeIDs(effective)
	seenPaths := make(map[string]string, len(ids))
	for _, nodeID := range ids {
		path := configPaths[nodeID]
		if err := validateMigrationRolloutPath("HashiCorp target runtime config "+nodeID, path); err != nil {
			return err
		}
		absolute, err := filepath.Abs(filepath.Clean(path))
		if err != nil || absolute == "." || absolute == string(filepath.Separator) {
			return fmt.Errorf("%w: invalid runtime config path for %s", ErrMigrationRollout, nodeID)
		}
		if previous, exists := seenPaths[absolute]; exists {
			return fmt.Errorf("%w: runtime configs for %s and %s alias %s", ErrMigrationRollout, previous, nodeID, absolute)
		}
		seenPaths[absolute] = nodeID
		if livePlanPath != "" && absolute == livePlanPath {
			return fmt.Errorf("%w: runtime config for %s aliases the live membership plan", ErrMigrationRollout, nodeID)
		}
		destination := destinations[nodeID]
		if err := validateMigrationRolloutPath("HashiCorp Authority destination "+nodeID, destination); err != nil {
			return err
		}
		if err := validateTargetRuntimeConfig(nodeID, path, destination, livePlanPath, livePlan, service, target, productionPreflight); err != nil {
			return fmt.Errorf("member %s: %w", nodeID, err)
		}
	}
	return nil
}

func effectiveTargetRuntimeMembers(target cm.HashiCorpTargetManifest, plan *hashicorpraft.MembershipPlan) map[string]string {
	members := make(map[string]string, len(target.Members))
	if plan != nil {
		for _, member := range plan.Members {
			members[member.ID] = member.Address
		}
		return members
	}
	for _, member := range target.Members {
		members[member.NodeID] = member.Address
	}
	return members
}

func exactTargetRuntimeMap(name string, got map[string]string, want map[string]string) error {
	if len(got) != len(want) {
		return fmt.Errorf("%w: %s map has %d entries, effective target has %d members", ErrMigrationRollout, name, len(got), len(want))
	}
	for nodeID := range want {
		value, ok := got[nodeID]
		if !ok || strings.TrimSpace(value) == "" {
			return fmt.Errorf("%w: %s map is missing effective member %q", ErrMigrationRollout, name, nodeID)
		}
	}
	for nodeID := range got {
		if _, ok := want[nodeID]; !ok {
			return fmt.Errorf("%w: %s map has unknown member %q", ErrMigrationRollout, name, nodeID)
		}
	}
	return nil
}

func sortedTargetRuntimeIDs(members map[string]string) []string {
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func validateTargetRuntimeConfig(nodeID, path, destination, livePlanPath string, livePlan *hashicorpraft.MembershipPlan, service string, target cm.HashiCorpTargetManifest, productionPreflight bool) error {
	cfg, err := cluster.LoadConfig(path)
	if err != nil {
		return fmt.Errorf("load cluster config: %w", err)
	}
	if cfg.Role != service {
		return fmt.Errorf("%w: role %q does not match Authority service %q", ErrMigrationRollout, cfg.Role, service)
	}
	if cfg.ReplicaID != nodeID {
		return fmt.Errorf("%w: replica id %q does not match target member %q", ErrMigrationRollout, cfg.ReplicaID, nodeID)
	}
	if cfg.ClusterID != target.ClusterID {
		return fmt.Errorf("%w: cluster id %q does not match target cluster %q", ErrMigrationRollout, cfg.ClusterID, target.ClusterID)
	}
	if cfg.Consensus == nil || cfg.Consensus.Engine != "hashicorp-raft" || cfg.Consensus.Hashicorp == nil {
		return fmt.Errorf("%w: runtime is not explicitly configured for hashicorp-raft", ErrMigrationRollout)
	}
	configPlan := cleanExpandedPath(cfg.Consensus.Hashicorp.MembershipPlanFile)
	if livePlanPath != "" && configPlan != livePlanPath {
		return fmt.Errorf("%w: membership plan path %q differs from the rollout plan %q", ErrMigrationRollout, configPlan, livePlanPath)
	}
	if err := validateAuthorityDestinationTarget(destination, target); err != nil {
		return err
	}
	assembled, err := AuthorityConfigChecked(cfg, destination)
	if err != nil {
		return fmt.Errorf("assemble Authority identity: %w", err)
	}
	if assembled.Engine != cm.EngineHashiCorpRaft || assembled.Weighted || assembled.Hashicorp == nil {
		return fmt.Errorf("%w: assembled Authority is not a HashiCorp runtime", ErrMigrationRollout)
	}
	if assembled.NodeID != nodeID || assembled.ClusterID != target.ClusterID || assembled.Hashicorp.GroupID != target.GroupID || assembled.Hashicorp.Generation != target.Generation || assembled.Epoch != target.Epoch {
		return fmt.Errorf("%w: assembled Authority identity differs from target member %q", ErrMigrationRollout, nodeID)
	}
	if err := cm.ValidateHashiCorpTargetManifestForRuntime(target, assembled); err != nil {
		return err
	}
	effectiveMembers := assembled.Hashicorp.Members
	if livePlan != nil {
		effectiveMembers = make([]hashicorpraft.Member, len(livePlan.Members))
		for index, member := range livePlan.Members {
			effectiveMembers[index] = hashicorpraft.Member{ID: member.ID, Address: member.Address}
		}
	}
	if assembled.Hashicorp.Transport == nil {
		return fmt.Errorf("%w: assembled Authority has no mutual-TLS transport", ErrMigrationRollout)
	}
	if err := assembled.Hashicorp.Transport.Validate(nodeID, effectiveMembers); err != nil {
		return fmt.Errorf("validate mutual-TLS identity: %w", err)
	}
	if err := validateHashicorpTLSIdentity(cfg, livePlan); err != nil {
		return fmt.Errorf("validate production mutual-TLS material: %w", err)
	}
	if productionPreflight {
		if err := validateHashicorpProductionConsensus(cfg, livePlan); err != nil {
			return fmt.Errorf("validate target production consensus addresses: %w", err)
		}
	}
	return nil
}

func validateAuthorityDestinationTarget(destination string, target cm.HashiCorpTargetManifest) error {
	path := cm.HashiCorpTargetManifestPath(destination)
	got, err := cm.LoadHashiCorpTargetManifest(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("load Authority destination target manifest: %w", err)
	}
	if got.MigrationID != target.MigrationID || !authorityDestinationTargetMatches(got, target) {
		return fmt.Errorf("%w: Authority destination contains a different target manifest", ErrMigrationRollout)
	}
	return nil
}

// authorityDestinationTargetMatches accepts the immutable migration target on
// its original roots when the effective rollback target has been widened by a
// live membership plan. A plan-added member has no migration-time manifest.
// The v2 rollback target binds the v1 manifest through SourceTargetDigest; it
// must not accept a different widened manifest that merely shares that source.
func authorityDestinationTargetMatches(got, target cm.HashiCorpTargetManifest) bool {
	if got.TargetDigest == target.TargetDigest {
		return true
	}
	return target.SourceTargetDigest != "" && got.SourceTargetDigest == "" && got.TargetDigest == target.SourceTargetDigest
}

func cleanExpandedPath(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	return filepath.Clean(conf.ExpandUser(path))
}
