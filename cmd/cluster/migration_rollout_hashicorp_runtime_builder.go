package clusterruntime

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpStartedRollbackAuthorityRuntime is the explicit authenticated
// Authority control endpoint and operation used by a started rollback. The
// endpoint must include the service's exact control path (for example
// /v1/control or /v1/auth/control); this builder never derives it from a
// state path or service guess. The operation tuple is supplied by the durable
// rollback owner; this builder never invents a token.
type HashiCorpStartedRollbackAuthorityRuntime struct {
	Endpoint  string
	RPC       cluster.RPCClientConfig
	Operation cm.MigrationOperation
}

// HashiCorpStartedRollbackTargetRuntime describes one target member. Endpoint
// must include the target service's exact control path. All endpoint, marker,
// state and process lifecycle inputs are caller-owned and must be supplied
// explicitly; the builder never derives an endpoint or hook from a state
// directory.
type HashiCorpStartedRollbackTargetRuntime struct {
	Endpoint            string
	RPC                 cluster.RPCClientConfig
	Request             cm.HashiCorpTargetStopRequest
	CompletionDirectory string
	CancelTarget        func(context.Context) error
	WaitTarget          func(context.Context) (int, error)
}

// HashiCorpStartedRollbackRuntimeConfig assembles the strict target stop set
// and Authority callbacks for one executor. OwnerProof and QuarantineMember
// remain explicit because they are service/operator effects that cannot be
// inferred from files. This is a builder seam; the server CLI still needs to
// supply these authenticated callbacks before it can run production rollback.
type HashiCorpStartedRollbackRuntimeConfig struct {
	Rollout           *MigrationRollout
	CheckpointPath    string
	Authority         HashiCorpStartedRollbackAuthorityRuntime
	OwnerProof        func(context.Context) (MigrationStartedRollbackProof, error)
	QuarantineMember  func(context.Context, MigrationStartedRollbackMemberProof) error
	QuarantineMembers func(context.Context, []MigrationStartedRollbackMemberProof) error

	TargetMembers               map[string]HashiCorpStartedRollbackTargetRuntime
	TargetCompletionDirectories map[string]string
	TargetIntentDirectories     map[string]string
	TargetStateDirectories      map[string]string
	TargetIdentity              string
	PreStopFrontierSHA256       string
	// ParallelStop and ParallelComplete allow independent target members to
	// overlap their authenticated lifecycle callbacks. The target set still
	// waits for every Stop before inventory and caps completion workers; these
	// switches are explicit so callers can retain serial ordering when their
	// process supervisor or filesystem layout requires it.
	ParallelStop     bool
	ParallelComplete bool
	Now              func() time.Time
}

// NewHashiCorpStartedRollbackRuntimeExecutor builds a StartedRollbackExecutor
// from explicit authenticated Authority and per-member target runtimes. It
// rejects missing credentials, hooks, members or maps before dialing anything.
// Begin/End callbacks are bound to the same immutable operation; the target
// stop set enforces accepted→stopped→all-member inventory ordering.
func NewHashiCorpStartedRollbackRuntimeExecutor(cfg HashiCorpStartedRollbackRuntimeConfig) (*StartedRollbackExecutor, error) {
	if cfg.Rollout == nil {
		return nil, fmt.Errorf("%w: started rollback runtime rollout is nil", ErrMigrationRolloutState)
	}
	if err := validateRuntimeEndpoint(cfg.Authority.Endpoint, "Authority"); err != nil {
		return nil, err
	}
	if err := validateRuntimeRPCConfig(cfg.Authority.RPC, "Authority"); err != nil {
		return nil, err
	}
	if err := validateMigrationOwnerDrainOperation(cfg.Authority.Operation); err != nil {
		return nil, fmt.Errorf("%w: runtime Authority operation: %v", ErrMigrationRolloutState, err)
	}
	if cfg.OwnerProof == nil || (cfg.QuarantineMember == nil && cfg.QuarantineMembers == nil) {
		return nil, fmt.Errorf("%w: started rollback runtime owner proof and quarantine callbacks are required", ErrMigrationRolloutState)
	}
	if len(cfg.TargetMembers) == 0 {
		return nil, fmt.Errorf("%w: started rollback runtime target members are required", ErrMigrationRolloutProof)
	}
	if len(cfg.TargetCompletionDirectories) == 0 || len(cfg.TargetIntentDirectories) == 0 || len(cfg.TargetStateDirectories) == 0 {
		return nil, fmt.Errorf("%w: started rollback runtime target directory maps are required", ErrMigrationRolloutProof)
	}
	manifest, err := cm.LoadHashiCorpTargetManifest(cfg.Rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load runtime target manifest: %v", ErrMigrationRolloutProof, err)
	}
	for memberID, directory := range cfg.TargetCompletionDirectories {
		if err := validateMigrationRolloutPath("target "+memberID+" completion directory", directory); err != nil {
			return nil, err
		}
	}
	for memberID, directory := range cfg.TargetIntentDirectories {
		if err := validateMigrationRolloutPath("target "+memberID+" intent directory", directory); err != nil {
			return nil, err
		}
	}
	for memberID, directory := range cfg.TargetStateDirectories {
		if err := validateMigrationRolloutPath("target "+memberID+" state directory", directory); err != nil {
			return nil, err
		}
	}
	supervisors := make(map[string]HashiCorpTargetStopSupervisor, len(cfg.TargetMembers))
	for _, member := range manifest.Members {
		runtime, ok := cfg.TargetMembers[member.NodeID]
		if !ok {
			return nil, fmt.Errorf("%w: runtime target member %q is missing", ErrMigrationRolloutProof, member.NodeID)
		}
		if err := validateRuntimeEndpoint(runtime.Endpoint, "target "+member.NodeID); err != nil {
			return nil, err
		}
		if err := validateRuntimeRPCConfig(runtime.RPC, "target "+member.NodeID); err != nil {
			return nil, err
		}
		if runtime.CancelTarget == nil || runtime.WaitTarget == nil {
			return nil, fmt.Errorf("%w: runtime target member %q cancel and wait callbacks are required", ErrMigrationRolloutState, member.NodeID)
		}
		if runtime.Request.MemberID != member.NodeID {
			return nil, fmt.Errorf("%w: runtime target member %q request member differs", ErrMigrationRolloutProof, member.NodeID)
		}
		if err := validateMigrationRolloutPath("target "+member.NodeID+" completion", runtime.CompletionDirectory); err != nil {
			return nil, err
		}
		client := HashiCorpTargetStopRPC{Endpoint: runtime.Endpoint, RPC: runtime.RPC}
		supervisors[member.NodeID] = HashiCorpTargetStopSupervisor{
			Client: client, Request: runtime.Request, CompletionDirectory: runtime.CompletionDirectory,
			CancelTarget: runtime.CancelTarget, WaitTarget: runtime.WaitTarget, RequireInventory: true, Now: cfg.Now,
		}
	}
	for memberID := range cfg.TargetMembers {
		if _, ok := supervisors[memberID]; !ok {
			return nil, fmt.Errorf("%w: runtime target member %q is unknown", ErrMigrationRolloutProof, memberID)
		}
	}
	set, err := NewHashiCorpTargetStopInventorySetWithStateDirectories(manifest, supervisors, cfg.TargetStateDirectories, cfg.Now)
	if err != nil {
		return nil, err
	}
	set.ParallelStop = cfg.ParallelStop
	set.ParallelComplete = cfg.ParallelComplete
	authority := MigrationAuthorityOperationRPC{Endpoint: cfg.Authority.Endpoint, RPC: cfg.Authority.RPC}
	executorConfig := HashiCorpStartedRollbackExecutorConfig{
		Rollout: cfg.Rollout, CheckpointPath: cfg.CheckpointPath,
		OwnerDrain: authority.OwnerDrainCallback(cfg.Authority.Operation),
		Begin:      authority.BeginCallback(cfg.Authority.Operation), LiveStatus: authority.LiveStatusCallback(),
		OwnerProof: cfg.OwnerProof, TargetStopInventorySet: &set,
		QuarantineMember: cfg.QuarantineMember, QuarantineMembers: cfg.QuarantineMembers,
		End: authority.EndCallback(), EndStatus: authority.EndStatusCallback(),
		TargetCompletionDirectories: cfg.TargetCompletionDirectories, TargetIntentDirectories: cfg.TargetIntentDirectories,
		TargetIdentity: cfg.TargetIdentity, PreStopFrontierSHA256: cfg.PreStopFrontierSHA256,
	}
	return NewHashiCorpStartedRollbackExecutor(executorConfig)
}

func validateRuntimeEndpoint(endpoint, role string) error {
	trimmed := strings.TrimSpace(endpoint)
	u, err := url.Parse(trimmed)
	if err != nil || trimmed != endpoint || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Opaque != "" || u.RawPath != "" || u.Path == "" || u.Path == "/" {
		return fmt.Errorf("%w: started rollback runtime %s endpoint must include an explicit HTTP(S) control path", ErrMigrationRolloutState, role)
	}
	return nil
}

// ValidateHashiCorpStartedRollbackEndpoint validates one explicit control
// endpoint before the server CLI loads credentials or constructs an RPC
// client. The path is intentionally caller-supplied: Meta and Auth expose
// different control paths, so this helper allows only the two product control
// paths and never guesses a service from an endpoint or state directory.
func ValidateHashiCorpStartedRollbackEndpoint(endpoint, role string) error {
	if err := validateRuntimeEndpoint(endpoint, role); err != nil {
		return err
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Path != "/v1/control" && u.Path != "/v1/auth/control") {
		return fmt.Errorf("%w: started rollback runtime %s endpoint has an unsupported control path", ErrMigrationRolloutState, role)
	}
	return nil
}

func validateRuntimeRPCConfig(cfg cluster.RPCClientConfig, role string) error {
	if strings.TrimSpace(cfg.ClusterID) == "" || strings.TrimSpace(cfg.AccessKeyID) == "" || strings.TrimSpace(cfg.SecretAccessKey) == "" {
		return fmt.Errorf("%w: started rollback runtime %s RPC cluster, access key and secret are required", ErrMigrationRolloutState, role)
	}
	return nil
}
