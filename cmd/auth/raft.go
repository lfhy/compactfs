package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/utils/raft"
)

// AuthServer assembles an independent Auth service. Its physical replica
// identity and election terms do not change STS generations.
type AuthServer struct {
	Identity           cluster.Config
	StatePath          string
	AuthorityDirectory string
	Host               string
	Port               int
	Advertise          string
	Gateway            string
	MeshKey            string
	TargetStopHandler  cluster.RPCHandler
	// TargetStopAccepted is an optional bounded enqueue hook. When no direct
	// TargetStopHandler is supplied, Run binds this callback to the exact local
	// target-stop marker and replica identity. The hook must not cancel or wait
	// for Run from inside the RPC request.
	TargetStopAccepted func(cm.HashiCorpTargetStopRequest) error
	// TargetStopAcceptedWithContext is the response-aware variant used by the
	// CLI lifecycle bridge. It may wait for cluster.RPCResponseQueued before
	// returning control to the process cancellation watcher.
	TargetStopAcceptedWithContext func(context.Context, cm.HashiCorpTargetStopRequest) error
}

func (s *AuthServer) migrationAdminHandler(authority *cm.Authority, server func() *clusterauth.Server) cluster.RPCHandler {
	return authMigrationAdmin(authority, server, s.TargetStopHandler)
}

func (s *AuthServer) targetStopHandler(directory, memberID string) (cluster.RPCHandler, error) {
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	if s.TargetStopAcceptedWithContext != nil {
		return clusterruntime.BuildHashiCorpTargetStopHandlerWithContext(absolute, memberID, s.TargetStopHandler, s.TargetStopAcceptedWithContext)
	}
	return clusterruntime.BuildHashiCorpTargetStopHandler(absolute, memberID, s.TargetStopHandler, s.TargetStopAccepted)
}

func (c *Command) runRaftAuth(ctx context.Context, identity cluster.Config, state string) error {
	clusterruntime.ResolveBootstrap(&identity, c.config)
	directory := ""
	if c.ha != nil {
		directory = conf.ExpandUser(c.ha.authorityDirectory)
	}
	stoppedDirectory := directory
	if stoppedDirectory == "" {
		stoppedDirectory = state + ".authority"
	}
	server := &AuthServer{Identity: identity, StatePath: state, AuthorityDirectory: directory, Host: c.host, Port: c.port, Advertise: c.advertise, Gateway: c.gatewayOptions.Gateway, MeshKey: c.key}
	return clusterruntime.RunWithHashiCorpTargetStopResponseAndStopped(ctx, func(life context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
		server.TargetStopAcceptedWithContext = enqueue
		return server.Run(life)
	}, func(request cm.HashiCorpTargetStopRequest, runErr error) error {
		return cm.PublishHashiCorpTargetStopStoppedMarker(stoppedDirectory, request, time.Now().UTC(), runErr)
	})
}

func (s *AuthServer) Run(ctx context.Context) (result error) {
	cfg := s.Identity
	if cfg.Consensus == nil || s.StatePath == "" {
		return errors.New("Auth consensus membership and state path required")
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(s.Host, strconv.Itoa(s.Port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	address, err := clusterruntime.Advertise(listener.Addr(), s.Advertise)
	if err != nil {
		return err
	}
	if len(cfg.Consensus.Members) == 0 {
		local := *cfg.Consensus
		local.Members = []cluster.ConsensusMember{{ID: cfg.ReplicaID, Endpoint: address, Weight: 1, Priority: 100}}
		cfg.Consensus = &local
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	directory := s.AuthorityDirectory
	if directory == "" {
		directory = s.StatePath + ".authority"
	}
	authorityCfg, err := clusterruntime.AuthorityConfigChecked(cfg, directory)
	if err != nil {
		return err
	}
	authority, err := cm.Open(authorityCfg)
	if err != nil {
		return err
	}
	serving, err := cm.NewHashiCorpFirstStartServingGate(directory, authorityCfg.NodeID, "auth")
	if err != nil {
		return errors.Join(fmt.Errorf("prepare Auth first-start serving gate: %w", err), authority.Close())
	}
	admit := authServingAdmission(serving.Check, authority.Check)
	physical := make(map[string]bool, len(cfg.Consensus.Members))
	for _, member := range cfg.Consensus.Members {
		physical[member.ID] = true
	}
	keys := make(map[string]cluster.Identity)
	for ak, id := range cfg.Identities {
		if physical[id.Principal] && clusterruntime.IdentityHasRole(id, "meta") {
			keys[ak] = id
		}
	}
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	var authServer *clusterauth.Server
	var ownerDrainSession *clusterruntime.MigrationOwnerDrainSession
	var initialization *authInitializationOwner
	var captureInit cluster.RPCHandler
	var captureMember cluster.RPCHandler
	targetStop, err := s.targetStopHandler(directory, cfg.ReplicaID)
	if err != nil {
		return errors.Join(fmt.Errorf("prepare Auth target stop handler: %w", err), authority.Close())
	}
	migrationAdmin := authMigrationAdminWithOwnerDrain(authority, func() *clusterauth.Server { return authServer }, func() *clusterruntime.MigrationOwnerDrainSession {
		return ownerDrainSession
	}, targetStop)
	other := func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		switch method {
		case cm.MethodMigrationCaptureMember, cm.MethodMigrationCaptureMemberInitTransition:
			if captureMember == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Auth member capture unavailable")
			}
			return captureMember(ctx, p, method, raw)
		case cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureInitTransition:
			if captureInit == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Auth initialization capture unavailable")
			}
			return captureInit(ctx, p, method, raw)
		default:
			if isAuthMigrationAdminMethod(method) {
				return migrationAdmin(ctx, p, method, raw)
			}
			return authority.HandleRPC(ctx, p, method, raw)
		}
	}
	auth, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: s.StatePath, Gate: admit, Other: other, ReplicaKeys: keys})
	if err != nil {
		return errors.Join(err, authority.Close())
	}
	authServer = auth
	defer func() {
		if initialization != nil {
			initialization.revoke()
		}
		// RPC work may transact; consensus work may Apply. Drain each owner
		// before releasing the database borrowed by either path.
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		drainErr := auth.Drain(stop)
		cancel()
		raftErr := authority.Close()
		stop, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, drainErr, raftErr, auth.Close(stop))
	}()
	ownerDrainSession, err = clusterruntime.NewMigrationOwnerDrainSession(clusterruntime.MigrationOwnerDrainSessionConfig{
		Parent: life,
		Quiesce: func(control context.Context, callback func() error) error {
			if authServer == nil {
				return errors.New("Auth quiesce service is unavailable")
			}
			control = context.WithValue(control, authMigrationServingContextKey{}, true)
			return authServer.QuiesceForAuthorityMigration(control, callback)
		},
		Begin: func(control context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
			operation, beginErr := authority.BeginMigrationOperation(control, migrationID, token)
			return authMigrationAdminResult(authority, &operation), beginErr
		},
		BeginFence: func(control context.Context, migrationID, token string, fence cm.MigrationFence, evidence json.RawMessage) (cm.MigrationAdminResult, error) {
			if fence.MigrationID != migrationID {
				return cm.MigrationAdminResult{}, fmt.Errorf("owner drain fence migration ID differs")
			}
			operation, beginErr := authority.FenceAndBeginMigrationOperationWithEvidence(control, fence, token, evidence)
			if beginErr != nil {
				return cm.MigrationAdminResult{}, beginErr
			}
			result := authMigrationAdminResult(authority, &operation)
			durable, readErr := authority.MigrationOperationEvidence(operation)
			if readErr != nil {
				return result, readErr
			}
			if len(evidence) != 0 {
				if len(durable) == 0 {
					return result, fmt.Errorf("%w: fence hold did not retain the sampled owner evidence", cm.ErrMigrationEvidenceUnavailable)
				}
				result.Quiesced, result.ProofVersion, result.QuiesceEvidence = true, cm.MigrationProofVersion, durable
			}
			return result, nil
		},
		End: func(control context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			endErr := authority.EndMigrationOperation(control, operation)
			return authMigrationAdminResult(authority, nil), endErr
		},
		Proof: func(_ context.Context) (json.RawMessage, error) {
			if authServer == nil {
				return nil, errors.New("Auth quiesce service is unavailable")
			}
			proof, proofErr := authServer.QuiesceProof()
			if proofErr != nil {
				return nil, proofErr
			}
			return json.Marshal(proof)
		},
	})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, ownerDrainSession.Close()) }()
	if err := registerAuthAuthority(authority, auth); err != nil {
		return err
	}
	var raftConfig raft.Config
	closeTransport := func() error { return nil }
	if !clusterruntime.UsesHashicorpConsensus(cfg) {
		raftConfig, closeTransport, err = clusterruntime.RuntimeConfig(cfg, clusterauth.ControlPath, address)
		if err != nil {
			return err
		}
	}
	defer closeTransport()
	mux := http.NewServeMux()
	mux.Handle(clusterauth.ControlPath, auth)
	mux.HandleFunc("/healthz", authServingHealth(admit))
	mux.HandleFunc("/replicaz", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(authority.Status())
	})
	initialization = &authInitializationOwner{server: auth, life: life}
	captureInit = authInitializationCaptureHandler(authority, initialization)
	captureMember = authMemberStateCaptureHandler(authority, auth, life)
	done := make(chan error, 1)
	go func() { done <- clusterruntime.ServeListener(life, listener, mux); cancel() }()
	defer func() { cancel(); result = errors.Join(result, <-done) }()
	if !clusterruntime.UsesHashicorpConsensus(cfg) {
		if err := clusterruntime.InstallBootstrap(cfg, directory); err != nil {
			return err
		}
	}
	activate := func(ctx context.Context, incoming cm.Status) error {
		seed, err := auth.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		if err := authority.Bootstrap(ctx, "auth", seed); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return initialization.publish(incoming)
	}
	var startErr error
	if clusterruntime.UsesHashicorpConsensus(cfg) {
		startErr = authority.StartHashiCorpRaft(life, activate)
	} else {
		startErr = authority.StartWeightedRaft(life, raftConfig, activate)
	}
	if err := startErr; err != nil {
		return err
	}
	stopGateway := clusterruntime.RegisterGatewayDynamic(life, s.Gateway, s.MeshKey, func() clustergateway.Registration {
		status := authority.Status()
		return clustergateway.Registration{ID: cfg.ReplicaID, Kind: "auth", Role: string(status.Role), Endpoint: address, ClusterID: cfg.ClusterID, Epoch: cfg.Consensus.Generation, Term: status.Term, Region: cfg.Region}
	})
	defer stopGateway()
	fmt.Fprintf(os.Stderr, "compactfs Auth Raft replica=%s listen=%s group=%s signing_epoch=%d\n", cfg.ReplicaID, listener.Addr(), cfg.Consensus.GroupID, cfg.AuthEpoch)
	<-life.Done()
	return nil
}

func authMigrationAdminResult(authority *cm.Authority, operation *cm.MigrationOperation) cm.MigrationAdminResult {
	result := cm.MigrationAdminResult{Status: authority.Status()}
	if fence, ok := authority.MigrationFence(); ok {
		result.Fence = &fence
	}
	if operation != nil {
		result.Operation = operation
	}
	return result
}
