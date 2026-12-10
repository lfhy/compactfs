package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
)

// MetaServer owns one physical Meta replica. Consensus never selects a service
// by a role enum: the Meta state machine wires namespace and placement domains.
type MetaServer struct {
	command           *Command
	Identity          cluster.Config
	TargetStopHandler cluster.RPCHandler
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

func (s *MetaServer) migrationAdminHandler(authority *cm.Authority, files func() *clusterfs.Server) cluster.RPCHandler {
	return newMetaMigrationAdminHandler(authority, files, s.TargetStopHandler)
}

func (s *MetaServer) targetStopHandler(directory, memberID string) (cluster.RPCHandler, error) {
	if s.TargetStopAcceptedWithContext != nil {
		return clusterruntime.BuildHashiCorpTargetStopHandlerWithContext(directory, memberID, s.TargetStopHandler, s.TargetStopAcceptedWithContext)
	}
	return clusterruntime.BuildHashiCorpTargetStopHandler(directory, memberID, s.TargetStopHandler, s.TargetStopAccepted)
}

// onceErrorCloser preserves the first close result while making every later
// call replay that result. Run registers two conditional defers:
// the early one only fires before Raft starts, and the late one fires after Raft
// starts so consensus Apply stops before the native DB owners close.
func onceErrorCloser(close func() error) func() error {
	var once sync.Once
	var closeErr error
	return func() error {
		once.Do(func() { closeErr = close() })
		return closeErr
	}
}

func (s *MetaServer) Run(ctx context.Context) (result error) {
	var restartSignal *metaSnapshotRestartError
	// This defer is registered before every resource owner and therefore runs
	// last. A restart signal is only returned after all cleanup defers succeeded;
	// a failed close remains an ordinary fatal error and cannot be retried.
	defer func() { result = resolveMetaRunResult(result, restartSignal) }()
	c, cfg := s.command, s.Identity
	approvalRequired, err := metaMembershipApprovalRequired(c.membershipApproval)
	if err != nil {
		return err
	}
	approvals := newMetaAuthorityApprovalStore()
	clusterruntime.ResolveBootstrap(&cfg, c.config)
	if cfg.Consensus == nil {
		return errors.New("Meta consensus configuration required")
	}
	registry, err := cluster.NewRegistry(c.lease)
	if err != nil {
		return err
	}
	paths, err := normalizeMetaServerPaths(c)
	if err != nil {
		return err
	}
	selection, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	selection.Path = paths.Metadata
	unlock, err := utils.LockState(paths.Metadata)
	if err != nil {
		return err
	}
	defer unlock()
	unlockIndex, err := utils.LockState(paths.Index)
	if err != nil {
		return err
	}
	defer unlockIndex()

	// Reserve the final endpoint and consume one-time bootstrap state before
	// opening the Authority journal. InspectPendingSnapshot must see the exact
	// Raft hard state that the later Start call will consume.
	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	listenerOwned := true
	defer func() {
		if listenerOwned {
			_ = listener.Close()
		}
	}()
	endpoint, err := clusterruntime.Advertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	if !clusterruntime.UsesHashicorpConsensus(cfg) {
		if err = clusterruntime.InstallBootstrap(cfg, paths.Authority); err != nil {
			return err
		}
	}
	var raftCfg raft.Config
	closeTransport := func() error { return nil }
	if !clusterruntime.UsesHashicorpConsensus(cfg) {
		raftCfg, closeTransport, err = clusterruntime.RuntimeConfig(cfg, "/v1/control", endpoint)
		if err != nil {
			return err
		}
	}
	defer func() { result = errors.Join(result, closeTransport()) }()

	authorityCfg, err := clusterruntime.AuthorityConfigChecked(cfg, paths.Authority)
	if err != nil {
		return err
	}
	authority, err := cm.Open(authorityCfg)
	if err != nil {
		return err
	}
	closeAuthority := onceErrorCloser(authority.Close)
	raftStarted := false
	defer func() {
		if !raftStarted {
			result = errors.Join(result, closeAuthority())
		}
	}()
	var pendingStartup *preparedMetaSnapshotStartup
	pendingStartup, err = prepareMetaSnapshotStartup(ctx, authority, authorityCfg, raftCfg, selection, paths.Index)
	if err != nil {
		return err
	}
	if pendingStartup != nil && pendingStartup.InstallAuthorityBase {
		if err = closeAuthority(); err != nil {
			return fmt.Errorf("close Authority before snapshot base install: %w", err)
		}
		backup, installErr := cm.InstallSnapshotBase(ctx, authorityCfg, pendingStartup.Snapshot)
		if installErr != nil {
			return fmt.Errorf("install pending Authority snapshot base: %w", installErr)
		}
		authority, err = cm.Open(authorityCfg)
		if err != nil {
			return fmt.Errorf("reopen installed Authority snapshot base: %w", err)
		}
		closeAuthority = onceErrorCloser(authority.Close)
		if err = verifyMetaAuthorityBaseCut(authority.Status(), pendingStartup.Info, authorityCfg.NodeID); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "compactfs Meta Authority snapshot base installed generation=%d index=%d backup=%s\n",
			pendingStartup.Snapshot.Generation, pendingStartup.Snapshot.LastIncludedIndex, backup)
	}
	if pendingStartup != nil {
		if err = installPreparedMetaSnapshot(ctx, pendingStartup.PreparedNativeInstall); err != nil {
			return err
		}
	}
	if c.authorityGroupCommitWindow > 0 {
		if err = authority.EnableGroupCommit(c.authorityGroupCommitWindow, c.authorityGroupCommitCallers); err != nil {
			return fmt.Errorf("enable Meta Authority group commit: %w", err)
		}
	}
	serving, err := cm.NewHashiCorpFirstStartServingGate(paths.Authority, authorityCfg.NodeID, "meta")
	if err != nil {
		return fmt.Errorf("prepare Meta first-start serving gate: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	tickets, err := cfg.Authority()
	if err != nil {
		return err
	}
	rawIssuer, rawBatch, authenticate, authKeys, closeAuth, err := c.metaAuthentication(cfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, closeAuth()) }()
	issuer := func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if err := authority.Check(ctx); err != nil {
			return cluster.Credentials{}, err
		}
		return issueCredentials(ctx, tickets, rawIssuer, principal, grant)
	}
	batchIssuer := authorityBatchIssuer(authority.ViewBarrier, tickets, rawIssuer, rawBatch)
	base, err := meta.Open(selection)
	if err != nil {
		return err
	}
	namespace, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		_ = base.Close()
		return err
	}
	defer func() { result = errors.Join(result, namespace.Close()) }()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClientWithIssuer(tickets, issuer), VerifyResponse: verifyDataResponse(tickets), VerifyReceipt: func(r clusterdata.Receipt) error {
		keys, ok := cfg.NodeKeys[r.NodeID]
		if !ok {
			return errors.New("unknown receipt node")
		}
		return cluster.VerifyReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		return err
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{DataVolumeBytes: c.dataVolumeBytes, DataVolumeObjects: c.dataVolumeObjects, DataVolumeSlots: c.dataVolumeSlots, PrepareTTL: c.placementPrepareTTL, Path: paths.Index, Region: cfg.Region, Client: client, Nodes: func() []clusterstore.Member { return storageMembers(registry, cfg) }})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, store.Close()) }()
	if err := registerPlacement(authority, store); err != nil {
		return err
	}
	placementSourceIdentity := ""
	if pendingStartup != nil {
		placementSourceIdentity = pendingStartup.PlacementSourceIdentity
	}
	placementParticipant, err := clusterstore.NewSnapshotParticipant(clusterstore.SnapshotParticipantConfig{
		Store: store, StorageIdentity: store.StorageIdentity(), SourceStorageIdentity: placementSourceIdentity,
		Limits: metaPlacementSnapshotLimits(),
	})
	if err != nil {
		return err
	}
	if err = authority.RegisterSnapshotParticipant(clusterstore.SnapshotDomain, placementParticipant.Callbacks()); err != nil {
		return err
	}
	// The opened engine identity is immutable. Only weighted Meta explicitly
	// permits the original placement -> namespace final range to share its two
	// Authority journal transactions; every native Apply/Sync remains required.
	if authority.Status().Consensus == string(cm.EngineWeightedRaft) {
		if err = authority.RegisterNativeRange(clusterstore.SnapshotDomain, "namespace"); err != nil {
			return err
		}
	}
	// writerlease must be the final domain registration, after every other
	// state machine has exposed its watermark and snapshot participant.
	leases, err := writerlease.New(authority, 4096)
	if err != nil {
		return err
	}
	if authority.Status().Consensus == string(cm.EngineWeightedRaft) {
		if err = authority.RegisterNativeWALSuffix("namespace", writerlease.Domain); err != nil {
			return err
		}
		// The mixed pattern shares its exact native prefix with the original
		// placement->namespace range above. Ranges with an exact v3 release tail
		// use one completion; native-only publishes keep the original path.
		if err = authority.RegisterNativeRangeWALSuffix([]string{clusterstore.SnapshotDomain, "namespace"}, writerlease.Domain); err != nil {
			return err
		}
	}
	if c.authorityDeferredNativeWAL {
		if err = authority.EnableDeferredNativeWALJournal(); err != nil {
			return fmt.Errorf("enable deferred native/WAL journal: %w", err)
		}
	}
	var active atomic.Pointer[metaPublishedFiles]
	// /v1/control must remain reachable while the active Files generation is
	// retiring. Retirement can be triggered by the very mutation whose response
	// is still being written (for example a migration fence+begin), so a new
	// authenticated control request may arrive after that response but before
	// active is cleared and Files.Close cancels its RPC server. Route /v1/control
	// to the stable bootstrap handler as soon as retirement starts. Other HTTP
	// data paths keep their existing Files routing; serving admission and the
	// applied migration fence still bar new work while the generation retires.
	var controlBootstrap atomic.Bool
	var backupMu sync.RWMutex
	var backupHandler cluster.RPCHandler
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	gateClient := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	ownerDrainRegistry, err := clusterruntime.NewMigrationOwnerDrainRegistry(clusterruntime.MigrationOwnerDrainRegistryConfig{
		Parent: life,
		Begin: func(control context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
			operation, beginErr := authority.BeginMigrationOperation(control, migrationID, token)
			return metaMigrationAdminResult(authority, &operation), beginErr
		},
		BeginFence: func(control context.Context, migrationID, token string, fence cm.MigrationFence, evidence json.RawMessage) (cm.MigrationAdminResult, error) {
			if fence.MigrationID != migrationID {
				return cm.MigrationAdminResult{}, fmt.Errorf("owner drain fence migration ID differs")
			}
			operation, beginErr := authority.FenceAndBeginMigrationOperationWithEvidence(control, fence, token, evidence)
			if beginErr != nil {
				return cm.MigrationAdminResult{}, beginErr
			}
			result := metaMigrationAdminResult(authority, &operation)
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
			return metaMigrationAdminResult(authority, nil), endErr
		},
	})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, ownerDrainRegistry.Close()) }()
	registration := namespaceRegistry(cfg, registry.Handle)
	registrationBarrier := authority.LeaderBarrier
	if clusterruntime.UsesHashicorpConsensus(cfg) {
		// Registration is needed before Active and remains available across
		// Files generations. It therefore owns an independent Run-lifetime
		// cohort, never the generation-bound Files view worker.
		registrationCtx, stopRegistration := context.WithCancel(ctx)
		registrationGate := newMetaRegistrationGate(registrationCtx, authority.LeaderBarrier)
		registrationBarrier = registrationGate.Do
		closeRegistration := func() error {
			stopRegistration()
			// Run cannot abandon this borrower and continue native cleanup.
			// Like Authority.Close itself, its final join has no deadline.
			return closeMetaFileRuntime(context.Background(), registrationGate, nil)
		}
		ownedCloseAuthority := closeAuthority
		closeAuthority = func() error {
			// Cache only the actual Authority close, and never release it
			// while a canceled barrier still borrows it.
			if err := closeRegistration(); err != nil {
				return err
			}
			return ownedCloseAuthority()
		}
		// Cover failures before Start, joining before native owners close.
		// Only the actual Authority close is cached.
		defer func() { result = errors.Join(result, closeAuthority()) }()
	}
	leaseAdmin := writerlease.AdminHandler(leases)
	snapshotAdmin := cm.AdminSnapshotHandler(authority)
	initializationAdmin := newMetaProductInitializationHandler(authority, &active)
	var memberAdmin cluster.RPCHandler
	targetStop, err := s.targetStopHandler(paths.Authority, cfg.ReplicaID)
	if err != nil {
		return fmt.Errorf("prepare Meta target stop handler: %w", err)
	}
	migrationAdmin := newMetaMigrationAdminHandlerWithOwnerDrain(authority, func() *clusterfs.Server {
		if published := active.Load(); published != nil {
			return published.files
		}
		return nil
	}, func() *clusterruntime.MigrationOwnerDrainRegistry { return ownerDrainRegistry }, targetStop)
	migrationAdmin = newMetaServingDrainForwarder(cfg, authority.Status, migrationAdmin, servingDrainHoldVerifier(authority))
	raftCompactionAdmin := cm.AdminRaftWALCompactionHandler(authority, c.allowRaftWALCompaction)
	other := func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == cm.MethodMigrationCaptureMember || method == cm.MethodMigrationCaptureMemberInitTransition {
			if memberAdmin == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Meta member capture unavailable")
			}
			return memberAdmin(ctx, p, method, raw)
		}
		if method == cm.MethodMigrationCaptureInit || method == cm.MethodMigrationCaptureInitEffects || method == cm.MethodMigrationCaptureInitTransition {
			return initializationAdmin(ctx, p, method, raw)
		}
		if isMigrationAdminMethod(method) {
			return migrationAdmin(ctx, p, method, raw)
		}
		if strings.HasPrefix(method, "authority.membership.") {
			if method != "authority.membership.plan" && method != "authority.membership.certificate" && method != "authority.membership.approve" {
				if err := authority.Check(ctx); err != nil {
					return nil, cluster.Error(cluster.CodeUnavailable, "Meta is not active quorum leader")
				}
			}
			return newMetaAuthorityMembershipHandler(authority, approvals, approvalRequired)(ctx, p, method, raw)
		}
		if strings.HasPrefix(method, "writerlease.") {
			return leaseAdmin(ctx, p, method, raw)
		}
		if method == cm.MethodSnapshotCreate {
			return snapshotAdmin(ctx, p, method, raw)
		}
		if method == cm.MethodRaftWALCompaction {
			return raftCompactionAdmin(ctx, p, method, raw)
		}
		if method == "authority.raft" {
			return authority.HandleRPC(ctx, p, method, raw)
		}
		if method == "node.register" || method == "node.heartbeat" {
			if err := registrationBarrier(ctx); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "Meta is not quorum leader")
			}
			aligned, err := alignRaftNodeRegistration(ctx, gateClient, cfg, authority.Status(), p, method, raw)
			if err != nil {
				return nil, err
			}
			return registration(ctx, p, method, aligned)
		}
		if err := authority.Check(ctx); err != nil {
			return nil, cluster.Error(cluster.CodeUnavailable, "Meta is not active quorum leader")
		}
		if method == "backup.create" || method == "backup.namespace.create" {
			backupMu.RLock()
			handler := backupHandler
			backupMu.RUnlock()
			if handler != nil {
				return handler(ctx, p, method, raw)
			}
		}
		return nil, cluster.Error(cluster.CodeUnavailable, "Meta service is initializing")
	}
	if c.auditLog != "" {
		auditLogger, err := openMetaAuditLogger(c.auditLog, cfg.MetaNodeID)
		if err != nil {
			return fmt.Errorf("open Meta admin audit log: %w", err)
		}
		defer func() { result = errors.Join(result, auditLogger.Close()) }()
		other = newMetaAuditHandler(auditLogger, other)
	}
	bootstrap, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Keys: authKeys, Authenticate: authenticate, Handler: metaServingControl(serving.Check, other), MaxMessageBytes: 64 << 20})
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, bootstrap.Close(stop))
	}()
	forward, err := clusterdata.NewForwarder(clusterdata.ForwardConfig{Resolve: func(id string) (clusterdata.Node, error) {
		n, ok := registry.Lookup(id)
		if !ok {
			return clusterdata.Node{}, errors.New("Data lease unavailable")
		}
		return clusterdata.Node{NodeID: id, Endpoints: append(append([]string(nil), n.Endpoints...), n.PublicEndpoints...)}, nil
	}, Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
		if err := authority.Check(r.Context()); err != nil {
			return err
		}
		return verifyDataRequest(tickets, r, op, tr)
	}})
	if err != nil {
		return err
	}
	defer forward.Close()
	computeForward, err := newComputeForwarder(tickets, registry, c.compression)
	if err != nil {
		return err
	}
	defer computeForward.Close()
	mux := http.NewServeMux()
	mux.Handle("/nodes/", metaServingNodes(serving.Check, clusterNodeHandler(forward, computeForward)))
	mux.HandleFunc("/healthz", metaFilesHealth(&active, store.Ready))
	mux.HandleFunc("/replicaz", func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(authority.Status()) })
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Replication must remain reachable after opening a file server. Its
		// Other hook calls this same handler without going through client Gate.
		if published := active.Load(); metaControlUsesActiveFiles(published, controlBootstrap.Load(), r.URL.Path) {
			published.files.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/v1/control" {
			bootstrap.ServeHTTP(w, r)
			return
		}
		http.Error(w, "Meta initializing", http.StatusServiceUnavailable)
	})
	memberAdmin = newMetaMemberStateCaptureHandler(authority, life)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	// Serve owns the listener once launched and closes it on every return. The
	// shutdown defer below joins Serve, so only failures before this handoff use
	// Run's early listener cleanup.
	listenerOwned = false
	go func() { done <- server.Serve(listener); cancel() }()
	defer func() {
		cancel()
		stop, end := context.WithTimeout(context.Background(), 10*time.Second)
		defer end()
		if err := server.Shutdown(stop); err != nil {
			result = errors.Join(result, fmt.Errorf("shutdown Meta HTTP server: %w", err), server.Close())
		}
		serveErr := <-done
		if !errors.Is(serveErr, http.ErrServerClosed) {
			result = errors.Join(result, serveErr)
		}
	}()
	activate := func(ctx context.Context, _ cm.Status) error {
		// Every eligible Data node has already acknowledged its persistent gate
		// in node.register. Missing nodes do not block repair onto healthy spares.
		if len(storageMembers(registry, cfg)) < clusterstore.Replicas {
			return clusterstore.ErrInsufficientNodes
		}
		return nil
	}
	var startErr error
	if clusterruntime.UsesHashicorpConsensus(cfg) {
		startErr = authority.StartHashiCorpRaft(life, activate)
	} else {
		startErr = authority.StartWeightedRaft(life, raftCfg, activate)
	}
	if err := startErr; err != nil {
		if _, marked := authority.SnapshotRestartRequired(); marked {
			// A restart marker before Start returns means the startup base was
			// not materialized. Do not let its wrapped diagnostic enter the
			// post-Start supervisor as a recoverable runtime signal.
			return fmt.Errorf("Meta snapshot restart was requested before Raft started: %v", err)
		}
		return err
	}
	// Stop consensus Apply before closing the native DBs it borrows.
	raftStarted = true
	defer func() { result = errors.Join(result, closeAuthority()) }()
	stopGW := clusterruntime.RegisterGatewayDynamic(life, clusterruntime.GatewayDefault(c.gatewayOptions), c.gatewayKey, func() clustergateway.Registration {
		v := authority.Status()
		role := string(v.Role)
		return clustergateway.Registration{ID: cfg.ReplicaID, Kind: "meta", Role: role, Term: v.Term, Epoch: cfg.Consensus.Generation, Endpoint: endpoint, ClusterID: cfg.ClusterID, Region: cfg.Region}
	})
	defer stopGW()
	fmt.Fprintf(os.Stderr, "compactfs Meta Raft replica=%s listen=%s group=%s\n", cfg.ReplicaID, listener.Addr(), cfg.Consensus.GroupID)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var services *namespaceServices
	var serviceGate *metaFileGate
	var serviceCancel context.CancelFunc
	var serviceTerm uint64
	var serviceActivation uint64
	var serviceGenerationKey clusterruntime.MigrationOwnerDrainGenerationKey
	var serviceRegistered bool
	var serviceRetiring bool
	var leaseFenceTerm uint64
	var leaseFenceActivation uint64
	var activationRetry time.Time
	var retirementRetry time.Time
	closeServices := func() error {
		controlBootstrap.Store(true)
		if serviceRegistered {
			if life.Err() != nil {
				// Parent shutdown is terminal. Release local sessions through the
				// registry without claiming a distributed End.
				_ = ownerDrainRegistry.Close()
				serviceRegistered = false
			} else {
				retireCtx, cancelRetire := context.WithTimeout(context.Background(), 30*time.Second)
				err := ownerDrainRegistry.Retire(retireCtx, serviceGenerationKey)
				cancelRetire()
				if err != nil {
					return err
				}
				serviceRegistered = false
			}
		}
		active.Store(nil)
		backupMu.Lock()
		backupHandler = nil
		backupMu.Unlock()
		if serviceCancel != nil {
			serviceCancel()
			serviceCancel = nil
		}
		join, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		var closeOwned func() error
		if services != nil {
			closeOwned = services.Close
		}
		if err := closeMetaFileRuntime(join, serviceGate, closeOwned); err != nil {
			// Keep both owners for an explicit retirement retry. A gate may
			// still be inside an Authority view after its caller has cancelled.
			return err
		}
		services = nil
		if serviceGate != nil {
			stats := serviceGate.Stats()
			fmt.Fprintf(os.Stderr, "compactfs Meta file-gate calls=%d requests=%d max_group=%d\n", stats.Calls, stats.Requests, stats.MaxGroup)
			serviceGate = nil
		}
		return nil
	}
	defer func() { result = errors.Join(result, closeServices()) }()
	for {
		if state, marked := authority.SnapshotRestartRequired(); marked {
			restartSignal = &metaSnapshotRestartError{state: state}
			return nil
		}
		v := authority.Status()
		localDrain, locallyDrained := authority.ServingDrain(v.NodeID)
		if (services != nil || serviceGate != nil) && (serviceRetiring || locallyDrained || !v.Active || v.Term != serviceTerm || v.Activation != serviceActivation) {
			// Losing leadership or recording a serving drain must not terminate
			// this Raft voter. A local service can still be draining a handle
			// whose CloseLocal needs an authority operation, so retry retirement
			// while remaining available to vote and receive the committed
			// prefix. Re-activation stays blocked until every local owner has
			// actually closed and the exact operator End clears the drain.
			if !time.Now().Before(retirementRetry) {
				serviceRetiring = true
				if err := closeServices(); err != nil {
					fmt.Fprintf(os.Stderr, "compactfs Meta runtime retirement incomplete; retrying while Raft stays available: %v\n", err)
					retirementRetry = time.Now().Add(time.Second)
				} else {
					serviceRetiring = false
					retirementRetry = time.Time{}
					if locallyDrained {
						fmt.Fprintf(os.Stderr, "compactfs Meta serving generation retired by drain id=%s epoch=%d\n", localDrain.ID, localDrain.Epoch)
					}
				}
			}
		}
		if services == nil && serviceGate == nil && v.Active && !locallyDrained && !time.Now().Before(activationRetry) {
			serviceCtx, stop := context.WithCancel(life)
			generation := metaServiceGeneration{authority: authority, expected: v, servingDrain: authority.ServingDrain}
			if leaseFenceTerm != v.Term || leaseFenceActivation != v.Activation {
				// Incarnation is an opaque identity, with no operator-reason size
				// limit. The Authority entry already binds its exact generation.
				if _, err := leases.FenceAll(serviceCtx, fmt.Sprintf("Meta activation term=%d activation=%d", v.Term, v.Activation)); err != nil {
					stop()
					if life.Err() != nil {
						return nil
					}
					fmt.Fprintf(os.Stderr, "compactfs Meta activation lease fence failed; retrying: %v\n", err)
					activationRetry = time.Now().Add(time.Second)
					continue
				}
				leaseFenceTerm, leaseFenceActivation = v.Term, v.Activation
			}
			c.storage = c.storage.WithoutMetadataBackup()
			scope := metaNamespaceScope(authority, v, leases, authorityCfg.Weighted)
			scope.servingAdmission = serving.Check
			scope.batchIssuer = authorityBatchIssuerAtGeneration(authority.ViewBarrier, generation.check, tickets, rawIssuer, rawBatch)
			// Placement index publication is a filesystem metadata commit too:
			// gate it with the same generation and replicated deletion fence as
			// direct publication. GC's own pruning commit uses the sweep path and
			// still checks the activation-bound generation.
			//
			// BindAuthorityIdentity is itself such a commit and must run under
			// the new generation's admission. Installing the gate afterwards
			// would leave every re-elected former leader stuck on the retired
			// term/activation forever.
			if err := activateMetaPlacementIdentity(serviceCtx, store, scope, generation); err != nil {
				stop()
				if life.Err() != nil {
					return nil
				}
				fmt.Fprintf(os.Stderr, "compactfs Meta activation identity binding failed; retrying: %v\n", err)
				activationRetry = time.Now().Add(time.Second)
				continue
			}
			generationGate := metaServingAdmission(serving.Check, generation.Gate)
			fileGate := generationGate
			if authorityCfg.Weighted {
				// Only callers sealed before a new fresh view share that view.
				// Health keeps the independent generation Gate below.
				serviceGate = newMetaFileGate(serviceCtx, generation.Gate)
				fileGate = metaServingAdmission(serving.Check, serviceGate.Do)
			}
			// Publish ownership before opening any service that can use the
			// coordinator. Failed startup uses the same retryable retirement.
			serviceCancel, serviceTerm, serviceActivation = stop, v.Term, v.Activation
			opened, err := c.openNamespaceServices(serviceCtx, cfg, namespace, store, tickets, registry, issuer, batchIssuer, authenticate, authKeys, other, fileGate, leases, true, scope)
			if err != nil {
				serviceRetiring = true
				if closeErr := closeServices(); closeErr != nil {
					err = errors.Join(err, closeErr)
					retirementRetry = time.Now().Add(time.Second)
				} else {
					serviceRetiring = false
					retirementRetry = time.Time{}
				}
				if life.Err() != nil {
					return nil
				}
				fmt.Fprintf(os.Stderr, "compactfs Meta opening applied state: %v\n", err)
			} else {
				services = opened
				generationFiles := opened.Files
				serviceGenerationKey = metaOwnerDrainGenerationKey(v)
				if err := ownerDrainRegistry.Activate(context.Background(), serviceGenerationKey, clusterruntime.MigrationOwnerDrainGenerationConfig{
					Quiesce: func(control context.Context, callback func() error) error {
						return generationFiles.Quiesce(control, callback)
					},
					Proof: func(context.Context) (json.RawMessage, error) {
						proof, err := generationFiles.QuiesceProof()
						if err != nil {
							return nil, err
						}
						return json.Marshal(proof)
					},
				}); err != nil {
					serviceRetiring = true
					if closeErr := closeServices(); closeErr != nil {
						err = errors.Join(err, closeErr)
						retirementRetry = time.Now().Add(time.Second)
					} else {
						serviceRetiring = false
						retirementRetry = time.Time{}
					}
					if life.Err() != nil {
						return nil
					}
					fmt.Fprintf(os.Stderr, "compactfs Meta owner-drain generation activation failed: %v\n", err)
					continue
				}
				serviceRegistered = true
				backupMu.Lock()
				backupHandler = newNamespaceBackupHandler(services.roots.backupSource(), cfg.ClusterID, newClusterBackupHandler(services.roots.backupSource(), cfg.ClusterID, services.Runtime.FileSystem.VolumeID(), services.roots.protection), services.roots.protection)
				backupMu.Unlock()
				controlBootstrap.Store(false)
				active.Store(&metaPublishedFiles{files: services.Files, gate: generationGate,
					initialization: &metaProductInitialization{generation: generation, life: life, service: serviceCtx}})
			}
		}
		select {
		case <-life.Done():
			if state, marked := authority.SnapshotRestartRequired(); marked {
				restartSignal = &metaSnapshotRestartError{state: state}
				return nil
			}
			return nil
		case <-ticker.C:
		}
	}
}

// metaControlUsesActiveFiles keeps authenticated RPC on the stable bootstrap
// server once an active Files generation starts retiring. Other paths retain
// their existing Files routing; the Files serving fence remains responsible
// for rejecting data work at the retired generation.
func metaControlUsesActiveFiles(published *metaPublishedFiles, controlBootstrap bool, path string) bool {
	return published != nil && (!controlBootstrap || path != "/v1/control")
}

// activateMetaPlacementIdentity publishes a fresh generation's placement
// admission before binding the leader identity. The binding is an ordinary
// placement commit, so a gate installed afterwards would reject it with the
// retired term/activation and wedge every re-election of the same node.
//
// The identity bind is not a file publication: it must pass the new
// generation's activation check, but an active deletion fence must not block a
// standby from becoming active. If every activation were fenced while an old
// GC sweep is blocked on Data inventory, no quorum could form to observe or
// end the fence. Bind under the generation-only sweep admission, then switch
// the store to the full publication admission before any Files service opens.
func activateMetaPlacementIdentity(ctx context.Context, store *clusterstore.Store, scope namespaceAuthorityScope, generation metaServiceGeneration) error {
	store.SetAdmission(clusterstore.AdmissionFunc(generation.AdmitSweep))
	store.SetSweepAdmission(generation.AdmitSweep)
	if err := store.BindAuthorityIdentity(ctx); err != nil {
		return err
	}
	store.SetAdmission(clusterstore.AdmissionFunc(scope.directCommitAdmission))
	return nil
}

// closeMetaFileRuntime joins the generation's independent view worker before
// releasing its Files/runtime owners. On error the caller retains both owners
// and may retry with a fresh context; this helper never transfers ownership.
func closeMetaFileRuntime(ctx context.Context, gate *metaFileGate, closeOwned func() error) error {
	if gate != nil {
		if err := gate.Close(ctx); err != nil {
			return err
		}
	}
	if closeOwned != nil {
		return closeOwned()
	}
	return nil
}

func metaOwnerDrainGenerationKey(status cm.Status) clusterruntime.MigrationOwnerDrainGenerationKey {
	return clusterruntime.MigrationOwnerDrainGenerationKey(fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d\x00%d", status.ClusterID, status.NodeID, status.Incarnation, status.Epoch, status.Term, status.Activation))
}

func alignRaftNodeRegistration(ctx context.Context, client *http.Client, cfg cluster.Config, status cm.Status, p cluster.Principal, method string, raw json.RawMessage) (json.RawMessage, error) {
	var n cluster.NodeRegistration
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, err
	}
	if n.NodeID != p.ID || len(n.Endpoints) == 0 {
		return nil, cluster.Error(cluster.CodePermissionDenied, "registered node identity required")
	}
	keys, ok := cfg.NodeKeys[n.NodeID]
	if !ok {
		return nil, cluster.Error(cluster.CodePermissionDenied, "unknown node")
	}
	if method == "node.register" || n.AuthorityEpoch != status.Epoch || n.AuthorityIncarnation != status.Incarnation {
		gate := cluster.AuthorityGateState{Version: cluster.ProtocolVersion, ClusterID: cfg.ClusterID, NodeID: n.NodeID, Epoch: status.Epoch, Incarnation: status.Incarnation}
		endpoints := append(append([]string(nil), n.Endpoints...), n.PublicEndpoints...)
		var last error
		for _, endpoint := range endpoints {
			last = cluster.InstallAuthorityGate(ctx, client, strings.TrimRight(endpoint, "/"), keys, gate)
			if last == nil {
				break
			}
		}
		if last != nil {
			return nil, last
		}
		n.AuthorityEpoch, n.AuthorityIncarnation = status.Epoch, status.Incarnation
		return json.Marshal(n)
	}
	// Registry.Handle already validated the request bytes before this helper is
	// called. An aligned heartbeat needs no field changes or gate update, so
	// preserve those bytes and avoid a second JSON allocation on every lease
	// renewal. Registration and generation drift still use the canonical
	// re-encoded value above.
	return raw, nil
}
