package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/namespace"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/replica"
)

const namespaceCapability = "namespace:v2"

// Explicit capability admission prevents a pre-scope Data/Compute binary from
// joining a multi-user pool and failing only after a client starts uploading.
func namespaceRegistry(cfg cluster.Config, next cluster.RPCHandler) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if strings.HasPrefix(method, "writerlease.") {
			return nil, cluster.Error(cluster.CodeUnavailable, "durable writer leases are unavailable")
		}
		if cfg.MultiUser && (method == "node.register" || method == "node.heartbeat") {
			var node cluster.NodeRegistration
			if err := json.Unmarshal(raw, &node); err == nil {
				compatible := false
				for _, capability := range node.Capabilities {
					compatible = compatible || capability == namespaceCapability
				}
				if !compatible {
					return nil, cluster.Error(cluster.CodePermissionDenied, "node lacks namespace protocol v2")
				}
			}
		}
		return next(ctx, p, method, raw)
	}
}

// namespaceServices owns the cores and file services; metadata and placement
// are borrowed from the process owner and close after every core has drained.
type namespaceServices struct {
	closeMu         sync.Mutex
	Files           *clusterfs.Server
	Runtime         *storage.Runtime
	Volumes         []clusterbackup.Namespace
	runtimes        []*storage.Runtime
	files           []*clusterfs.Server
	mu              sync.Mutex
	closed          bool
	accounts        *accountCache
	cancel          context.CancelFunc
	done            chan struct{}
	volumeMu        sync.RWMutex
	byID            map[string]*storage.Runtime
	roots           *clusterRoots
	stopMaintenance func()
}

// namespaceAuthorityScope is copied into every default and dynamic child
// service. A generation-bound scope keeps its admission and cache identity
// fixed for the lifetime of those RAM namespaces.
type namespaceAuthorityScope struct {
	authority             *cm.Authority
	servingAdmission      func(context.Context) error
	directCommitAdmission meta.CommitAdmission
	metadataCacheEpoch    func() string
	acquireAfterRelease   clusterfs.LeaseAcquireAfterRelease
	batchIssuer           clusterfs.GenerationBatchIssuer
	createLeaseAdmission  func(context.Context) error
}

// metaNamespaceScope captures the same Authority and activation for every
// namespace opened by one Meta runtime. Only weighted production assembly
// opts into completed-token handoff; other engines keep scalar acquisition.
func metaNamespaceScope(a *cm.Authority, expected cm.Status, leases *writerlease.Manager, weighted bool) namespaceAuthorityScope {
	generation := metaServiceGeneration{authority: a, expected: expected, servingDrain: a.ServingDrain}
	cacheEpoch := fmt.Sprintf("%s/%d/%d/%d", expected.Incarnation, expected.Epoch, expected.Term, expected.Activation)
	scope := namespaceAuthorityScope{authority: a, directCommitAdmission: generation.Admit, createLeaseAdmission: generation.Admit, metadataCacheEpoch: func() string { return cacheEpoch }}
	if weighted {
		scope.acquireAfterRelease = leases.AcquireAfterRelease
	}
	return scope
}

func (s *namespaceServices) Close() (result error) {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.stopMaintenance != nil {
		s.stopMaintenance()
	}
	if s.cancel != nil {
		s.cancel()
		<-s.done
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if s.accounts != nil {
		defer func() { result = errors.Join(result, s.accounts.Close()) }()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Files owns all child file services once the default router is published.
	var closeFiles func(context.Context) error
	if s.Files != nil {
		closeFiles = s.Files.Close
	} else {
		closeFiles = func(ctx context.Context) error {
			var result error
			for _, f := range s.files {
				result = errors.Join(result, f.Close(ctx))
			}
			return result
		}
	}
	closeRuntimes := make([]func() error, len(s.runtimes))
	for index, runtime := range s.runtimes {
		closeRuntimes[index] = runtime.Close
	}
	// Files owns the compactor and must finish it before its runtime releases
	// the codec, namespace and placement dependencies. Unlike the generic
	// closeNamespaceOwned test helper, do not tear down those dependencies after
	// a bounded worker close failed; the caller must retry with a live runtime.
	if err := closeFiles(ctx); err != nil {
		return errors.Join(result, err)
	}
	for index := len(closeRuntimes) - 1; index >= 0; index-- {
		if closeRuntimes[index] != nil {
			result = errors.Join(result, closeRuntimes[index]())
		}
	}
	return result
}

// closeNamespaceOwned attempts every owned closer even after one reports a
// failure. Callers may only treat a snapshot restart as complete when all of
// them succeeded.
func closeNamespaceOwned(ctx context.Context, closeFiles func(context.Context) error, closeRuntimes []func() error) (result error) {
	if closeFiles != nil {
		result = errors.Join(result, closeFiles(ctx))
	}
	for index := len(closeRuntimes) - 1; index >= 0; index-- {
		if closeRuntimes[index] != nil {
			result = errors.Join(result, closeRuntimes[index]())
		}
	}
	return result
}

func ensureConfiguredNamespaces(ctx context.Context, engine meta.Engine, cfg cluster.Config) error {
	persisted, err := meta.ReadNamespaces(ctx, engine)
	if err != nil {
		return err
	}
	desired := map[string]string{"": ""}
	for name, id := range cfg.Namespaces {
		name, err = namespace.CanonicalName(name)
		if err != nil {
			return err
		}
		desired[name] = id
	}
	for name, id := range persisted {
		if actual, ok := desired[name]; !ok || actual != id {
			return fmt.Errorf("configured namespaces omit or change persisted namespace %q", name)
		}
	}
	if !cfg.MultiUser && len(persisted) == 1 {
		return nil
	}
	return meta.EnsureNamespaces(ctx, engine, desired)
}

// Only initialized storage identities are persisted during online account
// refresh. An Auth catalog entry may not have a core or volume format yet.
// Caller owns services.mu and the shared backup/maintenance serialization gate.
func (s *namespaceServices) reconcileCatalog(ctx context.Context, engine meta.Engine) error {
	persisted, err := meta.ReadNamespaces(ctx, engine)
	if err != nil {
		return err
	}
	names := make(map[string]string)
	for _, policy := range s.accounts.Policies() {
		names[policy.ID] = policy.Name
	}
	desired := make(map[string]string, len(persisted))
	for _, id := range persisted {
		name, ok := names[id]
		if !ok {
			return fmt.Errorf("Auth catalog omits persisted namespace ID %q", id)
		}
		desired[name] = id
	}
	if !maps.Equal(persisted, desired) {
		if err = meta.ReconcileNamespaces(ctx, engine, desired); err != nil {
			return err
		}
	}
	s.volumeMu.Lock()
	for i := range s.Volumes {
		s.Volumes[i].Name = names[s.Volumes[i].ID]
	}
	s.volumeMu.Unlock()
	return nil
}

func replicatedDeletionFenceAvailable(replicas []namespaceAuthorityScope) bool {
	return len(replicas) != 0 && replicas[0].authority != nil
}

func (c *Command) openNamespaceServices(ctx context.Context, cfg cluster.Config, engine meta.Engine, store *clusterstore.Store, authority *cluster.Authority, registry *cluster.Registry, issuer cluster.Issuer, batchIssuer cluster.BatchIssuer, authenticate cluster.Authenticator, keys map[string]cluster.Identity, other cluster.RPCHandler, gate func(context.Context) error, leases *writerlease.Manager, requireLeases bool, replicas ...namespaceAuthorityScope) (_ *namespaceServices, err error) {
	accounts, err := c.openAccounts(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if accounts != nil {
		cfg.Namespaces = accounts.Catalog()
		cfg.MultiUser = true
	}
	var catalogErr error
	if accounts != nil {
		catalogErr = meta.ReconcileNamespaces(ctx, engine, cfg.Namespaces)
	} else {
		catalogErr = ensureConfiguredNamespaces(ctx, engine, cfg)
	}
	if catalogErr != nil {
		if accounts != nil {
			accounts.Close()
		}
		return nil, catalogErr
	}
	services := &namespaceServices{accounts: accounts, byID: map[string]*storage.Runtime{}}
	defer func() {
		if err != nil {
			err = errors.Join(err, services.Close())
		}
	}()

	admission, _ := clusterfs.NewAdmission(64)
	workers := c.storage.Workers()
	if workers <= 0 {
		workers = 8
	}
	background, err := clusterfs.NewAdmission(workers)
	if err != nil {
		return nil, err
	}
	var budgets map[string]namespaceBudget
	if accounts != nil {
		budgets, err = namespaceBudgets(c.storage, accounts.Policies())
		if err != nil {
			return nil, err
		}
	}
	controlHandler := other
	if accounts != nil {
		controlHandler = accounts.Handler(registry, controlHandler)
	}
	compute, err := newComputeRPCHandler(authority, registry, c.compression, issuer)
	if err != nil {
		return nil, err
	}
	children := make(map[string]*clusterfs.Server)
	ids := cfg.NamespaceIDs()
	// Build the default service last, after its immutable routing table exists.
	sort.Slice(ids, func(i, j int) bool {
		if ids[i] == "" {
			return false
		}
		if ids[j] == "" {
			return true
		}
		return ids[i] < ids[j]
	})
	create := func(id string, persist bool) (*clusterfs.Server, error) {
		scoped := storage.NamespaceConfig{ID: id, CoordinatedBackup: cfg.MultiUser}
		if accounts != nil {
			b, ok := budgets[id]
			if !ok {
				return nil, fmt.Errorf("missing namespace budget %q", id)
			}
			scoped.Budget = &storage.Budget{Quota: b.quota, Disk: b.disk, Raw: b.raw, Read: b.read, Workers: b.workers}
			if err := admission.Configure(id, b.weight, b.inflight); err != nil {
				return nil, err
			}
			if err := background.Configure(id, b.weight, b.workers); err != nil {
				return nil, err
			}
			scoped.Admission = func(ctx context.Context) (func(), error) { return background.Acquire(ctx, id) }
		} else {
			_ = admission.Configure(id, 1, 0)
		}
		scopedStore, err := store.Scope(id)
		if err != nil {
			return nil, err
		}
		scoped.Backend, scoped.Metadata = scopedStore, engine
		if cfg.MultiUser {
			scoped.Metadata, err = meta.Scope(engine, id)
			if err != nil {
				return nil, err
			}
		}
		opts := c.storage.ForNamespace(scoped)
		remoteCodec, closeCodec, err := newMetaCompression(authority, registry, opts, c.compression, issuer)
		if err != nil {
			return nil, err
		}
		runtime, err := storage.OpenWithCodec(opts, remoteCodec, closeCodec)
		if err != nil {
			return nil, err
		}
		// A bounded RAM journal feeds interested clients without participating
		// in mutation acknowledgement or replicated commit. Each namespace owns
		// its own incarnation; replacement and overflow cause a full reset.
		ns := runtime.FileSystem.Namespace()
		if _, err := ns.EnableChangeJournal(1024); err != nil {
			return nil, errors.Join(err, runtime.Close())
		}
		var compactor *clusterfs.AsyncCompactor
		if c.rawFirst {
			if runtime.FileSystem.Format().Chunking != "fixed" {
				return nil, errors.Join(errors.New("raw-first requires fixed chunking"), runtime.Close())
			}
			if runtime.Codec == nil || runtime.Codec.Name() == "raw" {
				return nil, errors.Join(errors.New("raw-first requires a non-raw codec"), runtime.Close())
			}
			compactorWorkers := c.rawFirstWorkers
			if compactorWorkers <= 0 {
				compactorWorkers = 2
			}
			compactor, err = clusterfs.NewAsyncCompactor(clusterfs.AsyncCompactorConfig{
				Namespace:  ns,
				Placement:  scopedStore,
				Codec:      runtime.Codec,
				Workers:    compactorWorkers,
				QueueDepth: 64,
				ScanLimit:  4096,
				Gate:       gate,
			})
			if err != nil {
				return nil, errors.Join(err, runtime.Close())
			}
		}
		fileConfig := clusterfs.ServerConfig{NamespaceID: id, FileSystem: runtime.FileSystem, Store: scopedStore, DataKeys: cfg.NodeKeys, Encoder: runtime.Codec.Name(), Gate: gate, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Keys: keys, Authenticate: authenticate, Issue: issuer, IssueBatch: batchIssuer, Authority: authority, Leases: leases, RequireDurableLeases: requireLeases, Compute: compute, Admission: admission, PublishCloseCoalesceWindow: c.publishCloseCoalesceWindow, PublishCloseCoalesceAuto: c.publishCloseCoalesceAuto}
		fileConfig.Compactor = compactor
		fileConfig.ReadMetadataChanges = func(ctx context.Context, after meta.ChangeCursor, limit int) (meta.ChangePage, error) {
			if err := ctx.Err(); err != nil {
				return meta.ChangePage{}, err
			}
			return ns.ReadChanges(after, limit)
		}
		if len(replicas) != 0 && replicas[0].authority != nil {
			scope := replicas[0]
			fileConfig.RequestAdmission = metaServingRequest(scope.servingAdmission)
			fileConfig.DirectCommitAdmission = scope.directCommitAdmission
			fileConfig.AcquireAfterRelease = scope.acquireAfterRelease
			fileConfig.IssueBatchAtGeneration = scope.batchIssuer
			// Bind the immutable weighted engine identity once. Unstarted or
			// follower state does not advertise a batch capability; each real
			// TransactBatch call still enforces leader/readiness/activation.
			if scope.authority.Status().Consensus == string(cm.EngineWeightedRaft) {
				fileConfig.CreateLeaseBatch = func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
					return scope.authority.TransactBatch(ctx, prepare)
				}
				fileConfig.CreateLeaseBatchHinted = func(ctx context.Context, domains []string, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
					return scope.authority.TransactBatchHinted(ctx, domains, prepare)
				}
				fileConfig.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
					if !scope.authority.RelocatableReleaseReady(ctx) {
						return nil, false
					}
					payload, err := writerlease.RelocatableReleasePayload(record)
					if err != nil {
						return nil, false
					}
					return payload, true
				}
				fileConfig.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
					if !scope.authority.RelocatableReleaseBatchReady(ctx) {
						return nil, false
					}
					payload, err := writerlease.RelocatableReleaseBatchPayload(records)
					if err != nil {
						return nil, false
					}
					return payload, true
				}
				fileConfig.EntryGateFold.CreateLeaseAdmission = scope.createLeaseAdmission
				if fileConfig.Store != nil && fileConfig.Store.SupportsPublishBatch() {
					fileConfig.EntryGateFold.PublishCommitClose = true
				}
			}
			fileConfig.MetadataCacheEpoch = scope.metadataCacheEpoch
			if fileConfig.MetadataCacheEpoch == nil {
				fileConfig.MetadataCacheEpoch = func() string {
					state := scope.authority.Status()
					return fmt.Sprintf("%s/%d/%d/%d", state.Incarnation, state.Epoch, state.Term, state.Activation)
				}
			}
		}
		if home, ok := engine.(*replica.HomeEngine); ok {
			fileConfig.MetadataState = func(ctx context.Context) (clusterfs.MetadataState, error) {
				var position meta.MutationPosition
				err := ns.ViewPublished(ctx, func() error {
					var err error
					position, err = home.Position(ctx)
					return err
				})
				return clusterfs.MetadataState{Consistency: option.ConsistencyEventual, HomeEpoch: position.HomeEpoch, MinSeq: position.Sequence}, err
			}
		}
		if accounts != nil {
			fileConfig.AuthorizePrincipal = accounts.Authorize
		}
		if id == "" {
			if accounts != nil {
				fileConfig.BeginPrincipal = accounts.Begin
			}
			fileConfig.Namespaces = children
			fileConfig.Other = func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
				return controlHandler(ctx, p, method, raw)
			}
		}
		files, err := clusterfs.NewServer(fileConfig)
		if err != nil {
			if compactor != nil {
				_ = compactor.Close(context.Background())
			}
			return nil, errors.Join(err, runtime.Close())
		}
		if persist {
			// Cache/codec setup must succeed before publishing a new storage
			// identity into the durable catalog used by coordinated backups.
			if err = ensureConfiguredNamespaces(ctx, engine, cfg); err != nil {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				return nil, errors.Join(err, files.Close(cleanup), runtime.Close())
			}
		}
		services.runtimes = append(services.runtimes, runtime)
		services.byID[id] = runtime
		services.files = append(services.files, files)
		if id == "" {
			services.Files, services.Runtime = files, runtime
		} else {
			children[id] = files
		}
		if cfg.MultiUser {
			name := ""
			for n, namespaceID := range cfg.Namespaces {
				if namespaceID == id {
					name, _ = namespace.CanonicalName(n)
					break
				}
			}
			services.volumeMu.Lock()
			services.Volumes = append(services.Volumes, clusterbackup.Namespace{Name: name, ID: id, VolumeID: runtime.FileSystem.VolumeID(), Format: runtime.FileSystem.Format()})
			services.volumeMu.Unlock()
		}
		return files, nil
	}
	for _, id := range ids {
		if _, err = create(id, false); err != nil {
			return nil, err
		}
	}
	if snapshot, ok := engine.(meta.Snapshotter); ok {
		serial := &sync.Mutex{}
		services.roots = &clusterRoots{services: services, engine: engine, snapshot: snapshot, store: store, serial: serial}
		if len(replicas) > 0 {
			services.roots.authority = replicas[0].authority
		}
		protection, e := newBackupProtectionManager(backupProtectionConfig{Engine: engine, Serial: serial, Namespaces: func() []string {
			volumes := services.SnapshotVolumes()
			ids := make([]string, len(volumes))
			for i, volume := range volumes {
				ids[i] = volume.ID
			}
			return ids
		}, Protect: services.roots.protect})
		if e != nil {
			return nil, e
		}
		services.roots.protection = protection
		protectionHandler := newBackupProtectionHandler(protection, cfg.ClusterID, services.Runtime.FileSystem.VolumeID())
		check := gate
		if check == nil {
			check = func(ctx context.Context) error { return ctx.Err() }
		}
		// GC must never run behind a process-local freeze. Only the replicated
		// Authority can prove that every Meta observed the same publication stop.
		if c.maintenanceGC && !replicatedDeletionFenceAvailable(replicas) {
			return nil, errors.New("online GC requires the replicated deletion fence; this Meta has no Authority scope")
		}
		freeze := func(context.Context, func() error) error {
			return errors.New("online GC requires the replicated deletion fence")
		}
		if replicatedDeletionFenceAvailable(replicas) {
			freeze = freezeWithDeletionFence(replicas[0].authority, c.maintenanceGCGrace, services.Files.Quiesce)
		}
		maintenance := maintenanceConfig{Store: store, Serial: serial, EnableGC: c.maintenanceGC, Report: func(operation string, _ any, err error) {
			if err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "compactfs maintenance %s: %v\n", operation, err)
			}
		}, Limits: clusterstore.MaintenanceOptions{MaxObjects: max(128, c.dataVolumeObjects), MaxBytes: max(64<<20, c.dataVolumeBytes), Check: check, VerifyReceipt: func(receipt clusterdata.Receipt) error {
			keys, ok := cfg.NodeKeys[receipt.NodeID]
			if !ok {
				return errors.New("unknown receipt signer")
			}
			return cluster.VerifyReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature)
		}}, GC: clusterstore.GCOptions{Grace: c.maintenanceGCGrace, Check: check, Freeze: freeze, Roots: func(ctx context.Context) (clusterstore.GCRoots, error) { return services.roots.capture(ctx, true) }, Validate: func(ctx context.Context, generation string) error {
			if err := check(ctx); err != nil {
				return err
			}
			if services.roots.generation() != generation {
				return clusterstore.ErrGCGenerationChanged
			}
			return nil
		}}}
		handler, e := newMaintenanceHandler(maintenance)
		if e != nil {
			return nil, e
		}
		next := controlHandler
		controlHandler = func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == "backup.protect" || method == "backup.protection.reconcile" {
				return protectionHandler(ctx, p, method, raw)
			}
			if method == "authority.maintenance" {
				return handler(ctx, p, method, raw)
			}
			return next(ctx, p, method, raw)
		}
		services.stopMaintenance, e = startClusterMaintenance(ctx, maintenance, c.maintenanceInterval)
		if e != nil {
			return nil, e
		}
	}
	if accounts != nil {
		services.Files.SetNamespaceResolver(func(call context.Context, id string) (*clusterfs.Server, error) {
			services.mu.Lock()
			defer services.mu.Unlock()
			if services.closed {
				return nil, errors.New("namespace services closing")
			}
			if f := children[id]; f != nil {
				return f, nil
			}
			if err := accounts.Refresh(call); err != nil {
				return nil, err
			}
			if services.roots != nil {
				unlock, e := acquireMaintenanceSerial(call, services.roots.serial)
				if e != nil {
					return nil, e
				}
				defer unlock()
			}
			policy, ok := accounts.Policy(id)
			if !ok || policy.Disabled {
				return nil, cluster.Error(cluster.CodePermissionDenied, "namespace unavailable")
			}
			if err := services.reconcileCatalog(call, engine); err != nil {
				return nil, err
			}
			nextBudgets, err := namespaceBudgets(c.storage, accounts.Policies())
			if err != nil {
				return nil, err
			}
			if err = services.applyBudgets(call, nextBudgets, admission, background); err != nil {
				return nil, err
			}
			budgets = nextBudgets
			persisted, e := meta.ReadNamespaces(call, engine)
			if e != nil {
				return nil, e
			}
			persisted[policy.Name] = id
			cfg.Namespaces = persisted
			child, err := create(id, true)
			if err != nil {
				return nil, err
			}
			if err = services.Files.AddNamespace(id, child); err != nil {
				return nil, err
			}
			return child, nil
		})
		accounts.reconcile = func(call context.Context) error {
			services.mu.Lock()
			defer services.mu.Unlock()
			if services.roots != nil {
				unlock, e := acquireMaintenanceSerial(call, services.roots.serial)
				if e != nil {
					return e
				}
				defer unlock()
			}
			if e := services.reconcileCatalog(call, engine); e != nil {
				return e
			}
			next, e := namespaceBudgets(c.storage, accounts.Policies())
			if e != nil {
				return e
			}
			if !sameBudgets(budgets, next) {
				if e = services.applyBudgets(call, next, admission, background); e != nil {
					return e
				}
				budgets = next
			}
			return nil
		}
		life, cancel := context.WithCancel(ctx)
		services.cancel = cancel
		services.done = make(chan struct{})
		go func() {
			defer close(services.done)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-life.Done():
					return
				case <-ticker.C:
					call, stop := context.WithTimeout(life, 5*time.Second)
					if accounts.Refresh(call) == nil {
						_ = accounts.reconcile(call)
						for _, n := range registry.Nodes() {
							_ = accounts.SyncNode(call, n)
						}
					}
					stop()
				}
			}
		}()
	}
	return services, nil
}
