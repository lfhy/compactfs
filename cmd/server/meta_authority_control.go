package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// runMetaAuthorityControl is the explicit recovery-only control plane for a
// started rollback whose serving Meta targets have been stopped. It opens the
// exact durable Authority directory, requires a committed migration fence with
// a held operation token, and serves only the authenticated Raft transport,
// migration administration and the read-only status endpoints. It deliberately
// does not open the native metadata database, placement store, Files service,
// writer leases or any serving path.
//
// The fence is a hard gate rather than a hint: a caller cannot use this mode to
// bypass migration admission, because activation is already suppressed by the
// durable fence and every non-control method is refused before Authority Check.
func (c *Command) runMetaAuthorityControl(ctx context.Context, cfg cluster.Config, directory string) (result error) {
	if c == nil {
		return errors.New("Meta Authority control-only mode requires a command")
	}
	if c.action != "meta" {
		return fmt.Errorf("authority-control-only mode requires server meta, got %q", c.action)
	}
	if c.eventual.enabled() {
		return errors.New("authority-control-only mode cannot be combined with eventual metadata replica mode")
	}
	if !clusterruntime.UsesHashicorpConsensus(cfg) {
		return errors.New("authority-control-only mode requires HashiCorp consensus")
	}
	directory, err := normalizeMetaStatePath("authority", directory)
	if err != nil {
		return err
	}
	authorityCfg, err := clusterruntime.AuthorityConfigChecked(cfg, directory)
	if err != nil {
		return err
	}
	// This process opens an exact stopped copy only to observe and complete the
	// durable migration hold. It registers no native domain, so durable
	// namespace history is integrity-verified but never replayed or served.
	authorityCfg.ControlOnly = true
	authority, err := cm.Open(authorityCfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, authority.Close()) }()

	fence, held := authority.MigrationFence()
	if !held {
		return fmt.Errorf("%w: authority-control-only mode requires a durable migration fence", cm.ErrMigrationOperationNotFound)
	}
	operation, err := cm.MigrationOperationForFence(fence)
	if err != nil {
		return fmt.Errorf("authority-control-only durable hold: %w", err)
	}
	if operation.Token == "" || operation.Token != fence.OperationToken {
		return fmt.Errorf("%w: authority-control-only mode requires an exact held operation token", cm.ErrMigrationOperationNotFound)
	}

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
	if _, err := cfg.Authority(); err != nil {
		return err
	}
	_, _, authenticate, authKeys, closeAuth, err := c.metaAuthentication(cfg)
	if err != nil {
		return err
	}
	if closeAuth != nil {
		defer func() { result = errors.Join(result, closeAuth()) }()
	}

	life, cancelLife := context.WithCancel(ctx)
	defer cancelLife()
	// A control-only process has no Files service or serving generation to
	// drain, so the ordinary owner-drain Begin cannot re-enter a local barrier.
	// The durable fence plus exact operation token is the only surviving
	// binding. Begin therefore validates that exact durable hold and returns
	// it; it never synthesizes a new operation, quiesce proof or serving lease.
	// End still falls back to the durable inactive-Authority path in the
	// migration admin handler.
	controlBegin := func(ctx context.Context, migrationID, token string) (cm.MigrationAdminResult, error) {
		if ctx == nil {
			return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "authority-control-only Begin context is nil")
		}
		fence, held := authority.MigrationFence()
		if !held || fence.OperationToken == "" {
			return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "authority-control-only Begin has no durable operation")
		}
		operation, err := cm.MigrationOperationForFence(fence)
		if err != nil {
			return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "authority-control-only Begin cannot read the durable operation")
		}
		if operation.MigrationID != migrationID || operation.Token != token {
			return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeConflict, "authority-control-only Begin differs from the durable operation")
		}
		result := metaMigrationAdminResult(authority, &operation)
		if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
			return cm.MigrationAdminResult{}, cluster.Error(cluster.CodeUnavailable, "authority-control-only Begin cannot validate the durable operation")
		}
		return result, nil
	}
	registry, err := clusterruntime.NewMigrationOwnerDrainRegistry(clusterruntime.MigrationOwnerDrainRegistryConfig{
		Parent: life,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, clusterruntime.ErrMigrationOwnerDrainGenerationNotFound
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, clusterruntime.ErrMigrationOwnerDrainOperationNotFound
		},
	})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, registry.Close()) }()
	// files is deliberately nil: this process publishes no Files generation, so
	// only the exact durable inactive End fallback remains reachable.
	migrationAdmin := newMetaMigrationAdminHandlerWithOwnerDrain(authority, nil, func() *clusterruntime.MigrationOwnerDrainRegistry {
		return registry
	}, nil)
	migrationAdmin = newMetaServingDrainForwarder(cfg, authority.Status, migrationAdmin, servingDrainHoldVerifier(authority))

	other := func(callCtx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method == "authority.raft" {
			return authority.HandleRPC(callCtx, principal, method, raw)
		}
		if method == cm.MethodMigrationOperationBegin {
			admin := false
			for _, role := range principal.Roles {
				if role == "admin" {
					admin = true
					break
				}
			}
			if !admin {
				return nil, cluster.Error(cluster.CodePermissionDenied, "control-only migration operation requires admin role")
			}
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			var request cm.MigrationOperationBeginRequest
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "decode control-only migration operation begin: "+err.Error())
			}
			return controlBegin(callCtx, request.MigrationID, request.Token)
		}
		if isMigrationAdminMethod(method) {
			return migrationAdmin(callCtx, principal, method, raw)
		}
		return nil, cluster.Error(cluster.CodeUnavailable, "Meta Authority control-only mode does not serve "+method)
	}
	if c.auditLog != "" {
		auditLogger, err := openMetaAuditLogger(c.auditLog, cfg.MetaNodeID)
		if err != nil {
			return fmt.Errorf("open Meta Authority control-only admin audit log: %w", err)
		}
		defer func() { result = errors.Join(result, auditLogger.Close()) }()
		other = newMetaAuditHandler(auditLogger, other)
	}
	serverNodeID := cfg.MetaNodeID
	if serverNodeID == "" {
		serverNodeID = cfg.NodeID
	}
	bootstrap, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: cfg.ClusterID, NodeID: serverNodeID, Keys: authKeys, Authenticate: authenticate,
		Handler: other, MaxMessageBytes: 64 << 20,
	})
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, bootstrap.Close(stop))
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/control", bootstrap.ServeHTTP)
	mux.HandleFunc("/replicaz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(authority.Status())
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		status := authority.Status()
		if !status.Ready || status.Pending {
			http.Error(w, "authority control plane is waiting for a ready quorum", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Meta Authority control-only mode does not serve "+r.URL.Path, http.StatusNotFound)
	})

	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	listenerOwned = false
	go func() { done <- server.Serve(listener); cancelLife() }()
	served := false
	var serveErr error
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(stop); err != nil {
			result = errors.Join(result, fmt.Errorf("shutdown Meta Authority control server: %w", err), server.Close())
		}
		if !served {
			serveErr = <-done
		}
		if !errors.Is(serveErr, http.ErrServerClosed) {
			result = errors.Join(result, serveErr)
		}
	}()

	if err := authority.StartHashiCorpRaft(life, func(context.Context, cm.Status) error { return nil }); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "compactfs Meta Authority control-only replica=%s listen=%s group=%s fence=%s operation=%s\n",
		cfg.ReplicaID, endpoint, cfg.Consensus.GroupID, fence.MigrationID, operation.MigrationID)
	select {
	case <-ctx.Done():
	case serveErr = <-done:
		// A failed Serve owns the return path; the deferred Shutdown below
		// cannot read the same channel value twice.
		served = true
	}
	return nil
}
