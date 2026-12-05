package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// These canonical records bind a real weighted-source/seed fixture, but the
// activation-completion and operator proof digest below are explicit fixtures.
// They do not qualify a live product conversion or external operator proof.
func metaServingMarkerFixture(t *testing.T) (*cm.HashiCorpFirstStartServingGate, func()) {
	t.Helper()
	f := newSeedCLIWeightedFixture(t)
	roots := map[string]string{}
	for _, member := range f.target.Members {
		roots[member.NodeID] = filepath.Join(f.root, "runtime", member.NodeID)
	}
	if err := cm.PrepareHashiCorpAuthorityRootSet(f.source, f.target, roots, filepath.Join(f.root, "root-quarantine")); err != nil {
		t.Fatal(err)
	}
	inventoryPath := filepath.Join(f.root, "serving-seed-inventory.json")
	seedCLI := f.command(t, filepath.Join(f.root, "serving-seed"), inventoryPath, f.membershipPath)
	if err := seedCLI.run(&bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	seed, err := cm.LoadHashiCorpAuthoritySeedInventory(inventoryPath, f.target)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := cm.LoadAuthorityConversionReceipt(f.receiptPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	sidecars := map[string]cm.HashiCorpFirstStartRestore{}
	for id, root := range roots {
		sidecar, err := cm.BuildHashiCorpFirstStartRestore(f.manifest, f.target, receipt, seed, id, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartRestore(cm.HashiCorpFirstStartRestorePath(root), sidecar); err != nil {
			t.Fatal(err)
		}
		sidecars[id] = sidecar
	}
	bundle, err := cm.BuildHashiCorpFirstStartRestoreBundle(f.manifest, f.target, receipt, seed, sidecars, now)
	if err != nil {
		t.Fatal(err)
	}
	rawBundle, err := cm.MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSHA := sha256.Sum256(rawBundle)
	seedSHA, err := cm.HashiCorpAuthoritySeedInventorySHA256(f.target, seed)
	if err != nil {
		t.Fatal(err)
	}
	hold, err := cm.BuildHashiCorpFirstStartActivationHoldWithServing(strings.Repeat("a", 32), f.manifest, f.target, hex.EncodeToString(bundleSHA[:]), seedSHA, now, "meta")
	if err != nil {
		t.Fatal(err)
	}
	for id, root := range roots {
		if err := cm.PublishHashiCorpFirstStartActivationHold(root, hold); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartServingHold(root, id, "meta"); err != nil {
			t.Fatal(err)
		}
	}
	id := f.target.Members[0].NodeID
	root := roots[id]
	gate, err := cm.NewHashiCorpFirstStartServingGate(root, id, "meta")
	if err != nil {
		t.Fatal(err)
	}
	return gate, func() {
		t.Helper()
		if err := cm.PublishHashiCorpFirstStartActivationRelease(root, hold, strings.Repeat("d", 64), now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartActivationComplete(root, 9, now.Add(2*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpFirstStartServingAuthorizationForVerifiedTransition(root, id, "meta", root, strings.Repeat("e", 64), now.Add(3*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMetaServingCanonicalPolicyControlsRPCNodesAndHealth(t *testing.T) {
	policy, authorize := metaServingMarkerFixture(t)
	var handled, fresh, nodeCalls atomic.Int64
	var unavailable atomic.Bool
	originalGate := func(context.Context) error {
		fresh.Add(1)
		if unavailable.Load() {
			return cm.ErrNotReady
		}
		return nil
	}
	admit := metaServingAdmission(policy.Check, originalGate)
	// The RPC handler models the bootstrap dispatch boundary; Files' separate
	// real-wire regression checks the earlier protocol hook and its callbacks.
	handler := metaServingControl(policy.Check, func(ctx context.Context, _ cluster.Principal, _ string, _ json.RawMessage) (any, error) {
		handled.Add(1)
		if err := originalGate(ctx); err != nil {
			return nil, err
		}
		return struct{}{}, nil
	})
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "meta-serving", NodeID: "meta", Keys: map[string]cluster.Identity{
		"operator": {Principal: "operator", SecretAccessKey: maintenanceTestSecret, Roles: []string{"admin"}},
	}, Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	var active atomic.Pointer[metaPublishedFiles]
	active.Store(&metaPublishedFiles{files: &clusterfs.Server{}, gate: admit})
	mux := http.NewServeMux()
	mux.Handle("/v1/control", rpc)
	mux.Handle("/nodes/", metaServingNodes(policy.Check, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { nodeCalls.Add(1); w.WriteHeader(http.StatusNoContent) })))
	mux.HandleFunc("/healthz", metaFilesHealth(&active, func() error { return nil }))
	h := httptest.NewServer(mux)
	t.Cleanup(func() { _ = rpc.Close(context.Background()); h.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := cluster.DialRPC(ctx, h.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "meta-serving", NodeID: "meta", AccessKeyID: "operator", SecretAccessKey: maintenanceTestSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, method := range []string{"writerlease.acquire", "writerlease.fence", cm.MethodSnapshotCreate, cm.MethodRaftWALCompaction, "authority.maintenance", "backup.create", "backup.protect", "authority.revocations.sync", "authority.migration.unknown"} {
		var result any
		err := client.Call(ctx, method, struct{}{}, &result)
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
			t.Fatalf("held %s reached bootstrap handler: %v", method, err)
		}
	}
	status := func(path string, want int) {
		t.Helper()
		r, err := h.Client().Get(h.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Body.Close()
		if r.StatusCode != want {
			t.Fatalf("%s status=%d want=%d", path, r.StatusCode, want)
		}
	}
	for _, path := range []string{"/nodes/data/v1/objects/x", "/nodes/compute/v1/compute", "/healthz"} {
		status(path, http.StatusServiceUnavailable)
	}
	if handled.Load() != 0 || fresh.Load() != 0 || nodeCalls.Load() != 0 {
		t.Fatalf("held policy leaked dispatch: handled=%d fresh=%d nodes=%d", handled.Load(), fresh.Load(), nodeCalls.Load())
	}
	authorize()
	var result any
	if err := client.Call(ctx, "writerlease.acquire", struct{}{}, &result); err != nil || handled.Load() != 1 || fresh.Load() != 1 {
		t.Fatalf("authorized RPC lost original admission: handled=%d fresh=%d err=%v", handled.Load(), fresh.Load(), err)
	}
	status("/nodes/data/v1/objects/x", http.StatusNoContent)
	status("/nodes/compute/v1/compute", http.StatusNoContent)
	status("/healthz", http.StatusOK)
	unavailable.Store(true)
	status("/healthz", http.StatusServiceUnavailable)
	if err := client.Call(ctx, "writerlease.acquire", struct{}{}, &result); err == nil {
		t.Fatal("operator policy substituted for original unavailable quorum")
	}
}

func TestMetaServingControlBypassAndLegacyAdmission(t *testing.T) {
	// The exact bypass table is intentionally closed; similarly prefixed
	// migration and node methods must never reach a handler while held.
	for _, method := range []string{cm.MethodMigrationFence, cm.MethodMigrationClear, cm.MethodMigrationStatus, cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationCaptureInit, cm.MethodMigrationCaptureInitEffects, cm.MethodMigrationCaptureMember, "authority.raft", "node.register", "node.heartbeat"} {
		if !metaServingControlBypass(method) {
			t.Fatalf("missing internal method %s", method)
		}
	}
	for _, method := range []string{"authority.migration.unknown", cm.MethodMigrationCaptureInitEffects + ".unknown", cm.MethodMigrationCaptureMember + ".unknown", "authority.revocations.sync", "writerlease.status", "node.list", "backup.protect"} {
		if metaServingControlBypass(method) {
			t.Fatalf("expanded bypass %s", method)
		}
	}
	// Ordinary roots still pass through both composed gates and never require
	// a migration marker. Authority tests additionally freeze v1 canonical bytes.
	legacy, err := cm.NewHashiCorpFirstStartServingGate(t.TempDir(), "legacy-member", "meta")
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	if err := metaServingAdmission(legacy.Check, func(context.Context) error { calls++; return nil })(t.Context()); err != nil || calls != 1 {
		t.Fatalf("legacy policy changed admission: calls=%d err=%v", calls, err)
	}
}
