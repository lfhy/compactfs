package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func newHashiCorpTargetStopSupervisorFixture(t *testing.T, request cm.HashiCorpTargetStopRequest) (HashiCorpTargetStopRPC, func()) {
	t.Helper()
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "target-stop-supervisor", NodeID: "target-a", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"operator-ak": {Principal: request.CallerID, SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != cm.MethodHashiCorpTargetStop {
				return nil, errors.New("unexpected method")
			}
			var got cm.HashiCorpTargetStopRequest
			if err := json.Unmarshal(raw, &got); err != nil {
				return nil, err
			}
			return cm.HashiCorpTargetStopAccepted{
				Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted",
				IntentPath: got.IntentPath, IntentSHA256: got.IntentSHA256, MemberID: got.MemberID,
				CallerID: got.CallerID, AcceptedAt: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC).Format(time.RFC3339),
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	cleanup := func() { httpServer.Close(); _ = server.Close(context.Background()) }
	return HashiCorpTargetStopRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{
		ClusterID: "target-stop-supervisor", NodeID: "target-a", AccessKeyID: "operator-ak", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour,
	}}, cleanup
}

func newHashiCorpTargetStopSupervisorRequest(t *testing.T) cm.HashiCorpTargetStopRequest {
	t.Helper()
	request, err := cm.NewHashiCorpTargetStopRequest("/srv/compactfs-xfs/disk4/target-stop-supervisor/intent.json", strings.Repeat("a", 64), "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func newHashiCorpTargetStopSupervisorCompletionDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-target-stop-supervisor-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func newHashiCorpTargetStopSupervisorOwnedTarget(t *testing.T) (string, cm.HashiCorpTargetStopRequest) {
	t.Helper()
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	intentPath := cm.HashiCorpTargetStopIntentPath(dir)
	request, err := cm.NewHashiCorpTargetStopRequest(intentPath, strings.Repeat("a", 64), "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	accepted := cm.HashiCorpTargetStopAcceptedMarker{
		Format: "compactfs-hashicorp-target-stop-accepted-marker", FormatVersion: 1, Phase: "accepted",
		IntentPath: intentPath, IntentSHA256: request.IntentSHA256, MemberID: request.MemberID,
		CallerID: request.CallerID, AcceptedAt: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC).Format(time.RFC3339),
	}
	if err := cm.PublishHashiCorpTargetStopAcceptedMarker(dir, accepted); err != nil {
		t.Fatal(err)
	}
	return dir, request
}

func TestHashiCorpTargetStopSupervisorRecoversFromTargetOwnedStoppedMarker(t *testing.T) {
	targetDir, request := newHashiCorpTargetStopSupervisorOwnedTarget(t)
	if err := cm.PublishHashiCorpTargetStopStoppedMarker(targetDir, request, time.Date(2026, 12, 6, 12, 1, 0, 0, time.UTC), nil); err != nil {
		t.Fatal(err)
	}
	completionDir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	inventoried := false
	supervisor := HashiCorpTargetStopSupervisor{
		Request: request, CompletionDirectory: completionDir, RequireInventory: true,
		InventoryDigests: func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
			inventoried = true
			return cm.HashiCorpTargetStateDigests{InventorySHA256: strings.Repeat("b", 64), StableSHA256: strings.Repeat("c", 64)}, nil
		},
	}
	completion, err := supervisor.Run(context.Background())
	if err != nil || !inventoried || completion.ExitStatus != 0 || completion.TargetStateInventorySHA256 != strings.Repeat("b", 64) || completion.TargetStateStableSHA256 != strings.Repeat("c", 64) {
		t.Fatalf("recovered completion=%+v inventoried=%t err=%v", completion, inventoried, err)
	}
}

func TestHashiCorpTargetStopSupervisorStopRecoversWithoutLifecycleCallbacks(t *testing.T) {
	targetDir, request := newHashiCorpTargetStopSupervisorOwnedTarget(t)
	if err := cm.PublishHashiCorpTargetStopStoppedMarker(targetDir, request, time.Date(2026, 12, 6, 12, 1, 0, 0, time.UTC), nil); err != nil {
		t.Fatal(err)
	}
	supervisor := HashiCorpTargetStopSupervisor{Request: request, CompletionDirectory: newHashiCorpTargetStopSupervisorCompletionDir(t)}
	accepted, exitStatus, err := supervisor.Stop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if accepted.IntentPath != request.IntentPath || accepted.MemberID != request.MemberID || exitStatus != 0 {
		t.Fatalf("recovered accepted=%+v exit=%d", accepted, exitStatus)
	}
}

func TestHashiCorpTargetStopSupervisorStopRequiresTargetOwnedStoppedMarker(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	waited := false
	supervisor := HashiCorpTargetStopSupervisor{
		Client: client, Request: request, CompletionDirectory: newHashiCorpTargetStopSupervisorCompletionDir(t),
		CancelTarget: func(context.Context) error { return nil },
		WaitTarget:   func(context.Context) (int, error) { waited = true; return 0, nil },
	}
	if _, _, err := supervisor.Stop(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) || !waited {
		t.Fatalf("missing target-owned stopped marker err=%v waited=%t", err, waited)
	}
}

func TestHashiCorpTargetStopSupervisorCompleteRejectsLegacyCompletionWithoutStoppedMarker(t *testing.T) {
	targetDir, request := newHashiCorpTargetStopSupervisorOwnedTarget(t)
	acceptedMarker, err := cm.LoadHashiCorpTargetStopAcceptedMarker(cm.HashiCorpTargetStopAcceptedMarkerPath(targetDir))
	if err != nil {
		t.Fatal(err)
	}
	completionDir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	completion, err := cm.BuildHashiCorpTargetStopCompletionFromAccepted(request, acceptedMarker.Accepted(), 0, time.Date(2026, 12, 6, 12, 2, 0, 0, time.UTC), strings.Repeat("b", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(completionDir, completion); err != nil {
		t.Fatal(err)
	}
	supervisor := HashiCorpTargetStopSupervisor{Request: request, CompletionDirectory: completionDir, RequireInventory: true}
	if _, err := supervisor.Complete(context.Background(), acceptedMarker.Accepted(), 0); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("legacy completion without stopped marker err=%v", err)
	}
}

func TestHashiCorpTargetStopSupervisorRejectsAcceptedOnlyAndMalformedStoppedMarker(t *testing.T) {
	targetDir, request := newHashiCorpTargetStopSupervisorOwnedTarget(t)
	completionDir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	noRedial := func(context.Context) error { t.Fatal("redialed accepted-only target"); return nil }
	noWait := func(context.Context) (int, error) { t.Fatal("waited accepted-only target"); return 0, nil }
	supervisor := HashiCorpTargetStopSupervisor{Request: request, CompletionDirectory: completionDir, CancelTarget: noRedial, WaitTarget: noWait}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("accepted-only err=%v", err)
	}
	if err := cm.PublishHashiCorpTargetStopStoppedMarker(targetDir, request, time.Date(2026, 12, 6, 12, 1, 0, 0, time.UTC), nil); err != nil {
		t.Fatal(err)
	}
	valid, err := cm.LoadHashiCorpTargetStopStoppedMarker(cm.HashiCorpTargetStopStoppedMarkerPath(targetDir))
	if err != nil {
		t.Fatal(err)
	}
	valid.AcceptedMarkerSHA256 = strings.Repeat("d", 64)
	raw, err := cm.MarshalHashiCorpTargetStopStoppedMarker(valid)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cm.HashiCorpTargetStopStoppedMarkerPath(targetDir), raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("mismatched stopped marker err=%v", err)
	}
	if err := os.WriteFile(cm.HashiCorpTargetStopStoppedMarkerPath(targetDir), []byte(`{"format":"bad"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("malformed stopped marker err=%v", err)
	}
}

func TestHashiCorpTargetStopSupervisorOrdersCallbacksAndPersistsCompletion(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	var order []string
	supervisor := HashiCorpTargetStopSupervisor{
		Client: client, Request: request, CompletionDirectory: dir,
		RequireInventory: true,
		CancelTarget:     func(context.Context) error { order = append(order, "cancel"); return nil },
		WaitTarget:       func(context.Context) (int, error) { order = append(order, "wait"); return -1, nil },
		InventoryDigests: func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
			order = append(order, "inventory")
			return cm.HashiCorpTargetStateDigests{InventorySHA256: strings.Repeat("b", 64), StableSHA256: strings.Repeat("c", 64)}, nil
		},
		Now: func() time.Time { return time.Date(2026, 12, 6, 12, 1, 2, 0, time.UTC) },
	}
	completion, err := supervisor.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "cancel,wait,inventory" {
		t.Fatalf("callback order=%v", order)
	}
	if completion.ExitStatus != -1 || completion.IntentPath != request.IntentPath || completion.AcceptedAt == "" || completion.TargetStateInventorySHA256 != strings.Repeat("b", 64) || completion.TargetStateStableSHA256 != strings.Repeat("c", 64) {
		t.Fatalf("completion=%+v", completion)
	}
	// The persisted completion is the retry boundary; the target may already
	// be gone, so an idempotent retry must not dial it again.
	cleanup()
	second := supervisor
	second.CancelTarget = func(context.Context) error { t.Fatal("cancel called on idempotent retry"); return nil }
	second.WaitTarget = func(context.Context) (int, error) { t.Fatal("wait called on idempotent retry"); return 0, nil }
	second.InventoryDigests = func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
		t.Fatal("inventory called on idempotent retry")
		return cm.HashiCorpTargetStateDigests{}, nil
	}
	second.RequireInventory = true
	retried, err := second.Run(context.Background())
	if err != nil || retried != completion {
		t.Fatalf("retry completion=%+v err=%v want=%+v", retried, err, completion)
	}
}

func TestHashiCorpTargetStopSupervisorRequiresCanonicalInventoryWhenStrict(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	cancelled, waited := false, false
	supervisor := HashiCorpTargetStopSupervisor{
		Client: client, Request: request, CompletionDirectory: dir, RequireInventory: true,
		CancelTarget: func(context.Context) error { cancelled = true; return nil },
		WaitTarget:   func(context.Context) (int, error) { waited = true; return 0, nil },
	}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) || cancelled || waited {
		t.Fatalf("missing strict inventory callback err=%v cancelled=%t waited=%t", err, cancelled, waited)
	}
	supervisor.InventoryDigests = func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
		return cm.HashiCorpTargetStateDigests{}, nil
	}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) || !cancelled || !waited {
		t.Fatalf("empty strict inventory err=%v cancelled=%t waited=%t", err, cancelled, waited)
	}
	if _, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid strict inventory published completion: %v", err)
	}
}

func TestHashiCorpTargetStopSupervisorRejectsInvalidOrLegacyInventoryOnRetry(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	for name, digests := range map[string]cm.HashiCorpTargetStateDigests{
		"uppercase inventory": {InventorySHA256: strings.Repeat("A", 64), StableSHA256: strings.Repeat("c", 64)},
		"padded inventory":    {InventorySHA256: " " + strings.Repeat("b", 64), StableSHA256: strings.Repeat("c", 64)},
		"missing stable":      {InventorySHA256: strings.Repeat("b", 64)},
		"uppercase stable":    {InventorySHA256: strings.Repeat("b", 64), StableSHA256: strings.Repeat("C", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
			supervisor := HashiCorpTargetStopSupervisor{
				Client: client, Request: request, CompletionDirectory: dir, RequireInventory: true,
				CancelTarget: func(context.Context) error { return nil },
				WaitTarget:   func(context.Context) (int, error) { return 0, nil },
				InventoryDigests: func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
					return digests, nil
				},
			}
			if _, err := supervisor.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("invalid strict inventory was accepted: %v", err)
			}
			if _, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(dir)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid strict inventory published completion: %v", err)
			}
		})
	}

	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	accepted := cm.HashiCorpTargetStopAccepted{
		Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted",
		IntentPath: request.IntentPath, IntentSHA256: request.IntentSHA256, MemberID: request.MemberID,
		CallerID: request.CallerID, AcceptedAt: time.Date(2026, 12, 6, 12, 4, 0, 0, time.UTC).Format(time.RFC3339),
	}
	legacy, err := cm.BuildHashiCorpTargetStopCompletionFromAccepted(request, accepted, 0, time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(dir, legacy); err != nil {
		t.Fatal(err)
	}
	strictRetry := HashiCorpTargetStopSupervisor{
		Client: client, Request: request, CompletionDirectory: dir, RequireInventory: true,
		CancelTarget: func(context.Context) error { t.Fatal("cancel called for legacy completion"); return nil },
		WaitTarget:   func(context.Context) (int, error) { t.Fatal("wait called for legacy completion"); return 0, nil },
	}
	if _, err := strictRetry.Run(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("legacy empty-inventory completion was accepted: %v", err)
	}
}

func TestHashiCorpTargetStopSupervisorAcceptsAlreadyStoppingCancel(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	waited := false
	supervisor := HashiCorpTargetStopSupervisor{Client: client, Request: request, CompletionDirectory: dir,
		CancelTarget: func(context.Context) error { return ErrHashiCorpTargetStopAlreadyStopping },
		WaitTarget:   func(context.Context) (int, error) { waited = true; return 0, nil },
		Now:          func() time.Time { return time.Date(2026, 12, 6, 12, 3, 4, 0, time.UTC) },
	}
	completion, err := supervisor.Run(context.Background())
	if err != nil || !waited || completion.ExitStatus != 0 {
		t.Fatalf("already-stopping cancellation completion=%+v waited=%t err=%v", completion, waited, err)
	}
}

func TestHashiCorpTargetStopSupervisorRejectsNonzeroWaitExitAgainstCleanStoppedMarker(t *testing.T) {
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(dir), strings.Repeat("a", 64), "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "target-stop-supervisor", NodeID: "target-a", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"operator-ak": {Principal: request.CallerID, SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != cm.MethodHashiCorpTargetStop {
				return nil, errors.New("unexpected method")
			}
			var got cm.HashiCorpTargetStopRequest
			if err := json.Unmarshal(raw, &got); err != nil {
				return nil, err
			}
			accepted := cm.HashiCorpTargetStopAcceptedMarker{
				Format: "compactfs-hashicorp-target-stop-accepted-marker", FormatVersion: 1, Phase: "accepted",
				IntentPath: got.IntentPath, IntentSHA256: got.IntentSHA256, MemberID: got.MemberID,
				CallerID: got.CallerID, AcceptedAt: time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC).Format(time.RFC3339),
			}
			if err := cm.PublishHashiCorpTargetStopAcceptedMarker(filepath.Dir(got.IntentPath), accepted); err != nil {
				return nil, err
			}
			return accepted.Accepted(), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() { httpServer.Close(); _ = server.Close(context.Background()) })
	client := HashiCorpTargetStopRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{
		ClusterID: "target-stop-supervisor", NodeID: "target-a", AccessKeyID: "operator-ak", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour,
	}}
	supervisor := HashiCorpTargetStopSupervisor{Client: client, Request: request, CompletionDirectory: dir,
		CancelTarget: func(context.Context) error { return nil },
		WaitTarget: func(context.Context) (int, error) {
			if err := cm.PublishHashiCorpTargetStopStoppedMarker(dir, request, time.Now().UTC(), nil); err != nil {
				return 0, err
			}
			return 7, nil
		},
	}
	if _, _, err := supervisor.Stop(context.Background()); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("nonzero wait exit against clean stopped marker was accepted: %v", err)
	}
	if _, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("nonzero wait exit published a completion: %v", err)
	}
}

func TestHashiCorpTargetStopSupervisorCancellationAndForkFailClosed(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	called := false
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	supervisor := HashiCorpTargetStopSupervisor{Client: client, Request: request, CompletionDirectory: dir,
		CancelTarget: func(context.Context) error { called = true; return nil }, WaitTarget: func(context.Context) (int, error) { called = true; return 0, nil }}
	if _, err := supervisor.Run(ctx); !errors.Is(err, context.Canceled) || called {
		t.Fatalf("pre-canceled run err=%v called=%t", err, called)
	}

	fork, err := cm.BuildHashiCorpTargetStopCompletion(request.IntentSHA256, request.MemberID, 0, time.Date(2026, 12, 6, 12, 2, 0, 0, time.UTC), "", "other-supervisor")
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(dir, fork); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, cm.ErrMigrationFork) {
		t.Fatalf("fork completion err=%v", err)
	}
}

func TestHashiCorpTargetStopSupervisorStopsBeforeWaitAndInventoryErrors(t *testing.T) {
	request := newHashiCorpTargetStopSupervisorRequest(t)
	client, cleanup := newHashiCorpTargetStopSupervisorFixture(t, request)
	t.Cleanup(cleanup)
	dir := newHashiCorpTargetStopSupervisorCompletionDir(t)
	waited, inventoried := false, false
	cancelErr := errors.New("cancel failed")
	supervisor := HashiCorpTargetStopSupervisor{Client: client, Request: request, CompletionDirectory: dir,
		CancelTarget: func(context.Context) error { return cancelErr }, WaitTarget: func(context.Context) (int, error) { waited = true; return 0, nil }, InventoryDigests: func(context.Context) (cm.HashiCorpTargetStateDigests, error) {
			inventoried = true
			return cm.HashiCorpTargetStateDigests{}, nil
		}}
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, cancelErr) || waited || inventoried {
		t.Fatalf("cancel failure err=%v waited=%t inventoried=%t", err, waited, inventoried)
	}

	waitErr := errors.New("wait failed")
	supervisor.CancelTarget = func(context.Context) error { return nil }
	supervisor.WaitTarget = func(context.Context) (int, error) { return 0, waitErr }
	if _, err := supervisor.Run(context.Background()); !errors.Is(err, waitErr) || inventoried {
		t.Fatalf("wait failure err=%v inventoried=%t", err, inventoried)
	}
}
