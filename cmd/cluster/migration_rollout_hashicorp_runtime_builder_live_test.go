package clusterruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestHashiCorpStartedRollbackRuntimeExecutorRunsAuthenticatedTargetStopBoundary(t *testing.T) {
	t.Setenv("TMPDIR", "/srv/compactfs-xfs/disk4")
	fixture, completionDirectories, intentDirectories := newHashiCorpExecutorFactoryFixture(t)
	manifest, err := cm.LoadHashiCorpTargetManifest(fixture.rollout.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	fence := testOwnerDrainFence()
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: strings.Repeat("d", 64), FenceSHA256: fenceSHA}
	var mu sync.Mutex
	events := make([]string, 0, len(manifest.Members)*3)
	var waitActive atomic.Int32
	var maxWaitActive atomic.Int32
	servers := make(map[string]*httptest.Server, len(manifest.Members))
	targets := make(map[string]HashiCorpStartedRollbackTargetRuntime, len(manifest.Members))
	for _, member := range manifest.Members {
		member := member
		completion, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(completionDirectories[member.NodeID]))
		if err != nil {
			t.Fatal(err)
		}
		request, err := cm.NewHashiCorpTargetStopRequest(completion.IntentPath, completion.StopIntentSHA256, member.NodeID, completion.SupervisorID)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(cm.HashiCorpTargetStopCompletionPath(completionDirectories[member.NodeID])); err != nil {
			t.Fatal(err)
		}
		server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
			ClusterID: manifest.ClusterID, NodeID: member.NodeID, PingInterval: time.Hour,
			Keys: map[string]cluster.Identity{"operator": {Principal: "operator", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}},
			Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
				if method != cm.MethodHashiCorpTargetStop {
					return nil, fmt.Errorf("unexpected target method %q", method)
				}
				var got cm.HashiCorpTargetStopRequest
				if err := json.Unmarshal(raw, &got); err != nil {
					return nil, err
				}
				if got != request {
					return nil, fmt.Errorf("target stop request differs for %s", member.NodeID)
				}
				accepted := cm.HashiCorpTargetStopAccepted{
					Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted",
					IntentPath: got.IntentPath, IntentSHA256: got.IntentSHA256, MemberID: got.MemberID,
					CallerID: got.CallerID, AcceptedAt: time.Date(2026, 12, 7, 9, 10, 11, 0, time.UTC).Format(time.RFC3339),
				}
				marker := cm.HashiCorpTargetStopAcceptedMarker{
					Format: accepted.Format + "-marker", FormatVersion: accepted.FormatVersion, Phase: accepted.Phase,
					IntentPath: accepted.IntentPath, IntentSHA256: accepted.IntentSHA256, MemberID: accepted.MemberID,
					CallerID: accepted.CallerID, AcceptedAt: accepted.AcceptedAt,
				}
				if err := cm.PublishHashiCorpTargetStopAcceptedMarker(filepath.Dir(got.IntentPath), marker); err != nil {
					return nil, err
				}
				mu.Lock()
				events = append(events, "request:"+member.NodeID)
				mu.Unlock()
				return accepted, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("/v1/auth/control", server)
		servers[member.NodeID] = httptest.NewServer(mux)
		t.Cleanup(func() { servers[member.NodeID].Close(); _ = server.Close(context.Background()) })
		targets[member.NodeID] = HashiCorpStartedRollbackTargetRuntime{
			Endpoint: servers[member.NodeID].URL + "/v1/auth/control",
			RPC:      cluster.RPCClientConfig{ClusterID: manifest.ClusterID, NodeID: member.NodeID, AccessKeyID: "operator", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour},
			Request:  request, CompletionDirectory: completionDirectories[member.NodeID],
			CancelTarget: func(context.Context) error {
				mu.Lock()
				events = append(events, "cancel:"+member.NodeID)
				mu.Unlock()
				return nil
			},
			WaitTarget: func(context.Context) (int, error) {
				active := waitActive.Add(1)
				for {
					max := maxWaitActive.Load()
					if active <= max || maxWaitActive.CompareAndSwap(max, active) {
						break
					}
				}
				defer waitActive.Add(-1)
				if err := cm.PublishHashiCorpTargetStopStoppedMarker(filepath.Dir(request.IntentPath), request, time.Date(2026, 12, 7, 9, 10, 12, 0, time.UTC), nil); err != nil {
					return 0, err
				}
				time.Sleep(25 * time.Millisecond)
				mu.Lock()
				events = append(events, "wait:"+member.NodeID)
				mu.Unlock()
				return 0, nil
			},
		}
	}
	executor, err := NewHashiCorpStartedRollbackRuntimeExecutor(HashiCorpStartedRollbackRuntimeConfig{
		Rollout: fixture.rollout, CheckpointPath: fixture.checkpoint,
		Authority: HashiCorpStartedRollbackAuthorityRuntime{Endpoint: "http://127.0.0.1:1/v1/control", RPC: cluster.RPCClientConfig{ClusterID: manifest.ClusterID, AccessKeyID: "admin", SecretAccessKey: strings.Repeat("a", 32)}, Operation: op},
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			return MigrationStartedRollbackProof{}, nil
		},
		QuarantineMember: func(context.Context, MigrationStartedRollbackMemberProof) error { return nil },
		TargetMembers:    targets, TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: fixture.rollout.cfg.HashiCorpTargetStateDirectories,
		TargetIdentity:         "runtime-target", PreStopFrontierSHA256: strings.Repeat("e", 64),
		ParallelStop: true, ParallelComplete: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.TargetCompletions(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(gotEvents) != len(manifest.Members)*3 {
		t.Fatalf("target stop event count=%d want=%d events=%v", len(gotEvents), len(manifest.Members)*3, gotEvents)
	}
	for _, member := range manifest.Members {
		positions := make([]int, 0, 3)
		for index, event := range gotEvents {
			if strings.HasSuffix(event, ":"+member.NodeID) {
				positions = append(positions, index)
			}
		}
		if len(positions) != 3 || !strings.HasPrefix(gotEvents[positions[0]], "request:") || !strings.HasPrefix(gotEvents[positions[1]], "cancel:") || !strings.HasPrefix(gotEvents[positions[2]], "wait:") {
			t.Fatalf("member %s lifecycle order=%v events=%v", member.NodeID, positions, gotEvents)
		}
	}
	if maxWaitActive.Load() < 2 {
		t.Fatalf("target waits did not overlap: max concurrency=%d events=%v", maxWaitActive.Load(), gotEvents)
	}
	for _, member := range manifest.Members {
		completion, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(completionDirectories[member.NodeID]))
		if err != nil || completion.TargetStateInventorySHA256 == "" {
			t.Fatalf("member %s completion=%+v err=%v", member.NodeID, completion, err)
		}
		if _, err := cm.LoadHashiCorpTargetStopStoppedMarker(cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectories[member.NodeID])); err != nil {
			t.Fatalf("member %s stopped marker: %v", member.NodeID, err)
		}
	}
}
