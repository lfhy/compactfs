//go:build linux

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const metaStartedRollbackRestartEnv = "COMPACTFS_META_STARTED_ROLLBACK_RESTART_END"

// runMetaStartedRollbackRestartAuthorityControl proves the operational claim
// that already replaces the "monolithic" blocker: after the product ELF
// prepared the started rollback, every serving target can stop and then be
// restarted from the same state roots. The durable migration fence keeps the
// restarted runtime inactive, so Files never publishes and no serving RPC is
// reachable, while the Fenced Authority quorum can still finish the exact
// operation hold through the authenticated owner barrier.
//
// This is a same-host real-process rehearsal. It does not quarantine roots,
// cross machines or survive physical power loss, and it does not by itself
// advance the started-rollback checkpoint.
func runMetaStartedRollbackRestartAuthorityControl(t *testing.T, root string, nodes []*metaFirstStartServingProcess, specs []metaFirstStartServingSpec, httpClient *http.Client, ids []string) {
	t.Helper()
	if len(nodes) != len(specs) || len(nodes) == 0 {
		t.Fatalf("started-rollback restart fixture needs matching Meta members: nodes=%d specs=%d", len(nodes), len(specs))
	}
	for _, node := range nodes {
		node.stop(t)
	}
	for i := range specs {
		nodes[i] = startMetaFirstStartServingProcess(t, root, specs[i])
	}
	leader, statuses := waitStartedRollbackRestartedControlLeader(t, httpClient, specs, ids)
	for id, status := range statuses {
		if status.Active || status.Role == cm.Leader && id != ids[leader] {
			t.Fatalf("restarted fenced Meta %s did not stay inactive: %+v", id, status)
		}
	}
	// A fenced Meta publishes no Files service, so the standard Files health
	// probe and node route must refuse while the control port stays reachable.
	advertise := strings.TrimRight(specs[leader].Advertise, "/")
	for _, suffix := range []string{"/healthz", "/nodes/probe"} {
		response, err := httpClient.Get(advertise + suffix)
		if err != nil {
			t.Fatalf("restarted control plane refused the request outright: %s %v", suffix, err)
		}
		_ = response.Body.Close()
		if response.StatusCode < 400 {
			t.Fatalf("restarted fenced Meta served %s with status %d", suffix, response.StatusCode)
		}
	}
	adminPath := filepath.Join(root, "started-rollback-admin.json")
	operationPath := filepath.Join(root, "started-rollback-operation.json")
	adminRPC, err := loadStartedRollbackAdminRPC(adminPath)
	if err != nil {
		t.Fatalf("started-rollback restart admin config: %v", err)
	}
	operation, err := loadStartedRollbackOperation(operationPath)
	if err != nil {
		t.Fatalf("started-rollback restart operation: %v", err)
	}
	endpoint := advertise + "/v1/control"
	authority := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: endpoint, RPC: adminRPC}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	live, err := authority.Status(ctx)
	if err != nil {
		t.Fatalf("restarted control plane status: %v", err)
	}
	if live.Operation == nil || *live.Operation != operation {
		t.Fatalf("restarted control plane lost the held operation: %+v want %+v", live.Operation, operation)
	}
	if live.Status.Active {
		t.Fatalf("restarted fenced Meta reported Active while serving must stay closed: %+v", live.Status)
	}
	// A serving method on the same authenticated control port must fail closed
	// even though the Authority is a live leader.
	servingClient, err := cluster.DialRPC(ctx, endpoint, adminRPC)
	if err != nil {
		t.Fatalf("dial control port for serving refusal: %v", err)
	}
	defer servingClient.Close()
	var refused any
	servingErr := servingClient.Call(ctx, "namespace.get", map[string]string{"namespace": "default"}, &refused)
	if servingErr == nil {
		t.Fatal("restarted fenced Meta answered a serving RPC")
	}
	if !strings.Contains(strings.ToLower(servingErr.Error()), "unavailable") &&
		!strings.Contains(strings.ToLower(servingErr.Error()), "initializing") &&
		!strings.Contains(strings.ToLower(servingErr.Error()), "active") {
		t.Fatalf("serving refusal did not identify the closed gate: %v", servingErr)
	}
	result, err := authority.End(ctx, operation)
	if err != nil {
		t.Fatalf("authenticated End on the restarted fenced control plane: %v", err)
	}
	if result.Operation != nil {
		t.Fatalf("End did not release the exact hold: %+v", result)
	}
	after, err := authority.Status(ctx)
	if err != nil {
		t.Fatalf("post-End status: %v", err)
	}
	if after.Operation != nil || after.Fence == nil || after.Fence.OperationToken != "" {
		t.Fatalf("post-End fence/operation drift: operation=%+v fence=%+v", after.Operation, after.Fence)
	}
	record := map[string]any{
		"scope":            "same-host restarted fenced Meta control plane; no quarantine, no cross-host, no power loss",
		"leader":           ids[leader],
		"endpoint":         endpoint,
		"operation":        operation,
		"status_before":    live.Status,
		"status_after":     after.Status,
		"serving_refusal":  servingErr.Error(),
		"serving_health":   "files healthz and node routes rejected",
		"files_published":  false,
		"restart_endpoint": advertise,
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "started-rollback-restart-control.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("restarted fenced Meta control plane leader=%s term=%d e2e End released token=%s", ids[leader], live.Status.Term, operation.Token)
}

// waitStartedRollbackRestartedControlLeader requires exactly one leader among
// the restarted members and returns each member's raw Authority status. The
// runtime is expected to be inactive because the prepared fence retired the
// serving generation.
func waitStartedRollbackRestartedControlLeader(t *testing.T, httpClient *http.Client, specs []metaFirstStartServingSpec, ids []string) (int, map[string]cm.Status) {
	t.Helper()
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		statuses := make(map[string]cm.Status, len(specs))
		leaders := []int{}
		for i, spec := range specs {
			advertise := strings.TrimRight(spec.Advertise, "/")
			response, err := httpClient.Get(advertise + "/replicaz")
			if err != nil {
				statuses = nil
				break
			}
			var status cm.Status
			decodeErr := json.NewDecoder(response.Body).Decode(&status)
			_ = response.Body.Close()
			if decodeErr != nil || response.StatusCode != http.StatusOK {
				statuses = nil
				break
			}
			statuses[ids[i]] = status
			if status.Role == cm.Leader {
				leaders = append(leaders, i)
			}
		}
		if len(leaders) == 1 && len(statuses) == len(specs) {
			for _, status := range statuses {
				if status.Active {
					t.Fatalf("a restarted member became Active under the prepared fence: %+v", status)
				}
			}
			return leaders[0], statuses
		}
		select {
		case <-t.Context().Done():
			t.Fatal("restarted fenced Meta cluster did not elect exactly one leader before the deadline")
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("restarted fenced Meta cluster did not elect exactly one leader: %v", errors.New("deadline"))
	return 0, nil
}

// waitStartedRollbackControlAppliedCut requires the restarted control-only
// topology to converge on one leader and one fully applied application cut
// before the operator proceeds from quarantine_partial to exact End.
func waitStartedRollbackControlAppliedCut(t *testing.T, httpClient *http.Client,
	specs []metaFirstStartServingSpec, ids []string, leader int,
	initial map[string]cm.Status) error {
	t.Helper()
	if leader < 0 || leader >= len(ids) || len(initial) != len(ids) {
		return errors.New("control applied-cut wait has incomplete leader/status input")
	}
	minimumCut := initial[ids[leader]].Applied
	deadline := time.Now().Add(120 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		statuses := make(map[string]cm.Status, len(specs))
		leaders := make([]int, 0, 1)
		for i, spec := range specs {
			response, err := httpClient.Get(strings.TrimRight(spec.Advertise, "/") + "/replicaz")
			if err != nil {
				lastErr = err
				statuses = nil
				break
			}
			var status cm.Status
			decodeErr := json.NewDecoder(response.Body).Decode(&status)
			_ = response.Body.Close()
			if decodeErr != nil || response.StatusCode != http.StatusOK {
				lastErr = fmt.Errorf("%s status HTTP %d: %w", ids[i], response.StatusCode, decodeErr)
				statuses = nil
				break
			}
			statuses[ids[i]] = status
			if status.Role == cm.Leader {
				leaders = append(leaders, i)
			}
		}
		if len(statuses) == len(specs) && len(leaders) == 1 {
			leaderStatus := statuses[ids[leaders[0]]]
			converged := leaderStatus.Ready && !leaderStatus.Active && !leaderStatus.Pending &&
				leaderStatus.Last == leaderStatus.Committed && leaderStatus.Committed == leaderStatus.Applied &&
				leaderStatus.Applied >= minimumCut
			for _, status := range statuses {
				converged = converged && status.Ready && !status.Active && !status.Pending &&
					status.Term == leaderStatus.Term && status.LeaderID == leaderStatus.NodeID &&
					status.Last == leaderStatus.Last && status.Committed == leaderStatus.Last &&
					status.Applied == leaderStatus.Applied
			}
			if converged {
				return nil
			}
			lastErr = fmt.Errorf("statuses not yet converged at term=%d cut=%d", leaderStatus.Term, leaderStatus.Applied)
		}
		select {
		case <-t.Context().Done():
			return t.Context().Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return fmt.Errorf("control-only applied cut did not converge before deadline: %w", lastErr)
}

func metaStartedRollbackRestartEnabled() bool {
	return os.Getenv(metaStartedRollbackRestartEnv) == "1"
}
