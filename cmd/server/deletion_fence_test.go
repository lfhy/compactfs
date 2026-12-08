package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestDeletionFenceCLIStatusAndExactEnd(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	fence, err := a.BeginDeletionFence(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "freeze-cluster", NodeID: "meta-1",
		Keys:    map[string]cluster.Identity{"ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		Handler: cm.AdminMigrationHandlerWithQuiesce(a, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close(context.Background()) })
	httpServer := httptest.NewServer(http.HandlerFunc(rpc.ServeHTTP))
	t.Cleanup(httpServer.Close)
	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "freeze-cluster", Incarnation: "inc-1",
		MetaNodeID: "meta-1", MetaServer: httpServer.URL, AccessKeyID: "ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0600); err != nil {
		t.Fatal(err)
	}

	status := &deletionFenceCommand{action: "status", config: configPath, timeout: 2 * time.Second}
	var output strings.Builder
	if err := status.run(ctx, &output); err != nil {
		t.Fatalf("status: %v", err)
	}
	var result cm.DeletionFenceAdminResult
	if err := json.Unmarshal([]byte(output.String()), &result); err != nil || result.Fence == nil || *result.Fence != fence {
		t.Fatalf("status output=%q result=%+v err=%v want=%+v", output.String(), result, err, fence)
	}

	wrong := &deletionFenceCommand{action: "end", config: configPath, id: fence.ID, epoch: fence.Epoch + 1, timeout: 2 * time.Second}
	wrongErr := wrong.run(ctx, &output)
	if wrongErr == nil {
		t.Fatal("end with the wrong epoch returned success")
	}
	var rpcErr *cluster.RPCError
	if !errors.As(wrongErr, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("wrong epoch error=%v want conflict", wrongErr)
	}
	if current, active := a.DeletionFenceState(); !active || current != fence {
		t.Fatalf("wrong epoch changed the fence: %+v active=%t", current, active)
	}

	output.Reset()
	exact := &deletionFenceCommand{action: "end", config: configPath, id: fence.ID, epoch: fence.Epoch, timeout: 2 * time.Second}
	if err := exact.run(ctx, &output); err != nil {
		t.Fatalf("exact end: %v", err)
	}
	result = cm.DeletionFenceAdminResult{}
	if err := json.Unmarshal([]byte(output.String()), &result); err != nil || result.Fence != nil {
		t.Fatalf("end output=%q result=%+v err=%v", output.String(), result, err)
	}
	if !strings.Contains(output.String(), `"fence": null`) {
		t.Fatalf("end output does not report a cleared fence: %q", output.String())
	}
	if _, active := a.DeletionFenceState(); active {
		t.Fatal("exact end left the fence active")
	}
}

func TestDeletionFenceCLIParsesStrictIdentity(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	base := []string{"--config=", "--cluster-config", configPath, "--server", "http://127.0.0.1:1"}
	withBase := func(extra ...string) []string {
		return append(append([]string{}, base...), extra...)
	}
	for name, args := range map[string][]string{
		"missing action":      {},
		"unknown action":      {"clear"},
		"end without id":      append([]string{"end"}, withBase("--epoch", "1")...),
		"end without epoch":   append([]string{"end"}, withBase("--id", "0123456789abcdef0123456789abcdef")...),
		"end with zero epoch": append([]string{"end"}, withBase("--id", "0123456789abcdef0123456789abcdef", "--epoch", "0")...),
		"positional":          append([]string{"status"}, withBase("extra")...),
	} {
		t.Run(name, func(t *testing.T) {
			var command Command
			if err := command.Init(append([]string{"deletion-fence"}, args...)...); err == nil {
				t.Fatalf("args %q were accepted", args)
			}
		})
	}
	var command Command
	if err := command.Init(append([]string{"deletion-fence", "end"}, withBase("--id", "0123456789abcdef0123456789abcdef", "--epoch", "7")...)...); err != nil {
		t.Fatal(err)
	}
	if command.deletionFence == nil || command.deletionFence.action != "end" || command.deletionFence.epoch != 7 {
		t.Fatalf("unexpected deletion fence command: %+v", command.deletionFence)
	}
}

func TestDeletionFenceCLIRequiresAdminBeforeDial(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "client.json")
	encoded, _ := json.Marshal(cluster.Config{Version: cluster.ProtocolVersion, Role: "client", ClusterID: "c", Incarnation: "i", MetaNodeID: "meta-1", MetaServer: "http://127.0.0.1:1", AccessKeyID: "ak", SecretAccessKey: "ssssssssssssssssssssssssssssssss"})
	if err := os.WriteFile(configPath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	command := &deletionFenceCommand{action: "status", config: configPath, timeout: time.Second}
	var output strings.Builder
	if err := command.run(t.Context(), &output); err == nil || !strings.Contains(err.Error(), "requires admin credentials") {
		t.Fatalf("non-admin config error=%v", err)
	}
}
