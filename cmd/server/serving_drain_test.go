package server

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

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func newMetaServingDrainCLIService(t *testing.T, a *cm.Authority) (*clusterfs.Server, func() *clusterfs.Server) {
	t.Helper()
	root := t.TempDir()
	storage, err := core.New(core.Config{
		Metadata:  &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt},
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10, Workers: 1, WriteQueue: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.Close() })
	tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: a.Status().ClusterID, Incarnation: "serving-drain-cli-inc",
		Nodes: map[string]cluster.NodeKeys{"meta-1": {
			TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err := clusterfs.NewServer(clusterfs.ServerConfig{
		FileSystem: storage, Authority: tickets, ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID,
		Keys: map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: strings.Repeat("a", 32), Roles: []string{"admin"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, end := context.WithTimeout(context.Background(), 5*time.Second)
		defer end()
		_ = service.Close(stop)
	})
	return service, func() *clusterfs.Server { return service }
}

func TestServingDrainCLIBeginStatusAndExactEndThroughProductRoute(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	service, files := newMetaServingDrainCLIService(t, a)
	_ = service
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(a, files, nil)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID,
		Keys:    map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close(context.Background()) })
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(httpServer.Close)
	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: a.Status().ClusterID, Incarnation: "admin-inc",
		MetaNodeID: a.Status().NodeID, MetaServer: httpServer.URL, AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	var output strings.Builder
	begin := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	if err := begin.run(ctx, &output); err != nil {
		t.Fatalf("begin: %v", err)
	}
	var begun cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &begun); err != nil || begun.Drain == nil ||
		begun.Drain.NodeID != a.Status().NodeID || len(begun.Drain.Evidence) == 0 {
		t.Fatalf("begin output=%q result=%+v err=%v", output.String(), begun, err)
	}
	drain := *begun.Drain
	if len(begun.Drains) != 1 || begun.Drains[0].ID != drain.ID {
		t.Fatalf("begin active set=%+v", begun.Drains)
	}
	generation := metaServiceGeneration{authority: a, expected: a.Status(), servingDrain: a.ServingDrain}
	if err := generation.Gate(ctx); err == nil {
		t.Fatal("product begin did not close generation admission")
	}

	output.Reset()
	status := &servingDrainCommand{action: "status", config: configPath, timeout: 5 * time.Second}
	if err := status.run(ctx, &output); err != nil {
		t.Fatalf("status: %v", err)
	}
	var listed cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &listed); err != nil || len(listed.Drains) != 1 ||
		listed.Drains[0].ID != drain.ID || listed.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("status output=%q result=%+v err=%v", output.String(), listed, err)
	}

	output.Reset()
	repeated := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	repeatErr := repeated.run(ctx, &output)
	var rpcErr *cluster.RPCError
	if !errors.As(repeatErr, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("repeated begin error=%v want conflict", repeatErr)
	}
	if current, ok := a.ServingDrain(drain.NodeID); !ok || current.ID != drain.ID || current.Epoch != drain.Epoch {
		t.Fatalf("repeated begin changed the drain: %+v ok=%t", current, ok)
	}

	output.Reset()
	wrong := &servingDrainCommand{action: "end", config: configPath, nodeID: drain.NodeID, id: drain.ID, epoch: drain.Epoch + 1, timeout: 5 * time.Second}
	wrongErr := wrong.run(ctx, &output)
	if !errors.As(wrongErr, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("wrong epoch error=%v want conflict", wrongErr)
	}

	output.Reset()
	exact := &servingDrainCommand{action: "end", config: configPath, nodeID: drain.NodeID, id: drain.ID, epoch: drain.Epoch, timeout: 5 * time.Second}
	if err := exact.run(ctx, &output); err != nil {
		t.Fatalf("exact end: %v", err)
	}
	var ended cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &ended); err != nil || len(ended.Drains) != 0 {
		t.Fatalf("end output=%q result=%+v err=%v", output.String(), ended, err)
	}
	if err := generation.Gate(ctx); err != nil {
		t.Fatalf("generation after exact product End: %v", err)
	}
}

func TestServingDrainCLIParsesStrictIdentity(t *testing.T) {
	base := []string{"--config=", "--cluster-config", filepath.Join(t.TempDir(), "admin.json"), "--server", "http://127.0.0.1:1"}
	withBase := func(extra ...string) []string {
		return append(append([]string{}, base...), extra...)
	}
	for name, args := range map[string][]string{
		"missing action":      {},
		"unknown action":      {"clear"},
		"end without node":    append([]string{"end"}, withBase("--id", "0123456789abcdef0123456789abcdef", "--epoch", "1")...),
		"end without id":      append([]string{"end"}, withBase("--node-id", "meta-1", "--epoch", "1")...),
		"end without epoch":   append([]string{"end"}, withBase("--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef")...),
		"end with zero epoch": append([]string{"end"}, withBase("--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "0")...),
		"positional":          append([]string{"status"}, withBase("extra")...),
	} {
		t.Run(name, func(t *testing.T) {
			var command Command
			if err := command.Init(append([]string{"drain"}, args...)...); err == nil {
				t.Fatalf("args %q were accepted", args)
			}
		})
	}
	var command Command
	if err := command.Init(append([]string{"drain", "end"}, withBase(
		"--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "7")...)...); err != nil {
		t.Fatal(err)
	}
	if command.servingDrain == nil || command.servingDrain.action != "end" || command.servingDrain.epoch != 7 ||
		command.servingDrain.nodeID != "meta-1" {
		t.Fatalf("unexpected serving drain command: %+v", command.servingDrain)
	}
}

func TestServingDrainCLIRequiresAdminBeforeDial(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "client.json")
	encoded, _ := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "client", ClusterID: "c", Incarnation: "i",
		MetaNodeID: "meta-1", MetaServer: "http://127.0.0.1:1", AccessKeyID: "ak", SecretAccessKey: strings.Repeat("s", 32),
	})
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	command := &servingDrainCommand{action: "status", config: configPath, timeout: time.Second}
	var output strings.Builder
	if err := command.run(t.Context(), &output); err == nil || !strings.Contains(err.Error(), "requires admin credentials") {
		t.Fatalf("non-admin config error=%v", err)
	}
}
