//go:build linux

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMetaAuthorityControlOnlyServesExactFencedEnd is the single-process gate
// for the recovery-only control plane. It builds a real HashiCorp Authority,
// commits a fence plus held operation, reopens it through the control-only
// runner, proves that a serving method is refused, and releases the exact hold
// through the authenticated End RPC. It then proves the same mode refuses a
// fence whose operation token has already ended.
func TestMetaAuthorityControlOnlyServesExactFencedEnd(t *testing.T) {
	root := t.TempDir()
	authorityDirectory := filepath.Join(root, "authority")
	cfg := metaAuthorityControlTestConfig(t, root)
	startFenced := func() (cm.MigrationOperation, string) {
		t.Helper()
		authorityCfg, err := clusterruntime.AuthorityConfigChecked(cfg, authorityDirectory)
		if err != nil {
			t.Fatal(err)
		}
		authority, err := cm.Open(authorityCfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := authority.StartHashiCorpRaft(ctx, func(context.Context, cm.Status) error { return nil }); err != nil {
			t.Fatalf("start fenced test Authority: %v", err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for !authority.Status().Active && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !authority.Status().Active {
			t.Fatalf("test Authority did not activate: %+v", authority.Status())
		}
		template := cm.NewMigrationFenceTemplate(strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32),
			cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1})
		token := strings.Repeat("a", 64)
		evidence := json.RawMessage(`{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-a","version":1}`)
		operation, err := authority.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, evidence)
		if err != nil {
			t.Fatalf("fence and hold: %v", err)
		}
		if err := authority.Close(); err != nil {
			t.Fatalf("close fenced test Authority: %v", err)
		}
		return operation, token
	}
	operation, _ := startFenced()

	httpAddress := backupFreeAddress(t)
	auditPath := filepath.Join(root, "control-only-audit.jsonl")
	command := &Command{action: "meta", listen: httpAddress, authorityDirectory: authorityDirectory, auditLog: auditPath}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- command.runMetaAuthorityControl(runCtx, cfg, authorityDirectory)
	}()
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	leaderReady := false
	for time.Now().Before(deadline) {
		response, err := client.Get("http://" + httpAddress + "/replicaz")
		if err == nil {
			var status cm.Status
			decodeErr := json.NewDecoder(response.Body).Decode(&status)
			_ = response.Body.Close()
			if decodeErr == nil && response.StatusCode == http.StatusOK && status.Ready && status.Role == cm.Leader {
				leaderReady = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !leaderReady {
		stop()
		<-done
		t.Fatal("control-only Authority did not become a ready leader")
	}

	adminCfg := cfg
	adminCfg.NodeID = "meta-a"
	adminCfg.AccessKeyID = "admin-ak"
	adminCfg.SecretAccessKey = cfg.Identities["admin-ak"].SecretAccessKey
	rpc, err := cluster.DialRPC(t.Context(), "http://"+httpAddress+"/v1/control", cluster.RPCClientConfig{
		ClusterID: cfg.ClusterID, NodeID: "meta-a", AccessKeyID: adminCfg.AccessKeyID,
		SecretAccessKey: adminCfg.SecretAccessKey, MaxMessageBytes: 64 << 20,
	})
	if err != nil {
		stop()
		<-done
		t.Fatalf("dial control-only admin port: %v", err)
	}
	defer rpc.Close()
	var refused any
	servingErr := rpc.Call(t.Context(), "namespace.get", map[string]string{"namespace": "default"}, &refused)
	if servingErr == nil || !strings.Contains(servingErr.Error(), "control-only") {
		stop()
		<-done
		t.Fatalf("control-only mode did not refuse a serving method: %v", servingErr)
	}
	operationRPC := clusterruntime.MigrationAuthorityOperationRPC{
		Endpoint: "http://" + httpAddress + "/v1/control",
		RPC: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: "meta-a", AccessKeyID: adminCfg.AccessKeyID,
			SecretAccessKey: adminCfg.SecretAccessKey, MaxMessageBytes: 64 << 20},
	}
	live, err := operationRPC.Status(t.Context())
	if err != nil {
		stop()
		<-done
		t.Fatalf("control-only status: %v", err)
	}
	if live.Operation == nil || *live.Operation != operation || live.Status.Active {
		stop()
		<-done
		t.Fatalf("control-only hold drift: %+v", live)
	}
	// A product End first re-enters the owner-drain Begin. Control-only mode
	// has no serving generation to drain, so Begin must return the exact
	// durable operation rather than inventing a local session.
	resumed, err := operationRPC.Begin(t.Context(), operation)
	if err != nil {
		stop()
		<-done
		t.Fatalf("control-only owner-drain Begin: %v", err)
	}
	if resumed.Operation == nil || *resumed.Operation != operation {
		stop()
		<-done
		t.Fatalf("control-only Begin changed the hold: %+v", resumed)
	}
	if _, err := operationRPC.Begin(t.Context(), cm.MigrationOperation{
		MigrationID: operation.MigrationID, Token: strings.Repeat("b", 64),
	}); err == nil {
		stop()
		<-done
		t.Fatal("control-only Begin accepted a foreign token")
	}
	end, err := operationRPC.End(t.Context(), operation)
	if err != nil {
		stop()
		<-done
		t.Fatalf("control-only exact End: %v", err)
	}
	if end.Operation != nil || end.Fence == nil || end.Fence.OperationToken != "" {
		stop()
		<-done
		t.Fatalf("control-only End did not release the hold: %+v", end)
	}
	audited := false
	for _, event := range readMetaAuditEvents(t, auditPath) {
		if event.Method == cm.MethodMigrationOperationEnd && event.Phase == "end" && event.Outcome == "ok" {
			audited = true
		}
	}
	if !audited {
		stop()
		<-done
		t.Fatal("control-only mode did not durably audit the successful migration operation End")
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("control-only runner returned an error: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("control-only runner did not stop")
	}

	// The exact token is gone but the fence itself remains durable. Starting
	// the recovery mode again must fail closed rather than expose a control
	// plane without a held migration.
	err = command.runMetaAuthorityControl(t.Context(), cfg, authorityDirectory)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "hold") {
		t.Fatalf("control-only mode accepted an ended fence: %v", err)
	}
}

func metaAuthorityControlTestConfig(t *testing.T, root string) cluster.Config {
	t.Helper()
	id := "meta-a"
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{id})
	raftAddress := backupFreeAddress(t)
	return cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: "meta-authority-control-test",
		NodeID: id, MetaNodeID: id, ReplicaID: id, Incarnation: "incarnation-a", AuthEpoch: 1,
		Namespaces: map[string]string{"": ""},
		Identities: map[string]cluster.Identity{
			"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
		},
		NodeKeys: map[string]cluster.NodeKeys{
			id: {TokenKey: strings.Repeat("1", 32), SecretKey: strings.Repeat("2", 32), ReceiptKey: strings.Repeat("3", 32)},
		},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-authority-control-group", Generation: 1,
			Members: []cluster.ConsensusMember{{ID: id, Endpoint: "http://" + raftAddress, Weight: 1, Priority: 100}},
			Engine:  "hashicorp-raft",
			Hashicorp: &cluster.HashicorpConsensusConfig{
				GroupID: "meta-authority-control-group", Generation: 1,
				Bind: raftAddress, Advertise: raftAddress,
				Members:          []cluster.HashicorpConsensusMember{{ID: id, Address: raftAddress}},
				CAFile:           tlsFixture.caFile,
				CertificateFile:  tlsFixture.certFiles[0],
				PrivateKeyFile:   tlsFixture.keyFiles[0],
				ServerName:       "127.0.0.1",
				PeerCertificates: map[string]string{id: tlsFixture.pins[id]},
			},
		},
	}
}
