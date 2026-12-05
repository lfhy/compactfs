package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

type targetStatusShortWriter struct{}

func (targetStatusShortWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

func TestMigrationAuthorityTargetStatusCLIParsesStrictInputs(t *testing.T) {
	command := new(Command)
	if err := command.Init("migration-authority-target-status", "--config=", "--target-manifest", "/tmp/target.json", "--endpoints", "/tmp/endpoints.json", "--admin-config", "/tmp/admin.json", "--authority-service", "meta"); err != nil {
		t.Fatal(err)
	}
	if command.migrationAuthorityTargetStatus == nil || command.migrationAuthorityTargetStatus.authorityService != "meta" {
		t.Fatalf("target-status command was not parsed: %+v", command.migrationAuthorityTargetStatus)
	}
	for _, args := range [][]string{
		{"--config=", "--target-manifest", "/tmp/target.json", "--endpoints", "/tmp/endpoints.json", "--admin-config", "/tmp/admin.json"},
		{"--config=", "--target-manifest", "/tmp/target.json", "--endpoints", "/tmp/endpoints.json", "--admin-config", "/tmp/admin.json", "--authority-service", "data"},
	} {
		if err := new(Command).Init(append([]string{"migration-authority-target-status"}, args...)...); err == nil {
			t.Fatalf("invalid target-status inputs accepted: %v", args)
		}
	}
}

func TestMigrationAuthorityTargetStatusReadsEveryMember(t *testing.T) {
	f := newSeedCLIWeightedFixture(t)
	secret := strings.Repeat("target-status-secret-", 3)
	endpoints := make(map[string]string, len(f.target.Members))
	leader := f.target.Members[0].NodeID
	for _, member := range f.target.Members {
		member := member
		status := authority.Status{Version: authority.Version, ClusterID: f.target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: member.Epoch, Role: authority.Follower, Last: 9, Committed: 9, Applied: 9, Ready: true, Active: true, VotingReady: true, Consensus: string(authority.EngineHashiCorpRaft), Term: 3, LeaderID: leader, DomainApplied: map[string]uint64{"auth": 9}}
		if member.NodeID == leader {
			status.Role = authority.Leader
		}
		rpcServer, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: f.target.ClusterID, NodeID: "meta", Keys: map[string]cluster.Identity{"admin": {Principal: "admin", Roles: []string{"admin"}, SecretAccessKey: secret}}, Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != authority.MethodMigrationStatus || string(raw) != "{}" {
				t.Fatalf("unexpected status request for %s: %s %s", member.NodeID, method, raw)
			}
			return authority.MigrationAdminResult{Status: status}, nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		httpServer := httptest.NewServer(rpcServer)
		endpoints[member.NodeID] = httpServer.URL
		t.Cleanup(func() { _ = rpcServer.Close(context.Background()); httpServer.Close() })
	}
	root := f.root
	endpointPath := filepath.Join(root, "target-status-endpoints.json")
	rawEndpoints, err := json.Marshal(endpoints)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(endpointPath, rawEndpoints, 0600); err != nil {
		t.Fatal(err)
	}
	adminPath := filepath.Join(root, "target-status-admin.json")
	admin := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: f.target.ClusterID, Incarnation: "admin-inc", MetaNodeID: "meta", MetaServer: endpoints[leader], AccessKeyID: "admin", SecretAccessKey: secret}
	rawAdmin, err := json.Marshal(admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(adminPath, rawAdmin, 0600); err != nil {
		t.Fatal(err)
	}
	command := &migrationAuthorityTargetStatusCommand{targetManifest: filepath.Join(root, "target-manifest.json"), endpoints: endpointPath, adminConfig: adminPath, authorityService: "meta", requireActive: true, timeout: 5 * time.Second}
	var output bytes.Buffer
	if err := command.run(&output); err != nil {
		t.Fatalf("target status: %v", err)
	}
	var report migrationAuthorityTargetStatusResult
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &report); err != nil {
		t.Fatal(err)
	}
	if report.Format != hashicorpTargetStatusFormat || report.FormatVersion != hashicorpTargetStatusFormatVersion || report.TargetDigest != f.target.TargetDigest || !report.RequireActive || len(report.Members) != len(f.target.Members) {
		t.Fatalf("unexpected status report: %+v", report)
	}
	canonical, err := json.Marshal(report)
	if err != nil || !bytes.Equal(bytes.TrimSpace(output.Bytes()), canonical) {
		t.Fatalf("status report is not canonical: %s (err=%v)", output.String(), err)
	}
	if bytes.Contains(output.Bytes(), []byte(secret)) {
		t.Fatal("status report exposed admin credentials")
	}
}

func TestMigrationAuthorityTargetStatusRejectsShortOutput(t *testing.T) {
	result := migrationAuthorityTargetStatusResult{Format: hashicorpTargetStatusFormat, FormatVersion: hashicorpTargetStatusFormatVersion, AuthorityService: "meta", TargetMigrationID: strings.Repeat("a", 32), TargetDigest: strings.Repeat("b", 64), Members: []authority.HashiCorpMemberStatusReadback{}}
	if err := writeHashiCorpTargetStatus(targetStatusShortWriter{}, result); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short target-status output was accepted: %v", err)
	}
}
