package server

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

func TestClusterBackupCommandRequiresExplicitRecoveryIdentity(t *testing.T) {
	command := &clusterBackupCommand{}
	if err := command.Init("restore"); err == nil {
		t.Fatal("restore accepted no source or recovery identity")
	}
	command = &clusterBackupCommand{}
	if err := command.Init("create", "--backend-type", "memory"); err == nil {
		t.Fatal("online backup accepted an ephemeral destination")
	}
	command = &clusterBackupCommand{}
	if err := command.Init("list", "--backend", t.TempDir(), "--retention", "0"); err == nil {
		t.Fatal("backup list accepted non-positive retention")
	}
}

func TestClusterBackupUsesControlEndpointOnce(t *testing.T) {
	for _, test := range []struct {
		in, want string
	}{{"http://127.0.0.1:7420", "http://127.0.0.1:7420/v1/control"}, {"https://gateway.example/v1/control", "https://gateway.example/v1/control"}} {
		got, err := clusterruntime.ControlEndpoint(test.in)
		if err != nil || got != test.want {
			t.Fatalf("control endpoint %q = %q, %v", test.in, got, err)
		}
	}
}

func TestRecoveryRequiresEveryRecordedDataIdentity(t *testing.T) {
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash([]byte("x")), 1, "raw", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	root := clusterbackup.ObjectRoot{Record: clusterstore.Record{Descriptor: descriptor, Replicas: []clusterstore.Replica{{NodeID: "data-1", StorageIncarnation: "disk-1"}, {NodeID: "data-2", StorageIncarnation: "disk-2"}, {NodeID: "data-3", StorageIncarnation: "disk-3"}}}}
	members := []clusterstore.Member{{NodeID: "data-1", StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:1"}, Healthy: true}, {NodeID: "data-2", StorageIncarnation: "wrong-incarnation", Endpoints: []string{"http://127.0.0.1:2"}, Healthy: true}, {NodeID: "data-3", StorageIncarnation: "disk-3", Endpoints: []string{"http://127.0.0.1:3"}, Healthy: true}}
	if err := backupObjectVerifier(client, members)(context.Background(), root); err == nil || !strings.Contains(err.Error(), "不可发现") {
		t.Fatalf("recovery accepted a missing Data incarnation: %v", err)
	}
}

func TestRecoveryConfigUsesNewAuthorityIdentityAndDataSet(t *testing.T) {
	dir := initializedCluster(t)
	materializePairedTestConfigs(t, dir, "http://127.0.0.1:7410", "http://127.0.0.1:7412")
	source, err := cluster.LoadConfig(filepath.Join(dir, "meta-a.json"))
	if err != nil {
		t.Fatal(err)
	}
	members := []clusterstore.Member{{NodeID: "data-1", StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7411"}, Healthy: true}, {NodeID: "data-2", StorageIncarnation: "disk-2", Endpoints: []string{"http://127.0.0.1:7412"}, Healthy: true}, {NodeID: "data-3", StorageIncarnation: "disk-3", Endpoints: []string{"http://127.0.0.1:7413"}, Healthy: true}}
	got, err := recoveryClusterConfig(source, members, "meta-a", "meta-b", "leader", "restored-incarnation", 9)
	if err != nil {
		t.Fatal(err)
	}
	if got.Incarnation != "restored-incarnation" || got.AuthEpoch != 9 || got.ReplicaID != "meta-a" || got.PeerReplicaID != "meta-b" || got.AuthorityRole != "leader" || strings.Join(got.DataNodeIDs, ",") != "data-1,data-2,data-3" {
		t.Fatalf("recovery identity was not advanced: %+v", got)
	}
	if got.AccessKeyID != "" || len(got.Identities) != len(source.Identities) || len(got.NodeKeys) != len(source.NodeKeys) {
		t.Fatal("recovery config lost authority keys or invented a client identity")
	}
}

type backupCaptureSource struct{ calls atomic.Int32 }

func (s *backupCaptureSource) Capture(context.Context, string) (clusterbackup.Checkpoint, error) {
	s.calls.Add(1)
	return clusterbackup.Checkpoint{}, errors.New("injected capture failure")
}

func TestClusterBackupRPCEnforcesRoleAndIndependentBackend(t *testing.T) {
	source := &backupCaptureSource{}
	handler := newClusterBackupHandler(source, "cluster", strings.Repeat("a", 32))
	payload, _ := json.Marshal(clusterBackupRequest{BackendType: "local", BackendRoot: t.TempDir(), Prefix: "backups", Retention: 2})
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"client"}}, "backup.create", payload); err == nil || !strings.Contains(err.Error(), "admin") {
		t.Fatalf("non-admin backup: %v", err)
	}
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "backup.other", payload); err == nil {
		t.Fatal("unknown backup RPC accepted")
	}
	memory := clusterBackupRequest{BackendType: "memory", Prefix: "backups", Retention: 2}
	payload, _ = json.Marshal(memory)
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "backup.create", payload); err == nil {
		t.Fatal("ephemeral backup destination accepted")
	}
	if source.calls.Load() != 0 {
		t.Fatal("capture ran before destination validation")
	}
	payload, _ = json.Marshal(clusterBackupRequest{BackendType: "local", BackendRoot: t.TempDir(), Prefix: "backups", Retention: 2})
	_, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "backup.create", payload)
	if err == nil || !strings.Contains(err.Error(), "injected capture failure") || source.calls.Load() != 1 {
		t.Fatalf("authorized backup did not reach the coordinated capture: %v", err)
	}
	if _, err := readBackupMembers(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing Data member list accepted")
	}
}
