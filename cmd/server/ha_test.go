package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

func promoteFixture(t *testing.T) (*Command, cluster.Config, string) {
	t.Helper()
	roles := initializedCluster(t)
	materializePairedTestConfigs(t, roles, "http://127.0.0.1:7410", "http://127.0.0.1:7412")
	root := t.TempDir()
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	fencer := filepath.Join(root, "fence-owned-test")
	marker := filepath.Join(root, "fence-executed")
	if err := os.WriteFile(fencer, []byte("#!/bin/sh\nprintf fenced > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	c := &Command{}
	if err := c.Init("promote", "-c", toml, "--cluster-config", filepath.Join(roles, "meta-b.json"),
		"--metadata", filepath.Join(root, "namespace.db"), "--cluster-index", filepath.Join(root, "placement.db"),
		"--authority-directory", filepath.Join(root, "authority"), "--cache", "", "--metadata-backup=false",
		"--fence-command", `["`+fencer+`","`+marker+`"]`, "--replacement-config", filepath.Join(roles, "meta-a.json"),
		"--replacement-directory", filepath.Join(root, "replacement"), "--promoted-server", "http://127.0.0.1:7412",
		"--peer", "http://127.0.0.1:7410", "--codec", "raw", "--worker-mode", "local"); err != nil {
		t.Fatal(err)
	}
	cfg, err := cluster.LoadConfig(c.config)
	if err != nil {
		t.Fatal(err)
	}
	a, err := cm.Open(pairedConfig(c, cfg))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(c.storage.MetadataPath(), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	s, err := clusterstore.Open(clusterstore.Config{Path: c.indexPath(), Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return c, cfg, marker
}

func TestPromotePublishesAuthenticatedFreshReplacementAndStaysInactive(t *testing.T) {
	c, cfg, marker := promoteFixture(t)
	if err := c.runPromote(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("external fencer was not executed", err)
	}
	promoted, err := cluster.LoadConfig(c.config)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := cluster.LoadConfig(filepath.Join(c.replacementDirectory, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	if promoted.AuthorityRole != "leader" || replacement.AuthorityRole != "follower" || promoted.AuthEpoch != 2 || replacement.AuthEpoch != 2 || promoted.Incarnation == cfg.Incarnation || promoted.Incarnation != replacement.Incarnation {
		t.Fatal("inconsistent promoted deployment identity")
	}
	if promoted.PeerReplicaID != replacement.ReplicaID || replacement.PeerReplicaID != promoted.ReplicaID || replacement.PeerServer != c.promotedServer || promoted.PeerServer != c.peerServer {
		t.Fatal("replacement peer route or identity mismatch")
	}
	for _, path := range []string{"namespace.db", "placement.db", "authority"} {
		if _, err := os.Stat(filepath.Join(c.replacementDirectory, path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("replacement must replay WAL into fresh native databases: %s %v", path, err)
		}
	}
	a, err := cm.Open(pairedConfig(c, promoted))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if s := a.Status(); s.Active || s.Ready || s.FenceID == "" || s.Epoch != 2 {
		t.Fatal("promotion exposed service without replacement/Data ACK", s)
	}
}

func TestPromoteRejectsUnrecognizedReplacementBeforeFence(t *testing.T) {
	c, cfg, marker := promoteFixture(t)
	replacement, err := cluster.LoadConfig(c.replacementConfig)
	if err != nil {
		t.Fatal(err)
	}
	replacement.ReplicaSecretAccessKey = strings.Repeat("x", 32)
	body, err := clusterruntime.MarshalConfig(replacement)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.replacementConfig, body, 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.runPromote(context.Background(), cfg); err == nil {
		t.Fatal("unknown replica signing key accepted")
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("fencer ran before deployment preflight")
	}
}

func TestPromoteValidatesNativeWatermarkBeforeFence(t *testing.T) {
	c, cfg, marker := promoteFixture(t)
	a, err := cm.Open(pairedConfig(c, cfg))
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(c.storage.MetadataPath(), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	e, err := replica.NewEngine(base, a, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a mismatched native restore: the database has a committed native
	// sequence but the authority journal does not contain that transaction.
	payload, err := meta.PrepareReplication(context.Background(), base, func(tx meta.Tx) error {
		return tx.Put([]byte("test"), []byte("k"), []byte("v"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Apply(context.Background(), 1, payload); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.runPromote(context.Background(), cfg); !errors.Is(err, cm.ErrDiverged) {
		t.Fatalf("unvalidated local state promoted: %v", err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("fencer ran before validating local native state")
	}
}

func TestPromoteResumesPersistedFenceAfterConfigPublicationCrash(t *testing.T) {
	c, cfg, marker := promoteFixture(t)
	oldConfig, err := os.ReadFile(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.runPromote(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	first, err := cluster.LoadConfig(c.config)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate death after the durable WAL decision but before either config's
	// final publication. Retain the fence-bound owner record for safe completion.
	if err := os.WriteFile(c.config, oldConfig, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(c.replacementDirectory, "meta.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	c.fenceCommand = `["/nonexistent-fencer-must-not-run"]`
	if err := c.runPromote(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	resumed, err := cluster.LoadConfig(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.AuthEpoch != first.AuthEpoch || resumed.Incarnation != first.Incarnation {
		t.Fatal("resume started another authority transition")
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("resume executed fencing twice")
	}
	if _, err := cluster.LoadConfig(filepath.Join(c.replacementDirectory, "meta.json")); err != nil {
		t.Fatal("resume did not complete replacement deployment", err)
	}
}

func TestComputeRegistrationRequiresCurrentGateAcknowledgement(t *testing.T) {
	roles := initializedCluster(t)
	cfg, err := cluster.LoadConfig(filepath.Join(roles, "meta-a.json"))
	if err != nil {
		t.Fatal(err)
	}
	nodeCfg, err := cluster.LoadConfig(filepath.Join(roles, "compute-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	gate, err := cluster.OpenPersistentGate(filepath.Join(t.TempDir(), "gate.json"), nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(gate)
	defer httpServer.Close()
	node := cluster.NodeRegistration{NodeID: nodeCfg.NodeID, StorageIncarnation: "compute-disk", Endpoints: []string{httpServer.URL}, Capabilities: []string{"compute"}, AuthorityEpoch: 1, AuthorityIncarnation: cfg.Incarnation}
	raw, _ := json.Marshal(node)
	principal := cluster.Principal{ID: nodeCfg.NodeID, Roles: []string{"node", "compute"}}
	status := cm.Status{Role: cm.Leader, ClusterID: cfg.ClusterID, Epoch: 2, Incarnation: "new-compute-authority"}
	updated, err := alignComputeRegistration(context.Background(), httpServer.Client(), cfg, status, principal, "node.register", raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(updated, &node); err != nil {
		t.Fatal(err)
	}
	if node.AuthorityEpoch != 2 || gate.State().Epoch != 2 || node.AuthorityIncarnation != status.Incarnation {
		t.Fatal("compute lease published before durable epoch acknowledgement")
	}
	principal.ID = "different-node"
	if _, err := alignComputeRegistration(context.Background(), httpServer.Client(), cfg, status, principal, "node.register", raw); err == nil {
		t.Fatal("compute gate accepted another principal")
	}
	principal.ID = nodeCfg.NodeID
	httpServer.Close()
	if _, err := alignComputeRegistration(context.Background(), httpServer.Client(), cfg, status, principal, "node.register", raw); err == nil {
		t.Fatal("offline compute node registered without gate acknowledgement")
	}
}

func TestRaftRegistrationAlignedHeartbeatReusesValidatedBytes(t *testing.T) {
	roles := initializedCluster(t)
	meta, err := cluster.LoadConfig(filepath.Join(roles, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	nodeCfg, err := cluster.LoadConfig(filepath.Join(roles, "data-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var requests int
	endpoint := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests++
	}))
	defer endpoint.Close()
	raw := []byte(` { "authority_incarnation":"` + meta.Incarnation + `", "endpoints":["` + endpoint.URL + `"], "node_id":"data-1", "storage_incarnation":"disk", "authority_epoch":1 } `)
	principal := cluster.Principal{ID: nodeCfg.NodeID, Roles: []string{"node"}}
	status := cm.Status{Role: cm.Leader, ClusterID: meta.ClusterID, Epoch: meta.AuthEpoch, Incarnation: meta.Incarnation}
	got, err := alignRaftNodeRegistration(context.Background(), endpoint.Client(), meta, status, principal, "node.heartbeat", raw)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("aligned heartbeat was re-encoded: got=%q want=%q", got, raw)
	}
	if requests != 0 {
		t.Fatalf("aligned heartbeat attempted an unnecessary gate update: %d requests", requests)
	}

	gate, err := cluster.OpenPersistentGate(filepath.Join(t.TempDir(), "gate.json"), nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	gateServer := httptest.NewServer(gate)
	defer gateServer.Close()
	driftRaw := []byte(`{"node_id":"data-1","storage_incarnation":"disk","endpoints":["` + gateServer.URL + `"],"authority_epoch":0,"authority_incarnation":"old"}`)
	updated, err := alignRaftNodeRegistration(context.Background(), gateServer.Client(), meta, status, principal, "node.heartbeat", driftRaw)
	if err != nil {
		t.Fatal(err)
	}
	var registration cluster.NodeRegistration
	if err := json.Unmarshal(updated, &registration); err != nil {
		t.Fatal(err)
	}
	if registration.AuthorityEpoch != status.Epoch || registration.AuthorityIncarnation != status.Incarnation {
		t.Fatalf("drifted heartbeat did not return current gate: %+v", registration)
	}
	if state := gate.State(); state.Epoch != status.Epoch || state.Incarnation != status.Incarnation {
		t.Fatalf("drifted heartbeat did not install current gate: %+v", state)
	}
}
