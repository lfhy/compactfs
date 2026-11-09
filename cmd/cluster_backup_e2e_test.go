package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterbackup"
	"github.com/lfhy/compactfs/fs/clusterfs"
	"github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/fs/clusterstore"
)

type backupService struct {
	cancel context.CancelFunc
	done   chan error
}

func startBackupService(t *testing.T, run func(context.Context) error) *backupService {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &backupService{cancel: cancel, done: make(chan error, 1)}
	go func() { s.done <- run(ctx) }()
	t.Cleanup(func() { s.stop(t) })
	return s
}

func (s *backupService) stop(t *testing.T) {
	t.Helper()
	if s.cancel == nil {
		return
	}
	s.cancel()
	s.cancel = nil
	select {
	case err := <-s.done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("cluster service stop: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Error("cluster service did not release its storage owners")
	}
}

func backupFreeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	return address
}

func backupWaitReady(t *testing.T, endpoint string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		response, err := http.Get(endpoint + "/healthz")
		if err == nil {
			status := response.StatusCode
			_ = response.Body.Close()
			if status == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster did not become ready: %s", endpoint)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func backupMetaCommand(t *testing.T, toml, config, address, directory string) *serverCommand {
	t.Helper()
	c := &serverCommand{}
	if err := c.Init("meta", "-c", toml, "--cluster-config", config, "--listen", address, "--metadata", filepath.Join(directory, "namespace.db"), "--cluster-index", filepath.Join(directory, "placement.db"), "--authority-directory", filepath.Join(directory, "authority"), "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend"); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestPairedMetaOnlineBackupIndependentRestoreAndRestart(t *testing.T) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	aAddress, bAddress := backupFreeAddress(t), backupFreeAddress(t)
	aURL, bURL := "http://"+aAddress, "http://"+bAddress
	initialize := &serverCommand{}
	if err := initialize.Init("init", "--directory", credentials, "--compute-nodes", "0", "--meta-server", aURL, "--standby-server", bURL); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	configs := [2]cluster.Config{}
	configPaths := [2]string{filepath.Join(credentials, "meta-a.json"), filepath.Join(credentials, "meta-b.json")}
	addresses := [2]string{aAddress, bAddress}
	roots := [2]string{filepath.Join(root, "live-a"), filepath.Join(root, "live-b")}
	metaServices := [2]*backupService{}
	for i := 1; i >= 0; i-- {
		cfg, err := cluster.LoadConfig(configPaths[i])
		if err != nil {
			t.Fatal(err)
		}
		configs[i] = cfg
		c := backupMetaCommand(t, toml, configPaths[i], addresses[i], roots[i])
		metaServices[i] = startBackupService(t, func(ctx context.Context) error { return c.runPairedMeta(ctx, cfg) })
	}
	members := make([]clusterstore.Member, 0, 3)
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("data-%d", i)
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, id+".json"))
		if err != nil {
			t.Fatal(err)
		}
		address := backupFreeAddress(t)
		directory := filepath.Join(root, id)
		c := &serverCommand{config: filepath.Join(credentials, id+".json"), directory: directory, listen: address, heartbeat: 20 * time.Millisecond, capabilities: "storage"}
		startBackupService(t, func(ctx context.Context) error { return c.runData(ctx, cfg) })
		deadline := time.Now().Add(3 * time.Second)
		var identity dataStorageIdentity
		for {
			data, err := os.ReadFile(filepath.Join(directory, "storage-identity.json"))
			if err == nil && json.Unmarshal(data, &identity) == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("Data identity was not persisted")
			}
			time.Sleep(time.Millisecond)
		}
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: identity.Incarnation, Endpoints: []string{"http://" + address}, Healthy: true})
	}
	backupWaitReady(t, aURL)
	clientConfig, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *clusterfs.Client {
		t.Helper()
		client, err := clusterfs.Dial(context.Background(), clusterfs.ClientConfig{Server: aURL, ClusterID: clientConfig.ClusterID, NodeID: clientConfig.MetaNodeID, AccessKeyID: clientConfig.AccessKeyID, SecretAccessKey: clientConfig.SecretAccessKey, DataRoute: "direct"})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	client := dial()
	ctx := context.Background()
	file, err := client.CreateData(ctx, 1, "backup-restart", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("paired Meta independent backup payload"), 3000)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	archives := filepath.Join(root, "independent-backups")
	create := &clusterBackupCommand{}
	if err := create.Init("create", "--cluster-config", filepath.Join(credentials, "admin.json"), "--server", aURL, "--backend", archives); err != nil {
		t.Fatal(err)
	}
	if err := create.Run(); err != nil {
		t.Fatalf("online coordinated backup: %v", err)
	}
	objects, err := backend.NewLocal(archives)
	if err != nil {
		t.Fatal(err)
	}
	infos, err := (clusterbackup.Store{Backend: objects}).List(ctx)
	if err != nil || len(infos) != 1 {
		t.Fatalf("independent manifest discovery: count=%d error=%v", len(infos), err)
	}
	metaServices[0].stop(t)
	metaServices[1].stop(t)
	// Both live metadata roots disappear. No online index participates in the
	// independent restore or dependency verification which follows.
	for _, directory := range roots {
		if err := os.Rename(directory, directory+".lost"); err != nil {
			t.Fatal(err)
		}
	}
	membersPath := filepath.Join(root, "members.json")
	data, _ := json.Marshal(members)
	if err := os.WriteFile(membersPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	incarnation, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		directory := filepath.Join(root, fmt.Sprintf("restored-%d", i))
		output := filepath.Join(root, fmt.Sprintf("restored-meta-%d.json", i))
		role := "leader"
		if i == 1 {
			role = "follower"
		}
		restore := &clusterBackupCommand{}
		if err := restore.Init("restore", "--backend", archives, "--key", infos[0].Key, "--cluster-config", configPaths[i], "--members", membersPath, "--directory", directory, "--output-config", output, "--node-id", configs[i].ReplicaID, "--peer-node-id", configs[i].PeerReplicaID, "--role", role, "--new-incarnation", incarnation, "--new-epoch", "2"); err != nil {
			t.Fatal(err)
		}
		if err := restore.Run(); err != nil {
			t.Fatalf("offline restore %s: %v", role, err)
		}
		cfg, err := cluster.LoadConfig(output)
		if err != nil {
			t.Fatal(err)
		}
		configPaths[i], configs[i], roots[i] = output, cfg, directory
	}
	for i := 1; i >= 0; i-- {
		cfg := configs[i]
		c := backupMetaCommand(t, toml, configPaths[i], addresses[i], roots[i])
		metaServices[i] = startBackupService(t, func(ctx context.Context) error { return c.runPairedMeta(ctx, cfg) })
	}
	backupWaitReady(t, aURL)
	client = dial()
	defer client.Close()
	entry, err := client.Lookup(ctx, 1, "backup-restart")
	if err != nil {
		t.Fatal(err)
	}
	file, err = client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	got := make([]byte, len(want))
	if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("restored read: bytes=%d error=%v", len(got), err)
	}
	if _, err := file.WriteAt(ctx, []byte("after-restore"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	statusResponse, err := http.Get(aURL + "/replicaz")
	if err != nil {
		t.Fatal(err)
	}
	defer statusResponse.Body.Close()
	var status clustermeta.Status
	if err := json.NewDecoder(statusResponse.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if !status.Ready || !status.Active || status.Incarnation != incarnation || status.Epoch != 2 || status.Applied <= infos[0].Manifest.Header.Sequence {
		t.Fatalf("restored authority did not safely reactivate: %+v", status)
	}
}
