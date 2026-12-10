package server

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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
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

const (
	backupAddressFirst = 20000
	backupAddressLast  = 29999
)

var backupTestAddresses = struct {
	sync.Mutex
	next int
	used map[string]bool
}{used: map[string]bool{}}

// backupFreeAddress chooses below Linux's ephemeral range. Probing port zero
// and closing it before a child process binds leaves a race with unrelated
// outbound connections; a long serial soak hit that race and then blocked in
// the kernel listen syscall. Claims are released by t.Cleanup after the owned
// service/listener cleanups (LIFO), so a bounded serial -count run can reuse
// the scan range.
func backupFreeAddress(t *testing.T) string {
	t.Helper()
	const span = backupAddressLast - backupAddressFirst + 1
	listenConfig := net.ListenConfig{}
	listenConfig.SetMultipathTCP(false)
	for attempt := 0; attempt < span; attempt++ {
		backupTestAddresses.Lock()
		port := backupAddressFirst + backupTestAddresses.next%span
		backupTestAddresses.next++
		address := fmt.Sprintf("127.0.0.1:%d", port)
		if backupTestAddresses.used[address] {
			backupTestAddresses.Unlock()
			continue
		}
		backupTestAddresses.used[address] = true
		backupTestAddresses.Unlock()

		listener, err := listenConfig.Listen(context.Background(), "tcp", address)
		if err != nil {
			backupTestAddresses.Lock()
			delete(backupTestAddresses.used, address)
			backupTestAddresses.Unlock()
			continue
		}
		_ = listener.Close()
		t.Cleanup(func() {
			backupTestAddresses.Lock()
			delete(backupTestAddresses.used, address)
			backupTestAddresses.Unlock()
		})
		return address
	}
	t.Fatalf("no free owned test address in %d..%d", backupAddressFirst, backupAddressLast)
	return ""
}

var backupProbeClient = &http.Client{
	Timeout: 2 * time.Second,
	Transport: &http.Transport{
		DisableKeepAlives: true,
	},
}

func TestBackupFreeAddressesUseOwnedRange(t *testing.T) {
	seen := make(map[string]bool)
	listenConfig := net.ListenConfig{}
	listenConfig.SetMultipathTCP(false)
	for i := 0; i < 64; i++ {
		address := backupFreeAddress(t)
		if seen[address] {
			t.Fatalf("duplicate claimed address %s", address)
		}
		seen[address] = true
		host, portText, err := net.SplitHostPort(address)
		if err != nil {
			t.Fatalf("split %q: %v", address, err)
		}
		port, err := strconv.Atoi(portText)
		if err != nil || host != "127.0.0.1" || port < backupAddressFirst || port > backupAddressLast {
			t.Fatalf("address %q is outside owned range", address)
		}
		listener, err := listenConfig.Listen(context.Background(), "tcp", address)
		if err != nil {
			t.Fatalf("claimed address %q is not bindable: %v", address, err)
		}
		_ = listener.Close()
	}
}

func backupWaitReady(t *testing.T, endpoint string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		response, err := backupProbeClient.Get(endpoint + "/healthz")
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

func backupMetaCommand(t *testing.T, toml, config, address, directory string) *Command {
	t.Helper()
	c := &Command{}
	if err := c.Init("meta", "-c", toml, "--cluster-config", config, "--listen", address, "--metadata", filepath.Join(directory, "namespace.db"), "--cluster-index", filepath.Join(directory, "placement.db"), "--authority-directory", filepath.Join(directory, "authority"), "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend"); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestPairedMetaOnlineBackupIndependentRestoreAndRestart(t *testing.T) {
	for _, multiUser := range []bool{false, true} {
		t.Run(fmt.Sprintf("multi-user=%t", multiUser), func(t *testing.T) {
			testPairedMetaOnlineBackupIndependentRestoreAndRestart(t, multiUser)
		})
	}
}

func testPairedMetaOnlineBackupIndependentRestoreAndRestart(t *testing.T, multiUser bool) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	aAddress, bAddress := backupFreeAddress(t), backupFreeAddress(t)
	aURL, bURL := "http://"+aAddress, "http://"+bAddress
	initialize := &Command{}
	initArgs := []string{"init", "--directory", credentials, "--compute-nodes", "0", "--meta-server", aURL, "--standby-server", bURL}
	if multiUser {
		initArgs = append(initArgs, "--namespaces", "team-a,team-b", "--namespace-keys", "2")
	}
	if err := initialize.Init(initArgs...); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	materializePairedTestConfigs(t, credentials, aURL, bURL)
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
		c := &Command{config: filepath.Join(credentials, id+".json"), directory: directory, listen: address, heartbeat: 20 * time.Millisecond, capabilities: "storage"}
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
	if multiUser {
		verifyPairedNamespaceFiles(t, aURL, credentials, true)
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
	if multiUser && (infos[0].Manifest.Version != 2 || len(infos[0].Manifest.Header.Namespaces) != 3) {
		t.Fatalf("multi-user checkpoint omitted namespaces: %+v", infos[0].Manifest.Header)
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
	if multiUser {
		verifyPairedNamespaceFiles(t, aURL, credentials, false)
	}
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

// Exercise the same paths/inode numbers through both direct and proxy clients,
// then repeat after both live metadata roots have been lost and restored.
func verifyPairedNamespaceFiles(t *testing.T, endpoint, credentials string, create bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var firstVolume string
	for i, namespace := range []string{"team-a", "team-b"} {
		want := bytes.Repeat([]byte(namespace+" scoped paired payload"), 3500)
		for key := 1; key <= 2; key++ {
			identityPath := filepath.Join(credentials, fmt.Sprintf("client-%s-%d.json", namespace, key))
			route := []string{"direct", "proxy"}[key-1]
			client, err := clusterfs.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{Server: endpoint, CredentialsFile: identityPath, DataRoute: route}))
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 && key == 1 {
				firstVolume = client.VolumeID()
			}
			if i == 1 && client.VolumeID() == firstVolume {
				t.Fatal("namespaces share a volume ID")
			}
			var file core.DataFile
			if create && key == 1 {
				file, err = client.CreateData(ctx, 1, "same-path", 0)
				if err == nil {
					_, err = file.WriteAt(ctx, want, 0)
				}
				if err == nil {
					err = file.Sync(ctx, true)
				}
			} else {
				var entry meta.Entry
				entry, err = client.Lookup(ctx, 1, "same-path")
				if err == nil {
					file, err = client.OpenData(ctx, entry.Inode)
				}
			}
			if err != nil {
				client.Close()
				t.Fatal(err)
			}
			got := make([]byte, len(want))
			n, err := file.ReadAt(ctx, got, 0)
			if err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("namespace %s key%d restored=%t data mismatch: n=%d error=%v", namespace, key, !create, n, err)
			}
			if _, err := client.Lookup(ctx, 1, "backup-restart"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("default namespace exposed to %s: %v", namespace, err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
