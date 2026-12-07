package server

import (
	"bytes"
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

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
)

func TestMetaRaftFullBackupRestoreGenesisAndFreshReplica(t *testing.T) {
	testMetaRaftBackupRestoreGenesisAndFreshReplica(t, false)
}

func TestMetaRaftNamespaceBackupRestoreGenesisPreservesOtherTenant(t *testing.T) {
	testMetaRaftBackupRestoreGenesisAndFreshReplica(t, true)
}

func testMetaRaftBackupRestoreGenesisAndFreshReplica(t *testing.T, namespace bool) {
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	addresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	var specs []string
	for i, address := range addresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initialize := &Command{}
	initArgs := []string{"init", "--directory", roles, "--compute-nodes", "0", "--meta-server", "http://" + addresses[0], "--meta-raft-members", strings.Join(specs, ",")}
	if namespace {
		initArgs = append(initArgs, "--namespaces", "team-a,team-b")
	}
	if err := initialize.Init(initArgs...); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	load := func(path string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	paths := make([]string, 3)
	directories := make([]string, 3)
	nodes := make([]*backupService, 3)
	dataAddresses := make([]string, 0, 3)
	start := func(i int) {
		t.Helper()
		cfg := load(paths[i])
		command := backupMetaCommand(t, toml, paths[i], addresses[i], directories[i])
		command.externalAuth = false
		// The backup fixture uses a 30ms heartbeat. Keep enough lease margin
		// for race/full-suite scheduling so readiness cannot expire between the
		// final leader probe and the first mutation; this test does not exercise
		// lease-expiry failover.
		command.lease = 5 * time.Second
		command.maintenanceInterval = 0
		nodes[i] = startBackupService(t, func(ctx context.Context) error { return (&MetaServer{command: command, Identity: cfg}).Run(ctx) })
	}
	for i := range nodes {
		paths[i] = filepath.Join(roles, fmt.Sprintf("meta-%d.json", i+1))
		directories[i] = filepath.Join(root, fmt.Sprintf("live-%d", i))
		start(i)
	}
	members := make([]clusterstore.Member, 0, 3)
	const leaderStabilityWindow = 50 * time.Millisecond
	for i := 1; i <= 3; i++ {
		path := filepath.Join(roles, fmt.Sprintf("data-%d.json", i))
		cfg := load(path)
		address, directory := backupFreeAddress(t), filepath.Join(root, fmt.Sprintf("data-%d", i))
		command := &Command{config: path, directory: directory, listen: address, heartbeat: 30 * time.Millisecond, capabilities: "storage"}
		startBackupService(t, func(ctx context.Context) error { return command.runData(ctx, cfg) })
		deadline := time.Now().Add(4 * time.Second)
		var identity dataStorageIdentity
		for {
			data, err := os.ReadFile(filepath.Join(directory, "storage-identity.json"))
			if err == nil && json.Unmarshal(data, &identity) == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("Data identity was not persisted")
			}
			time.Sleep(5 * time.Millisecond)
		}
		members = append(members, clusterstore.Member{NodeID: cfg.NodeID, StorageIncarnation: identity.Incarnation, Endpoints: []string{"http://" + address}, Healthy: true})
		dataAddresses = append(dataAddresses, address)
	}
	findLeader := func() int {
		t.Helper()
		httpClient := &http.Client{Timeout: 300 * time.Millisecond}
		defer httpClient.CloseIdleConnections()
		deadline := time.Now().Add(12 * time.Second)
		stableTerm := make(map[int]uint64, len(nodes))
		stableSince := make(map[int]time.Time, len(nodes))
		for time.Now().Before(deadline) {
			// Meta healthz only proves the selected local registry has three
			// members. Confirm each Data lease is live as well, so the first
			// mutation cannot race a registration/lease renewal window.
			dataReady := true
			for _, address := range dataAddresses {
				response, err := httpClient.Get("http://" + address + "/healthz")
				if err != nil {
					dataReady = false
					continue
				}
				status := response.StatusCode
				_ = response.Body.Close()
				if status != http.StatusOK {
					dataReady = false
				}
			}
			if !dataReady {
				for i := range stableTerm {
					stableTerm[i] = 0
					stableSince[i] = time.Time{}
				}
				time.Sleep(30 * time.Millisecond)
				continue
			}
			for i, node := range nodes {
				if node == nil || node.cancel == nil {
					continue
				}
				response, err := httpClient.Get("http://" + addresses[i] + "/replicaz")
				if err == nil {
					var status cm.Status
					err = json.NewDecoder(response.Body).Decode(&status)
					_ = response.Body.Close()
					if err == nil && status.Role == cm.Leader && status.Ready && status.Active && status.VotingReady && status.Term > 0 && status.LeaderID == status.NodeID {
						if stableTerm[i] != status.Term {
							stableTerm[i] = status.Term
							stableSince[i] = time.Now()
							continue
						}
						if time.Since(stableSince[i]) < leaderStabilityWindow {
							continue
						}
						response, err = httpClient.Get("http://" + addresses[i] + "/healthz")
						if err == nil {
							ready := response.StatusCode == http.StatusOK
							_ = response.Body.Close()
							if ready {
								return i
							}
						}
					} else {
						stableTerm[i] = 0
						stableSince[i] = time.Time{}
					}
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatal("restored Meta group failed to activate")
		return -1
	}
	credentials := load(filepath.Join(roles, "client.json"))
	fileIOAttempt := func(ctx context.Context, endpoint string, want []byte, writing, create bool, account *cluster.Config) (result error) {
		identity := credentials
		if account != nil {
			identity = *account
		}
		client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: endpoint, ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey, NamespaceID: identity.NamespaceID, DataRoute: "direct"})
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, client.Close()) }()
		var file core.DataFile
		if create {
			file, err = client.CreateData(ctx, 1, "restored-file", 0)
		} else {
			entry, lookupErr := client.Lookup(ctx, 1, "restored-file")
			if lookupErr != nil {
				return lookupErr
			}
			file, err = client.OpenData(ctx, entry.Inode)
		}
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, file.Close(ctx)) }()
		if writing {
			if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
				return fmt.Errorf("write %d/%d: %v", n, len(want), err)
			}
			if err = file.Sync(ctx, true); err != nil {
				return err
			}
		}
		got := make([]byte, len(want))
		if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
			return fmt.Errorf("restored RF3 payload mismatch %d/%d: %v", n, len(want), err)
		}
		return nil
	}
	fileIO := func(endpoint string, want []byte, writing, create bool, account *cluster.Config) {
		t.Helper()
		ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
		defer stop()
		if err := fileIOAttempt(ctx, endpoint, want, writing, create, account); err != nil {
			t.Fatal(err)
		}
	}
	waitFileRead := func(endpoint string, want []byte, account *cluster.Config) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		var lastErr error
		for {
			attempt, stop := context.WithTimeout(context.Background(), 2*time.Second)
			lastErr = fileIOAttempt(attempt, endpoint, want, false, false, account)
			stop()
			if lastErr == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("RF3 read did not recover after Meta leadership change: %v", lastErr)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	leader := findLeader()
	endpoint := "http://" + addresses[leader]
	fileIO(endpoint, bytes.Repeat([]byte("A"), 100000), true, true, nil)
	fileIO(endpoint, bytes.Repeat([]byte("B"), 100000), true, false, nil)
	var other cluster.Config
	if namespace {
		other = load(filepath.Join(roles, "client-team-b-1.json"))
		fileIO(endpoint, bytes.Repeat([]byte("S"), 100000), true, true, &other)
	}
	archives := filepath.Join(root, "backups")
	backupArgs := []string{"create", "--cluster-config", filepath.Join(roles, "admin.json"), "--server", endpoint, "--backend", archives}
	if namespace {
		backup := &namespaceBackupCommand{}
		if err := backup.Init(backupArgs...); err != nil {
			t.Fatal(err)
		}
		if err := backup.Run(); err != nil {
			t.Fatal("weighted online namespace backup", err)
		}
		fileIO(endpoint, bytes.Repeat([]byte("D"), 100000), true, false, nil)
		fileIO(endpoint, bytes.Repeat([]byte("T"), 100000), true, false, &other)
	} else {
		backup := &clusterBackupCommand{}
		if err := backup.Init(backupArgs...); err != nil {
			t.Fatal(err)
		}
		if err := backup.Run(); err != nil {
			t.Fatal("weighted online coordinated backup", err)
		}
	}
	objects, err := backend.NewLocal(archives)
	if err != nil {
		t.Fatal(err)
	}
	infos, err := (clusterbackup.Store{Backend: objects}).List(context.Background())
	if err != nil || len(infos) != 1 {
		t.Fatal("independent backup manifest", err)
	}
	for _, node := range nodes {
		node.stop(t)
	}
	membersPath := filepath.Join(root, "members.json")
	data, _ := json.Marshal(members)
	if err = os.WriteFile(membersPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	verified, output := filepath.Join(root, "verified-restore"), filepath.Join(root, "recovery.json")
	restoreArgs := []string{"restore", "--backend", archives, "--key", infos[0].Key, "--cluster-config", paths[leader], "--members", membersPath, "--directory", verified, "--output-config", output, "--node-id", "offline-a", "--peer-node-id", "offline-b", "--new-incarnation", "weighted-full-restore", "--new-epoch", "2"}
	baseSequence := infos[0].Manifest.Header.Sequence
	if namespace {
		currentFile, err := os.Open(filepath.Join(directories[leader], "authority", "authority.db"))
		if err != nil {
			t.Fatal(err)
		}
		current, err := cm.InspectRecord(currentFile)
		currentFile.Close()
		if err != nil {
			t.Fatal(err)
		}
		baseSequence = current.Applied
		restore := &namespaceBackupCommand{}
		restoreArgs = append(restoreArgs, "--current-directory", directories[leader])
		if err = restore.Init(restoreArgs...); err != nil {
			t.Fatal(err)
		}
		if err = restore.Run(); err != nil {
			t.Fatal("weighted namespace restore with current orphan placements", err)
		}
	} else {
		restore := &clusterBackupCommand{}
		restoreArgs = append(restoreArgs, "--role", "leader")
		if err = restore.Init(restoreArgs...); err != nil {
			t.Fatal(err)
		}
		if err = restore.Run(); err != nil {
			t.Fatal("weighted full backup restore with orphan pruning", err)
		}
	}
	journal := filepath.Join(verified, "authority", "authority.db")
	image, err := os.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	status, err := cm.InspectRecord(image)
	image.Close()
	if err != nil || status.Applied <= baseSequence {
		t.Fatal("placement orphan cleanup did not append a new durable suffix", status, err)
	}
	newRoles := filepath.Join(root, "recovered-roles")
	rebuild := &Command{}
	if err = rebuild.Init("raft-init", "--cluster-config", output, "--journal", journal, "--out-dir", newRoles); err != nil {
		t.Fatal(err)
	}
	if err = rebuild.Run(); err != nil {
		t.Fatal(err)
	}
	for i := range nodes {
		paths[i] = filepath.Join(newRoles, fmt.Sprintf("meta-%d.json", i+1))
		directories[i] = filepath.Join(root, fmt.Sprintf("restored-%d", i))
		start(i)
	}
	leader = findLeader()
	waitFileRead("http://"+addresses[leader], bytes.Repeat([]byte("B"), 100000), nil)
	if namespace {
		waitFileRead("http://"+addresses[leader], bytes.Repeat([]byte("T"), 100000), &other)
	}
	fileIO("http://"+addresses[leader], bytes.Repeat([]byte("C"), 100000), true, false, nil)
	erased := (leader + 1) % 3
	nodes[erased].stop(t)
	if err = os.RemoveAll(directories[erased]); err != nil {
		t.Fatal(err)
	}
	start(erased)
	httpClient := &http.Client{Timeout: 300 * time.Millisecond}
	defer httpClient.CloseIdleConnections()
	deadline := time.Now().Add(10 * time.Second)
	for {
		response, err := httpClient.Get("http://" + addresses[erased] + "/replicaz")
		var progress cm.Status
		if err == nil {
			err = json.NewDecoder(response.Body).Decode(&progress)
			response.Body.Close()
		}
		if err == nil && progress.VotingReady && progress.Applied > status.Applied {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fresh disk failed to replay restored full backup WAL", progress, err)
		}
		time.Sleep(30 * time.Millisecond)
	}
	nodes[leader].stop(t)
	leader = findLeader()
	waitFileRead("http://"+addresses[leader], bytes.Repeat([]byte("C"), 100000), nil)
	if namespace {
		waitFileRead("http://"+addresses[leader], bytes.Repeat([]byte("T"), 100000), &other)
	}
}
