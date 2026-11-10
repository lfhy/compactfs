package clustercli

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterfs"
)

func TestPairedMetaWaitsForEveryConfiguredDataBeforeActivation(t *testing.T) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	aAddress, bAddress := backupFreeAddress(t), backupFreeAddress(t)
	aURL, bURL := "http://"+aAddress, "http://"+bAddress
	initialize := &serverCommand{}
	if err := initialize.Init("init", "--directory", credentials, "--data-nodes", "4", "--compute-nodes", "0", "--meta-server", aURL, "--standby-server", bURL); err != nil {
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
	var leader *backupService
	for i := 1; i >= 0; i-- {
		role := []string{"meta-a", "meta-b"}[i]
		config := filepath.Join(credentials, role+".json")
		cfg, err := cluster.LoadConfig(config)
		if err != nil {
			t.Fatal(err)
		}
		c := backupMetaCommand(t, toml, config, []string{aAddress, bAddress}[i], filepath.Join(root, role))
		service := startBackupService(t, func(ctx context.Context) error { return c.runPairedMeta(ctx, cfg) })
		if i == 0 {
			leader = service
		}
	}
	startData := func(index int) string {
		t.Helper()
		id := fmt.Sprintf("data-%d", index)
		config := filepath.Join(credentials, id+".json")
		cfg, err := cluster.LoadConfig(config)
		if err != nil {
			t.Fatal(err)
		}
		address := backupFreeAddress(t)
		c := &serverCommand{config: config, directory: filepath.Join(root, id), listen: address, heartbeat: 20 * time.Millisecond, capabilities: "storage"}
		startBackupService(t, func(ctx context.Context) error { return c.runData(ctx, cfg) })
		return "http://" + address
	}
	for i := 1; i <= 3; i++ {
		// A healthy Data has received a successful authenticated registration,
		// so the leader now sees an RF3-sized but incomplete configured set.
		backupWaitReady(t, startData(i))
	}
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(250 * time.Millisecond)
	for {
		select {
		case err := <-leader.done:
			leader.cancel()
			leader.cancel = nil // the completed service has already been joined
			t.Fatalf("Meta exited before the fourth configured Data registered: %v", err)
		default:
		}
		response, err := client.Get(aURL + "/healthz")
		if err != nil {
			t.Fatalf("initializing Meta stopped accepting requests: %v", err)
		}
		status := response.StatusCode
		_ = response.Body.Close()
		if status != http.StatusServiceUnavailable {
			t.Fatalf("Meta activated before every Data acknowledged its gate: status=%d", status)
		}
		if time.Now().After(deadline) {
			break
		}
		// Observe multiple registration wait ticks instead of relying only on
		// a single successful health check immediately after the third ACK.
		time.Sleep(10 * time.Millisecond)
	}
	backupWaitReady(t, startData(4))
	backupWaitReady(t, aURL)
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	files, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: aURL, ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey, DataRoute: "direct"})
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	file, err := files.CreateData(ctx, 1, "all-data-ready", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(context.Background())
	want := bytes.Repeat([]byte("RF3 write after all four Data gates acknowledged"), 3000)
	if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
		t.Fatalf("write after delayed fourth node: n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("read after delayed fourth node: n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
	}
}
