package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	bolt "go.etcd.io/bbolt"
)

// Incarnation is an opaque, nonempty generation identifier, not a bounded
// operator reason. Exercise Run and the real file RPCs so a ready Raft voter
// that repeatedly rejects its own activation fence cannot pass this test.
func TestMetaRaftLongIncarnationActivation(t *testing.T) {
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	address := backupFreeAddress(t)
	endpoint := "http://" + address
	gwHTTP := httptest.NewUnstartedServer(nil)
	gwURL := "http://" + gwHTTP.Listener.Addr().String()
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", roles, "--compute-nodes", "0", "--data-nodes", "3", "--meta-server", gwURL, "--meta-raft-members", "meta-1@"+endpoint+"@1@100"); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	incarnation := strings.Repeat("generation-", 64) + "exact-suffix"
	if len(incarnation) <= writerlease.MaxReasonBytes {
		t.Fatal("fixture incarnation must exceed the operator reason limit")
	}
	load := func(name string) cluster.Config {
		t.Helper()
		path := filepath.Join(roles, name+".json")
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Incarnation = incarnation
		if err := cfg.Validate(); err != nil {
			t.Fatalf("long incarnation must remain a valid existing configuration: %v", err)
		}
		body, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	cfg := load("meta-1")
	gw, err := clustergateway.New(clustergateway.Config{Advertise: gwURL, ClusterID: cfg.ClusterID, Lease: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	gwHTTP.Config.Handler = gw
	gwHTTP.Start()
	t.Cleanup(func() { _ = gw.Close(); gwHTTP.Close() })
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metaRoot := filepath.Join(root, "meta-1")
	command := backupMetaCommand(t, toml, filepath.Join(roles, "meta-1.json"), address, metaRoot)
	command.gatewayOptions = conf.GatewayOptions{Gateway: gwURL, Explicit: true}
	command.lease = 2 * time.Second
	command.maintenanceInterval = 0
	metaService := startBackupService(t, func(ctx context.Context) error { return (&MetaServer{command: command, Identity: cfg}).Run(ctx) })
	var dataServices []*backupService
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("data-%d", i)
		dataCfg := load(name)
		dataCommand := &Command{config: filepath.Join(roles, name+".json"), directory: filepath.Join(root, name), listen: backupFreeAddress(t), heartbeat: 40 * time.Millisecond, capabilities: "storage", gatewayOptions: conf.GatewayOptions{Gateway: gwURL, Explicit: true}}
		dataServices = append(dataServices, startBackupService(t, func(ctx context.Context) error { return dataCommand.runData(ctx, dataCfg) }))
	}
	httpClient := &http.Client{Timeout: 300 * time.Millisecond}
	defer httpClient.CloseIdleConnections()
	readStatus := func() (cm.Status, error) {
		response, err := httpClient.Get(endpoint + "/replicaz")
		if err != nil {
			return cm.Status{}, err
		}
		defer response.Body.Close()
		var status cm.Status
		err = json.NewDecoder(response.Body).Decode(&status)
		return status, err
	}
	var readyStatus cm.Status
	activeObserved := false
	deadline := time.Now().Add(8 * time.Second)
	for {
		status, err := readStatus()
		if err == nil && status.Active {
			if status.Incarnation != incarnation || status.Epoch != cfg.AuthEpoch || status.ClusterID != cfg.ClusterID {
				t.Fatal("active Authority changed or truncated the exact configured generation")
			}
			if !activeObserved {
				t.Logf("Authority active with exact %d-byte incarnation, term=%d activation=%d", len(incarnation), status.Term, status.Activation)
				activeObserved = true
			}
			response, err := httpClient.Get(endpoint + "/healthz")
			if err == nil {
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK {
					readyStatus = status
					break
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("Meta Files never became ready for a valid %d-byte incarnation (Authority active observed=%t, term=%d activation=%d)", len(incarnation), activeObserved, status.Term, status.Activation)
		}
		time.Sleep(10 * time.Millisecond)
	}
	credentials := load("client")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: endpoint, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, DataRoute: "proxy"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	want := bytes.Repeat([]byte("long incarnation keeps its exact generation\n"), 4000)
	file, err := client.CreateData(ctx, 1, "long-incarnation", 0)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err := client.Lookup(ctx, 1, "long-incarnation")
	if err != nil {
		t.Fatal(err)
	}
	file, err = client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); (err != nil && err != io.EOF) || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("full readback differs: n=%d err=%v", n, err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if status, err := readStatus(); err != nil || status.Incarnation != incarnation || status.Epoch != cfg.AuthEpoch || !status.Active {
		t.Fatalf("post-RPC Authority lost exact generation or activation: err=%v active=%t", err, status.Active)
	}
	metaService.stop(t)
	for _, service := range dataServices {
		service.stop(t)
	}
	// The reason is only bounded audit text. The actual persistent Authority
	// identity must still contain the complete opaque generation on every entry.
	db, err := bolt.Open(filepath.Join(metaRoot, "authority", "authority.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fences := 0
	err = db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("authority-entries-v1"))
		if bucket == nil {
			return fmt.Errorf("Authority journal missing")
		}
		return bucket.ForEach(func(_, raw []byte) error {
			var entry cm.Entry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			if entry.Incarnation != incarnation || entry.Epoch != cfg.AuthEpoch {
				return fmt.Errorf("journal sequence %d lost the exact configured generation", entry.Sequence)
			}
			if entry.Domain != writerlease.Domain {
				return nil
			}
			var event struct {
				Operation string `json:"operation"`
				Reason    string `json:"reason"`
			}
			if err := json.Unmarshal(entry.Payload, &event); err != nil {
				return err
			}
			if event.Operation == "fence" {
				fences++
				wantReason := fmt.Sprintf("Meta activation term=%d activation=%d", readyStatus.Term, readyStatus.Activation)
				if event.Reason != wantReason || len(event.Reason) > writerlease.MaxReasonBytes {
					return fmt.Errorf("activation fence reason = %q, want %q", event.Reason, wantReason)
				}
			}
			return nil
		})
	})
	if err != nil || fences != 1 {
		t.Fatalf("durable activation fence: count=%d err=%v", fences, err)
	}
	t.Logf("real SDK create/backend Sync/full readback verified %d bytes; one durable bounded activation fence; exact generation retained", len(want))
}
