package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// Exercise the production MetaServer.Run registration, not a second assembly
// that opts in only inside a test. One voter and three real Data services are
// sufficient to distinguish the two Authority transactions saved by the scalar
// placement+namespace final range and prove the final writerlease v3 release is
// carried in that same range instead of a later proposal. This is mechanism
// evidence, not throughput, three-voter quorum, crash recovery, cross-host or
// power-loss qualification.
func TestMetaRaftNativeRangeWiringScalarWholeFileFusedRelease(t *testing.T) {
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
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(roles, name+".json"))
		if err != nil {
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
	readStatus := func() cm.Status {
		t.Helper()
		response, err := httpClient.Get(endpoint + "/replicaz")
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var status cm.Status
		if response.StatusCode != http.StatusOK {
			t.Fatalf("replicaz HTTP status %d", response.StatusCode)
		}
		if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
			t.Fatal(err)
		}
		return status
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		response, err := httpClient.Get(endpoint + "/healthz")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("weighted Meta Files did not become ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	credentials := load("client")
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: endpoint, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, DataRoute: "direct"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if !client.HasWholeFileClose() {
		t.Fatal("production weighted assembly lacks the scalar whole-file lane")
	}
	before := readStatus()
	journal := filepath.Join(metaRoot, "authority", "authority.db")
	beforeTx := nativeRangeWireTxID(t, journal)
	if next := readStatus(); before.Last != next.Last || before.HeadHash != next.HeadHash || before.Term != next.Term || before.Activation != next.Activation || !next.Active || next.Pending || next.Last != next.Applied {
		t.Fatalf("unstable baseline: before=%+v after=%+v", before, next)
	}
	pattern := []byte("native range production wiring!\n")
	want := bytes.Repeat(pattern, (64<<10)/len(pattern)+1)[:64<<10]
	result, err := client.CreateDataWriteClose(ctx, 1, "native-range-scalar", want)
	if err != nil || !result.Closed || result.Path != clusterfs.WholeFileClosePathCombined || result.Outcome != clusterfs.WholeFileCloseDurableClosed || result.File == nil || result.Object == nil {
		t.Fatalf("scalar whole-file result=%+v err=%v", result, err)
	}
	file, err := client.OpenData(ctx, result.File.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); (err != nil && err != io.EOF) || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("backend full readback: n=%d err=%v", n, err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	after := readStatus()
	if after.Term != before.Term || after.Activation != before.Activation || !after.Active {
		t.Fatalf("test crossed an activation: before=%+v after=%+v", before, after)
	}
	// Join all original owners before opening the journal. In particular, count
	// cleanup's actual WAL-only commands instead of racing or ignoring release.
	metaService.stop(t)
	for _, service := range dataServices {
		service.stop(t)
	}
	if t.Failed() {
		t.Fatal("service owners did not close cleanly")
	}
	db, err := bolt.Open(journal, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		var status cm.Status
		if err := json.Unmarshal(tx.Bucket([]byte("authority-state-v1")).Get([]byte("state")), &status); err != nil {
			return err
		}
		if status.Pending || status.Last != status.Committed || status.Applied != status.Last {
			return fmt.Errorf("incomplete stopped journal: %+v", status)
		}
		var native, wal, pairs, createPairs, added uint64
		var domains []string
		previous := before.HeadHash
		previousDomain := ""
		bucket := tx.Bucket([]byte("authority-entries-v1"))
		if bucket == nil {
			return fmt.Errorf("Authority entries missing")
		}
		cursor := bucket.Cursor()
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, before.Last+1)
		for key, raw := cursor.Seek(key); key != nil; key, raw = cursor.Next() {
			var entry cm.Entry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			original := entry
			original.Hash, original.Decision = "", ""
			encoded, err := json.Marshal(original)
			if err != nil {
				return err
			}
			hash := xxh3.Hash128(encoded).Bytes()
			if len(key) != 8 || binary.BigEndian.Uint64(key) != before.Last+added+1 || entry.Sequence != before.Last+added+1 || entry.Previous != previous || entry.Hash != hex.EncodeToString(hash[:]) || entry.Decision != "commit" || entry.Epoch != before.Epoch || entry.Incarnation != before.Incarnation {
				return fmt.Errorf("changed original command at sequence %d", entry.Sequence)
			}
			switch entry.Domain {
			case "placement", "namespace":
				native++
			case writerlease.Domain:
				wal++
			default:
				return fmt.Errorf("unexpected command domain %q", entry.Domain)
			}
			if previousDomain == "placement" && entry.Domain == "namespace" {
				pairs++
			}
			if previousDomain == "namespace" && entry.Domain == writerlease.Domain {
				createPairs++
			}
			added++
			domains = append(domains, entry.Domain)
			previous, previousDomain = entry.Hash, entry.Domain
		}
		if pairs != 1 || createPairs != 2 || native < 4 || wal < 2 || status.Last != before.Last+added || status.HeadHash != previous {
			return fmt.Errorf("unexpected scalar command shape: native=%d WAL-only=%d pairs=%d createPairs=%d added=%d domains=%v status=%+v", native, wal, pairs, createPairs, added, domains, status)
		}
		// The final mixed native range saves two journal transactions while its
		// writerlease suffix is the exact v3 release, so no separate release
		// proposal follows. The create prefix's native namespace + WAL-only
		// acquire saves one more completion Tx.
		wantTx := 2*native + wal - 2 - createPairs
		if gotTx := uint64(tx.ID()) - beforeTx; gotTx != wantTx {
			return fmt.Errorf("production native range not used: Authority Tx delta=%d want=%d (native=%d WAL-only=%d final pairs=%d fused release pairs=%d)", gotTx, wantTx, native, wal, pairs, createPairs)
		}
		t.Logf("production final mixed pair carried v3 release: delta=%d native=%d WAL-only=%d; 64KiB backend readback passed", wantTx, native, wal)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Read the two bbolt meta pages without acquiring another DB owner while the
// real server is live. The baseline is taken only after Files readiness and is
// bracketed by unchanged stable Authority cuts; all later reads are stopped.
func nativeRangeWireTxID(t *testing.T, path string) uint64 {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	first := make([]byte, 80)
	if _, err := file.ReadAt(first, 0); err != nil {
		t.Fatal(err)
	}
	pageSize := binary.NativeEndian.Uint32(first[24:28])
	if pageSize < 1024 || pageSize > 1<<20 || pageSize&(pageSize-1) != 0 {
		t.Fatal("invalid bbolt page size")
	}
	var latest uint64
	for i := uint64(0); i < 2; i++ {
		page := make([]byte, 80)
		if _, err := file.ReadAt(page, int64(i)*int64(pageSize)); err != nil {
			t.Fatal(err)
		}
		hash := fnv.New64a()
		_, _ = hash.Write(page[16:72])
		txid := binary.NativeEndian.Uint64(page[64:72])
		if binary.NativeEndian.Uint64(page[:8]) != i || binary.NativeEndian.Uint16(page[8:10]) != 4 || binary.NativeEndian.Uint32(page[16:20]) != 0xED0CDAED || binary.NativeEndian.Uint32(page[20:24]) != 2 || binary.NativeEndian.Uint32(page[24:28]) != pageSize || hash.Sum64() != binary.NativeEndian.Uint64(page[72:80]) || txid%2 != i {
			t.Fatalf("invalid bbolt meta page %d", i)
		}
		latest = max(latest, txid)
	}
	return latest
}
