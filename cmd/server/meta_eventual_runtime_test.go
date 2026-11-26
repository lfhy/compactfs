package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/replica"
)

func TestEventualMetaRuntimeOfflinePeerCatchupAndRestart(t *testing.T) {
	for _, engine := range []string{meta.EngineNative, meta.EngineBolt} {
		t.Run(engine, func(t *testing.T) { testEventualMetaRuntime(t, engine) })
	}
}

func testEventualMetaRuntime(t *testing.T, engine string) {
	serviceConfigHome(t)
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	// Bind the retained replica first so Home cannot preselect its port.
	replicaListener := newMetadataReplicaRetainedListener(t)
	homeAddress := backupFreeAddress(t)
	replicaAddress := replicaListener.parent.Addr().String()
	homeURL, replicaURL := "http://"+homeAddress, "http://"+replicaAddress
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", roles, "--data-nodes", "3", "--compute-nodes", "0", "--meta-server", homeURL); err != nil {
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
	cfg, credentials := load("meta"), load("client")
	if cfg.Consensus == nil {
		t.Fatal("fixture did not retain the default strict/Raft role configuration")
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	metaCommand := func(address, directory string, extra ...string) *Command {
		t.Helper()
		args := []string{"meta", "-c", toml, "--cluster-config", filepath.Join(roles, "meta.json"), "--listen", address, "--metadata", filepath.Join(directory, "namespace.db"), "--metadata-engine", engine, "--cluster-index", filepath.Join(directory, "placement.db"), "--cache=", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval=0", "--meta-consistency=eventual", "--replica-retry=20ms", "--replica-timeout=2s"}
		command := &Command{}
		if err := command.Init(append(args, extra...)...); err != nil {
			t.Fatal(err)
		}
		return command
	}
	homeCommand := metaCommand(homeAddress, filepath.Join(root, "home"), "--replica-peers=copy@"+replicaURL)
	replicaCommand := metaCommand(replicaAddress, filepath.Join(root, "replica"), "--replica-only", "--replica-id=copy")
	// Keep the parent bound while offline; each actual Run owns a duplicate.
	// The parent never Accepts or ACKs and may only queue TCP connections.
	replicaCommand.metadataReplicaListen = replicaListener.listen
	homeConfig, err := homeCommand.eventual.HomeConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	homeService := startBackupService(t, func(ctx context.Context) error { return homeCommand.runMeta(ctx, cfg) })
	httpClient := &http.Client{Timeout: time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	dataServices := make([]*backupService, 0, 3)
	dataRoots := make(map[string]string)
	startData := func(i int) {
		t.Helper()
		name := fmt.Sprintf("data-%d", i)
		command := &Command{}
		address, directory := backupFreeAddress(t), filepath.Join(root, name)
		if err := command.Init("data", "-c", toml, "--cluster-config", filepath.Join(roles, name+".json"), "--listen", address, "--directory", directory, "--heartbeat=50ms"); err != nil {
			t.Fatal(err)
		}
		identity := load(name)
		dataServices = append(dataServices, startBackupService(t, func(ctx context.Context) error { return command.runData(ctx, identity) }))
		dataRoots[name] = directory
		eventualMetaRuntimeWaitHTTP(t, httpClient, "http://"+address+"/healthz", http.StatusOK)
	}
	startData(1)
	startData(2)
	// Eventual metadata does not relax placement's three-Data admission gate.
	eventualMetaRuntimeWaitHTTP(t, httpClient, homeURL+"/healthz", http.StatusServiceUnavailable)
	startData(3)
	// Stop Home while Data is still available, including on an assertion failure.
	t.Cleanup(func() { homeService.stop(t) })
	eventualMetaRuntimeWaitHTTP(t, httpClient, homeURL+"/healthz", http.StatusOK)
	dial := func(policy option.ConsistencyConfig) (*clusterfs.Client, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: homeURL, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, Consistency: policy, DataRoute: "proxy"})
	}
	if client, err := dial(option.ConsistencyConfig{}); !errors.Is(err, syscall.ESTALE) {
		if client != nil {
			_ = client.Close()
		}
		t.Fatalf("strict client accepted the eventual Home: %v", err)
	}
	client, err := dial(option.ConsistencyConfig{Mode: option.ConsistencyEventual})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if fence := client.HomeWriter(); fence.Epoch != homeConfig.HomeEpoch || fence.MinSeq == 0 {
		t.Fatalf("eventual handshake omitted the published Home fence: %+v", fence)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	directory, err := client.Create(ctx, 1, "work", meta.KindDirectory, 0o750, 17, 23)
	if err != nil {
		t.Fatal(err)
	}
	kept, err := client.Create(ctx, 1, "before", meta.KindFile, 0o640, 31, 37)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RenameEntry(ctx, 1, "before", directory.Inode, "kept"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Create(ctx, directory.Inode, "removed", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := client.Unlink(ctx, directory.Inode, "removed", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 96<<10)
	for i := range payload {
		payload[i] = byte(i*37 + i/(64<<10))
	}
	file, err := client.CreateData(ctx, 1, "payload", 0)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		_ = file.Close(ctx)
		t.Fatalf("RF3 write with offline metadata replica: n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		_ = file.Close(ctx)
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	status := eventualMetaRuntimeStatus(t, httpClient, homeURL)
	if len(status.Peers) != 1 || status.Peers[0].Ack != 0 || status.Outbox.Bytes == 0 || status.Outbox.Head != status.LocalSeq {
		t.Fatalf("offline writes did not remain locally committed in the outbox: %+v", status)
	}
	publishedFence := func(parent uint64, name string, inode uint64) option.HomeWriter {
		t.Helper()
		status := eventualMetaRuntimeStatus(t, httpClient, homeURL)
		fresh, err := dial(option.ConsistencyConfig{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch, MinSeq: status.LocalSeq})
		if err != nil {
			t.Fatal(err)
		}
		defer fresh.Close()
		fence := fresh.HomeWriter()
		if fence.Epoch != homeConfig.HomeEpoch || fence.MinSeq != status.LocalSeq {
			t.Fatalf("handshake does not match the published metadata position: %+v %+v", fence, status)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if entry, err := fresh.Lookup(ctx, parent, name); err != nil || entry.Inode != inode {
			t.Fatalf("handshake cursor advertised a missing RAM publication: %+v %v", entry, err)
		}
		return fence
	}
	fence := publishedFence(directory.Inode, "kept", kept.Inode)
	for _, policy := range []option.ConsistencyConfig{
		{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch + "/other"},
		{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch, MinSeq: fence.MinSeq + 1},
	} {
		if stale, err := dial(policy); !errors.Is(err, syscall.ESTALE) {
			if stale != nil {
				_ = stale.Close()
			}
			t.Fatalf("incompatible eventual fence accepted: %+v %v", policy, err)
		}
	}
	startReplica := func() *backupService {
		t.Helper()
		service := startBackupService(t, (&MetadataReplicaServer{command: replicaCommand, Identity: cfg}).Run)
		eventualMetaRuntimeWaitHTTP(t, httpClient, replicaURL+"/healthz", http.StatusOK)
		return service
	}
	catchUp := func(sequence uint64) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			status = eventualMetaRuntimeStatus(t, httpClient, homeURL)
			if status.Peers[0].Ack >= sequence && status.Outbox.TrimmedThrough >= sequence {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("background replication did not catch up to %d: %+v", sequence, status)
			}
			time.Sleep(10 * time.Millisecond)
		}
		rpcConfig, err := homeCommand.eventual.RPCConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rpcConfig.MaxMessageBytes = replica.EventualRPCMessageBytes
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		rpc, err := cluster.DialRPC(ctx, replicaURL+"/v1/control", rpcConfig)
		if err != nil {
			t.Fatal(err)
		}
		defer rpc.Close()
		var actual replica.EventualStatus
		stream := replica.EventualHome{Domain: homeConfig.Domain, HomeIncarnation: homeConfig.HomeIncarnation, HomeEpoch: homeConfig.HomeEpoch}
		if err := rpc.Call(ctx, "eventual.status", stream, &actual); err != nil || actual.Sequence != sequence || actual.ReplicaID != "copy" {
			t.Fatalf("replica durable status=%+v want sequence=%d err=%v", actual, sequence, err)
		}
	}
	target := startReplica()
	catchUp(fence.MinSeq)
	target.stop(t)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	restarted, err := client.Create(ctx, 1, "restart-before", meta.KindFile, 0o604, 41, 43)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RenameEntry(ctx, 1, "restart-before", directory.Inode, "restart-after"); err != nil {
		t.Fatal(err)
	}
	if err := client.Unlink(ctx, directory.Inode, "kept", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	cancel()
	fence = publishedFence(directory.Inode, "restart-after", restarted.Inode)
	status = eventualMetaRuntimeStatus(t, httpClient, homeURL)
	if status.Peers[0].Ack >= fence.MinSeq || status.Outbox.Bytes == 0 {
		t.Fatalf("stopped replica did not leave a retryable delivery backlog: %+v", status)
	}
	target = startReplica()
	catchUp(fence.MinSeq)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	final, err := client.Create(ctx, directory.Inode, "online-after-restart", meta.KindFile, 0o660, 47, 53)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RenameEntry(ctx, directory.Inode, "online-after-restart", directory.Inode, "final"); err != nil {
		t.Fatal(err)
	}
	opened, err := client.OpenData(ctx, mustEventualMetaRuntimeLookup(t, client, ctx, 1, "payload").Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if n, err := opened.ReadAt(ctx, got, 0); err != nil && !errors.Is(err, io.EOF) || n != len(got) || !bytes.Equal(got, payload) {
		_ = opened.Close(ctx)
		t.Fatalf("RF3 data changed across metadata replica restart: n=%d err=%v", n, err)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	fence = publishedFence(directory.Inode, "final", final.Inode)
	catchUp(fence.MinSeq)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	homeService.stop(t)
	target.stop(t)
	for _, service := range dataServices {
		service.stop(t)
	}
	ctx = context.Background()
	openNamespace := func(command *Command) (meta.Engine, *meta.Namespace) {
		t.Helper()
		selection, err := command.storage.MetadataOptions()
		if err != nil {
			t.Fatal(err)
		}
		base, err := meta.Open(selection)
		if err != nil {
			t.Fatalf("shutdown retained native storage ownership: %v", err)
		}
		t.Cleanup(func() { _ = base.Close() })
		namespace, err := meta.OpenNamespace(ctx, base)
		if err != nil {
			t.Fatal(err)
		}
		return base, namespace
	}
	homeBase, sourceNS := openNamespace(homeCommand)
	replicaBase, copyNS := openNamespace(replicaCommand)
	if !reflect.DeepEqual(sourceNS.Snapshot(), copyNS.Snapshot()) || sourceNS.VolumeID() != copyNS.VolumeID() {
		t.Fatal("reopened replica differs from the complete Home namespace")
	}
	position, err := meta.ReadMutationPosition(ctx, replicaBase, homeConfig.Domain)
	if err != nil || position.HomeEpoch != homeConfig.HomeEpoch || position.HomeIncarnation != cfg.Incarnation || position.Sequence != fence.MinSeq {
		t.Fatalf("reopened replica lost its durable stream position: %+v %v", position, err)
	}
	outbox, err := meta.NewOutbox(homeBase, homeConfig.Domain)
	if err != nil {
		t.Fatal(err)
	}
	state, err := outbox.State(ctx)
	if err != nil || state.Head != fence.MinSeq || state.Bytes != 0 || state.TrimmedThrough != state.Head {
		t.Fatalf("reopened Home retained an unacknowledged delivery: %+v %v", state, err)
	}
	for _, removed := range []string{"kept", "removed"} {
		if _, err := copyNS.Lookup(directory.Inode, removed); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("replica restored removed entry %q: %v", removed, err)
		}
	}
	eventualMetaRuntimeCheckRF3(t, ctx, homeCommand.clusterIndex, dataRoots)
}

func mustEventualMetaRuntimeLookup(t *testing.T, client *clusterfs.Client, ctx context.Context, parent uint64, name string) meta.Entry {
	t.Helper()
	entry, err := client.Lookup(ctx, parent, name)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func eventualMetaRuntimeWaitHTTP(t *testing.T, client *http.Client, endpoint string, want int) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	var last error
	for {
		response, err := client.Get(endpoint)
		last = err
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == want {
				return
			}
			last = fmt.Errorf("HTTP %d", response.StatusCode)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not return %d: %v", endpoint, want, last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func eventualMetaRuntimeStatus(t *testing.T, client *http.Client, endpoint string) metadataDeliveryStatus {
	t.Helper()
	response, err := client.Get(endpoint + "/replicationz")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var status metadataDeliveryStatus
	if response.StatusCode != http.StatusOK {
		t.Fatalf("replication diagnostics returned HTTP %d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

func eventualMetaRuntimeCheckRF3(t *testing.T, ctx context.Context, index string, dataRoots map[string]string) {
	t.Helper()
	records := 0
	err := clusterstore.WalkSnapshotRecords(ctx, index, clusterstore.SnapshotLimits{}, func(_ string, record clusterstore.Record) error {
		records++
		if len(record.Replicas) != 3 {
			return fmt.Errorf("immutable object has %d replicas", len(record.Replicas))
		}
		seen := make(map[string]bool)
		for _, replica := range record.Replicas {
			root, known := dataRoots[replica.NodeID]
			if !known || seen[replica.NodeID] {
				return errors.New("RF3 placement did not preserve three distinct real Data nodes")
			}
			seen[replica.NodeID] = true
			objects, err := backend.NewLocal(filepath.Join(root, "objects"))
			if err != nil {
				return err
			}
			reader, err := objects.Get(ctx, clusterdata.ObjectKey(record.Descriptor))
			if err != nil {
				return err
			}
			payload, err := io.ReadAll(reader)
			closeErr := reader.Close()
			if err != nil || closeErr != nil {
				return errors.Join(err, closeErr)
			}
			if int64(len(payload)) != record.Descriptor.EncodedSize || chunk.Hash(payload) != record.Descriptor.EncodedHash {
				return errors.New("Data replica does not contain the exact immutable representation")
			}
		}
		return nil
	})
	if err != nil || records == 0 {
		t.Fatalf("RF3 verification: objects=%d err=%v", records, err)
	}
}
