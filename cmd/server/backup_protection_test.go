package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

type protectionFixture struct {
	cfg         backupProtectionConfig
	manager     *backupProtectionManager
	archive     *backend.Local
	store       clusterbackup.Store
	identity    string
	database    string
	descriptors []clusterdata.Descriptor
	records     []clusterstore.Record
}

func newProtectionFixture(t *testing.T) *protectionFixture {
	t.Helper()
	f := &protectionFixture{database: filepath.Join(t.TempDir(), "meta.db")}
	base, err := meta.OpenBolt(f.database, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })
	f.cfg = backupProtectionConfig{Engine: base, Serial: &sync.Mutex{}, Namespaces: func() []string { return []string{"", "a", "b"} }, Protect: (&clusterRoots{engine: base}).protect}
	f.manager, err = newBackupProtectionManager(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.archive, err = backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f.store = clusterbackup.Store{Backend: f.archive, ClusterID: "protection-cluster"}
	f.identity = "local:" + f.archive.Root
	// Build locator-bearing roots through the real RF3 prepare/upload/publish
	// path so protection manifests use the same canonical records as backups.
	var members []clusterstore.Member
	const receiptKey = "backup-protection-fixture-receipt-key"
	for i := 0; i < clusterstore.Replicas; i++ {
		id, inc := fmt.Sprint("n", i), fmt.Sprint("disk", i)
		server, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: inc, Backend: backend.NewMemory(), StagingDir: t.TempDir(), Authorize: func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error { return nil }, SignReceipt: func(r clusterdata.Receipt) (string, error) {
			return cluster.SignReceipt(receiptKey, clusterdata.ReceiptBytes(r)), nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		httpServer := httptest.NewServer(server)
		t.Cleanup(httpServer.Close)
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: inc, Endpoints: []string{httpServer.URL}, Healthy: true})
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{VerifyReceipt: func(r clusterdata.Receipt) error {
		return cluster.VerifyReceipt(receiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	placement, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(t.TempDir(), "placement.db"), Client: client, Nodes: func() []clusterstore.Member { return members }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = placement.Close() })
	for _, ns := range []string{"", "a", "b"} {
		payload := []byte("same exact physical namespace bytes")
		d, err := clusterdata.NewScopedDescriptor(ns, chunk.Hash(payload), int64(len(payload)), "raw", payload)
		if err != nil {
			t.Fatal(err)
		}
		scope, err := placement.Scope(ns)
		if err != nil {
			t.Fatal(err)
		}
		key, err := chunk.Key(d.RawHash)
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := scope.Prepare(context.Background(), key, d)
		if err != nil {
			t.Fatal(err)
		}
		var receipts []clusterdata.Receipt
		for _, replica := range prepared.Record.Replicas {
			var node clusterdata.Node
			for _, member := range members {
				if member.NodeID == replica.NodeID {
					node = clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}
				}
			}
			tr := clusterdata.Transfer{Descriptor: d, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: prepared.UploadID, AttemptID: prepared.AttemptID}
			receipt, err := client.Put(context.Background(), node, tr, bytes.NewReader(payload))
			if err != nil {
				t.Fatal(err)
			}
			receipts = append(receipts, receipt)
		}
		record, err := scope.Publish(context.Background(), prepared, receipts)
		if err != nil {
			t.Fatal(err)
		}
		f.records = append(f.records, record)
		f.descriptors = append(f.descriptors, record.Descriptor)
	}
	return f
}
func (f *protectionFixture) reopen(t *testing.T) {
	t.Helper()
	if err := f.cfg.Engine.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(f.database, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })
	f.cfg.Engine = base
	f.cfg.Protect = (&clusterRoots{engine: base}).protect
	f.manager, err = newBackupProtectionManager(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
}
func (f *protectionFixture) begin(t *testing.T, id string) {
	t.Helper()
	f.cfg.Serial.Lock()
	err := f.manager.Begin(context.Background(), id)
	if err == nil {
		err = f.cfg.Protect(context.Background(), id, clusterstore.GCRoots{Descriptors: f.descriptors})
	}
	f.cfg.Serial.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}
func (f *protectionFixture) pins(t *testing.T, id string) int {
	t.Helper()
	count := 0
	for _, ns := range []string{"", "a", "b"} {
		scope, _ := meta.Scope(f.cfg.Engine, ns)
		if err := scope.View(context.Background(), func(tx meta.ReadTx) error {
			return tx.ForEach(backupProtectionBucket, []byte(id+"/"), func(_, _ []byte) error { count++; return nil })
		}); err != nil {
			t.Fatal(err)
		}
	}
	return count
}
func (f *protectionFixture) info(t *testing.T, id string) clusterbackup.Info {
	t.Helper()
	format, _ := fsformat.New(1 << 20)
	header := clusterbackup.Header{ClusterID: "protection-cluster", VolumeID: chunk.Hash([]byte("root-volume")), Incarnation: "meta-inc", Epoch: 1, Format: format, ProtectionID: id}
	for _, ns := range []string{"", "a", "b"} {
		volume := header.VolumeID
		if ns != "" {
			volume = chunk.Hash([]byte("volume-" + ns))
		}
		header.Namespaces = append(header.Namespaces, clusterbackup.Namespace{Name: ns, ID: ns, VolumeID: volume, Format: format})
	}
	manifest := clusterbackup.Manifest{Version: 2, ID: id, Created: time.Now().UTC(), Header: header}
	base := path.Join(clusterbackup.DefaultPrefix, header.ClusterID, header.VolumeID, id)
	for _, kind := range []string{"namespace", "placement", "authority"} {
		data := []byte(kind + " image")
		sum := chunk.Hash(data)
		manifest.Images = append(manifest.Images, clusterbackup.Image{Kind: kind, Key: base + "/" + kind + "-" + sum + ".db", XXH3: sum, Size: int64(len(data))})
	}
	for _, record := range f.records {
		d := record.Descriptor
		key, _ := chunk.Key(d.RawHash)
		key, _ = clusterstore.ScopedKey(d.NamespaceID, key)
		manifest.Objects = append(manifest.Objects, clusterbackup.ObjectRoot{Key: key, Record: record})
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	sum := chunk.Hash(raw)
	return clusterbackup.Info{Key: base + "/manifest-" + sum + ".json", XXH3: sum, Manifest: manifest}
}
func (f *protectionFixture) publish(t *testing.T, info clusterbackup.Info) {
	t.Helper()
	raw, _ := json.Marshal(info.Manifest)
	if err := f.archive.Put(context.Background(), info.Key, bytes.NewReader(raw), int64(len(raw))); err != nil {
		t.Fatal(err)
	}
}
func (f *protectionFixture) hooks(t *testing.T) *clusterbackup.Hooks {
	t.Helper()
	hooks, err := f.manager.Hooks(f.store, f.identity)
	if err != nil {
		t.Fatal(err)
	}
	return hooks
}

func TestBackupProtectionDurableLocationAndCrossNamespaceRelease(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	f.begin(t, "pin")
	f.begin(t, "other")
	hooks := f.hooks(t)
	info := f.info(t, "pin")
	if err := hooks.BeforePublish(ctx, info); err != nil {
		t.Fatal(err)
	}
	record, err := f.manager.record(ctx, "pin")
	if err != nil || record.Key != info.Key || record.BackendID != f.identity || record.Digest != info.XXH3 || record.Finished {
		t.Fatalf("binding not persisted before publication: %+v/%v", record, err)
	}
	if _, err := f.archive.Stat(ctx, info.Key); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("test accidentally published before binding")
	}
	if err := hooks.AfterPrune(ctx, info); err != nil {
		t.Fatal(err)
	}
	if f.pins(t, "pin") != 3 {
		t.Fatal("active upload was released")
	}
	f.publish(t, info)
	if err := hooks.Finish(ctx, "pin", true); err != nil {
		t.Fatal(err)
	}
	if err := hooks.AfterPrune(ctx, info); err == nil {
		t.Fatal("present manifest allowed release")
	}
	// A fresh manager uses only durable bindings, with no prior active map.
	f.reopen(t)
	if report, err := f.manager.Reconcile(ctx, f.store, f.identity, 1); err != nil || report.Scanned != 1 || report.Next != "other" || report.Ambiguous != 1 {
		t.Fatalf("bounded reconcile %+v/%v", report, err)
	}
	if err := f.archive.Delete(ctx, info.Key); err != nil {
		t.Fatal(err)
	}
	report, err := f.manager.Reconcile(ctx, f.store, f.identity, 10)
	if err != nil || report.Released != 1 || f.pins(t, "pin") != 0 || f.pins(t, "other") != 3 {
		t.Fatalf("namespace release report=%+v err=%v pins=%d other=%d", report, err, f.pins(t, "pin"), f.pins(t, "other"))
	}
	if _, err := f.manager.record(ctx, "pin"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("completed lifecycle retained: %v", err)
	}
}

func TestBackupProtectionAmbiguousUploadAndFailedCapture(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	hooks := f.hooks(t)
	for _, id := range []string{"active", "crashed", "unknown", "failed-capture", "completed-error"} {
		f.begin(t, id)
	}
	completedInfo := f.info(t, "completed-error")
	for _, info := range []clusterbackup.Info{f.info(t, "unknown"), completedInfo} {
		if err := hooks.BeforePublish(ctx, info); err != nil {
			t.Fatal(err)
		}
		if err := hooks.Finish(ctx, info.Manifest.Header.ProtectionID, false); err != nil {
			t.Fatal(err)
		}
	}
	// An upload which committed despite an error is resolved only after reading
	// the exact immutable manifest originally bound before its PUT.
	f.publish(t, completedInfo)

	if err := hooks.Finish(ctx, "failed-capture", false); err != nil {
		t.Fatal(err)
	}
	f.manager.mu.Lock()
	delete(f.manager.active, "crashed") // Models a publisher lost across restart.
	f.manager.mu.Unlock()
	report, err := f.manager.Reconcile(ctx, f.store, f.identity, 20)
	if err != nil || report.Active != 1 || report.Ambiguous != 2 || report.Retained != 1 || report.Released != 1 {
		t.Fatalf("reconcile %+v/%v", report, err)
	}
	if f.pins(t, "failed-capture") != 0 || f.pins(t, "unknown") != 3 || f.pins(t, "crashed") != 3 {
		t.Fatal("ambiguous or never-published pin handled incorrectly")
	}
	if err := f.archive.Delete(ctx, completedInfo.Key); err != nil {
		t.Fatal(err)
	}
	report, err = f.manager.Reconcile(ctx, f.store, f.identity, 20)
	if err != nil || report.Released != 1 {
		t.Fatalf("confirmed complete upload did not release: %+v/%v", report, err)
	}
}

type missingProofBackend struct {
	backend.Backend
	reads      atomic.Int64
	contradict bool
	fail       bool
}

func (b *missingProofBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	b.reads.Add(1)
	if b.fail {
		return nil, errors.New("backend unavailable")
	}
	if b.contradict && b.reads.Load() > 1 {
		return io.NopCloser(strings.NewReader("late object")), nil
	}
	return b.Backend.Get(ctx, key)
}
func TestBackupProtectionReleaseRequiresBothAbsenceProofsAndIdentity(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	f.begin(t, "pin")
	info := f.info(t, "pin")
	h := f.hooks(t)
	if err := h.BeforePublish(ctx, info); err != nil {
		t.Fatal(err)
	}
	if err := h.Finish(ctx, "pin", true); err != nil {
		t.Fatal(err)
	}
	other, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if r, err := f.manager.Reconcile(ctx, clusterbackup.Store{Backend: other}, "local:"+other.Root, 10); err != nil || r.Scanned != 0 {
		t.Fatalf("wrong backend touched binding: %+v/%v", r, err)
	}
	for _, bad := range []*missingProofBackend{{Backend: f.archive, fail: true}, {Backend: f.archive, contradict: true}} {
		store := f.store
		store.Backend = bad
		if _, err := f.manager.Reconcile(ctx, store, f.identity, 10); err == nil {
			t.Fatal("incomplete/contradictory missing proof allowed release")
		}
		if f.pins(t, "pin") != 3 {
			t.Fatal("proof failure removed namespace pins")
		}
	}
	if r, err := f.manager.Reconcile(ctx, f.store, f.identity, 10); err != nil || r.Released != 1 {
		t.Fatalf("valid proof failed: %+v/%v", r, err)
	}
}

type failProtectionEngine struct {
	meta.Engine
	remaining atomic.Int64
}

func (e *failProtectionEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	n := e.remaining.Load()
	if n > 0 && e.remaining.Add(-1) == 0 {
		return errors.New("metadata commit failed")
	}
	return e.Engine.Update(ctx, fn)
}
func TestBackupProtectionPartialReleaseRetriesFromDurableBinding(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	wrapped := &failProtectionEngine{Engine: f.cfg.Engine}
	f.cfg.Engine = wrapped
	var err error
	f.manager, err = newBackupProtectionManager(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.begin(t, "pin")
	h := f.hooks(t)
	info := f.info(t, "pin")
	if err = h.BeforePublish(ctx, info); err != nil {
		t.Fatal(err)
	}
	if err = h.Finish(ctx, "pin", true); err != nil {
		t.Fatal(err)
	}
	wrapped.remaining.Store(2) // First namespace commits, second fails.
	if _, err = f.manager.Reconcile(ctx, f.store, f.identity, 10); err == nil {
		t.Fatal("metadata release failure hidden")
	}
	if _, err = f.manager.record(ctx, "pin"); err != nil {
		t.Fatal("partial release discarded retry binding")
	}
	if n := f.pins(t, "pin"); n != 2 {
		t.Fatalf("expected partial namespace release, pins=%d", n)
	}
	if r, err := f.manager.Reconcile(ctx, f.store, f.identity, 10); err != nil || r.Released != 1 || f.pins(t, "pin") != 0 {
		t.Fatalf("retry %+v/%v", r, err)
	}
}

func TestBackupProtectionLegacyImportCLIAndAdminGate(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	f := newProtectionFixture(t)
	ctx := context.Background()
	info := f.info(t, "legacy-original")
	info.Manifest.Header.ProtectionID = ""
	raw, _ := json.Marshal(info.Manifest)
	info.XXH3 = chunk.Hash(raw)
	info.Key = path.Join(path.Dir(info.Key), "manifest-"+info.XXH3+".json")
	f.publish(t, info)
	handler := newBackupProtectionHandler(f.manager, "protection-cluster", "")
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "protection-cluster", NodeID: "meta", Keys: map[string]cluster.Identity{"admin": {Principal: "admin", Roles: []string{"admin"}, SecretAccessKey: maintenanceTestSecret}, "reader": {Principal: "reader", Roles: []string{"reader"}, SecretAccessKey: maintenanceTestSecret}}, Handler: handler, PingInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Close(ctx)
		httpServer.Close()
	})
	reader, err := cluster.DialRPC(ctx, httpServer.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "protection-cluster", NodeID: "meta", AccessKeyID: "reader", SecretAccessKey: maintenanceTestSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err = reader.Call(ctx, "backup.protection.reconcile", backupProtectionRequest{}, nil); err == nil {
		t.Fatal("reader managed GC roots")
	}
	creds := cluster.Config{Version: 1, Role: "admin", ClusterID: "protection-cluster", Incarnation: "meta-inc", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: maintenanceTestSecret}
	config := filepath.Join(t.TempDir(), "admin.json")
	raw, _ = json.Marshal(creds)
	if err = os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"protect", "reconcile"} {
		command := &Command{gatewayOptions: conf.GatewayOptions{Gateway: httpServer.URL, Explicit: true, FromCLI: true}}
		args := []string{"backup", action, "--cluster-config", config, "--backend", f.archive.Root}
		if action == "protect" {
			args = append(args, "--key", info.Key)
		}
		if err = command.Init(args...); err != nil {
			t.Fatal(err)
		}
		if command.backupProtection == nil || command.backup != nil {
			t.Fatal("server CLI routed to wrong backup command")
		}
		var output bytes.Buffer
		if err = command.backupProtection.run(ctx, &output); err != nil {
			t.Fatal(err)
		}
		var report backupProtectionReport
		if err = json.Unmarshal(output.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if action == "protect" {
			if report.Protected != 3 || f.pins(t, report.PinID) != 3 {
				t.Fatalf("legacy import %+v", report)
			}
		} else if report.Retained != 1 {
			t.Fatalf("reconcile output %+v", report)
		}
	}
	imported, err := f.manager.Protect(ctx, f.store, f.identity, info.Key)
	if err != nil || f.pins(t, imported.PinID) != 3 {
		t.Fatalf("idempotent import %+v/%v", imported, err)
	}
	if err = f.archive.Delete(ctx, info.Key); err != nil {
		t.Fatal(err)
	}
	if r, err := f.manager.Reconcile(ctx, f.store, f.identity, 10); err != nil || r.Released != 1 || f.pins(t, imported.PinID) != 0 {
		t.Fatalf("legacy release %+v/%v", r, err)
	}
}

func TestBackupProtectionBackendIdentityCanonicalAndSecretFree(t *testing.T) {
	root := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	one, err := backupBackendIdentity(storage.BackendConfig{Kind: "local", Root: root})
	if err != nil {
		t.Fatal(err)
	}
	two, err := backupBackendIdentity(storage.BackendConfig{Kind: "local", Root: alias})
	if err != nil || one != two {
		t.Fatalf("local identity %q vs %q/%v", one, two, err)
	}
	options := storage.BackendConfig{Kind: "s3"}
	options.S3.Bucket = "my-bucket"
	options.S3.Prefix = "a/b/"
	options.S3.Endpoint = "http://storage.example:9000/"
	options.S3.AccessKeyID = "do-not-record-ak"
	options.S3.SecretAccessKey = "do-not-record-sk"
	one, err = backupBackendIdentity(options)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(one, "do-not-record") {
		t.Fatal("backend identity contains credentials")
	}
	options.S3.Prefix = "a/./b"
	two, err = backupBackendIdentity(options)
	if err != nil || one != two {
		t.Fatalf("S3 prefix canonicalization %q/%q %v", one, two, err)
	}
}

func TestBackupProtectionFinishFailureAndCanceledWaitRetainPins(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	wrapped := &failProtectionEngine{Engine: f.cfg.Engine}
	f.cfg.Engine = wrapped
	var err error
	f.manager, err = newBackupProtectionManager(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.begin(t, "failed-finish")
	hooks := f.hooks(t)
	info := f.info(t, "failed-finish")
	if err = hooks.BeforePublish(ctx, info); err != nil {
		t.Fatal(err)
	}
	wrapped.remaining.Store(1)
	if err = hooks.Finish(ctx, "failed-finish", true); err == nil {
		t.Fatal("completion commit failure hidden")
	}
	f.manager.mu.Lock()
	active := f.manager.active["failed-finish"]
	f.manager.mu.Unlock()
	if active {
		t.Fatal("failed completion leaked process upload activity")
	}
	r, err := f.manager.Reconcile(ctx, f.store, f.identity, 10)
	if err != nil || r.Ambiguous != 1 || f.pins(t, "failed-finish") != 3 {
		t.Fatalf("failed finish released roots: %+v/%v", r, err)
	}
	f.begin(t, "cancel-finish")
	f.cfg.Serial.Lock()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err = hooks.Finish(canceled, "cancel-finish", false)
	f.cfg.Serial.Unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("finish cancellation %v", err)
	}
	f.manager.mu.Lock()
	active = f.manager.active["cancel-finish"]
	f.manager.mu.Unlock()
	if active || f.pins(t, "cancel-finish") != 3 {
		t.Fatal("canceled finish leaked activity or discarded pins")
	}
}

func TestBackupProtectionRestoreUnfinishedNativeImageAndExplicitImport(t *testing.T) {
	f := newProtectionFixture(t)
	ctx := context.Background()
	f.begin(t, "captured-before-publish")
	info := f.info(t, "captured-before-publish")
	// The native checkpoint contains Begin and object pins, before BeforePublish
	// knows its final immutable manifest key. Restore therefore sees this old,
	// unfinished record even though the independent manifest later committed.
	restoredImage := filepath.Join(t.TempDir(), "restored-native.db")
	image, err := os.Create(restoredImage)
	if err != nil {
		t.Fatal(err)
	}
	err = errors.Join(f.cfg.Engine.(meta.Snapshotter).Snapshot(ctx, image), image.Close())
	if err != nil {
		t.Fatal(err)
	}
	f.publish(t, info)
	if _, err = f.manager.Protect(ctx, f.store, f.identity, info.Key); err == nil {
		t.Fatal("explicit import completed an active publisher")
	}
	if err = f.cfg.Engine.Close(); err != nil {
		t.Fatal(err)
	}
	f.database = restoredImage
	base, err := meta.OpenBolt(restoredImage, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })
	f.cfg.Engine = base
	f.cfg.Protect = (&clusterRoots{engine: base}).protect
	f.manager, err = newBackupProtectionManager(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := f.manager.Reconcile(ctx, f.store, f.identity, 10); err != nil || r.Ambiguous != 1 || f.pins(t, info.Manifest.Header.ProtectionID) != 3 {
		t.Fatalf("restore guessed unknown upload complete: %+v/%v", r, err)
	}
	report, err := f.manager.Protect(ctx, f.store, f.identity, info.Key)
	if err != nil || report.PinID != info.Manifest.Header.ProtectionID || f.pins(t, report.PinID) != 3 {
		t.Fatalf("explicit import did not recover original pin: %+v/%v", report, err)
	}
	record, err := f.manager.record(ctx, report.PinID)
	if err != nil || !record.Finished || !record.Published || record.Key != info.Key || record.BackendID != f.identity || record.Digest != info.XXH3 {
		t.Fatalf("recovered lifecycle %+v/%v", record, err)
	}
	// Copying that same manifest to another physical backend must create its own
	// pin; its protection ID cannot overwrite the original publication binding.
	copied, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(info.Manifest)
	if err = copied.Put(ctx, info.Key, bytes.NewReader(raw), int64(len(raw))); err != nil {
		t.Fatal(err)
	}
	copyID := "local:" + copied.Root
	copiedStore := clusterbackup.Store{Backend: copied, ClusterID: f.store.ClusterID}
	independent, err := f.manager.Protect(ctx, copiedStore, copyID, info.Key)
	if err != nil || independent.PinID == report.PinID || f.pins(t, independent.PinID) != 3 {
		t.Fatalf("copy overwrote original binding: %+v/%v", independent, err)
	}
	if err = f.archive.Delete(ctx, info.Key); err != nil {
		t.Fatal(err)
	}
	reconciled, err := f.manager.Reconcile(ctx, f.store, f.identity, 10)
	if err != nil || reconciled.Released != 1 || f.pins(t, report.PinID) != 0 || f.pins(t, independent.PinID) != 3 {
		t.Fatalf("restored lifecycle did not release independently: %+v/%v", reconciled, err)
	}
}
