//go:build linux

package files

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	placement "github.com/lfhy/compactfs/fs/cluster/placement"
)

const (
	directCrashRootEnv  = "CPFS_DIRECT_PUBLISH_CRASH_ROOT"
	directCrashPhaseEnv = "CPFS_DIRECT_PUBLISH_CRASH_PHASE"
)

type directPublishCrashWitness struct {
	PID                int    `json:"pid"`
	Lease              string `json:"lease"`
	Session            string `json:"session"`
	Handle             string `json:"handle"`
	Inode              uint64 `json:"inode"`
	BaselineBase64     string `json:"baseline_base64"`
	OrphanKey          string `json:"orphan_key"`
	OrphanObjectID     string `json:"orphan_object_id"`
	DescriptorObjectID string `json:"descriptor_object_id"`
	PayloadBytes       int64  `json:"payload_bytes"`
}

func directCrashDataStore(t testing.TB, root string) func(testing.TB, string) backend.Backend {
	t.Helper()
	return func(tb testing.TB, node string) backend.Backend {
		tb.Helper()
		local, err := backend.NewLocal(filepath.Join(root, "data-"+node))
		if err != nil {
			tb.Fatalf("open Local Data member %s: %v", node, err)
		}
		return local
	}
}

func directCrashDataConfig(t *testing.T, root string) func(*clusterdata.ServerConfig) {
	return func(cfg *clusterdata.ServerConfig) {
		cfg.MaintenancePath = filepath.Join(root, "inventory-"+cfg.NodeID+".db")
		cfg.ProtectionTTL = 50 * time.Millisecond
		cfg.MinGCAge = 10 * time.Millisecond
		cfg.RequestTimeout = 5 * time.Second
		cfg.Guard = func(_ context.Context, fn func() error) error { return fn() }
	}
}

func newDirectCrashFixture(t *testing.T, root string) *directFixture {
	t.Helper()
	return newDirectFixtureWithDataAtRoot(t, root, false, nil, func(cfg *placement.Config) {
		cfg.PrepareTTL = 50 * time.Millisecond
	}, directCrashDataStore(t, root), directCrashDataConfig(t, root), "raw")
}

// TestDirectPublishBeforeCommitCrashHelper is the child process. It publishes a
// real RF3 object without committing its namespace mapping, records the exact
// durable identity, then SIGKILLs itself so the parent can reopen the same
// placement/meta/Data trees with a replacement service instance.
func TestDirectPublishBeforeCommitCrashHelper(t *testing.T) {
	root := os.Getenv(directCrashRootEnv)
	if root == "" {
		t.Skip("set CPFS_DIRECT_PUBLISH_CRASH_ROOT through the parent crash test")
	}
	ctx := context.Background()
	f := newDirectCrashFixture(t, root)
	file, err := f.client.CreateData(ctx, 1, "crash-baseline.bin", 0600)
	if err != nil {
		t.Fatal(err)
	}
	remote := file.(*File)
	baseline := bytes.Repeat([]byte{'b'}, 4096)
	if _, err := remote.WriteAt(ctx, baseline, 0); err != nil {
		t.Fatal(err)
	}
	if err := remote.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	begin, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline)), Session: "crash-session", Handle: "crash-handle"})
	if err != nil || begin.Direct == nil || begin.Direct.ID == "" {
		t.Fatalf("begin: reply=%+v err=%v", begin, err)
	}
	plan := *begin.Direct
	candidate := append(append([]byte(nil), baseline...), bytes.Repeat([]byte{'x'}, len(baseline))...)
	object, receipts, err := remote.uploadLeaf(ctx, &plan, candidate, chunk.Hash(candidate), directObject{})
	if err != nil || object.Existing || object.ID == "" {
		t.Fatalf("upload orphan RF3 object: object=%+v err=%v", object, err)
	}
	publish, err := remote.call(ctx, "direct.publish", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if err != nil || publish.Object == nil || publish.Object.ID != object.ID {
		t.Fatalf("publish orphan RF3 object without mapping: reply=%+v err=%v", publish, err)
	}
	orphanKey, err := chunk.Key(publish.Object.Ref.Hash)
	if err != nil {
		t.Fatal(err)
	}
	orphanPlacement, err := f.server.cfg.Store.Lookup(ctx, orphanKey)
	if err != nil {
		t.Fatalf("lookup published orphan placement: %v", err)
	}
	witness := directPublishCrashWitness{
		PID: os.Getpid(), Lease: plan.ID, Session: "crash-session", Handle: "crash-handle", Inode: remote.Inode(),
		BaselineBase64: base64.StdEncoding.EncodeToString(baseline), OrphanKey: orphanKey,
		OrphanObjectID: object.ID, DescriptorObjectID: orphanPlacement.Descriptor.ObjectID, PayloadBytes: int64(len(candidate)),
	}
	raw, err := json.Marshal(witness)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "crash-witness.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	syncFile, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := syncFile.Sync(); err != nil {
		_ = syncFile.Close()
		t.Fatal(err)
	}
	if err := syncFile.Close(); err != nil {
		t.Fatal(err)
	}
	// Owner crash: no fixture/defer/Close runs after this point.
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-make(chan struct{})
}

// TestDirectPublishBeforeCommitCrashThenGCSweepsOrphans composes the crash
// boundary with the physical retention sweep: the child publishes one RF3 object
// and SIGKILLs itself before the namespace mapping commit. The parent reopens
// the exact durable placement/meta/Data trees as a replacement service instance,
// rejects the old lease, then runs a real Store.GC after the placement PrepareTTL
// and Data ProtectionTTL expire. The orphan placement, all three physical
// replicas and the descriptor must disappear while the committed baseline
// mapping and its replicas survive.
//
// Scope: same-host, child-process crash of the Files service plus Data members,
// replacement authority instance and short test-only TTLs. It is not a Raft
// leader election, the production 24-hour retention rehearsal, cross-host or
// power-loss evidence.
func TestDirectPublishBeforeCommitCrashThenGCSweepsOrphans(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestDirectPublishBeforeCommitCrashHelper$", "-test.count=1", "-test.timeout=90s")
	command.Env = append(os.Environ(), directCrashRootEnv+"="+root, "TMPDIR="+filepath.Join(root, "tmp"))
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("crash helper returned normally: %s", output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("crash helper did not exit: %v: %s", err, output)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("crash helper exit=%v, want SIGKILL: %s", status, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "crash-witness.json"))
	if err != nil {
		t.Fatalf("crash witness: %v: %s", err, output)
	}
	var witness directPublishCrashWitness
	if err := json.Unmarshal(raw, &witness); err != nil {
		t.Fatal(err)
	}
	baseline, err := base64.StdEncoding.DecodeString(witness.BaselineBase64)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	f := newDirectCrashFixture(t, root)
	opened, err := f.client.OpenData(ctx, witness.Inode)
	if err != nil {
		t.Fatalf("reopen committed file after crash: %v", err)
	}
	remote := opened.(*File)
	got := make([]byte, len(baseline))
	if n, err := remote.ReadAt(ctx, got, 0); err != nil || n != len(baseline) || !bytes.Equal(got, baseline) {
		t.Fatalf("committed baseline after crash n=%d err=%v equal=%t", n, err, bytes.Equal(got, baseline))
	}
	// The replacement service instance never owned the old lease/handle.
	if _, err := remote.call(ctx, "direct.commit", request{Lease: witness.Lease, Session: witness.Session, Handle: witness.Handle}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("old lease after replacement err=%v, want ESTALE", err)
	}
	store := f.server.cfg.Store
	liveKey, err := chunk.Key(chunk.Hash(baseline))
	if err != nil {
		t.Fatal(err)
	}
	live, err := store.Lookup(ctx, liveKey)
	if err != nil {
		t.Fatalf("lookup committed baseline: %v", err)
	}
	orphan, err := store.Lookup(ctx, witness.OrphanKey)
	if err != nil {
		t.Fatalf("orphan placement must survive the crash for GC: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	report, err := store.GC(ctx, placement.GCOptions{
		Grace: 300 * time.Millisecond, MaxObjects: 32, MaxBytes: 1 << 20,
		Freeze: func(_ context.Context, fn func() error) error { return fn() },
		Roots: func(context.Context) (placement.GCRoots, error) {
			return placement.GCRoots{Generation: "crash-gc", Descriptors: []clusterdata.Descriptor{live.Descriptor}}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	})
	if err != nil {
		t.Fatalf("real placement GC after crash: %v", err)
	}
	if report.RemovedPlacements != 1 || report.Deleted != 3 || report.Bytes != 3*witness.PayloadBytes {
		t.Fatalf("unexpected crash-GC report: %+v witness=%+v", report, witness)
	}
	if _, err := store.Lookup(ctx, witness.OrphanKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("orphan placement survived crash GC: %v", err)
	}
	descriptorKey := "clusterdata/v1/descriptors/" + witness.DescriptorObjectID + ".json"
	for id, member := range f.dataBackends {
		if _, err := member.Stat(ctx, clusterdata.ObjectKey(orphan.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("%s retained the crashed orphan object: %v", id, err)
		}
		if _, err := member.Stat(ctx, descriptorKey); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("%s retained the crashed orphan descriptor: %v", id, err)
		}
		if _, err := member.Stat(ctx, clusterdata.ObjectKey(live.Descriptor)); err != nil {
			t.Fatalf("%s lost the committed baseline replica: %v", id, err)
		}
	}
	got = make([]byte, len(baseline))
	if n, err := remote.ReadAt(ctx, got, 0); err != nil || n != len(baseline) || !bytes.Equal(got, baseline) {
		t.Fatalf("committed baseline after crash GC n=%d err=%v equal=%t", n, err, bytes.Equal(got, baseline))
	}
}
