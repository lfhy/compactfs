//go:build linux

package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

const (
	rawFirstCrashRootEnv           = "CPFS_RAW_FIRST_CRASH_ROOT"
	rawFirstCrashAfterPlacementEnv = "CPFS_RAW_FIRST_CRASH_AFTER_PLACEMENT"
)

type rawFirstCrashWitness struct {
	PID      int    `json:"pid"`
	Inode    uint64 `json:"inode"`
	Hash     string `json:"hash"`
	RawSize  int64  `json:"raw_size"`
	BodyHash string `json:"body_hash"`
}

func newRawFirstCrashFixture(t testing.TB, root string, configure func(*ServerConfig)) *directFixture {
	t.Helper()
	dataConfig := func(cfg *clusterdata.ServerConfig) {
		cfg.MaintenancePath = filepath.Join(root, "inventory-"+cfg.NodeID+".db")
		cfg.ProtectionTTL = 50 * time.Millisecond
		cfg.MinGCAge = 10 * time.Millisecond
		cfg.RequestTimeout = 5 * time.Second
		cfg.Guard = func(_ context.Context, fn func() error) error { return fn() }
		encoder, err := chunk.CPUCodec("gzip")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Transform = func(ctx context.Context, source, target clusterdata.Descriptor, raw []byte) ([]byte, error) {
			if source.Codec != "raw" || source.RawHash != target.RawHash || source.RawSize != target.RawSize {
				return nil, clusterdata.ErrConflict
			}
			var encoded bytes.Buffer
			if _, err := encoder.Encode(ctx, raw, &encoded); err != nil {
				return nil, err
			}
			return encoded.Bytes(), nil
		}
	}
	return newDirectFixtureWithDataAtRoot(t, root, false, configure, func(cfg *placement.Config) {
		cfg.PrepareTTL = 50 * time.Millisecond
	}, directCrashDataStore(t, root), dataConfig, "gzip")
}

func rawFirstCrashCompactor(t testing.TB, cfg *ServerConfig, gate func(context.Context) error, interval time.Duration) *AsyncCompactor {
	return rawFirstCrashCompactorWithPlacement(t, cfg, cfg.Store, gate, interval)
}

type crashAfterPlacementCompaction struct {
	store *placement.Store
	after func()
	once  sync.Once
}

func (p *crashAfterPlacementCompaction) NamespaceID() string {
	return p.store.NamespaceID()
}

func (p *crashAfterPlacementCompaction) Lookup(ctx context.Context, key string) (placement.Record, error) {
	return p.store.Lookup(ctx, key)
}

func (p *crashAfterPlacementCompaction) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return p.store.Get(ctx, key)
}

func (p *crashAfterPlacementCompaction) ReplaceRepresentation(ctx context.Context, key string, expected placement.Record, descriptor clusterdata.Descriptor, encoded io.Reader) (placement.Record, error) {
	record, err := p.store.ReplaceRepresentation(ctx, key, expected, descriptor, encoded)
	if err == nil && p.after != nil {
		p.once.Do(p.after)
	}
	return record, err
}

func rawFirstCrashCompactorWithPlacement(t testing.TB, cfg *ServerConfig, placementAccess CompactionPlacement, gate func(context.Context) error, interval time.Duration) *AsyncCompactor {
	t.Helper()
	namespaceAccess, ok := cfg.FileSystem.(interface {
		Namespace() *meta.Namespace
	})
	if !ok {
		t.Fatal("raw-first crash fixture filesystem does not expose namespace")
	}
	encoder, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace:    namespaceAccess.Namespace(),
		Placement:    placementAccess,
		Codec:        encoder,
		Workers:      1,
		QueueDepth:   8,
		ScanLimit:    64,
		ScanInterval: interval,
		Gate:         gate,
	})
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func writeRawFirstCrashWitness(t testing.TB, root string, f *directFixture, file *File, body []byte) rawFirstCrashWitness {
	t.Helper()
	ref := f.core.Namespace().Snapshot().Entries[file.Inode()].Chunks[0]
	if ref.Codec != "raw" || ref.Hash != chunk.Hash(body) || ref.RawSize != int64(len(body)) {
		t.Fatalf("child foreground mapping before crash=%+v", ref)
	}
	witness := rawFirstCrashWitness{PID: os.Getpid(), Inode: file.Inode(), Hash: ref.Hash, RawSize: ref.RawSize, BodyHash: chunk.Hash(body)}
	raw, err := json.Marshal(witness)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "raw-first-crash-witness.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	handle, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := handle.Sync(); err != nil {
		_ = handle.Close()
		t.Fatal(err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	return witness
}

// TestRawFirstCompactorCrashHelper writes a durable raw mapping, waits until
// the independent worker has received the hint and is held before encoding,
// then kills the whole process. No cleanup is allowed after the witness is
// fsynced: the parent must reopen exactly the same durable roots.
func TestRawFirstCompactorCrashHelper(t *testing.T) {
	root := os.Getenv(rawFirstCrashRootEnv)
	if root == "" {
		t.Skip("set CPFS_RAW_FIRST_CRASH_ROOT through the parent crash test")
	}
	entered := make(chan struct{})
	var enterOnce sync.Once
	configure := func(cfg *ServerConfig) {
		cfg.Compactor = rawFirstCrashCompactor(t, cfg, func(ctx context.Context) error {
			enterOnce.Do(func() { close(entered) })
			<-ctx.Done()
			return ctx.Err()
		}, time.Hour)
	}
	f := newRawFirstCrashFixture(t, root, configure)
	file := publishCommitFile(t, f.client, "raw-first-crash")
	body := bytes.Repeat([]byte("raw-first crash recovery payload "), 512)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("raw-first child write n=%d err=%v", n, err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("compactor did not reach pre-encode gate")
	}
	_ = writeRawFirstCrashWitness(t, root, f, file, body)
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-make(chan struct{})
}

// TestRawFirstCompactorCrashAfterPlacementHelper is the child for the second
// crash prefix. It lets placement CAS finish, records the durable raw witness,
// and kills the process before namespace expected-ref CAS can run.
func TestRawFirstCompactorCrashAfterPlacementHelper(t *testing.T) {
	root := os.Getenv(rawFirstCrashRootEnv)
	if root == "" || os.Getenv(rawFirstCrashAfterPlacementEnv) == "" {
		t.Skip("set raw-first placement crash environment through the parent test")
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	configure := func(cfg *ServerConfig) {
		placementAccess := &crashAfterPlacementCompaction{
			store: cfg.Store,
			after: func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL) },
		}
		cfg.Compactor = rawFirstCrashCompactorWithPlacement(t, cfg, placementAccess, func(ctx context.Context) error {
			enterOnce.Do(func() { close(entered) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, time.Hour)
	}
	f := newRawFirstCrashFixture(t, root, configure)
	file := publishCommitFile(t, f.client, "raw-first-crash-after-placement")
	body := bytes.Repeat([]byte("raw-first placement prefix recovery payload "), 512)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("raw-first child write n=%d err=%v", n, err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("compactor did not reach pre-encode gate")
	}
	_ = writeRawFirstCrashWitness(t, root, f, file, body)
	close(release)
	<-make(chan struct{})
}

// TestRawFirstCompactorCrashReopensAndScans composes a real child-process
// SIGKILL with a replacement worker. The replacement has no in-memory hint;
// only the durable namespace raw reference and placement record let its
// startup scan compact and CAS the mapping.
//
// Scope: same-host process crash and replacement instance with RF3 Local Data
// members. This is not physical power-loss, cross-host or formal performance
// evidence.
func TestRawFirstCompactorCrashReopensAndScans(t *testing.T) {
	base := os.Getenv("CPFS_RAW_FIRST_TEST_ROOT")
	var root string
	var err error
	if base == "" {
		root = t.TempDir()
	} else {
		if err := os.MkdirAll(base, 0o700); err != nil {
			t.Fatal(err)
		}
		root, err = os.MkdirTemp(base, "raw-first-crash-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(root) })
	}
	if err := os.MkdirAll(filepath.Join(root, "tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestRawFirstCompactorCrashHelper$", "-test.count=1", "-test.timeout=90s")
	command.Env = append(os.Environ(), rawFirstCrashRootEnv+"="+root, "TMPDIR="+filepath.Join(root, "tmp"))
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("raw-first crash helper returned normally: %s", output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("raw-first crash helper did not exit: %v: %s", err, output)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("raw-first crash helper exit=%v, want SIGKILL: %s", status, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "raw-first-crash-witness.json"))
	if err != nil {
		t.Fatalf("raw-first crash witness: %v: %s", err, output)
	}
	var witness rawFirstCrashWitness
	if err := json.Unmarshal(raw, &witness); err != nil {
		t.Fatal(err)
	}
	if witness.PID == 0 || witness.Inode == 0 || witness.Hash == "" || witness.Hash != witness.BodyHash || witness.RawSize < 1 {
		t.Fatalf("invalid raw-first crash witness: %+v", witness)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	configure := func(cfg *ServerConfig) {
		cfg.Compactor = rawFirstCrashCompactor(t, cfg, nil, 5*time.Millisecond)
	}
	f := newRawFirstCrashFixture(t, root, configure)
	if !f.client.HasRawFirst() {
		t.Fatal("replacement did not advertise raw-first capability")
	}
	deadline := time.Now().Add(15 * time.Second)
	var compacted chunk.Ref
	for time.Now().Before(deadline) {
		entry := f.core.Namespace().Snapshot().Entries[witness.Inode]
		if len(entry.Chunks) == 1 {
			compacted = entry.Chunks[0]
			if compacted.Codec == "gzip" {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if compacted.Codec != "gzip" || compacted.Hash != witness.Hash || compacted.RawSize != witness.RawSize || compacted.StoredSize >= compacted.RawSize {
		t.Fatalf("replacement startup scan did not compact mapping: %+v", compacted)
	}
	key, err := chunk.Key(compacted.Hash)
	if err != nil {
		t.Fatal(err)
	}
	record, err := f.server.cfg.Store.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if record.Descriptor.Codec != "gzip" || record.Descriptor.RawHash != witness.Hash {
		t.Fatalf("replacement placement descriptor=%+v", record.Descriptor)
	}
	opened, err := f.client.OpenData(ctx, witness.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, witness.RawSize)
	if n, err := opened.ReadAt(ctx, got, 0); err != nil || n != len(got) || chunk.Hash(got) != witness.BodyHash {
		t.Fatalf("reopened compacted content n=%d err=%v hash=%s want=%s", n, err, chunk.Hash(got), witness.BodyHash)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestRawFirstCompactorCrashAfterPlacementReopensAndScans covers the prefix
// after immutable placement replacement is durable but before namespace CAS.
// Startup scan must observe the raw namespace ref plus the already-compacted
// placement record and finish the namespace CAS without re-uploading bytes.
// Scope remains same-host process replacement with RF3 Local Data fixtures.
func TestRawFirstCompactorCrashAfterPlacementReopensAndScans(t *testing.T) {
	base := os.Getenv("CPFS_RAW_FIRST_TEST_ROOT")
	var root string
	var err error
	if base == "" {
		root = t.TempDir()
	} else {
		if err := os.MkdirAll(base, 0o700); err != nil {
			t.Fatal(err)
		}
		root, err = os.MkdirTemp(base, "raw-first-crash-placement-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(root) })
	}
	if err := os.MkdirAll(filepath.Join(root, "tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestRawFirstCompactorCrashAfterPlacementHelper$", "-test.count=1", "-test.timeout=90s")
	command.Env = append(os.Environ(), rawFirstCrashRootEnv+"="+root, rawFirstCrashAfterPlacementEnv+"=1", "TMPDIR"+"="+filepath.Join(root, "tmp"))
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("raw-first placement crash helper returned normally: %s", output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("raw-first placement crash helper did not exit: %v: %s", err, output)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("raw-first placement crash helper exit=%v, want SIGKILL: %s", status, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "raw-first-crash-witness.json"))
	if err != nil {
		t.Fatalf("raw-first placement crash witness: %v: %s", err, output)
	}
	var witness rawFirstCrashWitness
	if err := json.Unmarshal(raw, &witness); err != nil {
		t.Fatal(err)
	}
	if witness.PID == 0 || witness.Inode == 0 || witness.Hash == "" || witness.Hash != witness.BodyHash || witness.RawSize < 1 {
		t.Fatalf("invalid raw-first placement crash witness: %+v", witness)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	configure := func(cfg *ServerConfig) {
		cfg.Compactor = rawFirstCrashCompactor(t, cfg, nil, 5*time.Millisecond)
	}
	f := newRawFirstCrashFixture(t, root, configure)
	deadline := time.Now().Add(15 * time.Second)
	var compacted chunk.Ref
	for time.Now().Before(deadline) {
		entry := f.core.Namespace().Snapshot().Entries[witness.Inode]
		if len(entry.Chunks) == 1 {
			compacted = entry.Chunks[0]
			if compacted.Codec == "gzip" {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if compacted.Codec != "gzip" || compacted.Hash != witness.Hash || compacted.RawSize != witness.RawSize || compacted.StoredSize >= compacted.RawSize {
		t.Fatalf("replacement startup scan did not finish namespace CAS: %+v", compacted)
	}
	key, err := chunk.Key(compacted.Hash)
	if err != nil {
		t.Fatal(err)
	}
	record, err := f.server.cfg.Store.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if record.Descriptor.Codec != "gzip" || record.Descriptor.RawHash != witness.Hash {
		t.Fatalf("replacement placement descriptor=%+v", record.Descriptor)
	}
	opened, err := f.client.OpenData(ctx, witness.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, witness.RawSize)
	if n, err := opened.ReadAt(ctx, got, 0); err != nil || n != len(got) || chunk.Hash(got) != witness.BodyHash {
		t.Fatalf("reopened placement-prefix content n=%d err=%v hash=%s want=%s", n, err, chunk.Hash(got), witness.BodyHash)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
