package meta_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

// This adapter deliberately exposes synchronous updates only: every namespace
// initialization and mutation must pass through the real HomeWriter.
type snapshotFailureHomeEngine struct {
	meta.Engine
	home *meta.HomeWriter
}

func (e snapshotFailureHomeEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	_, err := e.home.Mutate(ctx, fn)
	return err
}

func (e snapshotFailureHomeEngine) Sync(ctx context.Context) error {
	return e.Engine.(meta.Syncer).Sync(ctx)
}

type snapshotFailureFixture struct {
	engine    snapshotFailureHomeEngine
	home      meta.HomeConfig
	namespace *meta.Namespace
	inode     uint64
	xattr     []byte
	wire      []byte
	info      meta.MutationSnapshotInfo
}

const snapshotFailureXattr = "user.snapshot/\xff"

func newSnapshotFailureFixture(t *testing.T) snapshotFailureFixture {
	t.Helper()
	ctx := context.Background()
	base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "source"), Engine: meta.EngineNative, SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := base.Close(); err != nil {
			t.Errorf("close source: %v", err)
		}
	})
	homeConfig := meta.HomeConfig{Domain: "namespace", HomeIncarnation: "public-snapshot-home", HomeEpoch: "public-snapshot-epoch"}
	home, err := meta.NewHomeWriter(ctx, base, homeConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := home.Close(); err != nil {
			t.Errorf("release Home: %v", err)
		}
	})
	engine := snapshotFailureHomeEngine{Engine: base, home: home}
	if err := meta.EnsureNamespaces(ctx, engine, map[string]string{"": ""}); err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := meta.EnsureFormat(ctx, engine, format); err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "snapshot-seed", meta.KindFile, 0o640, 17, 23)
	if err != nil {
		t.Fatal(err)
	}
	value := make([]byte, 32<<10)
	for i := range value {
		value[i] = byte(i*37 + i/251)
	}
	if err := namespace.SetXattr(ctx, entry.Inode, snapshotFailureXattr, value, 0); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	info, err := meta.CaptureMutationSnapshot(ctx, engine, homeConfig, &stream, meta.MutationSnapshotLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Domain != homeConfig.Domain || info.HomeIncarnation != homeConfig.HomeIncarnation || info.HomeEpoch != homeConfig.HomeEpoch || info.Sequence != home.Sequence() || info.Records <= 1 || info.Bytes != uint64(stream.Len()) || info.XXH3 == "" {
		t.Fatalf("capture returned inconsistent info: %+v (bytes=%d, sequence=%d)", info, stream.Len(), home.Sequence())
	}
	return snapshotFailureFixture{engine: engine, home: homeConfig, namespace: namespace, inode: entry.Inode, xattr: value, wire: stream.Bytes(), info: info}
}

func (f snapshotFailureFixture) assertSourceUsable(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	entry, err := f.namespace.Lookup(1, "snapshot-seed")
	if err != nil || entry.Inode != f.inode {
		t.Fatalf("source seed changed: %+v, %v", entry, err)
	}
	got, err := f.namespace.GetXattr(ctx, f.inode, snapshotFailureXattr)
	if err != nil || !bytes.Equal(got, f.xattr) {
		t.Fatalf("source xattr changed: bytes=%d, err=%v", len(got), err)
	}
	entry, err = f.namespace.Create(ctx, 1, "after-failed-snapshots", meta.KindFile, 0o600, 31, 47)
	if err != nil {
		t.Fatalf("source no longer writable: %v", err)
	}
	if err := f.namespace.SetXattr(ctx, entry.Inode, "user.after", []byte{0, 0xff, 0x7f}, 0); err != nil {
		t.Fatalf("source xattr no longer writable: %v", err)
	}
	// Reopen a namespace view to check persistence rather than only the old RAM
	// snapshot. HomeWriter has already synchronized both new mutations.
	reopened, err := meta.OpenNamespace(ctx, f.engine)
	if err != nil {
		t.Fatal(err)
	}
	got, err = reopened.GetXattr(ctx, entry.Inode, "user.after")
	if err != nil || !bytes.Equal(got, []byte{0, 0xff, 0x7f}) {
		t.Fatalf("new source write was not readable: %x, %v", got, err)
	}
}

func TestMutationSnapshotPublicStreamFailures(t *testing.T) {
	fixture := newSnapshotFailureFixture(t)
	// Find application bytes supplied through SetXattr, without decoding the
	// private wire layout. Cutting at their end removes the remaining footer.
	payload := bytes.Index(fixture.wire, fixture.xattr)
	if payload < 0 || bytes.Count(fixture.wire, fixture.xattr) != 1 || payload+len(fixture.xattr) >= len(fixture.wire) {
		t.Fatal("captured stream did not contain one complete xattr followed by its tail")
	}
	badMagic := bytes.Clone(fixture.wire)
	badMagic[0] ^= 0x40
	badPayload := bytes.Clone(fixture.wire)
	badPayload[payload+len(fixture.xattr)/2] ^= 1
	foreignDomain, foreignIncarnation, foreignEpoch := fixture.home, fixture.home, fixture.home
	foreignDomain.Domain += "-other"
	foreignIncarnation.HomeIncarnation += "-other"
	foreignEpoch.HomeEpoch += "-other"
	cases := []struct {
		name   string
		wire   []byte
		home   meta.HomeConfig
		limits meta.MutationSnapshotLimits
		want   error
	}{
		{name: "empty", wire: fixture.wire[:0]},
		{name: "one-byte-prefix", wire: fixture.wire[:1]},
		{name: "short-prefix", wire: fixture.wire[:8]},
		{name: "before-xattr-value", wire: fixture.wire[:payload]},
		{name: "inside-xattr-value", wire: fixture.wire[:payload+len(fixture.xattr)/2]},
		{name: "after-xattr-without-footer", wire: fixture.wire[:payload+len(fixture.xattr)]},
		{name: "missing-last-byte", wire: fixture.wire[:len(fixture.wire)-1]},
		{name: "bad-magic", wire: badMagic},
		{name: "flipped-xattr-byte", wire: badPayload},
		{name: "trailing-byte", wire: append(bytes.Clone(fixture.wire), 0)},
		{name: "foreign-domain", wire: fixture.wire, home: foreignDomain, want: meta.ErrHomeEpoch},
		{name: "foreign-incarnation", wire: fixture.wire, home: foreignIncarnation, want: meta.ErrHomeEpoch},
		{name: "foreign-epoch", wire: fixture.wire, home: foreignEpoch, want: meta.ErrHomeEpoch},
		{name: "byte-limit", wire: fixture.wire, limits: meta.MutationSnapshotLimits{MaxBytes: int64(len(fixture.wire) - 1)}},
		{name: "record-limit", wire: fixture.wire, limits: meta.MutationSnapshotLimits{MaxRecords: fixture.info.Records - 1}},
		{name: "bucket-limit", wire: fixture.wire, limits: meta.MutationSnapshotLimits{MaxBuckets: 1}},
		{name: "record-size-limit", wire: fixture.wire, limits: meta.MutationSnapshotLimits{MaxRecordBytes: uint64(len(fixture.xattr) - 1)}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			home := test.home
			if home.Domain == "" {
				home = fixture.home
			}
			want := test.want
			if want == nil {
				want = meta.ErrMutationSnapshot
			}
			destination := filepath.Join(t.TempDir(), "replica")
			result, err := meta.InstallMutationSnapshot(context.Background(), bytes.NewReader(test.wire), home, meta.Options{Path: destination, Engine: meta.EngineNative}, test.limits)
			if !errors.Is(err, want) {
				t.Fatalf("install error = %v, want %v", err, want)
			}
			if result.Published || result.Durable {
				t.Fatalf("invalid stream was published: %+v", result)
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed install left destination: %v", err)
			}
		})
	}
	// A valid installation is the positive control for the exact same stream.
	destination := filepath.Join(t.TempDir(), "valid-replica")
	result, err := meta.InstallMutationSnapshot(context.Background(), bytes.NewReader(fixture.wire), fixture.home, meta.Options{Path: destination, Engine: meta.EngineNative}, meta.MutationSnapshotLimits{})
	if err != nil || !result.Published || !result.Durable || result.Info != fixture.info {
		t.Fatalf("valid stream install = %+v, %v", result, err)
	}
	base, err := meta.Open(meta.Options{Path: destination, Engine: meta.EngineNative})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := base.Close(); err != nil {
			t.Errorf("close reopened replica: %v", err)
		}
	})
	receipt, found, err := meta.ReadMutationSnapshotReceipt(context.Background(), base, fixture.home.Domain)
	if err != nil || !found || receipt != fixture.info {
		t.Fatalf("reopened snapshot receipt = %+v, %v, %v", receipt, found, err)
	}
	namespace, err := meta.OpenNamespace(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	if namespace.VolumeID() != fixture.namespace.VolumeID() {
		t.Fatalf("installed volume = %q, source = %q", namespace.VolumeID(), fixture.namespace.VolumeID())
	}
	xattr, err := namespace.GetXattr(context.Background(), fixture.inode, snapshotFailureXattr)
	if err != nil || !bytes.Equal(xattr, fixture.xattr) {
		t.Fatalf("reopened replica xattr = %d bytes, %v", len(xattr), err)
	}
	fixture.assertSourceUsable(t)
}

func TestMutationSnapshotPublicPreservesExistingDestination(t *testing.T) {
	fixture := newSnapshotFailureFixture(t)
	for _, kind := range []string{"file", "directory", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			destination := filepath.Join(root, "replica")
			marker := []byte("existing target must survive\x00\xff")
			markerPath := destination
			switch kind {
			case "file":
				if err := os.WriteFile(destination, marker, 0o600); err != nil {
					t.Fatal(err)
				}
			case "directory", "symlink":
				target := destination
				if kind == "symlink" {
					target = filepath.Join(root, "symlink-target")
				}
				if err := os.Mkdir(target, 0o700); err != nil {
					t.Fatal(err)
				}
				markerPath = filepath.Join(target, "marker")
				if err := os.WriteFile(markerPath, marker, 0o600); err != nil {
					t.Fatal(err)
				}
				if kind == "symlink" {
					if err := os.Symlink(target, destination); err != nil {
						t.Fatal(err)
					}
				}
			}
			before, err := os.Lstat(destination)
			if err != nil {
				t.Fatal(err)
			}
			result, err := meta.InstallMutationSnapshot(context.Background(), bytes.NewReader(fixture.wire), fixture.home, meta.Options{Path: destination, Engine: meta.EngineNative}, meta.MutationSnapshotLimits{})
			if !errors.Is(err, os.ErrExist) || result.Published || result.Durable {
				t.Fatalf("existing destination install = %+v, %v", result, err)
			}
			after, err := os.Lstat(destination)
			if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
				t.Fatalf("existing destination changed: before=%v, after=%v, err=%v", before, after, err)
			}
			got, err := os.ReadFile(markerPath)
			if err != nil || !bytes.Equal(got, marker) {
				t.Fatalf("existing contents changed: %q, %v", got, err)
			}
			if kind != "file" {
				entries, err := os.ReadDir(filepath.Dir(markerPath))
				if err != nil || len(entries) != 1 || entries[0].Name() != "marker" {
					t.Fatalf("existing directory contents changed: %v, %v", entries, err)
				}
			}
			if kind == "symlink" {
				link, err := os.Readlink(destination)
				if err != nil || link != filepath.Dir(markerPath) {
					t.Fatalf("existing symlink changed: %q, %v", link, err)
				}
			}
		})
	}
	fixture.assertSourceUsable(t)
}

type snapshotFailureWriter struct{ err error }

func (w snapshotFailureWriter) Write([]byte) (int, error) { return 0, w.err }

func TestMutationSnapshotPublicCaptureFailureKeepsSource(t *testing.T) {
	fixture := newSnapshotFailureFixture(t)
	sinkError := errors.New("snapshot sink rejected write")
	if _, err := meta.CaptureMutationSnapshot(context.Background(), fixture.engine, fixture.home, snapshotFailureWriter{err: sinkError}, meta.MutationSnapshotLimits{}); !errors.Is(err, sinkError) {
		t.Fatalf("capture sink error = %v, want %v", err, sinkError)
	}
	var short bytes.Buffer
	if _, err := meta.CaptureMutationSnapshot(context.Background(), fixture.engine, fixture.home, &short, meta.MutationSnapshotLimits{MaxBytes: int64(len(fixture.wire) - 1)}); !errors.Is(err, meta.ErrMutationSnapshot) {
		t.Fatalf("capture byte limit error = %v", err)
	}
	var recovered bytes.Buffer
	info, err := meta.CaptureMutationSnapshot(context.Background(), fixture.engine, fixture.home, &recovered, meta.MutationSnapshotLimits{})
	if err != nil || info != fixture.info || !bytes.Equal(recovered.Bytes(), fixture.wire) {
		t.Fatalf("capture could not be repeated after sink failure: %+v, %v", info, err)
	}
	fixture.assertSourceUsable(t)
}
