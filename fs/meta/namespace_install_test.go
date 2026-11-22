package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

type namespaceInstallFixture struct {
	image   []byte
	names   map[string]string
	volumes map[string]string
	formats map[string]fsformat.Volume
}

func newNamespaceInstallFixture(t *testing.T) namespaceInstallFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	source := filepath.Join(root, "source.db")
	engine, err := OpenBolt(source, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := EnsureNamespaces(ctx, engine, map[string]string{"team-a": "a", "team-b": "b"}); err != nil {
		t.Fatal(err)
	}
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	fixture := namespaceInstallFixture{
		names:   map[string]string{"": "default", "a": "team-a", "b": "team-b"},
		volumes: make(map[string]string),
		formats: make(map[string]fsformat.Volume),
	}
	for _, id := range []string{"", "a", "b"} {
		view, err := Scope(engine, id)
		if err != nil {
			t.Fatal(err)
		}
		format, err := EnsureFormat(ctx, view, volumeFormat)
		if err != nil {
			t.Fatal(err)
		}
		namespace, err := OpenNamespace(ctx, view)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := namespace.Create(ctx, 1, "file-"+id, KindFile, 0o600, 1, 1); err != nil {
			t.Fatal(err)
		}
		fixture.volumes[id] = namespace.VolumeID()
		fixture.formats[id] = format
	}
	var marker [8]byte
	binary.BigEndian.PutUint64(marker[:], 7)
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put(replicatedMarkerBucket, []byte("namespace"), marker[:])
	}); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := snapshotImage(ctx, engine, &image); err != nil {
		t.Fatal(err)
	}
	fixture.image = image.Bytes()
	return fixture
}

func TestCheckNamespaceSnapshotValidatesWithoutPublishing(t *testing.T) {
	ctx := context.Background()
	fixture := newNamespaceInstallFixture(t)
	digest := sha256.Sum256(fixture.image)
	expected := NamespaceExpectation{
		Domain: "namespace", AppliedSequence: 7,
		Bytes: int64(len(fixture.image)), SHA256: hex.EncodeToString(digest[:]),
		Volumes: fixture.volumes, Formats: fixture.formats,
	}
	info, err := CheckNamespaceSnapshot(ctx, bytes.NewReader(fixture.image), expected, NamespaceLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Bytes != int64(len(fixture.image)) || info.SHA256 != expected.SHA256 ||
		info.Namespaces != len(fixture.names) || info.Records < len(fixture.names) ||
		len(info.VolumeIDs) != len(fixture.volumes) || info.Published || info.Durable {
		t.Fatalf("namespace snapshot check info=%+v", info)
	}
	for id, want := range fixture.volumes {
		if got := info.VolumeIDs[id]; got != want {
			t.Fatalf("namespace %q volume=%q want=%q", id, got, want)
		}
	}
}

func TestCheckNamespaceSnapshotRejectsMalformedImages(t *testing.T) {
	ctx := context.Background()
	fixture := newNamespaceInstallFixture(t)
	digest := sha256.Sum256(fixture.image)
	valid := NamespaceExpectation{
		Domain: "namespace", AppliedSequence: 7,
		Bytes: int64(len(fixture.image)), SHA256: hex.EncodeToString(digest[:]),
	}
	tests := []struct {
		name  string
		image []byte
		want  NamespaceExpectation
	}{
		{name: "empty", image: nil, want: valid},
		{name: "truncated", image: fixture.image[:len(fixture.image)-1], want: valid},
		{name: "wrong size", image: fixture.image, want: func() NamespaceExpectation { value := valid; value.Bytes++; return value }()},
		{name: "wrong digest", image: fixture.image, want: func() NamespaceExpectation {
			value := valid
			value.SHA256 = strings.Repeat("0", sha256.Size*2)
			return value
		}()},
		{name: "wrong domain watermark", image: fixture.image, want: func() NamespaceExpectation { value := valid; value.AppliedSequence++; return value }()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := CheckNamespaceSnapshot(ctx, bytes.NewReader(test.image), test.want, NamespaceLimits{}); err == nil {
				t.Fatal("malformed namespace snapshot was accepted")
			}
		})
	}
}

func TestCheckNamespaceSnapshotHonorsCancellation(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := CheckNamespaceSnapshot(ctx, bytes.NewReader(fixture.image), NamespaceExpectation{Domain: "namespace"}, NamespaceLimits{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled namespace snapshot check: %v", err)
	}
}

func TestInstallFreshNamespaceAllEngines(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	digest := sha256.Sum256(fixture.image)
	digestHex := hex.EncodeToString(digest[:])
	ctx := context.Background()
	for _, kind := range []string{EngineBolt, EnginePebble, EngineNative} {
		t.Run(kind, func(t *testing.T) {
			destination := filepath.Join(t.TempDir(), "target")
			info, err := InstallFreshNamespace(ctx, bytes.NewReader(fixture.image), Options{Path: destination, Engine: kind}, NamespaceExpectation{
				Domain:          "namespace",
				AppliedSequence: 7,
				Bytes:           int64(len(fixture.image)),
				SHA256:          digestHex,
				Volumes:         fixture.volumes,
				Formats:         fixture.formats,
			}, NamespaceLimits{})
			if err != nil {
				t.Fatal(err)
			}
			if info.Bytes != int64(len(fixture.image)) || info.Namespaces != 3 || info.Records < 6 || info.SHA256 != digestHex ||
				!info.Published || !info.Durable {
				t.Fatalf("install info=%+v image=%d", info, len(fixture.image))
			}
			engine, err := Open(Options{Path: destination, Engine: kind})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			names, err := ReadNamespaces(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			if len(names) != len(fixture.names) {
				t.Fatalf("namespaces=%v", names)
			}
			if sequence, err := ReadReplicatedSequence(ctx, engine, "namespace"); err != nil || sequence != 7 {
				t.Fatalf("sequence=%d err=%v", sequence, err)
			}
			for id, name := range fixture.names {
				if names[name] != id {
					t.Fatalf("namespace %q=%q missing from %v", name, id, names)
				}
				view, err := Scope(engine, id)
				if err != nil {
					t.Fatal(err)
				}
				format, found, err := ReadFormat(ctx, view)
				if err != nil || !found || format != fixture.formats[id] {
					t.Fatalf("namespace %q format=%+v found=%v err=%v", id, format, found, err)
				}
				namespace, err := OpenNamespace(ctx, view)
				if err != nil {
					t.Fatal(err)
				}
				if namespace.VolumeID() != fixture.volumes[id] || len(namespace.Snapshot().Entries) != 2 {
					t.Fatalf("namespace %q volume=%s entries=%d", id, namespace.VolumeID(), len(namespace.Snapshot().Entries))
				}
			}
			if _, err := InstallFreshNamespace(ctx, bytes.NewReader(fixture.image), Options{Path: destination, Engine: kind}, NamespaceExpectation{
				Domain: "namespace", AppliedSequence: 7,
			}, NamespaceLimits{}); !errors.Is(err, os.ErrExist) {
				t.Fatalf("second install=%v", err)
			}
		})
	}
}

func TestInstallFreshNamespaceRejectsBadExpectations(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	digest := sha256.Sum256(fixture.image)
	digestHex := hex.EncodeToString(digest[:])
	badDigest := digestHex
	if badDigest[0] == '0' {
		badDigest = "1" + badDigest[1:]
	} else {
		badDigest = "0" + badDigest[1:]
	}
	ctx := context.Background()
	badVolume := make(map[string]string, len(fixture.volumes))
	for id, volume := range fixture.volumes {
		badVolume[id] = volume
	}
	badVolume["a"] = chunk.Hash([]byte("foreign volume"))
	badFormat := make(map[string]fsformat.Volume, len(fixture.formats))
	for id, format := range fixture.formats {
		badFormat[id] = format
	}
	foreign, err := fsformat.New(128 << 10)
	if err != nil {
		t.Fatal(err)
	}
	badFormat["b"] = foreign
	missingVolume := map[string]string{"": fixture.volumes[""]}
	for _, test := range []struct {
		name     string
		image    []byte
		expected NamespaceExpectation
		limits   NamespaceLimits
	}{
		{name: "marker", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 8}},
		{name: "domain", image: fixture.image, expected: NamespaceExpectation{Domain: "other", AppliedSequence: 7}},
		{name: "volume", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Volumes: badVolume}},
		{name: "format", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Formats: badFormat}},
		{name: "incomplete volume map", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Volumes: missingVolume}},
		{name: "empty volume map", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Volumes: map[string]string{}}},
		{name: "truncated", image: fixture.image[:len(fixture.image)/2], expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7}},
		{name: "size bound", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7}, limits: NamespaceLimits{MaxBytes: int64(len(fixture.image)) - 1}},
		{name: "record bound", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7}, limits: NamespaceLimits{MaxRecords: 1}},
		{name: "exact size mismatch", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Bytes: int64(len(fixture.image)) + 1, SHA256: digestHex}},
		{name: "digest mismatch", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, Bytes: int64(len(fixture.image)), SHA256: badDigest}},
		{name: "digest without size", image: fixture.image, expected: NamespaceExpectation{Domain: "namespace", AppliedSequence: 7, SHA256: digestHex}},
	} {
		t.Run(test.name, func(t *testing.T) {
			destination := filepath.Join(t.TempDir(), "target")
			if _, err := InstallFreshNamespace(ctx, bytes.NewReader(test.image), Options{Path: destination, Engine: EngineNative}, test.expected, test.limits); err == nil {
				t.Fatal("invalid namespace snapshot installed")
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed install published destination: %v", err)
			}
		})
	}
}

func TestInstallFreshNamespaceRejectsStagedChunksAndEmptyStream(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	source := filepath.Join(root, "source.db")
	engine, err := OpenBolt(source, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureFormat(ctx, engine, volumeFormat); err != nil {
		t.Fatal(err)
	}
	namespace, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "staged", KindFile, 0o600, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	entry.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("staged")), RawSize: 6, StoredSize: 6, Codec: chunk.StagedCodec}}
	if err := namespace.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if stored, err := (&EngineStore{Engine: engine}).Load(ctx); err != nil || len(stored.Entries) != 2 || len(stored.Entries[entry.Inode].Chunks) != 1 {
		t.Fatalf("source entries=%d chunks=%d err=%v", len(stored.Entries), len(stored.Entries[entry.Inode].Chunks), err)
	}
	var image bytes.Buffer
	if err := snapshotImage(ctx, engine, &image); err != nil {
		t.Fatal(err)
	}
	imagePath := filepath.Join(t.TempDir(), "staged-image.db")
	if err := os.WriteFile(imagePath, image.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if inspection, err := InspectBoltFile(ctx, imagePath); err != nil || inspection.StagedChunks != 1 {
		t.Fatalf("staged image inspection=%+v err=%v", inspection, err)
	}
	destination := filepath.Join(t.TempDir(), "target")
	if _, err := InstallFreshNamespace(ctx, bytes.NewReader(image.Bytes()), Options{Path: destination, Engine: EngineNative}, NamespaceExpectation{Domain: "namespace"}, NamespaceLimits{}); err == nil {
		t.Fatal("staged raw image installed")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged install published destination: %v", err)
	}
	if _, err := InstallFreshNamespace(ctx, bytes.NewReader(nil), Options{Path: destination, Engine: EngineNative}, NamespaceExpectation{Domain: "namespace"}, NamespaceLimits{}); err == nil {
		t.Fatal("empty image installed")
	}
}

func TestInstallFreshNamespacePreservesExistingDestination(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	destination := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(destination, []byte("existing user data"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{EngineBolt, EngineNative} {
		if _, err := InstallFreshNamespace(context.Background(), bytes.NewReader(fixture.image), Options{Path: destination, Engine: engine}, NamespaceExpectation{
			Domain: "namespace", AppliedSequence: 7,
		}, NamespaceLimits{}); !errors.Is(err, os.ErrExist) {
			t.Fatalf("existing destination install with %s=%v", engine, err)
		}
	}
	got, err := os.ReadFile(destination)
	if err != nil || string(got) != "existing user data" {
		t.Fatalf("existing destination changed: %q %v", got, err)
	}
}

func newNamespaceChunkImage(t *testing.T, index uint64, ref chunk.Ref) []byte {
	t.Helper()
	ctx := context.Background()
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "source.db"), BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureFormat(ctx, engine, volumeFormat); err != nil {
		t.Fatal(err)
	}
	namespace, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "file", KindFile, 0o600, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeChunkRef(ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte(chunksBucket), chunkKey(entry.Inode, index), encoded)
	}); err != nil {
		t.Fatal(err)
	}
	var marker [8]byte
	binary.BigEndian.PutUint64(marker[:], 7)
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put(replicatedMarkerBucket, []byte("namespace"), marker[:])
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err := snapshotImage(ctx, engine, &image); err != nil {
		t.Fatal(err)
	}
	return image.Bytes()
}

func TestInstallFreshNamespaceRejectsMalformedChunkManifests(t *testing.T) {
	for _, test := range []struct {
		name  string
		index uint64
		ref   chunk.Ref
		limit NamespaceLimits
	}{
		{
			name: "nonempty sparse reference",
			ref:  chunk.Ref{Hash: "", RawSize: 1, StoredSize: 1},
		},
		{
			name:  "huge sparse index",
			index: 1 << 32,
			limit: NamespaceLimits{MaxManifestSlots: 1024},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			image := newNamespaceChunkImage(t, test.index, test.ref)
			destination := filepath.Join(t.TempDir(), "target")
			if _, err := InstallFreshNamespace(context.Background(), bytes.NewReader(image), Options{Path: destination, Engine: EngineNative}, NamespaceExpectation{
				Domain: "namespace", AppliedSequence: 7,
			}, test.limit); err == nil {
				t.Fatal("malformed chunk manifest installed")
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("malformed manifest published destination: %v", err)
			}
		})
	}
}

func TestInstallFreshNamespaceRejectsTrailingPage(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	pageSize := int(binary.NativeEndian.Uint32(fixture.image[24:28]))
	if pageSize < 1024 {
		t.Fatalf("invalid fixture page size %d", pageSize)
	}
	image := append(append([]byte(nil), fixture.image...), make([]byte, pageSize)...)
	destination := filepath.Join(t.TempDir(), "target")
	if _, err := InstallFreshNamespace(context.Background(), bytes.NewReader(image), Options{Path: destination, Engine: EngineBolt}, NamespaceExpectation{
		Domain: "namespace", AppliedSequence: 7,
	}, NamespaceLimits{}); err == nil {
		t.Fatal("namespace image with trailing page installed")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("trailing page published destination: %v", err)
	}
}

type cancelAfterRead struct {
	reader io.Reader
	cancel context.CancelFunc
}

func (r *cancelAfterRead) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.cancel()
	return n, err
}

func TestInstallFreshNamespaceHonorsCancellation(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	for _, test := range []struct {
		name   string
		reader func(context.CancelFunc) io.Reader
		cancel bool
	}{
		{name: "before read", reader: func(context.CancelFunc) io.Reader { return bytes.NewReader(fixture.image) }, cancel: true},
		{name: "after read", reader: func(cancel context.CancelFunc) io.Reader {
			return &cancelAfterRead{reader: bytes.NewReader(fixture.image), cancel: cancel}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			parent := t.TempDir()
			destination := filepath.Join(parent, "target")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader := test.reader(cancel)
			if test.cancel {
				cancel()
			}
			if _, err := InstallFreshNamespace(ctx, reader, Options{Path: destination, Engine: EngineNative}, NamespaceExpectation{
				Domain: "namespace", AppliedSequence: 7,
			}, NamespaceLimits{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled install=%v", err)
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("cancelled install published destination: %v", err)
			}
			entries, err := os.ReadDir(parent)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("cancelled install left temporary entries: %v", entries)
			}
		})
	}
}
