package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

func locatedRaw(data []byte, volume string) Ref {
	hash := Hash(data)
	return Ref{Hash: hash, RawSize: int64(len(data)), StoredSize: int64(len(data)), Codec: "raw", DataVolumeID: Hash([]byte(volume)), EncodedHash: hash}
}

func TestLocatedCDCReferencesRoundTripAndRejectInvalidLocators(t *testing.T) {
	left, right := []byte("first immutable leaf"), []byte("second immutable leaf")
	want := []Ref{locatedRaw(left, "volume-a"), locatedRaw(right, "volume-b")}
	parent, err := ManifestReference(Hash(append(append([]byte(nil), left...), right...)), int64(len(left)+len(right)), want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := LeafRefs(parent)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("located CDC roundtrip: %+v %v", got, err)
	}
	// The content identity is independent of where its children live.
	moved := append([]Ref(nil), want...)
	moved[0].DataVolumeID = Hash([]byte("another-volume"))
	other, err := ManifestReference(parent.Hash, parent.RawSize, moved)
	if err != nil || other.Hash != parent.Hash || other.Manifest == parent.Manifest {
		t.Fatalf("location changed content identity: %+v %v", other, err)
	}
	old := parent
	old.Manifest = "CFSCDC01" + old.Manifest[8:]
	if _, err := LeafRefs(old); err == nil {
		t.Fatal("accepted obsolete CDC manifest")
	}
	for end := 0; end < len(parent.Manifest); end++ {
		broken := parent
		broken.Manifest = parent.Manifest[:end]
		if _, err := LeafRefs(broken); err == nil {
			t.Fatalf("accepted manifest truncated at %d", end)
		}
	}
	for name, mutate := range map[string]func(*Ref){
		"missing encoded hash": func(r *Ref) { r.EncodedHash = "" },
		"missing volume":       func(r *Ref) { r.DataVolumeID = "" },
		"bad volume":           func(r *Ref) { r.DataVolumeID = "../volume" },
		"bad encoded hash":     func(r *Ref) { r.EncodedHash = "invalid" },
		"wrong raw encoding":   func(r *Ref) { r.EncodedHash = Hash([]byte("different")) },
		"staged":               func(r *Ref) { r.Codec = StagedCodec },
		"manifest leaf":        func(r *Ref) { r.Manifest = "unexpected" },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := want[0]
			mutate(&invalid)
			if err := ValidateLocation(invalid); err == nil {
				t.Fatal("accepted invalid location")
			}
			if _, err := ManifestReference(parent.Hash, parent.RawSize, []Ref{invalid, want[1]}); err == nil {
				t.Fatal("persisted invalid CDC leaf locator")
			}
		})
	}
	parent.DataVolumeID, parent.EncodedHash = want[0].DataVolumeID, want[0].EncodedHash
	if _, err := LeafRefs(parent); err == nil {
		t.Fatal("accepted locator on CDC parent")
	}
}

type referenceBackend struct {
	*backend.Memory
	canonical Ref
	winner    Ref
	puts      int
	probes    int
}

func (b *referenceBackend) ResolveChunkReference(ctx context.Context, hash string, size int64) (Ref, error) {
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	if b.canonical.Hash == "" {
		return Ref{}, backend.ErrNotFound
	}
	return b.canonical, nil
}

func (b *referenceBackend) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	b.puts++
	if b.winner.Hash != "" {
		b.canonical = b.winner
		return backend.ErrExists
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return io.ErrUnexpectedEOF
	}
	b.canonical = locatedRaw(data, "new-volume")
	return b.Memory.PutImmutable(ctx, key, bytes.NewReader(data), size)
}

func (b *referenceBackend) Get(context.Context, string) (io.ReadCloser, error) {
	b.probes++
	return nil, errors.New("canonical resolver must avoid payload probes")
}

func TestStorePreservesCanonicalLocatorOnCreateDedupAndConcurrentWinner(t *testing.T) {
	ctx := context.Background()
	data := bytes.Repeat([]byte("reused content"), 512)
	for _, mode := range []string{"new", "existing", "concurrent"} {
		t.Run(mode, func(t *testing.T) {
			objects := &referenceBackend{Memory: backend.NewMemory()}
			want := locatedRaw(data, "new-volume")
			if mode != "new" {
				// Existing and concurrent winners may use another codec and volume.
				want.DataVolumeID = Hash([]byte("canonical-volume"))
				want.Codec, want.StoredSize, want.EncodedHash = "gzip", 100, Hash([]byte("canonical-gzip"))
				if mode == "existing" {
					objects.canonical = want
				} else {
					objects.winner = want
				}
			}
			store := &Store{Backend: objects, Codec: codec.Raw{}}
			got, err := store.Put(ctx, data)
			if err != nil || got != want {
				t.Fatalf("canonical result = %+v, want %+v: %v", got, want, err)
			}
			again, err := store.Put(ctx, data)
			if err != nil || again != want || objects.probes != 0 {
				t.Fatalf("repeat write/probe = %+v/%d: %v", again, objects.probes, err)
			}
			wantPuts := 1
			if mode == "existing" {
				wantPuts = 0
			}
			if objects.puts != wantPuts {
				t.Fatalf("duplicate payload writes = %d, want %d", objects.puts, wantPuts)
			}
		})
	}
}

func TestStoreRejectsIncorrectCanonicalReference(t *testing.T) {
	data := []byte("canonical content")
	valid := locatedRaw(data, "volume")
	for name, mutate := range map[string]func(*Ref){
		"hash":    func(r *Ref) { r.Hash = Hash([]byte("other")) },
		"size":    func(r *Ref) { r.RawSize++ },
		"staged":  func(r *Ref) { r.Codec = StagedCodec },
		"partial": func(r *Ref) { r.EncodedHash = "" },
		"codec":   func(r *Ref) { r.Codec = "unknown" },
	} {
		t.Run(name, func(t *testing.T) {
			ref := valid
			mutate(&ref)
			objects := &referenceBackend{Memory: backend.NewMemory(), canonical: ref}
			store := &Store{Backend: objects, Codec: codec.Raw{}}
			if _, err := store.Put(context.Background(), data); err == nil || objects.puts != 0 {
				t.Fatalf("invalid winner accepted or uploaded: %v/%d", err, objects.puts)
			}
		})
	}
}

type representationBackend struct {
	*referenceBackend
	representations int
}

func (b *representationBackend) PutChunk(ctx context.Context, ref Ref, r io.Reader) error {
	encoded, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if _, err := DecodeVerified(ctx, ref, encoded); err != nil {
		return err
	}
	b.representations++
	key, err := Key(ref.Hash)
	if err != nil {
		return err
	}
	if err := b.Memory.PutImmutable(ctx, key, bytes.NewReader(encoded), ref.StoredSize); err != nil {
		return err
	}
	ref.DataVolumeID, ref.EncodedHash = Hash([]byte("representation-volume")), Hash(encoded)
	b.canonical = ref
	return nil
}

func TestStorePassesOriginalIdentityToRepresentationBackend(t *testing.T) {
	ctx := context.Background()
	objects := &representationBackend{referenceBackend: &referenceBackend{Memory: backend.NewMemory()}}
	store := &Store{Backend: objects, Codec: mustGzip(t)}
	raw := bytes.Repeat([]byte("compressible original content"), 1024)
	ref, err := store.Put(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	if ref.Codec != "gzip" || ref.Hash != Hash(raw) || ref.RawSize != int64(len(raw)) || ref.StoredSize >= ref.RawSize || ref.DataVolumeID == "" {
		t.Fatalf("original identity or locator lost: %+v", ref)
	}
	again, err := store.Put(ctx, raw)
	if err != nil || again != ref || objects.representations != 1 || objects.puts != 0 || objects.probes != 0 {
		t.Fatalf("duplicate or opaque publication: %+v %v representations=%d opaque=%d probes=%d", again, err, objects.representations, objects.puts, objects.probes)
	}
	key, _ := Key(ref.Hash)
	r, err := objects.Memory.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := io.ReadAll(r)
	closeErr := r.Close()
	if err != nil || closeErr != nil || Hash(encoded) != ref.EncodedHash {
		t.Fatalf("encoded bytes/hash mismatch: %v/%v", err, closeErr)
	}
	decoded, err := DecodeVerified(ctx, ref, encoded)
	if err != nil || !bytes.Equal(decoded, raw) {
		t.Fatalf("representation readback: %v", err)
	}
}
