package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestExternalWritePreservesBackendAndJournalPreimages(t *testing.T) {

	// A structural match against the retained snapshot image is proof of an
	// equal version only while the hash agrees; any difference must fall back to
	// the canonical encoding instead of being accepted or rejected early.
	t.Run("version-image", func(t *testing.T) {
		ref := chunk.Ref{Hash: strings.Repeat("a", 64), Codec: "raw", RawSize: 4096, StoredSize: 4096, EncodedHash: strings.Repeat("b", 64)}
		entry := meta.Entry{Inode: 7, Parent: 1, Name: "f", Kind: meta.KindFile, Mode: 0o644, Size: 4096,
			ModTime: time.Unix(10, 20).UTC(), ChangeTime: time.Unix(10, 20).UTC(), Chunks: []chunk.Ref{ref},
			Xattrs: map[string][]byte{"user.a": {1, 2}}}
		version := ExternalVersion(entry)
		if !sameExternalVersionImage(entry, version, version, entry) {
			t.Fatal("exact retained image was not accepted")
		}
		if !sameExternalVersionImage(entry, version, "", meta.Entry{}) {
			t.Fatal("hash fallback rejected the exact entry")
		}
		// Nlink is deliberately outside ExternalVersion, so a structural
		// difference must still be accepted through the canonical hash.
		linked := entry
		linked.Nlink = 2
		if !sameExternalVersionImage(linked, version, version, entry) {
			t.Fatal("Nlink-only difference did not fall back to the version hash")
		}
		for name, changed := range map[string]meta.Entry{
			"chunk": func() meta.Entry {
				next := entry
				next.Chunks = []chunk.Ref{ref}
				next.Chunks[0].Hash = strings.Repeat("c", 64)
				return next
			}(),
			"xattr": func() meta.Entry {
				next := entry
				next.Xattrs = map[string][]byte{"user.a": {1, 2, 3}}
				return next
			}(),
			"mtime": func() meta.Entry {
				next := entry
				next.ModTime = next.ModTime.Add(time.Second)
				return next
			}(),
		} {
			if sameExternalVersionImage(changed, version, version, entry) {
				t.Fatalf("%s change was accepted against the retained image", name)
			}
		}
	})

	for _, mode := range []string{"backend", "journal"} {
		for _, staged := range []bool{false, true} {
			if mode == "journal" && !staged {
				continue
			}
			t.Run(fmt.Sprintf("%s/staged=%t", mode, staged), func(t *testing.T) {
				ctx := context.Background()
				fs := newHistoryFixture(t, staged, option.WithHistory(option.HistoryConfig{Mode: mode}))
				file, err := fs.CreateFile(ctx, 1, "external", 0)
				if err != nil {
					t.Fatal(err)
				}
				original := bytes.Repeat([]byte("old"), 300)
				if _, err := file.WriteAt(ctx, original, 0); err != nil {
					t.Fatal(err)
				}
				before, err := file.ExternalSnapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				replacement := bytes.Repeat([]byte("new"), 300)
				ref, err := fs.chunks.Put(ctx, replacement)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.CommitExternal(ctx, ExternalVersion(before), int64(len(replacement)), []ExternalChunk{{Index: 0, Ref: ref}}); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				versions, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
				if err != nil || len(versions) != 2 {
					t.Fatalf("external write did not retain its predecessor: versions=%d error=%v", len(versions), err)
				}
				preimage := versions[len(versions)-1]
				if ExternalVersion(preimage.Entry) != ExternalVersion(before) {
					t.Fatal("external history preimage differs from the committed predecessor")
				}
				for _, ref := range preimage.References() {
					if ref.Codec == chunk.StagedCodec {
						t.Fatal("external history retained a local raw dependency")
					}
				}
				restored, err := fs.RestoreVersion(ctx, preimage.ID, 1, "preimage", false)
				if err != nil {
					t.Fatal(err)
				}
				readHistoryFile(t, fs, restored.Inode, original)
				readHistoryFile(t, fs, file.Inode(), replacement)
			})
		}
	}
}

func TestExternalLogicalVersionIgnoresRepresentationOnlyChanges(t *testing.T) {
	raw := strings.Repeat("a", 64)
	entry := meta.Entry{Inode: 7, Parent: 1, Name: "logical", Kind: meta.KindFile, Mode: 0o644, Size: 64,
		Chunks: []chunk.Ref{{Hash: chunk.Hash([]byte(raw)), RawSize: 64, StoredSize: 64, Codec: "raw", DataVolumeID: strings.Repeat("b", 64), EncodedHash: chunk.Hash([]byte(raw))}}}
	version := ExternalLogicalVersion(entry)
	compacted := entry
	compacted.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
	compacted.Chunks[0].Codec = "gzip"
	compacted.Chunks[0].StoredSize = 12
	compacted.Chunks[0].EncodedHash = strings.Repeat("c", 64)
	if ExternalLogicalVersion(compacted) != version || !ExternalVersionMatches(compacted, version) {
		t.Fatal("representation-only replacement changed the logical direct token")
	}
	if ExternalVersion(compacted) == ExternalVersion(entry) {
		t.Fatal("strict external version unexpectedly ignored representation replacement")
	}
	changed := compacted
	changed.Chunks = append([]chunk.Ref(nil), compacted.Chunks...)
	changed.Chunks[0].Hash = chunk.Hash([]byte("different"))
	if ExternalVersionMatches(changed, version) {
		t.Fatal("logical token accepted a different raw identity")
	}
}

type externalFailEngine struct {
	meta.Engine
	remaining atomic.Int32
}

func (e *externalFailEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if e.remaining.Add(-1) == 0 {
		return errors.New("injected metadata publication failure")
	}
	return e.Engine.Update(ctx, fn)
}

func TestExternalWriteFailureKeepsOldReferencesAndHistoryReadable(t *testing.T) {
	for _, failUpdate := range []int32{1, 2} {
		t.Run(fmt.Sprint(failUpdate), func(t *testing.T) {
			ctx := context.Background()
			fs := newHistoryFixture(t, false)
			file, err := fs.CreateFile(ctx, 1, "external-failure", 0)
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Repeat([]byte("durable"), 100)
			if _, err := file.WriteAt(ctx, original, 0); err != nil {
				t.Fatal(err)
			}
			before, err := file.ExternalSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := fs.chunks.Put(ctx, bytes.Repeat([]byte("replace"), 100))
			if err != nil {
				t.Fatal(err)
			}
			base := fs.namespace.Store().Engine
			fault := &externalFailEngine{Engine: base}
			fault.remaining.Store(failUpdate)
			fs.namespace.Store().Engine = fault
			_, commitErr := file.CommitExternal(ctx, ExternalVersion(before), before.Size, []ExternalChunk{{Index: 0, Ref: ref}})
			fs.namespace.Store().Engine = base
			if commitErr == nil || !strings.Contains(commitErr.Error(), "injected") {
				t.Fatalf("metadata failure did not reach external publication: %v", commitErr)
			}
			after, err := fs.namespace.Get(file.Inode())
			if err != nil || ExternalVersion(after) != ExternalVersion(before) {
				t.Fatalf("failed external write changed the authoritative inode: %v", err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			readHistoryFile(t, fs, file.Inode(), original)
			versions, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
			if err != nil {
				t.Fatal(err)
			}
			if failUpdate == 2 {
				preimage := versions[len(versions)-1]
				restored, err := fs.RestoreVersion(ctx, preimage.ID, 1, "failed-write-preimage", false)
				if err != nil {
					t.Fatal(err)
				}
				readHistoryFile(t, fs, restored.Inode, original)
			}
		})
	}
}

func TestExternalWriteVersionConflictDoesNotReplaceNewerData(t *testing.T) {
	ctx := context.Background()
	fs := newHistoryFixture(t, false)
	file, err := fs.CreateFile(ctx, 1, "versioned-external", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	if _, err := file.WriteAt(ctx, []byte("first"), 0); err != nil {
		t.Fatal(err)
	}
	before, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("newer"), 0); err != nil {
		t.Fatal(err)
	}
	versions, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := fs.chunks.Put(ctx, []byte("stale"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.CommitExternal(ctx, ExternalVersion(before), 5, []ExternalChunk{{Index: 0, Ref: ref}}); err == nil {
		t.Fatal("stale external lease replaced a newer file version")
	}
	after, err := fs.HistoryVersions(ctx, meta.HistoryQuery{Inode: file.Inode()})
	if err != nil || len(after) != len(versions) {
		t.Fatalf("rejected stale write changed history: versions=%d error=%v", len(after), err)
	}
	got := make([]byte, 5)
	if _, err := file.ReadAt(ctx, got, 0); err != nil || string(got) != "newer" {
		t.Fatalf("stale write changed published bytes: %q error=%v", got, err)
	}
}

func TestExternalAdmissionRequiresStrictMetadataEngine(t *testing.T) {
	ctx := context.Background()
	fs := newHistoryFixture(t, false)
	file, err := fs.CreateFile(ctx, 1, "admission", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	before, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := fs.chunks.Put(ctx, []byte("fenced"))
	if err != nil {
		t.Fatal(err)
	}
	called := false
	_, err = file.CommitExternalBeforeAdmitted(ctx, ExternalVersion(before), 6, []ExternalChunk{{Index: 0, Ref: ref}}, time.Time{}, func(context.Context) error {
		called = true
		return nil
	})
	if err == nil || called {
		t.Fatalf("non-strict engine reported admission success: called=%t error=%v", called, err)
	}
	if after, err := file.ExternalSnapshot(ctx); err != nil || ExternalVersion(after) != ExternalVersion(before) {
		t.Fatalf("unsupported admission changed the file: %v", err)
	}
}
