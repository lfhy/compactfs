package replica

import (
	"bytes"
	"context"
	"errors"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// Explicit callback inputs test native comparison, not Authority provenance.
// The real owner/barrier consumer is covered separately by the HashiCorp test.
func TestNamespaceSnapshotVerifyReadOnlyZeroAndCommittedTail(t *testing.T) {
	image, proof := namespaceStartupReplayFixture(t)
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		for _, tail := range []bool{false, true} {
			name := kind + map[bool]string{false: "/zero", true: "/tail"}[tail]
			t.Run(name, func(t *testing.T) {
				installed := proof
				if !tail {
					installed.Applied, installed.Entries = image.Applied, nil
				}
				engine := installNamespaceStartupReplay(t, image, installed, kind)
				root := privateNamespaceReplayRoot(t)
				replay := clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: installed.Applied, Entries: installed.Entries}
				if !tail {
					// Other domains can put the source global Last above this marker.
					replay.SourceLast += 37
				}
				before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
				for attempt := 0; attempt < 2; attempt++ {
					if err := engine.verifySnapshotReplay(context.Background(), image, replay); err != nil {
						t.Fatal(err)
					}
				}
				if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
					t.Fatal("online verification changed active native bytes")
				}
				if engine.restoreReceipt != nil {
					t.Fatal("online verification minted a startup receipt")
				}
				assertNamespaceReplayScratchEmpty(t, root)
			})
		}
	}
}

func TestNamespaceSnapshotVerifyRejectsBoundsAndUncommittedContents(t *testing.T) {
	image, proof := namespaceStartupReplayFixture(t)
	for _, name := range []string{"version", "source-before-image", "entry-before-source-last", "wrong-target", "empty-tail", "wrong-domain", "abort", "out-of-order", "missing-prefix", "malformed-payload", "image-version", "image-domain", "empty-image", "changed-contents"} {
		t.Run(name, func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, image, proof, meta.EngineBolt)
			root := privateNamespaceReplayRoot(t)
			candidate := image
			replay := clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: append([]clustermeta.Entry(nil), proof.Entries...)}
			switch name {
			case "version":
				replay.Version++
			case "source-before-image":
				replay.SourceLast = image.Applied - 1
			case "entry-before-source-last":
				replay.SourceLast = replay.Entries[0].Sequence
			case "wrong-target":
				replay.Applied++
			case "empty-tail":
				replay.Entries = nil
			case "wrong-domain":
				replay.Entries[0].Domain = "placement"
			case "abort":
				replay.Entries[0].Decision = "abort"
			case "out-of-order":
				replay.Entries[0], replay.Entries[1] = replay.Entries[1], replay.Entries[0]
			case "missing-prefix":
				replay.Entries = replay.Entries[1:]
			case "malformed-payload":
				replay.Entries[0].Payload = []byte("malformed")
			case "image-version":
				candidate.Version++
			case "image-domain":
				candidate.Domain = "placement"
			case "empty-image":
				candidate.Payload = nil
			case "changed-contents":
				if err := engine.Base().Update(context.Background(), func(tx meta.Tx) error {
					return tx.Put([]byte("uncommitted-online-record"), []byte("key"), []byte("value"))
				}); err != nil {
					t.Fatal(err)
				}
			}
			before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
			if err := engine.verifySnapshotReplay(context.Background(), candidate, replay); err == nil {
				t.Fatal("invalid native comparison accepted")
			}
			if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("rejected verification changed active native bytes")
			}
			if engine.restoreReceipt != nil {
				t.Fatal("rejected verification minted a receipt")
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}

func TestNamespaceSnapshotVerifyCancellationReleasesScratch(t *testing.T) {
	image, proof := namespaceStartupReplayFixture(t)
	for _, during := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "during-current-snapshot"}[during], func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, image, proof, meta.EngineBolt)
			root := privateNamespaceReplayRoot(t)
			before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			verifier := engine
			if during {
				verifier = &Engine{base: &namespaceReplayCancelSnapshot{Engine: engine.Base(), cancel: cancel}, domain: engine.domain}
			} else {
				cancel()
			}
			err := verifier.verifySnapshotReplay(ctx, image, clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: proof.Entries})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled online comparison=%v", err)
			}
			if verifier.restoreReceipt != nil {
				t.Fatal("canceled verification minted a receipt")
			}
			if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("canceled verification changed active native bytes")
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}

func TestNamespaceSnapshotVerifyZeroDeltaStillChecksContents(t *testing.T) {
	image, _ := namespaceStartupReplayFixture(t)
	engine := installNamespaceStartupReplay(t, image, clustermeta.SnapshotStartupReplayProof{Version: 1, Applied: image.Applied}, meta.EngineBolt)
	if err := engine.Base().Update(context.Background(), func(tx meta.Tx) error {
		return tx.Put([]byte("uncommitted-zero-delta-record"), []byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}
	root := privateNamespaceReplayRoot(t)
	before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
	if err := engine.verifySnapshotReplay(context.Background(), image, clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: image.Applied}); err == nil {
		t.Fatal("zero delta skipped full native comparison")
	}
	if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
		t.Fatal("rejected zero-delta comparison modified native bytes")
	}
	if engine.restoreReceipt != nil {
		t.Fatal("zero-delta comparison minted a receipt")
	}
	assertNamespaceReplayScratchEmpty(t, root)
}
