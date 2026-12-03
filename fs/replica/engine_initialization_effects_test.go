package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

const namespaceInitializationTestIdentity = "clusterstore/v1:namespace-init-source"

func namespaceInitializationEffectsFixture(t *testing.T) (clustermeta.SnapshotDomain, clustermeta.SnapshotStartupReplayProof) {
	t.Helper()
	source := newNamespaceSnapshotTestNode(t)
	image := captureLocalNamespaceDomain(t, source.ctx, source.authority)
	for attempt := 0; attempt < 2; attempt++ {
		volume, found, err := meta.ReadFormat(source.ctx, source.engine)
		if err != nil || !found {
			t.Fatal("source format missing", err)
		}
		if _, err := meta.EnsureFormat(source.ctx, source.engine, volume); err != nil {
			t.Fatal(err)
		}
		if err := meta.EnsureBackendIdentity(source.ctx, source.engine, namespaceInitializationTestIdentity); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := source.authority.CaptureAuthoritySnapshotImage(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	current, err := clustermeta.DecodeAuthoritySnapshotImage(raw)
	if err != nil {
		t.Fatal(err)
	}
	proof := clustermeta.SnapshotStartupReplayProof{Version: 1, Applied: current.DomainApplied[image.Domain]}
	for _, entry := range current.Journal {
		if entry.Sequence > image.Applied && entry.Domain == image.Domain && entry.Decision == "commit" {
			entry.Payload = bytes.Clone(entry.Payload)
			proof.Entries = append(proof.Entries, entry)
		}
	}
	if len(proof.Entries) != 4 {
		t.Fatalf("expected actual Ensure empty/put/empty/empty commands, got %d", len(proof.Entries))
	}
	source.close(t)
	return image, proof
}

func TestNamespaceInitializationEffectsNativeAdaptersAndReadOnlyOwnership(t *testing.T) {
	image, proof := namespaceInitializationEffectsFixture(t)
	digest := sha256.Sum256([]byte(namespaceInitializationTestIdentity))
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, image, proof, kind)
			root := privateNamespaceReplayRoot(t)
			replay := clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: proof.Entries}
			before := rawNamespaceSnapshot(t, t.Context(), engine.Base())
			// The original full native verifier remains a separate prerequisite.
			if err := engine.verifySnapshotReplay(t.Context(), image, replay); err != nil {
				t.Fatal(err)
			}
			got, err := engine.classifyInitialization(t.Context(), image, replay)
			if err != nil || got.Version != 1 || got.Domain != image.Domain || got.SourceApplied != image.Applied || got.Applied != proof.Applied || got.Entries != 4 || got.Kind != "namespace_markers" || got.BackendIdentitySHA256 != hex.EncodeToString(digest[:]) {
				t.Fatalf("native effects=%+v %v", got, err)
			}
			// Input classification has no live-engine dependency. A canceled Gate or
			// an unavailable Authority cannot become callback re-entry through e.View.
			detached := &Engine{domain: engine.domain}
			again, err := detached.classifyInitialization(t.Context(), image, replay)
			if err != nil || again != got {
				t.Fatalf("classifier read active native/Authority: %+v %v", again, err)
			}
			if after := rawNamespaceSnapshot(t, t.Context(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("classification changed live native state")
			}
			if engine.restoreReceipt != nil {
				t.Fatal("classification minted recovery receipt")
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}

func TestNamespaceInitializationEffectsRejectBusinessDespiteValidNativeReplay(t *testing.T) {
	image, proof := namespaceStartupReplayFixture(t)
	engine := installNamespaceStartupReplay(t, image, proof, meta.EngineBolt)
	replay := clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: proof.Entries}
	if err := engine.verifySnapshotReplay(t.Context(), image, replay); err != nil {
		t.Fatal(err)
	}
	// A legitimate namespace create tail passes original Verify, but never the
	// stricter effects profile; original v1 capture semantics remain available.
	if got, err := engine.classifyInitialization(t.Context(), image, replay); err == nil || got != (clustermeta.NativeInitializationEffects{}) {
		t.Fatalf("business tail classified as initialization: %+v %v", got, err)
	}
}

func TestNamespaceInitializationEffectsRejectBoundsMarkersAndReplayIdentity(t *testing.T) {
	image, proof := namespaceInitializationEffectsFixture(t)
	for _, kind := range []string{"version", "source-before-image", "entry-before-source", "wrong-target", "empty-tail", "wrong-domain", "abort", "reordered", "image-version", "image-domain", "source-marker", "empty-image", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			candidate := image
			replay := clustermeta.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied, Applied: proof.Applied, Entries: append([]clustermeta.Entry(nil), proof.Entries...)}
			ctx := t.Context()
			switch kind {
			case "version":
				replay.Version++
			case "source-before-image":
				replay.SourceLast--
			case "entry-before-source":
				replay.SourceLast = replay.Entries[0].Sequence
			case "wrong-target":
				replay.Applied++
			case "empty-tail":
				replay.Entries = nil
			case "wrong-domain":
				replay.Entries[0].Domain = "placement"
			case "abort":
				replay.Entries[0].Decision = "abort"
			case "reordered":
				replay.Entries[0], replay.Entries[1] = replay.Entries[1], replay.Entries[0]
			case "image-version":
				candidate.Version++
			case "image-domain":
				candidate.Domain = "placement"
			case "source-marker":
				candidate.Applied++
			case "empty-image":
				candidate.Payload = nil
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			root := privateNamespaceReplayRoot(t)
			engine := &Engine{domain: "namespace"}
			if got, err := engine.classifyInitialization(ctx, candidate, replay); err == nil || got != (clustermeta.NativeInitializationEffects{}) {
				t.Fatalf("invalid %s produced effects %+v %v", kind, got, err)
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}
