package replica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// These tests exercise the private native reconstruction verifier with actual
// weighted Authority commands. They do not mint Authority's startup capability:
// restoreSnapshot without that capability must keep rejecting the cold-ahead
// engine even after the private comparison succeeds. Actual HashiCorp startup
// and the capability's identity/range checks belong to the Authority/product
// process regressions.
func namespaceStartupReplayFixture(t *testing.T) (clustermeta.SnapshotDomain, clustermeta.SnapshotStartupReplayProof) {
	t.Helper()
	source := newNamespaceSnapshotTestNode(t)
	if _, err := source.namespace.Create(source.ctx, 1, "before-replay", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	domain := captureLocalNamespaceDomain(t, source.ctx, source.authority)
	for _, name := range []string{"first-replay", "second-replay"} {
		if _, err := source.namespace.Create(source.ctx, 1, name, meta.KindFile, 0o600, 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	payload, err := source.authority.CaptureAuthoritySnapshotImage(source.ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := clustermeta.DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	proof := clustermeta.SnapshotStartupReplayProof{Version: 1, Applied: image.DomainApplied[domain.Domain]}
	for _, entry := range image.Journal {
		if entry.Sequence > domain.Applied && entry.Domain == domain.Domain && entry.Decision == "commit" {
			entry.Payload = append([]byte(nil), entry.Payload...)
			proof.Entries = append(proof.Entries, entry)
		}
	}
	if len(proof.Entries) < 2 || proof.Applied <= domain.Applied {
		t.Fatalf("fixture lacks an actual native tail: cut=%d proof=%+v", domain.Applied, proof)
	}
	source.close(t)
	return domain, proof
}

func installNamespaceStartupReplay(t *testing.T, domain clustermeta.SnapshotDomain, proof clustermeta.SnapshotStartupReplayProof, kind string) *Engine {
	t.Helper()
	ctx := context.Background()
	_, base := installNamespaceDomain(t, ctx, domain, kind)
	engine, err := NewEngine(base, newUnstartedNamespaceAuthority(t), domain.Domain)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close startup native engine: %v", err)
		}
	})
	for _, entry := range proof.Entries {
		if err := engine.Apply(ctx, entry.Sequence, entry.Payload); err != nil {
			t.Fatal(err)
		}
	}
	return engine
}

func privateNamespaceReplayRoot(t *testing.T) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "scratch")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", root)
	return root
}

func assertNamespaceReplayScratchEmpty(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("startup verification left private scratch entries: %v", entries)
	}
}

func verifyNamespaceStartupReplay(t *testing.T, ctx context.Context, engine *Engine, image clustermeta.SnapshotDomain, proof clustermeta.SnapshotStartupReplayProof) error {
	t.Helper()
	engine.snapshotMu.Lock()
	defer engine.snapshotMu.Unlock()
	return engine.verifyStartupSnapshotReplay(ctx, image, proof.Applied, proof)
}

func TestNamespaceSnapshotStartupReplayCompleteNativeComparison(t *testing.T) {
	domain, proof := namespaceStartupReplayFixture(t)
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, domain, proof, kind)
			root := privateNamespaceReplayRoot(t)
			before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
			if err := verifyNamespaceStartupReplay(t, context.Background(), engine, domain, proof); err != nil {
				t.Fatal(err)
			}
			if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("private startup verification modified the active database")
			}
			if engine.restoreReceipt != nil {
				t.Fatal("private comparison minted a receipt without an Authority capability")
			}
			if err := engine.restoreSnapshot(context.Background(), domain); !errors.Is(err, errNamespaceSnapshot) {
				t.Fatalf("cold ahead Restore without Authority capability=%v", err)
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}

func TestNamespaceSnapshotStartupReplayRejectsWrongTailAndContents(t *testing.T) {
	domain, actual := namespaceStartupReplayFixture(t)
	cases := []struct {
		name   string
		mutate func(*testing.T, *Engine, *clustermeta.SnapshotDomain, *clustermeta.SnapshotStartupReplayProof)
	}{
		{"version", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Version++
		}},
		{"native-cut", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Applied++
		}},
		{"empty", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries = nil
		}},
		{"domain", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries[0].Domain = "placement"
		}},
		{"abort", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries[0].Decision = "abort"
		}},
		{"reordered", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries[0], proof.Entries[1] = proof.Entries[1], proof.Entries[0]
		}},
		{"duplicate", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries = append(proof.Entries[:1], proof.Entries...)
		}},
		{"missing-prefix", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries = proof.Entries[1:]
		}},
		{"missing-tail", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries = proof.Entries[:len(proof.Entries)-1]
		}},
		{"before-cut", func(_ *testing.T, _ *Engine, image *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries[0].Sequence = image.Applied
		}},
		{"malformed-command", func(_ *testing.T, _ *Engine, _ *clustermeta.SnapshotDomain, proof *clustermeta.SnapshotStartupReplayProof) {
			proof.Entries[0].Payload = []byte("not a native command")
		}},
		{"same-watermark-different-record", func(t *testing.T, engine *Engine, _ *clustermeta.SnapshotDomain, _ *clustermeta.SnapshotStartupReplayProof) {
			if err := engine.Base().Update(context.Background(), func(tx meta.Tx) error {
				return tx.Put([]byte("uncommitted-native-record"), []byte("key"), []byte("value"))
			}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, domain, actual, meta.EngineBolt)
			root := privateNamespaceReplayRoot(t)
			image := domain
			proof := actual
			proof.Entries = append([]clustermeta.Entry(nil), actual.Entries...)
			test.mutate(t, engine, &image, &proof)
			before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
			if err := verifyNamespaceStartupReplay(t, context.Background(), engine, image, proof); err == nil {
				t.Fatal("invalid startup reconstruction was accepted")
			}
			if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("rejected startup verification modified the active database")
			}
			if engine.restoreReceipt != nil {
				t.Fatal("rejected startup verification installed a receipt")
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}

type namespaceReplayCancelSnapshot struct {
	meta.Engine
	cancel context.CancelFunc
}

func (e *namespaceReplayCancelSnapshot) Snapshot(ctx context.Context, writer io.Writer) error {
	err := e.Engine.(meta.Snapshotter).Snapshot(ctx, writer)
	if err == nil {
		e.cancel()
	}
	return err
}

func TestNamespaceSnapshotStartupReplayCancellationClosesScratch(t *testing.T) {
	domain, proof := namespaceStartupReplayFixture(t)
	for _, cancelDuringSnapshot := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "during-current-snapshot"}[cancelDuringSnapshot], func(t *testing.T) {
			engine := installNamespaceStartupReplay(t, domain, proof, meta.EngineBolt)
			root := privateNamespaceReplayRoot(t)
			before := rawNamespaceSnapshot(t, context.Background(), engine.Base())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			verifier := engine
			if cancelDuringSnapshot {
				verifier = &Engine{base: &namespaceReplayCancelSnapshot{Engine: engine.Base(), cancel: cancel}, domain: engine.domain}
			} else {
				cancel()
			}
			if err := verifyNamespaceStartupReplay(t, ctx, verifier, domain, proof); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled reconstruction error=%v", err)
			}
			if verifier.restoreReceipt != nil {
				t.Fatal("canceled reconstruction installed a receipt")
			}
			if after := rawNamespaceSnapshot(t, context.Background(), engine.Base()); !bytes.Equal(before, after) {
				t.Fatal("canceled verification modified the active database")
			}
			assertNamespaceReplayScratchEmpty(t, root)
		})
	}
}
