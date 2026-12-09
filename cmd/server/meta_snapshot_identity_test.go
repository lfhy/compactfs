package server

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestNamespaceSnapshotBackendIdentityReadsOptionalBinding(t *testing.T) {
	ctx := context.Background()
	engine, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "namespace.db"), Engine: meta.EngineBolt})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := meta.EnsureFormat(ctx, engine, format); err != nil {
		t.Fatal(err)
	}
	snapshot := func() []byte {
		t.Helper()
		snapshotter, ok := engine.(meta.Snapshotter)
		if !ok {
			t.Fatal("metadata engine cannot snapshot")
		}
		var output bytes.Buffer
		if err := snapshotter.Snapshot(ctx, &output); err != nil {
			t.Fatal(err)
		}
		return output.Bytes()
	}
	legacy := snapshot()
	if identity, found, err := namespaceSnapshotBackendIdentity(ctx, legacy); err != nil || found || identity != "" {
		t.Fatalf("legacy snapshot identity=%q found=%v err=%v", identity, found, err)
	}
	const sourceIdentity = "clusterstore/v1:/source/placement.db"
	if err := meta.EnsureBackendIdentity(ctx, engine, sourceIdentity); err != nil {
		t.Fatal(err)
	}
	bound := snapshot()
	if identity, found, err := namespaceSnapshotBackendIdentity(ctx, bound); err != nil || !found || identity != sourceIdentity {
		t.Fatalf("bound snapshot identity=%q found=%v err=%v", identity, found, err)
	}
	if _, _, err := namespaceSnapshotBackendIdentity(ctx, nil); err == nil {
		t.Fatal("empty namespace snapshot was accepted")
	}
	if _, _, err := namespaceSnapshotBackendIdentity(ctx, []byte("not-a-bolt-image")); err == nil {
		t.Fatal("malformed namespace snapshot was accepted")
	}
}

func TestValidateFreshHashiCorpBackendIdentity(t *testing.T) {
	const source = "clusterstore/v1:/source/placement.db"
	for _, test := range []struct {
		name      string
		identity  string
		found     bool
		source    string
		wantError bool
	}{
		{name: "legacy absent image", source: source},
		{name: "exact source binding", identity: source, found: true, source: source},
		{name: "drifted binding", identity: "clusterstore/v1:/other/placement.db", found: true, source: source, wantError: true},
		{name: "empty source", identity: source, found: true, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := validateFreshHashiCorpBackendIdentity(test.identity, test.found, test.source)
			if (err != nil) != test.wantError {
				t.Fatalf("identity=%q found=%v source=%q err=%v wantError=%v", test.identity, test.found, test.source, err, test.wantError)
			}
		})
	}
}
