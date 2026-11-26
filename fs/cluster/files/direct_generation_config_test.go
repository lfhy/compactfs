package files

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

type generationAccessWithoutNamespace struct{ core.Access }

func TestDirectCommitAdmissionRejectsUnsupportedConfiguration(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	for _, scenario := range []string{"optional leases", "missing leases", "missing store", "hidden namespace", "memory engine", "eventual engine"} {
		t.Run(scenario, func(t *testing.T) {
			cfg := f.server.cfg
			cfg.DirectCommitAdmission = func(context.Context) error { return nil }
			cfg.RequireDurableLeases, cfg.Leases = true, newTestWriterLeases()
			switch scenario {
			case "optional leases":
				cfg.RequireDurableLeases = false
			case "missing leases":
				cfg.Leases = nil
			case "missing store":
				cfg.Store = nil
			case "hidden namespace":
				cfg.FileSystem = generationAccessWithoutNamespace{cfg.FileSystem}
			case "eventual engine":
				base, err := meta.OpenBolt(filepath.Join(t.TempDir(), "home.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
				if err != nil {
					t.Fatal(err)
				}
				home, err := replica.NewHomeEngine(t.Context(), base, meta.HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "generation"})
				if err != nil {
					_ = base.Close()
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = home.Close() })
				ns, err := meta.OpenNamespace(t.Context(), home)
				if err != nil {
					t.Fatal(err)
				}
				codec, _ := chunk.CPUCodec("raw")
				fs, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: cfg.Store, Codec: codec}, ChunkSize: 64 << 10, Workers: 1, WriteQueue: 4})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = fs.Close() })
				cfg.FileSystem = fs
			}
			server, err := NewServer(cfg)
			if err == nil {
				_ = server.Close(t.Context())
				t.Fatal("unsupported direct admission silently accepted")
			}
			if !strings.Contains(err.Error(), "admission") && !strings.Contains(err.Error(), "durable writer leases") {
				t.Fatalf("wrong configuration refusal: %v", err)
			}
		})
	}
}
