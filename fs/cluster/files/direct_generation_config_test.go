package files

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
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

func TestEntryGateFoldRejectsIncompleteConfiguration(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	base := f.server.cfg
	base.Gate = func(context.Context) error { return nil }
	base.EntryGateFold.CreateLeaseAdmission = func(context.Context) error { return nil }
	if server, err := NewServer(base); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("create fold without the exact batch committer was accepted")
	} else if !strings.Contains(err.Error(), "batch committer") {
		t.Fatalf("wrong create fold refusal: %v", err)
	}

	base.CreateLeaseBatch = func(context.Context, func(context.Context, uint64) ([]cm.DomainPayload, error)) ([]cm.Result, error) {
		return nil, errors.New("not called")
	}
	base.Gate = nil
	if server, err := NewServer(base); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("entry-gate fold without a service Gate was accepted")
	} else if !strings.Contains(err.Error(), "service gate") {
		t.Fatalf("wrong Gate refusal: %v", err)
	}

	consensus := newConsensusFixture(t, false, true, true, nil)
	createCfg := consensus.files.server.cfg
	createCfg.EntryGateFold.CreateLeaseAdmission = func(context.Context) error { return nil }
	createCfg.RequireDurableLeases = false
	if server, err := NewServer(createCfg); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("create entry-gate fold without durable writer leases was accepted")
	} else if !strings.Contains(err.Error(), "durable writer leases") {
		t.Fatalf("wrong create durable-lease refusal: %v", err)
	}

	cfg := consensus.files.server.cfg
	cfg.EntryGateFold.PublishCommitClose = true
	cfg.DirectCommitAdmission = nil
	if server, err := NewServer(cfg); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("publish-close fold without strict generation admission was accepted")
	} else if !strings.Contains(err.Error(), "strict generation") {
		t.Fatalf("wrong publish-close refusal: %v", err)
	}

	cfg.DirectCommitAdmission = func(context.Context) error { return nil }
	cfg.Store = f.server.cfg.Store
	if server, err := NewServer(cfg); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("publish-close fold without a batch placement store was accepted")
	} else if !strings.Contains(err.Error(), "publication-batch") {
		t.Fatalf("wrong publish-close store refusal: %v", err)
	}

	cfg.Store = consensus.files.server.cfg.Store
	cfg.RequireDurableLeases, cfg.Leases = false, nil
	if server, err := NewServer(cfg); err == nil {
		_ = server.Close(t.Context())
		t.Fatal("publish-close fold without durable leases was accepted")
	} else if !strings.Contains(err.Error(), "admission") && !strings.Contains(err.Error(), "durable") {
		t.Fatalf("wrong durable-lease refusal: %v", err)
	}
}
