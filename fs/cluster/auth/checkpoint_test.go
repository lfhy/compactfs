package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestInspectCheckpointIsReadOnlyAndRequiresExactSigningGeneration(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	cfg.StatePath = filepath.Join(t.TempDir(), "state.db")
	server, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = server.CreateNamespace(ctx, NamespacePolicy{Name: "checkpoint"}); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := server.ReplicationDigest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = InspectCheckpoint(ctx, cfg.StatePath, cfg.Identity); err == nil {
		t.Fatal("inspected live exclusive writer")
	}
	if err = server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	info, err := InspectCheckpoint(ctx, cfg.StatePath, cfg.Identity)
	if err != nil || info.Sequence != 1 || info.Digest != wantDigest {
		t.Fatalf("checkpoint %+v %v", info, err)
	}
	changed := cfg.Identity
	changed.AuthEpoch++
	changed.Incarnation = "not-the-checkpoint"
	if _, err = InspectCheckpoint(ctx, cfg.StatePath, changed); err == nil {
		t.Fatal("inspector advanced signing generation")
	}
	after, err := os.ReadFile(cfg.StatePath)
	if err != nil || !bytes.Equal(original, after) {
		t.Fatal("inspection mutated checkpoint", err)
	}
	missing := filepath.Join(t.TempDir(), "missing.db")
	if _, err = InspectCheckpoint(ctx, missing, cfg.Identity); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing checkpoint seeded: %v", err)
	}
	if _, err = os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("inspector created a database")
	}
}

func TestValidateCheckpointAgainstStoppedSourceRejectsUnboundCapture(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	root := t.TempDir()
	cfg.StatePath = filepath.Join(root, "state.db")
	server, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.CreateNamespace(ctx, NamespacePolicy{Name: "checkpoint-preflight"}); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = ValidateCheckpointAgainstStoppedSource(ctx, cfg.StatePath, cfg.StatePath, authority.MigrationSourceCapture{AuthorityService: "meta"}, cfg.Identity)
	if err == nil {
		t.Fatal("unbound source capture accepted")
	}
}
