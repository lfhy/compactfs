package server

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestOnceErrorCloserRunsOnceAndRetainsError(t *testing.T) {
	sentinel := errors.New("close failed")
	calls := 0
	close := onceErrorCloser(func() error {
		calls++
		return sentinel
	})
	for i := 0; i < 3; i++ {
		if err := close(); !errors.Is(err, sentinel) {
			t.Fatalf("close call %d error=%v want=%v", i, err, sentinel)
		}
	}
	if calls != 1 {
		t.Fatalf("close ran %d times, want 1", calls)
	}
}

func TestMetaServerRunListenFailureLeavesCallerListenerOpen(t *testing.T) {
	root := t.TempDir()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	address := occupied.Addr().String()
	configPath, cfg := metaSnapshotRunConfig(t, root, address)
	toml := filepath.Join(root, "empty.toml")
	if err = os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	command := backupMetaCommand(t, toml, configPath, address, root)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = (&MetaServer{command: command, Identity: cfg}).Run(ctx); err == nil {
		t.Fatal("MetaServer.Run succeeded with its listen address already occupied")
	}
	connection, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatalf("failed Run closed the caller-owned listener: %v", err)
	}
	_ = connection.Close()
}

func TestMetaServerRunPreRaftFailureReleasesOwnedResources(t *testing.T) {
	root := t.TempDir()
	metadataPath := filepath.Join(root, "namespace.db")
	if err := os.WriteFile(metadataPath, []byte("not a bbolt database"), 0o600); err != nil {
		t.Fatal(err)
	}
	address := backupFreeAddress(t)
	configPath, cfg := metaSnapshotRunConfig(t, root, address)
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	command := backupMetaCommand(t, toml, configPath, address, root)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := (&MetaServer{command: command, Identity: cfg}).Run(ctx); err == nil {
		t.Fatal("MetaServer.Run accepted an invalid namespace database")
	}
	// The invalid native DB must fail after Authority.Open, otherwise this test
	// would not exercise the pre-Raft Authority close path.
	if _, err := os.Stat(filepath.Join(root, "authority", "authority.db")); err != nil {
		t.Fatalf("pre-Raft failure occurred before the Authority was opened: %v", err)
	}
	// Run must release the listener it opened, even though Raft never started.
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("pre-Raft failure retained the server listener: %v", err)
	}
	_ = listener.Close()
	if err = checkMetaAuthorityReleased(cfg, root); err != nil {
		t.Fatalf("pre-Raft failure retained the Authority journal: %v", err)
	}
}

func checkMetaAuthorityReleased(cfg cluster.Config, root string) error {
	authority, err := clustermeta.Open(clusterruntime.AuthorityConfig(cfg, filepath.Join(root, "authority")))
	if err != nil {
		return err
	}
	return authority.Close()
}
