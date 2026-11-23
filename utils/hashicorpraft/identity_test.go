//go:build linux

package hashicorpraft

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
)

func TestEngineIdentityCreateReopenAndMismatch(t *testing.T) {
	dir := t.TempDir()
	identity, err := EnsureIdentity(dir, "cluster-a", "node-a")
	if err != nil {
		t.Fatal(err)
	}
	if identity.Engine != EngineName || identity.FormatVersion != FormatVersion ||
		identity.ClusterID != "cluster-a" || identity.NodeID != "node-a" {
		t.Fatalf("identity=%+v", identity)
	}
	info, err := os.Stat(filepath.Join(dir, identityFile))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("identity mode=%o, want 600", got)
	}
	reopened, err := EnsureIdentity(dir, "cluster-a", "node-a")
	if err != nil || reopened != identity {
		t.Fatalf("reopen=%+v err=%v", reopened, err)
	}
	loaded, err := LoadIdentity(dir)
	if err != nil || loaded != identity {
		t.Fatalf("load=%+v err=%v", loaded, err)
	}

	if _, err := EnsureIdentity(dir, "cluster-b", "node-a"); !errors.Is(err, ErrIdentity) {
		t.Fatalf("cluster mismatch err=%v", err)
	}
	if _, err := EnsureIdentity(dir, "cluster-a", "node-b"); !errors.Is(err, ErrIdentity) {
		t.Fatalf("node mismatch err=%v", err)
	}
}

func TestEngineIdentityRejectsUnknownFormatWithoutChangingMarker(t *testing.T) {
	cases := map[string]string{
		"format": `{"engine":"hashicorp-raft-v1","format_version":2,"cluster_id":"c","node_id":"n"}`,
		"engine": `{"engine":"hashicorp-raft-v2","format_version":1,"cluster_id":"c","node_id":"n"}`,
		"extra":  `{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"c","node_id":"n","x":1}`,
		"empty":  ``,
	}
	for name, contents := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, identityFile)
			if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureIdentity(dir, "c", "n"); !errors.Is(err, ErrIdentityUnknown) {
				t.Fatalf("err=%v", err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != contents {
				t.Fatalf("marker changed: %q", raw)
			}
		})
	}
}

func TestEngineIdentityRejectsStateWithoutMarker(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeFileName), []byte("existing bbolt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureIdentity(dir, "c", "n"); !errors.Is(err, ErrIdentityUnknown) {
		t.Fatalf("err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, identityFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("identity was silently created: %v", err)
	}
}

func TestEngineIdentityRejectsSymlinkMarker(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.json")
	contents := `{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"c","node_id":"n"}`
	if err := os.WriteFile(target, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, identityFile)); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureIdentity(dir, "c", "n"); !errors.Is(err, ErrIdentityUnknown) {
		t.Fatalf("symlink marker err=%v", err)
	}
}

func TestEnsureIdentityConcurrentCreation(t *testing.T) {
	dir := t.TempDir()
	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wait sync.WaitGroup
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			identity, err := EnsureIdentity(dir, "c", "n")
			if err == nil && identity != (Identity{
				Engine: EngineName, FormatVersion: FormatVersion,
				ClusterID: "c", NodeID: "n",
			}) {
				err = errors.New("unexpected identity")
			}
			errs <- err
		}()
	}
	close(start)
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestNodeOpenFailsClosedBeforeStart(t *testing.T) {
	dir := t.TempDir()
	member := Member{ID: "n", Address: "127.0.0.1:12345"}
	node, err := Open(Options{
		Dir: dir, ClusterID: "c", NodeID: "n", Bind: member.Address,
		Members: []Member{member},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.Propose(t.Context(), []byte("x")); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("propose before start err=%v", err)
	}
	if got := node.Status().State; got != "Stopped" {
		t.Fatalf("status=%q", got)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("start after close err=%v", err)
	}
}

func TestNodeStartRejectsChangedDurableMembers(t *testing.T) {
	dir := t.TempDir()
	firstAddr := testTCPAddr(t)
	secondAddr := testTCPAddr(t)
	hooks := Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}

	first, err := Open(Options{
		Dir: dir, ClusterID: "cluster", NodeID: "node",
		Bind: firstAddr, Members: []Member{{ID: "node", Address: firstAddr}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Start(t.Context(), hooks); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := Open(Options{
		Dir: dir, ClusterID: "cluster", NodeID: "node",
		Bind: secondAddr, Members: []Member{{ID: "node", Address: secondAddr}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close() }()
	if err := second.Start(t.Context(), hooks); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("changed durable members err=%v", err)
	}
}

func testTCPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}
