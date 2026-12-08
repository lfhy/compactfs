//go:build linux

package hashicorpraft

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hashicorp/raft"
)

func testIdentitySpec(clusterID, nodeID string) IdentitySpec {
	return IdentitySpec{
		ClusterID:   clusterID,
		NodeID:      nodeID,
		PeerNodeID:  "raft:" + clusterID,
		Incarnation: "incarnation-1",
		Epoch:       7,
		GroupID:     "group-1",
		Generation:  1,
		Members: []Member{{
			ID: nodeID, Address: "127.0.0.1:12345",
		}},
	}
}

func TestEngineIdentityCreateReopenAndMismatch(t *testing.T) {
	dir := t.TempDir()
	spec := testIdentitySpec("cluster-a", "node-a")
	identity, err := EnsureIdentity(dir, spec)
	if err != nil {
		t.Fatal(err)
	}
	if identity.Engine != EngineName || identity.FormatVersion != FormatVersion ||
		identity.ClusterID != "cluster-a" || identity.NodeID != "node-a" ||
		identity.PeerNodeID != "raft:cluster-a" || identity.Incarnation != "incarnation-1" ||
		identity.Epoch != 7 || identity.GroupID != "group-1" || identity.Generation != 1 ||
		identity.ConfigurationSHA256 == "" {
		t.Fatalf("identity=%+v", identity)
	}
	info, err := os.Stat(filepath.Join(dir, identityFile))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("identity mode=%o, want 600", got)
	}
	reopened, err := EnsureIdentity(dir, spec)
	if err != nil || reopened != identity {
		t.Fatalf("reopen=%+v err=%v", reopened, err)
	}
	loaded, err := LoadIdentity(dir)
	if err != nil || loaded != identity {
		t.Fatalf("load=%+v err=%v", loaded, err)
	}

	clusterMismatch := spec
	clusterMismatch.ClusterID = "cluster-b"
	clusterMismatch.PeerNodeID = "raft:cluster-b"
	if _, err := EnsureIdentity(dir, clusterMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("cluster mismatch err=%v", err)
	}
	nodeMismatch := spec
	nodeMismatch.NodeID = "node-b"
	nodeMismatch.Members = []Member{{ID: "node-b", Address: "127.0.0.1:12345"}}
	if _, err := EnsureIdentity(dir, nodeMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("node mismatch err=%v", err)
	}
	generationMismatch := spec
	generationMismatch.Generation++
	if _, err := EnsureIdentity(dir, generationMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("generation mismatch err=%v", err)
	}
	groupMismatch := spec
	groupMismatch.GroupID = "group-2"
	if _, err := EnsureIdentity(dir, groupMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("group mismatch err=%v", err)
	}
	peerMismatch := spec
	peerMismatch.PeerNodeID = "raft:other-cluster"
	if _, err := EnsureIdentity(dir, peerMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("peer mismatch err=%v", err)
	}
	incarnationMismatch := spec
	incarnationMismatch.Incarnation = "incarnation-2"
	if _, err := EnsureIdentity(dir, incarnationMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("incarnation mismatch err=%v", err)
	}
	epochMismatch := spec
	epochMismatch.Epoch++
	if _, err := EnsureIdentity(dir, epochMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("epoch mismatch err=%v", err)
	}
	memberMismatch := spec
	memberMismatch.Members = []Member{{ID: "node-a", Address: "127.0.0.1:54321"}}
	if _, err := EnsureIdentity(dir, memberMismatch); !errors.Is(err, ErrIdentity) {
		t.Fatalf("member mismatch err=%v", err)
	}
}

func TestStaticConfigurationSHA256IsCanonicalAndRejectsDuplicates(t *testing.T) {
	members := []Member{{ID: "node-b", Address: "127.0.0.1:2"}, {ID: "node-a", Address: "127.0.0.1:1"}}
	first, err := StaticConfigurationSHA256(members)
	if err != nil {
		t.Fatal(err)
	}
	second, err := StaticConfigurationSHA256([]Member{members[1], members[0]})
	if err != nil {
		t.Fatal(err)
	}
	if first == "" || first != second {
		t.Fatalf("configuration digest is not canonical: first=%q second=%q", first, second)
	}
	if _, err := StaticConfigurationSHA256(append(members, Member{ID: "node-a", Address: "127.0.0.1:3"})); err == nil {
		t.Fatal("duplicate member id accepted")
	}
}

func TestEngineIdentityGenerationCannotRegressInPlace(t *testing.T) {
	dir := t.TempDir()
	spec := testIdentitySpec("c", "n")
	spec.Generation = 2
	if _, err := EnsureIdentity(dir, spec); err != nil {
		t.Fatal(err)
	}
	older := spec
	older.Generation--
	if _, err := EnsureIdentity(dir, older); !errors.Is(err, ErrIdentity) {
		t.Fatalf("older generation err=%v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, identityFile))
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := decodeIdentity(raw)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != 2 {
		t.Fatalf("generation was changed to %d", loaded.Generation)
	}
}

func TestIdentityV2RequiresCompleteStaticBinding(t *testing.T) {
	base := testIdentitySpec("c", "n")
	cases := []struct {
		name   string
		mutate func(*IdentitySpec)
	}{
		{"cluster", func(spec *IdentitySpec) { spec.ClusterID = "" }},
		{"node", func(spec *IdentitySpec) { spec.NodeID = "" }},
		{"peer", func(spec *IdentitySpec) { spec.PeerNodeID = "" }},
		{"same-node-peer", func(spec *IdentitySpec) { spec.PeerNodeID = spec.NodeID }},
		{"incarnation", func(spec *IdentitySpec) { spec.Incarnation = "" }},
		{"epoch", func(spec *IdentitySpec) { spec.Epoch = 0 }},
		{"group", func(spec *IdentitySpec) { spec.GroupID = "" }},
		{"generation", func(spec *IdentitySpec) { spec.Generation = 0 }},
		{"members", func(spec *IdentitySpec) { spec.Members = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := base
			tc.mutate(&spec)
			if _, err := identityFromSpec(spec); !errors.Is(err, ErrIdentity) {
				t.Fatalf("identityFromSpec err=%v", err)
			}
		})
	}
}

func TestIdentityCreationRejectsMarkerOverReadLimit(t *testing.T) {
	dir := t.TempDir()
	spec := testIdentitySpec("c", "n")
	spec.GroupID = strings.Repeat("g", maxIdentityBytes)
	if _, err := EnsureIdentity(dir, spec); !errors.Is(err, ErrIdentity) {
		t.Fatalf("oversized identity err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, identityFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized identity left marker: %v", err)
	}
}

func TestLegacyEngineIdentityV1LoadsButCannotBeReused(t *testing.T) {
	dir := t.TempDir()
	const legacy = `{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"c","node_id":"n"}`
	if err := os.WriteFile(filepath.Join(dir, identityFile), []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.FormatVersion != legacyFormatVersion || loaded.ClusterID != "c" || loaded.NodeID != "n" {
		t.Fatalf("legacy identity=%+v", loaded)
	}
	if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrIdentityLegacy) ||
		!errors.Is(err, ErrIdentity) {
		t.Fatalf("legacy upgrade error=%v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, identityFile))
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != legacy {
		t.Fatalf("legacy marker was changed: %q", raw)
	}
}

func TestEngineIdentityRejectsUnknownFormatWithoutChangingMarker(t *testing.T) {
	cases := map[string]string{
		"format":    `{"engine":"hashicorp-raft-v1","format_version":99,"cluster_id":"c","node_id":"n"}`,
		"engine":    `{"engine":"hashicorp-raft-v2","format_version":1,"cluster_id":"c","node_id":"n"}`,
		"v2-fields": `{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"c","node_id":"n","group_id":"g","generation":1}`,
		"extra":     `{"engine":"hashicorp-raft-v1","format_version":1,"cluster_id":"c","node_id":"n","x":1}`,
		"empty":     ``,
	}
	for name, contents := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, identityFile)
			if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrIdentityUnknown) {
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
	if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrIdentityUnknown) {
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
	if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrIdentityUnknown) {
		t.Fatalf("symlink marker err=%v", err)
	}
}

func TestEnsureIdentityRejectsCompactFSAuthorityState(t *testing.T) {
	for _, name := range []string{authorityEngineFile, authorityStoreFile} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, name), []byte("authority-owned"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrDirectoryConflict) {
				t.Fatalf("err=%v", err)
			}
			if _, err := os.Lstat(filepath.Join(dir, identityFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("HashiCorp identity was created: %v", err)
			}
			if body, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(body) != "authority-owned" {
				t.Fatalf("Authority state changed body=%q err=%v", body, err)
			}
		})
	}

	t.Run("existing identity is not reopened", func(t *testing.T) {
		dir := t.TempDir()
		spec := testIdentitySpec("c", "n")
		identity, err := EnsureIdentity(dir, spec)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, authorityEngineFile), []byte("authority-owned"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureIdentity(dir, spec); !errors.Is(err, ErrDirectoryConflict) {
			t.Fatalf("err=%v", err)
		}
		loaded, err := LoadIdentity(dir)
		if err != nil || loaded != identity {
			t.Fatalf("identity changed loaded=%+v err=%v", loaded, err)
		}
	})

	t.Run("symlink Authority marker", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "authority-target")
		if err := os.WriteFile(target, []byte("authority-owned"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, authorityEngineFile)); err != nil {
			t.Fatal(err)
		}
		if _, err := EnsureIdentity(dir, testIdentitySpec("c", "n")); !errors.Is(err, ErrDirectoryConflict) {
			t.Fatalf("err=%v", err)
		}
	})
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
			identity, err := EnsureIdentity(dir, testIdentitySpec("c", "n"))
			if err == nil {
				want, wantErr := identityFromSpec(testIdentitySpec("c", "n"))
				if wantErr != nil {
					err = wantErr
				} else if identity != want {
					err = errors.New("unexpected identity")
				}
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
		Dir: dir, ClusterID: "c", NodeID: "n", PeerNodeID: "raft:c",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
		Bind: member.Address, Members: []Member{member},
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

func TestNodeOpenRejectsChangedStaticMembers(t *testing.T) {
	dir := t.TempDir()
	firstAddr := testTCPAddr(t)
	secondAddr := testTCPAddr(t)
	hooks := Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	}

	first, err := Open(Options{
		Dir: dir, ClusterID: "cluster", NodeID: "node", PeerNodeID: "raft:cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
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
		Dir: dir, ClusterID: "cluster", NodeID: "node", PeerNodeID: "raft:cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
		Bind: secondAddr, Members: []Member{{ID: "node", Address: secondAddr}},
	})
	if !errors.Is(err, ErrIdentity) {
		t.Fatalf("changed static members err=%v", err)
	}
	if second != nil {
		defer func() { _ = second.Close() }()
	}
}

// testTCPCursor spreads fixed-range probes across sequential tests and
// concurrent test binaries. Asking the kernel for port 0 and closing the probe
// leaves a window in which an ephemeral outbound connection from another test
// process can claim the port before Node.Start binds it; that produced a
// recorded EADDRINUSE flake. Scan a non-ephemeral range instead.
var testTCPCursor atomic.Int32

func testTCPAddr(t *testing.T) string {
	t.Helper()
	if testTCPCursor.Load() == 0 {
		testTCPCursor.Store(20000 + int32(os.Getpid()%10000))
	}
	for attempt := 0; attempt < 12000; attempt++ {
		port := int(testTCPCursor.Add(1))
		if port < 20000 || port > 31999 {
			testTCPCursor.Store(20000)
			continue
		}
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return addr
	}
	t.Fatal("no free test TCP port in 20000-31999")
	return ""
}
