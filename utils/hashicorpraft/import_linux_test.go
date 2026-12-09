//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func TestPrepareFreshStaticSnapshotRestoresBeforeServing(t *testing.T) {
	dir := t.TempDir()
	addr := testTCPAddr(t)
	payload := []byte("CPFSAIM1-test-image")
	digest := sha256.Sum256(payload)
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "import-cluster", NodeID: "node-1", PeerNodeID: "raft:import-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
			Members: []Member{{ID: "node-1", Address: addr}},
		},
		Payload:       payload,
		PayloadSHA256: hex.EncodeToString(digest[:]),
	}
	result, err := PrepareFreshStaticSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	if result.SnapshotIndex != FreshSnapshotIndex || result.SnapshotTerm != FreshSnapshotTerm {
		t.Fatalf("import baseline=%+v", result)
	}

	restored := make(chan struct {
		meta    SnapshotMeta
		payload []byte
	}, 1)
	node, err := Open(Options{
		Dir: dir, ClusterID: spec.Identity.ClusterID, NodeID: spec.Identity.NodeID,
		PeerNodeID: spec.Identity.PeerNodeID, Incarnation: spec.Identity.Incarnation,
		Epoch: spec.Identity.Epoch, GroupID: spec.Identity.GroupID, Generation: spec.Identity.Generation,
		Bind: addr, Advertise: addr, Members: spec.Identity.Members,
		MaxSnapshotBytes: 1 << 20, HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(context.Background(), Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return payload, nil },
		Restore: func(_ context.Context, meta SnapshotMeta, got []byte) error {
			restored <- struct {
				meta    SnapshotMeta
				payload []byte
			}{meta: meta, payload: append([]byte(nil), got...)}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-restored:
		if got.meta.AppliedIndex != FreshSnapshotIndex || got.meta.AppliedTerm != FreshSnapshotTerm ||
			got.meta.NodeID != spec.Identity.NodeID || !bytes.Equal(got.payload, payload) {
			t.Fatalf("restored snapshot=%+v payload=%q", got.meta, got.payload)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fresh imported snapshot was not restored")
	}
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if node.Status().State != "Leader" {
		t.Fatalf("fresh imported target did not elect: %+v", node.Status())
	}
	proposal, err := node.Propose(context.Background(), []byte("after-import"))
	if err != nil {
		t.Fatal(err)
	}
	if proposal.Index <= FreshSnapshotIndex {
		t.Fatalf("first post-import proposal index=%d, must follow snapshot index %d", proposal.Index, FreshSnapshotIndex)
	}
	if _, err := PrepareFreshStaticSnapshot(spec); !errors.Is(err, ErrSnapshotImport) {
		t.Fatalf("second import err=%v, want ErrSnapshotImport", err)
	}
}

// TestStartPrunesIndexOneBootstrapLogAfterImportedSnapshot pins the join
// precondition: after the imported snapshot at index 1 has validated, Start
// removes the duplicate configuration log at the same index. A fresh voter
// then has no replayable index-1 log and must receive InstallSnapshot before
// any later command. A normal (non-imported) bootstrap keeps its index-1
// configuration log, so the prune is not a general log-compaction change.
func TestStartPrunesIndexOneBootstrapLogAfterImportedSnapshot(t *testing.T) {
	dir := t.TempDir()
	addr := testTCPAddr(t)
	payload := []byte("CPFSAIM1-prune-image")
	digest := sha256.Sum256(payload)
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "prune-cluster", NodeID: "node-1", PeerNodeID: "raft:prune-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "prune-group", Generation: 1,
			Members: []Member{{ID: "node-1", Address: addr}},
		},
		Payload: payload, PayloadSHA256: hex.EncodeToString(digest[:]),
	}
	if _, err := PrepareFreshStaticSnapshot(spec); err != nil {
		t.Fatal(err)
	}
	// The import primitive deliberately publishes both the snapshot and the
	// upstream bootstrap configuration log at index 1.
	store, err := raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.FirstIndex()
	if err != nil || first != FreshSnapshotIndex {
		_ = store.Close()
		t.Fatalf("imported bootstrap first index=%d err=%v, want %d", first, err, FreshSnapshotIndex)
	}
	var bootstrapLog raft.Log
	if err := store.GetLog(FreshSnapshotIndex, &bootstrapLog); err != nil || bootstrapLog.Type != raft.LogConfiguration {
		_ = store.Close()
		t.Fatalf("imported bootstrap log index=1 type=%d err=%v, want configuration", bootstrapLog.Type, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	node, err := Open(Options{
		Dir: dir, ClusterID: spec.Identity.ClusterID, NodeID: spec.Identity.NodeID,
		PeerNodeID: spec.Identity.PeerNodeID, Incarnation: spec.Identity.Incarnation,
		Epoch: spec.Identity.Epoch, GroupID: spec.Identity.GroupID, Generation: spec.Identity.Generation,
		Bind: addr, Advertise: addr, Members: spec.Identity.Members,
		MaxSnapshotBytes: 1 << 20, HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	restored := make(chan struct{}, 1)
	if err := node.Start(context.Background(), Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return payload, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error {
			restored <- struct{}{}
			return nil
		},
	}); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	select {
	case <-restored:
	case <-time.After(10 * time.Second):
		_ = node.Close()
		t.Fatal("imported snapshot was not restored")
	}
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if node.Status().State != "Leader" {
		_ = node.Close()
		t.Fatalf("imported target did not elect: %+v", node.Status())
	}
	proposal, err := node.Propose(context.Background(), []byte("after-prune"))
	if err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	if proposal.Index <= FreshSnapshotIndex {
		_ = node.Close()
		t.Fatalf("first post-import proposal index=%d, must follow snapshot index %d", proposal.Index, FreshSnapshotIndex)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = raftstore.Open(filepath.Join(dir, storeFileName))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	first, err = store.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	if first <= FreshSnapshotIndex {
		t.Fatalf("durable first log index=%d after Start, want > %d (index-1 bootstrap log was not pruned)", first, FreshSnapshotIndex)
	}
	if err := store.GetLog(FreshSnapshotIndex, &bootstrapLog); err == nil {
		t.Fatal("durable index-1 bootstrap configuration log still exists after Start")
	}
}

func TestPrepareFreshStaticSnapshotRejectsPayloadDigestBeforePublishing(t *testing.T) {
	payload := []byte("CPFSAIM1-digest-image")
	addr := testTCPAddr(t)
	identity := IdentitySpec{
		ClusterID: "digest-cluster", NodeID: "node-1", PeerNodeID: "raft:digest-cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "digest-group", Generation: 1,
		Members: []Member{{ID: "node-1", Address: addr}},
	}
	actual := sha256.Sum256(payload)
	for _, digest := range []string{
		strings.Repeat("0", sha256.Size*2),
		strings.ToUpper(hex.EncodeToString(actual[:])),
	} {
		dir := t.TempDir()
		_, err := PrepareFreshStaticSnapshot(FreshSnapshotSpec{Dir: dir, Identity: identity, Payload: payload, PayloadSHA256: digest})
		if !errors.Is(err, ErrSnapshotImport) {
			t.Fatalf("digest %q err=%v, want ErrSnapshotImport", digest, err)
		}
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(entries) != 0 {
			t.Fatalf("digest rejection published staging files: %v", entries)
		}
	}
}

func TestValidateFreshStaticSnapshotIsReadOnlyAndBindsDigest(t *testing.T) {
	dir := t.TempDir()
	addr := testTCPAddr(t)
	payload := []byte("CPFSAIM1-validate-image")
	digest := sha256.Sum256(payload)
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "validate-cluster", NodeID: "node-1", PeerNodeID: "raft:validate-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "validate-group", Generation: 1,
			Members: []Member{{ID: "node-1", Address: addr}},
		},
		Payload: payload, PayloadSHA256: hex.EncodeToString(digest[:]),
	}
	if _, err := PrepareFreshStaticSnapshot(spec); err != nil {
		t.Fatal(err)
	}
	markerBefore, err := os.ReadFile(filepath.Join(dir, bootstrapStateFile))
	if err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(dir, snapshotsDirName, snapshotsDirName)
	entries, err := os.ReadDir(statePath)
	if err != nil || len(entries) != 1 {
		t.Fatalf("snapshot entries=%v err=%v", entries, err)
	}
	statePath = filepath.Join(statePath, entries[0].Name(), "state.bin")
	stateBefore, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	validated, err := ValidateFreshStaticSnapshot(FreshSnapshotValidationSpec{
		Dir: dir, Identity: spec.Identity, PayloadSHA256: hex.EncodeToString(digest[:]), MaxSnapshotBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if validated.SnapshotIndex != FreshSnapshotIndex || validated.SnapshotTerm != FreshSnapshotTerm ||
		validated.PayloadSHA256 != hex.EncodeToString(digest[:]) || validated.PayloadSize != int64(len(payload)) {
		t.Fatalf("validation=%+v", validated)
	}
	markerAfter, err := os.ReadFile(filepath.Join(dir, bootstrapStateFile))
	if err != nil {
		t.Fatal(err)
	}
	stateAfter, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(markerBefore, markerAfter) || !bytes.Equal(stateBefore, stateAfter) {
		t.Fatal("read-only validation changed staging bytes")
	}
	if _, err := ValidateFreshStaticSnapshot(FreshSnapshotValidationSpec{
		Dir: dir, Identity: spec.Identity, PayloadSHA256: strings.Repeat("0", sha256.Size*2), MaxSnapshotBytes: 1 << 20,
	}); !errors.Is(err, ErrSnapshotImport) {
		t.Fatalf("wrong expected digest err=%v, want ErrSnapshotImport", err)
	}
	if err := os.WriteFile(statePath, append(append([]byte(nil), stateBefore...), 'x'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateFreshStaticSnapshot(FreshSnapshotValidationSpec{Dir: dir, Identity: spec.Identity, MaxSnapshotBytes: 1 << 20}); !errors.Is(err, ErrSnapshotImport) {
		t.Fatalf("tampered snapshot err=%v, want ErrSnapshotImport", err)
	}
}

func TestValidateFreshStaticSnapshotRejectsChangedStaging(t *testing.T) {
	for _, change := range []string{"identity", "complete", "extra-log", "configuration", "temporary-snapshot"} {
		t.Run(change, func(t *testing.T) {
			spec := FreshSnapshotSpec{
				Dir: t.TempDir(), Payload: []byte("opaque-application-image"),
				Identity: IdentitySpec{
					ClusterID: "validate", NodeID: "node-1", PeerNodeID: "peer-1",
					Incarnation: "incarnation", Epoch: 1, GroupID: "group", Generation: 1,
					Members: []Member{{ID: "node-1", Address: "127.0.0.1:1234"}},
				},
			}
			prepared, err := PrepareFreshStaticSnapshot(spec)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "identity":
				spec.Identity.Generation++
			case "complete":
				if err := writeBootstrapMarker(spec.Dir, prepared.Identity, bootstrapStateCompleted); err != nil {
					t.Fatal(err)
				}
			case "extra-log", "configuration":
				store, err := raftstore.Open(filepath.Join(spec.Dir, storeFileName))
				if err != nil {
					t.Fatal(err)
				}
				log := raft.Log{Index: 2, Term: 1, Type: raft.LogCommand, Data: []byte("unexpected")}
				if change == "configuration" {
					log = raft.Log{Index: 1, Term: 1, Type: raft.LogConfiguration,
						Data: raft.EncodeConfiguration(raftConfiguration([]Member{{ID: "other", Address: "127.0.0.1:2345"}}))}
				}
				writeErr := store.StoreLog(&log)
				closeErr := store.Close()
				if writeErr != nil || closeErr != nil {
					t.Fatalf("change log: write=%v close=%v", writeErr, closeErr)
				}
			case "temporary-snapshot":
				if err := os.Mkdir(filepath.Join(spec.Dir, snapshotsDirName, snapshotsDirName, "extra.tmp"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ValidateFreshStaticSnapshot(FreshSnapshotValidationSpec{Dir: spec.Dir, Identity: spec.Identity}); !errors.Is(err, ErrSnapshotImport) {
				t.Fatalf("changed %s err=%v, want ErrSnapshotImport", change, err)
			}
		})
	}
}

func TestPrepareFreshStaticSnapshotThreeMemberGroup(t *testing.T) {
	const memberCount = 3
	payload := []byte("CPFSAIM1-three-member-image")
	var nodes []*Node
	var members []Member
	// testTCPAddr reserves a port by opening and closing a listener, so a
	// parallel test can win the address before Open binds it. Retry the whole
	// three-member setup with fresh addresses on a real bind collision; other
	// Open failures remain fatal. The identity is rebuilt per attempt because it
	// binds the member addresses.
	for attempt := 0; attempt < 5; attempt++ {
		members = make([]Member, memberCount)
		for i := range members {
			members[i] = Member{ID: "node-" + strconv.Itoa(i+1), Address: testTCPAddr(t)}
		}
		nodes = nil
		collision := false
		for i, member := range members {
			dir := t.TempDir()
			identity := IdentitySpec{
				ClusterID: "import-three", NodeID: member.ID, PeerNodeID: "raft:" + member.ID,
				Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-three", Generation: 1,
				Members: members,
			}
			if _, err := PrepareFreshStaticSnapshot(FreshSnapshotSpec{Dir: dir, Identity: identity, Payload: payload}); err != nil {
				t.Fatalf("member %d prepare: %v", i, err)
			}
			node, err := Open(Options{
				Dir: dir, ClusterID: identity.ClusterID, NodeID: identity.NodeID, PeerNodeID: identity.PeerNodeID,
				Incarnation: identity.Incarnation, Epoch: identity.Epoch, GroupID: identity.GroupID,
				Generation: identity.Generation, Bind: member.Address, Advertise: member.Address,
				Members: members, HeartbeatTimeout: 100 * time.Millisecond, ElectionTimeout: 300 * time.Millisecond,
				LeaderLease: 50 * time.Millisecond, MaxSnapshotBytes: 1 << 20,
			})
			if err != nil {
				if errors.Is(err, syscall.EADDRINUSE) {
					collision = true
					break
				}
				t.Fatalf("member %d open: %v", i, err)
			}
			nodes = append(nodes, node)
			if err := node.Start(context.Background(), Hooks{
				Apply:   func(context.Context, *raft.Log) any { return nil },
				Capture: func(context.Context) ([]byte, error) { return payload, nil },
				Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
			}); err != nil {
				t.Fatalf("member %d start: %v", i, err)
			}
		}
		if collision {
			for _, node := range nodes {
				_ = node.Close()
			}
			continue
		}
		break
	}
	if len(nodes) != memberCount {
		t.Fatalf("three-member fixture opened %d nodes after bind retries", len(nodes))
	}
	defer func() {
		for _, node := range nodes {
			_ = node.Close()
		}
	}()
	deadline := time.Now().Add(15 * time.Second)
	var leader *Node
	for time.Now().Before(deadline) {
		leaders := 0
		for _, node := range nodes {
			if node.Status().State == "Leader" {
				leaders++
				leader = node
			}
		}
		if leaders == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader == nil || leader.Status().State != "Leader" {
		statuses := make([]Status, len(nodes))
		for i, node := range nodes {
			statuses[i] = node.Status()
		}
		t.Fatalf("three imported members did not elect one leader: %+v", statuses)
	}
	proposal, err := leader.Propose(context.Background(), []byte("three-member-command"))
	if err != nil {
		t.Fatal(err)
	}
	if proposal.Index <= FreshSnapshotIndex {
		t.Fatalf("proposal index=%d did not advance past fresh snapshot", proposal.Index)
	}
}
