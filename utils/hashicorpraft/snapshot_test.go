package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/hashicorp/raft"
)

func snapshotTestIdentity(nodeID string) Identity {
	digest, err := configurationDigest(raftConfiguration([]Member{{
		ID: "node-1", Address: "local",
	}}))
	if err != nil {
		panic(err)
	}
	return Identity{
		Engine: EngineName, FormatVersion: FormatVersion,
		ClusterID: "cluster", NodeID: nodeID, PeerNodeID: "raft:cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
		ConfigurationSHA256: digest,
	}
}

func snapshotMetaForIdentity(identity Identity, nodeID string, index, term uint64) SnapshotMeta {
	return SnapshotMeta{
		Engine:              identity.Engine,
		FormatVersion:       identity.FormatVersion,
		ClusterID:           identity.ClusterID,
		NodeID:              nodeID,
		PeerNodeID:          identity.PeerNodeID,
		Incarnation:         identity.Incarnation,
		Epoch:               identity.Epoch,
		GroupID:             identity.GroupID,
		Generation:          identity.Generation,
		ConfigurationSHA256: identity.ConfigurationSHA256,
		AppliedIndex:        index,
		AppliedTerm:         term,
	}
}

func TestSnapshotEnvelopeRoundTripAndRejections(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	meta := snapshotMetaForIdentity(identity, "producer", 9, 4)
	payload := []byte("authority-image")
	encoded, err := encodeSnapshot(meta, payload)
	if err != nil {
		t.Fatal(err)
	}
	gotMeta, gotPayload, err := decodeSnapshot(bytes.NewReader(encoded), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if gotMeta != meta || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("meta=%+v payload=%q", gotMeta, gotPayload)
	}

	cases := []struct {
		name string
		raw  []byte
		want error
	}{
		{"truncated-header", encoded[:5], ErrSnapshotIntegrity},
		{"truncated-payload", encoded[:len(encoded)-1], ErrSnapshotIntegrity},
		{"trailing", append(append([]byte(nil), encoded...), 0), ErrSnapshotIntegrity},
		{"legacy-payload-version", bytes.Replace(encoded, []byte(`"payload_version":2`), []byte(`"payload_version":1`), 1), ErrSnapshotIdentity},
		{"unknown-payload-version", bytes.Replace(encoded, []byte(`"payload_version":2`), []byte(`"payload_version":9`), 1), ErrSnapshotIdentity},
	}
	corrupt := append([]byte(nil), encoded...)
	corrupt[len(corrupt)-1] ^= 0xff
	cases = append(cases, struct {
		name string
		raw  []byte
		want error
	}{"checksum", corrupt, ErrSnapshotIntegrity})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := decodeSnapshot(bytes.NewReader(tc.raw), 1024); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
	if _, _, err := decodeSnapshot(bytes.NewReader(encoded), int64(len(payload)-1)); !errors.Is(err, ErrSnapshotTooLarge) {
		t.Fatalf("oversize err=%v", err)
	}
}

type restoreObservation struct {
	calls int
	meta  SnapshotMeta
	data  []byte
}

func TestCallbackFSMRestoreCallbackFailurePoisonsFSM(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	restoreErr := errors.New("application applied half an image")
	calls := 0
	fsm := newCallbackFSM(identity, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error {
			calls++
			return restoreErr
		},
	}, context.Background(), 1024)
	meta := snapshotMetaForIdentity(identity, "leader", 12, 7)
	encoded, err := encodeSnapshot(meta, []byte("partial"))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrFSMPoisoned) ||
		!errors.Is(err, restoreErr) {
		t.Fatalf("restore callback failure err=%v", err)
	}
	if calls != 1 {
		t.Fatalf("restore callback calls=%d", calls)
	}
	result, ok := fsm.Apply(&raft.Log{Index: 13, Term: 7, Data: []byte("next")}).(applyResult)
	if !ok || !errors.Is(result.err, ErrFSMPoisoned) {
		t.Fatalf("apply after poison result=%+v", result)
	}
	if result.index != 13 || result.term != 7 {
		t.Fatalf("poisoned apply lost committed position: %+v", result)
	}
	if _, err := fsm.Snapshot(); !errors.Is(err, ErrFSMPoisoned) {
		t.Fatalf("snapshot after poison err=%v", err)
	}
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrFSMPoisoned) {
		t.Fatalf("second restore after poison err=%v", err)
	}
	if calls != 1 {
		t.Fatalf("poisoned FSM retried restore callback: calls=%d", calls)
	}
}

func TestCallbackFSMPreCallbackRestoreRejectionsDoNotPoison(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	calls := 0
	fsm := newCallbackFSM(identity, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error {
			calls++
			return nil
		},
	}, context.Background(), 1024)
	wrong := snapshotMetaForIdentity(identity, "leader", 12, 7)
	wrong.ClusterID = "other"
	encoded, _ := encodeSnapshot(wrong, []byte("wrong-cluster"))
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("wrong cluster err=%v", err)
	}
	if calls != 0 {
		t.Fatalf("invalid image reached callback: calls=%d", calls)
	}
	good := snapshotMetaForIdentity(identity, "leader", 12, 7)
	encoded, _ = encodeSnapshot(good, []byte("good"))
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); err != nil {
		t.Fatalf("valid restore after pre-callback rejection: %v", err)
	}
	if calls != 1 {
		t.Fatalf("valid restore calls=%d", calls)
	}
}

func TestCallbackFSMRestoreIdentityMetadataAndRegression(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	observed := &restoreObservation{}
	fsm := newCallbackFSM(identity, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(_ context.Context, meta SnapshotMeta, payload []byte) error {
			observed.calls++
			observed.meta = meta
			observed.data = append([]byte(nil), payload...)
			return nil
		},
	}, context.Background(), 1024)

	good := snapshotMetaForIdentity(identity, "leader", 12, 7)
	encoded, err := encodeSnapshot(good, []byte("state-at-12"))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); err != nil {
		t.Fatal(err)
	}
	if observed.calls != 1 || observed.meta != good || string(observed.data) != "state-at-12" {
		t.Fatalf("observed=%+v", observed)
	}

	wrongCluster := good
	wrongCluster.ClusterID = "other"
	encoded, _ = encodeSnapshot(wrongCluster, []byte("wrong-cluster"))
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrSnapshotIdentity) {
		t.Fatalf("wrong cluster err=%v", err)
	}
	if observed.calls != 1 {
		t.Fatalf("rejected snapshot reached callback: %+v", observed)
	}

	old := good
	old.AppliedIndex = 11
	encoded, _ = encodeSnapshot(old, []byte("old"))
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, ErrSnapshotRegression) {
		t.Fatalf("regression err=%v", err)
	}
	if observed.calls != 1 {
		t.Fatalf("regressed snapshot reached callback: %+v", observed)
	}

	encoded, _ = encodeSnapshot(good, []byte("state-at-12"))
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded[:len(encoded)-1]))); !errors.Is(err, ErrSnapshotIntegrity) {
		t.Fatalf("truncation err=%v", err)
	}
}

func TestCallbackFSMRestoreRejectsEveryStaticIdentityMismatchBeforeCallback(t *testing.T) {
	identity := snapshotTestIdentity("receiver")
	base := snapshotMetaForIdentity(identity, "producer", 12, 7)
	cases := []struct {
		name   string
		mutate func(*SnapshotMeta)
		want   error
	}{
		{"engine", func(meta *SnapshotMeta) { meta.Engine = "other-engine" }, ErrSnapshotIdentity},
		{"format", func(meta *SnapshotMeta) { meta.FormatVersion++ }, ErrSnapshotIdentity},
		{"cluster", func(meta *SnapshotMeta) { meta.ClusterID = "other-cluster" }, ErrSnapshotIdentity},
		{"peer", func(meta *SnapshotMeta) { meta.PeerNodeID = "raft:other-cluster" }, ErrSnapshotIdentity},
		{"incarnation", func(meta *SnapshotMeta) { meta.Incarnation = "other-incarnation" }, ErrSnapshotIdentity},
		{"epoch", func(meta *SnapshotMeta) { meta.Epoch++ }, ErrSnapshotIdentity},
		{"group", func(meta *SnapshotMeta) { meta.GroupID = "other-group" }, ErrSnapshotIdentity},
		{"generation", func(meta *SnapshotMeta) { meta.Generation++ }, ErrSnapshotIdentity},
		{"configuration", func(meta *SnapshotMeta) { meta.ConfigurationSHA256 = strings.Repeat("0", 64) }, ErrSnapshotIdentity},
		{"producer", func(meta *SnapshotMeta) { meta.NodeID = "" }, ErrSnapshotIdentity},
		{"index", func(meta *SnapshotMeta) { meta.AppliedIndex = 0 }, ErrSnapshotIntegrity},
		{"term", func(meta *SnapshotMeta) { meta.AppliedTerm = 0 }, ErrSnapshotIntegrity},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := base
			tc.mutate(&meta)
			encoded, err := encodeSnapshot(meta, []byte("must-not-restore"))
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			fsm := newCallbackFSM(identity, Hooks{
				Apply:   func(context.Context, *raft.Log) any { return nil },
				Capture: func(context.Context) ([]byte, error) { return nil, nil },
				Restore: func(context.Context, SnapshotMeta, []byte) error {
					calls++
					return nil
				},
			}, context.Background(), 1024)
			if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if calls != 0 {
				t.Fatalf("invalid snapshot reached Restore callback: calls=%d", calls)
			}
		})
	}

	// A remote producer is expected for a follower-installed snapshot. The
	// producer node is provenance; all static group/configuration fields must
	// still match the receiver.
	calls := 0
	fsm := newCallbackFSM(identity, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return nil, nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error {
			calls++
			return nil
		},
	}, context.Background(), 1024)
	encoded, err := encodeSnapshot(base, []byte("remote-state"))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(encoded))); err != nil {
		t.Fatalf("matching remote producer snapshot: %v", err)
	}
	if calls != 1 {
		t.Fatalf("matching snapshot calls=%d, want 1", calls)
	}
}
