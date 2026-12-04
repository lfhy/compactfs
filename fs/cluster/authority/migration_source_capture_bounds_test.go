package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

func TestMigrationSourceCaptureRejectsSelfRehashedOversizedSubrecords(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	valid, err := f.nodes["a"].CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	validRaw, err := MarshalMigrationSourceCapture(valid)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*MigrationSourceCapture)
		want string
	}{
		{"manifest", func(v *MigrationSourceCapture) {
			v.Authority.Source.Incarnation = strings.Repeat("m", int(maxMigrationManifestBytes))
		}, "source authority manifest exceeds limit"},
		{"live", func(v *MigrationSourceCapture) {
			v.Live.PeerNodeID = strings.Repeat("p", SourceCaptureMaxLiveJSONBytes)
		}, "source live status exceeds limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var candidate MigrationSourceCapture
			if err := json.Unmarshal(validRaw, &candidate); err != nil {
				t.Fatal(err)
			}
			tc.edit(&candidate)
			candidate.SHA256, err = migrationSourceCaptureDigest(candidate)
			if err != nil {
				t.Fatal(err)
			}
			// Bypass Marshal's semantic gate to exercise the externally supplied
			// canonical record, including a correct recomputed outer SHA.
			raw, err := json.Marshal(candidate)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) >= SourceCaptureMaxJSONBytes {
				t.Fatal("subrecord test reached aggregate response bound")
			}
			if _, err := MarshalMigrationSourceCapture(candidate); !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("oversized %s marshal did not fail at its explicit bound: %v", tc.name, err)
			}
			got, err := DecodeMigrationSourceCapture(raw)
			if !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), tc.want) || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
				t.Fatalf("oversized %s decode did not return zero at its explicit bound: %v", tc.name, err)
			}
		})
	}
}

// This is one real weighted singleton and synthetic native participant, not a
// product owner, drain, full operator, cross-host or physical qualification.
func TestMigrationSourceCaptureRealLongIncarnationRejectsBeforeNativeCapture(t *testing.T) {
	request := sourceCaptureTestRequest()
	created, err := time.Parse(time.RFC3339, request.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	// Only this variable-length field changes the encoded manifest size. Hashes
	// remain fixed-width and the actual one-command source has the same cut.
	probe := Status{Version: Version, ClusterID: sourceCaptureTestClusterID, NodeID: "a", Incarnation: "x", Epoch: 3,
		Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32)}
	probeManifest, err := newAuthorityMigrationManifest(migrationCutFromStatus(probe, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}), request.Destination, created)
	if err != nil {
		t.Fatal(err)
	}
	probeRaw, err := json.Marshal(probeManifest)
	if err != nil {
		t.Fatal(err)
	}
	incarnationBytes := int(maxMigrationManifestBytes) - len(probeRaw) + len(probe.Incarnation) + 1
	if incarnationBytes < 1 {
		t.Fatal("manifest fixture has no identity budget")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	directory := filepath.Join(t.TempDir(), "source")
	a, err := Open(Config{Directory: directory, ClusterID: sourceCaptureTestClusterID, NodeID: "a",
		PeerNodeID: "raft:" + sourceCaptureTestGroup, Incarnation: strings.Repeat("x", incarnationBytes), Epoch: 3, Role: Follower,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	domain := &localSnapshotTestDomain{}
	if err := a.Register("source-native", domain.apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("source-native", domain.watermark); err != nil {
		t.Fatal(err)
	}
	participant := domain.participant()
	original := participant.Capture
	var captures atomic.Int32
	participant.Capture = func(ctx context.Context, cut SnapshotDomain) ([]byte, error) {
		captures.Add(1)
		return original(ctx, cut)
	}
	if err := a.RegisterSnapshotParticipant("source-native", participant); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: sourceCaptureTestGroup, NodeID: "a",
		Members: []raft.Member{{ID: "a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitLocalSnapshotActive(t, ctx, a)
	commitLocalSnapshotValue(t, ctx, a, "source-native", "real-long-incarnation-value")
	before := a.Status()
	manifest, err := newAuthorityMigrationManifest(migrationCutFromStatus(before, consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}), request.Destination, created)
	if err != nil {
		t.Fatal(err)
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(manifestRaw)) != maxMigrationManifestBytes+1 {
		t.Fatalf("actual valid manifest size=%d, want exactly %d", len(manifestRaw), maxMigrationManifestBytes+1)
	}
	liveRaw, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	if len(liveRaw) > SourceCaptureMaxLiveJSONBytes {
		t.Fatalf("manifest test is masked by live bound: %d", len(liveRaw))
	}
	// This source has an independently valid Authority cut and an in-budget
	// Live Status. Its image header may hit its own existing limit later; the
	// explicit manifest bound must reject first, without native allocation.
	if captures.Load() != 0 {
		t.Fatal("fixture unexpectedly captured native state before the tested call")
	}
	got, err := a.CaptureMigrationSource(ctx, request, sourceCaptureTestQuiesce)
	if !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), "source authority manifest exceeds limit") || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
		t.Fatalf("actual valid oversize manifest did not return zero at its bound: %v", err)
	}
	if captures.Load() != 0 {
		t.Fatalf("invalid portable record allocated native captures: %d", captures.Load())
	}
	if !reflect.DeepEqual(before, a.Status()) {
		t.Fatal("early bound refusal changed source status")
	}
	if _, ok := a.MigrationFence(); ok {
		t.Fatal("early bound refusal installed a source fence")
	}
}
