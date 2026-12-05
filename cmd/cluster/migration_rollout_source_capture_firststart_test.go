package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cluster "github.com/lfhy/compactfs/fs/cluster"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func sourceCaptureFirstStartRolloutFixture(t *testing.T, service string) (syntheticFreshRolloutRoots, *MigrationRollout) {
	t.Helper()
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.AuthorityService = service
	if service == "meta" {
		f.cfg.AuthQuiesceEvidencePath = ""
	} else {
		f.cfg.MetaQuiesceEvidencePath = ""
	}
	f.cfg.HashiCorpFirstStartServingHold = true
	f.cfg.HashiCorpFirstStartServingHistory = true
	f.cfg.HashiCorpSourceCapturePath = f.capturePath
	root := filepath.Dir(f.cfg.StatePath)
	image := filepath.Join(root, "source-capture-first-start-image")
	if err := os.Mkdir(image, 0700); err != nil {
		t.Fatal(err)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(f.capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clusterauthority.PublishAuthoritySnapshotImageArtifact(image, f.authority, capture.SourceImage, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	transition := &MigrationHashiCorpInitializationTransitionConfig{
		SourceImageDirectory:   image,
		ActivationIntentPath:   filepath.Join(root, "source-capture-first-start-intent.json"),
		ProofPath:              filepath.Join(root, "source-capture-first-start-proof.json"),
		ServingReleasePlanPath: filepath.Join(root, "source-capture-first-start-plan.json"),
		Endpoints:              make(map[string]string, len(f.target.Members)),
		RPC: cluster.RPCClientConfig{
			ClusterID: f.target.ClusterID, NodeID: service, AccessKeyID: "source-capture-first-start-test",
			SecretAccessKey: strings.Repeat("s", 32),
		},
	}
	for i, member := range f.target.Members {
		transition.Endpoints[member.NodeID] = "http://127.0.0.1:" + []string{"42001", "42002", "42003"}[i]
	}
	f.cfg.HashiCorpInitializationTransition = transition
	r, err := NewMigrationRollout(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f, r
}

func TestMigrationRolloutSourceCaptureFirstStartUsesVersionedState11(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f, r := sourceCaptureFirstStartRolloutFixture(t, service)
			if done, err := r.Step(t.Context()); err != nil || done {
				t.Fatalf("source capture first-start prepare: done=%t err=%v", done, err)
			}
			state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
			if err != nil || !exists {
				t.Fatalf("state exists=%t err=%v", exists, err)
			}
			if state.FormatVersion != migrationRolloutSourceCaptureFirstStartVersion || state.HashiCorpSourceCaptureSHA256 == "" || state.HashiCorpInitializationTransition == nil || state.HashiCorpInitializationTransition.ConfigDigestVersion != migrationInitializationTransitionConfigDigestVersionWithSourceCapture {
				t.Fatalf("source capture first-start state is not versioned v11: %+v", state)
			}
			if _, exists, err := r.Status(); err != nil || !exists {
				t.Fatalf("versioned source capture status failed: exists=%t err=%v", exists, err)
			}
			changed := r.cfg
			changed.HashiCorpSourceCapturePath = f.capturePath + ".replacement"
			if err := (&MigrationRollout{cfg: changed}).validateInitializationTransitionConfigBinding(state); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("v11 transition accepted source-capture path drift: %v", err)
			}
			if err := os.WriteFile(f.capturePath, []byte(`{"format":"tampered"}`), 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := r.Status(); !errors.Is(err, ErrMigrationRolloutState) {
				t.Fatalf("tampered v11 source capture accepted: %v", err)
			}
		})
	}
}

func TestMigrationRolloutSourceCaptureFirstStartRequiresVersionedTransition(t *testing.T) {
	f := syntheticFreshRolloutRootFixture(t)
	f.cfg.AuthorityService = "meta"
	f.cfg.AuthQuiesceEvidencePath = ""
	f.cfg.HashiCorpFirstStartServingHold = true
	f.cfg.HashiCorpFirstStartServingHistory = true
	f.cfg.HashiCorpSourceCapturePath = f.capturePath
	if _, err := NewMigrationRollout(f.cfg); !errors.Is(err, ErrMigrationRollout) {
		t.Fatalf("source capture first-start without transition was accepted: %v", err)
	}
	// A transition state attached to a legacy source-capture version is also
	// rejected, preserving the v9/v10 unscoped wire semantics.
	state := migrationRolloutState{Format: migrationRolloutFormat, FormatVersion: migrationRolloutSourceCaptureReceiptVersion, MigrationID: "m", AuthorityMigrationID: "a", NativeMigrationID: "n", Destination: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: 1}, HashiCorpTargetID: "t", HashiCorpTargetDigest: strings.Repeat("a", 64), HashiCorpSourceCaptureSHA256: strings.Repeat("b", 64), HashiCorpConversionReceiptRequired: true, HashiCorpConversionReceiptSHA256: strings.Repeat("c", 64), HashiCorpInitializationTransition: &MigrationHashiCorpInitializationTransitionState{}}
	if err := validateMigrationRolloutState(state); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("legacy v10 state carried transition evidence: %v", err)
	}
}
