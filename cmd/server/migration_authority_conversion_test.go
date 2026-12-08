package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

type authorityConversionFixture struct {
	root              string
	source            string
	manifest          clusterauthority.AuthorityMigrationManifest
	native            clusterruntime.NativeMigrationManifest
	target            clusterauthority.HashiCorpTargetManifest
	sourceCapturePath string
	membershipPath    string
	nativePath        string
	targetPath        string
	imageDir          string
	receiptPath       string
	captureImage      []byte
	now               time.Time
}

// newAuthorityConversionFixture builds the real ordered preconditions of an
// offline conversion: an active weighted source, a stopped stable cut, a
// durable fence that already carries the native plan ID, canonical membership
// evidence, the source capture, the prepared native manifest and the target
// manifest. It is a single-node fixture; it proves the conversion gates, not
// multi-member consensus.
func newAuthorityConversionFixture(t *testing.T) authorityConversionFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	cfg := clusterauthority.Config{
		Directory: source, ClusterID: "conversion-cluster", NodeID: "source-a", PeerNodeID: "raft:conversion",
		Incarnation: "conversion-incarnation", Epoch: 1, Role: clusterauthority.Leader, Weighted: true,
		ReplicationTimeout: time.Second,
	}
	planTime := time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC)
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	a, err := clusterauthority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var nativeSeq atomic.Uint64
	registerSeedCLIState(t, a, &nativeSeq)
	raftConfig := raft.Config{
		Directory: filepath.Join(source, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID,
		Members:         []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitActive := func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !a.Status().Active && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !a.Status().Active {
			t.Fatalf("weighted source did not activate: %+v", a.Status())
		}
	}
	waitActive()
	if _, err := a.Commit(context.Background(), "domain", []byte(`{"key":"value"}`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for a.Status().Applied != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if a.Status().Applied != 1 {
		t.Fatalf("weighted source did not apply entry: %+v", a.Status())
	}
	image, err := a.CaptureAuthoritySnapshotImage(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := clusterauthority.PlanAuthorityMigrationTo(source, clusterauthority.EngineHashiCorpRaft, planTime)
	if err != nil {
		t.Fatalf("plan weighted-to-HashiCorp migration: %v", err)
	}
	a, err = clusterauthority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerSeedCLIState(t, a, &nativeSeq)
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, clusterauthority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitActive()

	nativeDirectory := filepath.Join(root, "native")
	if err := os.Mkdir(nativeDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	nativeSource := filepath.Join(nativeDirectory, "domain.db")
	if err := os.WriteFile(nativeSource, []byte("compactfs-conversion-native-domain"), 0o600); err != nil {
		t.Fatal(err)
	}
	nativePath := filepath.Join(root, "native-migration.json")
	nativeManifest, err := clusterruntime.PlanNativeMigrationFromAuthority(nativePath, source, manifest.Destination,
		[]clusterruntime.NativeMigrationDomainSpec{{Name: "domain", SourcePath: nativeSource, Target: "domain.db", Applied: 1}}, planTime)
	if err != nil {
		t.Fatalf("plan native migration: %v", err)
	}
	fence := clusterauthority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: nativeManifest.MigrationID, Destination: manifest.Destination, Source: manifest.Source,
	}
	evidence, err := a.CaptureWeightedSourceMembershipEvidence(context.Background(), manifest, fence.MigrationID, planTime)
	if err != nil {
		t.Fatal(err)
	}
	evidence.FormatVersion = 2
	evidence.RaftGroupID = manifest.Source.ClusterID
	membershipPath := filepath.Join(source, "membership.json")
	if err := clusterauthority.PublishWeightedSourceMembershipEvidence(membershipPath, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	live := a.Status()
	capture := clusterauthority.MigrationSourceCapture{
		Version: clusterauthority.MigrationSourceCaptureVersion, AuthorityService: "meta",
		SourceFenceID: fence.MigrationID, MaxImageBytes: clusterauthority.SourceCaptureMaxImageBytes,
		Live: live, Authority: manifest, Membership: evidence, SourceImage: image,
		SourceImageSHA256: clusterauthority.AuthoritySnapshotImageSHA256(image),
		QuiesceEvidence:   json.RawMessage(`{"fixture":"authority-conversion"}`),
	}
	capture.SHA256 = ""
	captureRaw, err := json.Marshal(capture)
	if err != nil {
		t.Fatal(err)
	}
	capture.SHA256 = clusterauthority.AuthoritySnapshotImageSHA256(captureRaw)
	captureRaw, err = clusterauthority.MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	sourceCapturePath := filepath.Join(root, "source-capture.json")
	if err := os.WriteFile(sourceCapturePath, captureRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	target, err := clusterauthority.NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "conversion-target", 1, manifest.Source.Epoch, []clusterauthority.HashiCorpTargetMember{
		{NodeID: "member-a", Address: "127.0.0.1:19501", PeerNodeID: "raft:member-a", Incarnation: "conversion-target-inc", Epoch: manifest.Source.Epoch, CertificateFingerprint: string(bytes.Repeat([]byte("a"), 64))},
		{NodeID: "member-b", Address: "127.0.0.1:19502", PeerNodeID: "raft:member-b", Incarnation: "conversion-target-inc", Epoch: manifest.Source.Epoch, CertificateFingerprint: string(bytes.Repeat([]byte("b"), 64))},
	}, planTime.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	targetPath := filepath.Join(root, "target-manifest.json")
	if err := clusterauthority.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	imageDir := filepath.Join(root, "conversion-image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	return authorityConversionFixture{
		root: root, source: source, manifest: manifest, native: nativeManifest, target: target,
		sourceCapturePath: sourceCapturePath, membershipPath: membershipPath, nativePath: nativePath,
		targetPath: targetPath, imageDir: imageDir, receiptPath: filepath.Join(root, "conversion-receipt-planned.json"),
		captureImage: image, now: now,
	}
}

func (f authorityConversionFixture) spec() clusterruntime.AuthorityConversionSpec {
	return clusterruntime.AuthorityConversionSpec{
		AuthoritySource: f.source, SourceCapture: f.sourceCapturePath,
		SourceMembership: f.membershipPath, NativeManifest: f.nativePath,
		TargetManifest: f.targetPath, ImageDirectory: f.imageDir, Receipt: f.receiptPath, Now: f.now,
	}
}

// TestAuthorityConversionPlanPublishesBoundEvidence exercises the real
// offline conversion boundary against a stopped weighted product-style
// source: capture, durable fence/membership, prepared native manifest, target
// manifest, CPFSAIM1 artifact and receipt must all bind the same cut.
func TestAuthorityConversionPlanPublishesBoundEvidence(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	plan, err := clusterruntime.PlanHashiCorpAuthorityConversion(f.spec())
	if err != nil {
		t.Fatalf("plan conversion: %v", err)
	}
	receipt, err := clusterauthority.LoadAuthorityConversionReceipt(f.receiptPath)
	if err != nil {
		t.Fatalf("load published receipt: %v", err)
	}
	if plan.MigrationID != receipt.MigrationID || plan.NativeMigrationID != f.native.MigrationID ||
		plan.TargetDigest != f.target.TargetDigest || plan.SourceFenceID != receipt.SourceFenceID {
		t.Fatalf("summary does not describe the published receipt: %+v", plan)
	}
	if err := clusterauthority.ValidateAuthorityConversionReceiptForTarget(receipt, f.manifest, f.target); err != nil {
		t.Fatalf("receipt is not bound to target: %v", err)
	}
	artifact, payload, err := clusterauthority.LoadAuthoritySnapshotImageArtifact(f.imageDir, f.manifest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, f.captureImage) || artifact.ImageSHA256 != receipt.ImageSHA256 || artifact.ImageBytes != receipt.ImageBytes {
		t.Fatal("published image artifact does not equal the captured source image")
	}
	nativeRaw, err := os.ReadFile(f.nativePath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(nativeRaw)
	if receipt.NativeManifestDigest != hex.EncodeToString(sum[:]) {
		t.Fatal("receipt native manifest digest differs")
	}

	// An exact retry with the same operator-owned timestamp is idempotent.
	retry, err := clusterruntime.PlanHashiCorpAuthorityConversion(f.spec())
	if err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	if retry.ReceiptSHA256 != plan.ReceiptSHA256 {
		t.Fatal("exact retry produced different receipt bytes")
	}
	// A changed timestamp would claim a different conversion event.
	changed := f.spec()
	changed.Now = f.now.Add(time.Second)
	if _, err := clusterruntime.PlanHashiCorpAuthorityConversion(changed); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
		t.Fatalf("changed retry was accepted: %v", err)
	}
	if _, err := clusterauthority.LoadAuthorityConversionReceipt(f.receiptPath); err != nil {
		t.Fatalf("rejected retry modified the receipt: %v", err)
	}
}

// TestAuthorityConversionInspectBindsPublishedEvidence re-reads the published
// artifact and receipt and re-runs the full binding checks, then proves that a
// changed payload or receipt byte is rejected without touching the other side.
func TestAuthorityConversionInspectBindsPublishedEvidence(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	plan, err := clusterruntime.PlanHashiCorpAuthorityConversion(f.spec())
	if err != nil {
		t.Fatal(err)
	}
	inspected, err := clusterruntime.VerifyHashiCorpAuthorityConversion(f.spec())
	if err != nil {
		t.Fatalf("inspect published conversion: %v", err)
	}
	if inspected.ReceiptSHA256 != plan.ReceiptSHA256 {
		t.Fatal("inspect summary differs from the planned receipt")
	}
	payloadPath := clusterauthority.AuthoritySnapshotImagePayloadPath(f.imageDir)
	payload, err := os.ReadFile(payloadPath)
	if err != nil {
		t.Fatal(err)
	}
	payload[len(payload)/2] ^= 0xff
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterruntime.VerifyHashiCorpAuthorityConversion(f.spec()); err == nil {
		t.Fatal("tampered image payload was accepted")
	}
	if _, err := clusterauthority.LoadAuthorityConversionReceipt(f.receiptPath); err != nil {
		t.Fatalf("payload rejection modified the receipt: %v", err)
	}
	if err := os.WriteFile(f.receiptPath, []byte(`{"format":"changed"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterruntime.VerifyHashiCorpAuthorityConversion(f.spec()); err == nil {
		t.Fatal("tampered receipt was accepted")
	}
}

// TestAuthorityConversionCLIWiring checks the operator command path, including
// required inputs and the non-secret summary, without a fake RPC boundary.
func TestAuthorityConversionCLIWiring(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	command := &Command{}
	if err := command.Init("migration-authority-conversion", "plan"); err == nil {
		t.Fatal("conversion command accepted missing inputs")
	}
	args := []string{"plan", "--authority-source", f.source, "--source-capture", f.sourceCapturePath,
		"--source-membership", f.membershipPath, "--native-manifest", f.nativePath,
		"--target-manifest", f.targetPath, "--image-directory", f.imageDir, "--receipt", f.receiptPath,
		"--created-at", f.now.Format(time.RFC3339)}
	if err := command.Init(append([]string{"migration-authority-conversion"}, args...)...); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := command.migrationAuthorityConversion.run(time.Time{}, &output); err != nil {
		t.Fatalf("run conversion CLI: %v", err)
	}
	var summary struct {
		Action string `json:"action"`
		clusterruntime.AuthorityConversionResult
	}
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.Action != "plan" || summary.MigrationID == "" || summary.ReceiptSHA256 == "" || summary.NativeDomains != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	inspectArgs := append([]string{"migration-authority-conversion", "inspect"}, args[1:len(args)-2]...)
	if err := command.Init(inspectArgs...); err != nil {
		t.Fatalf("init inspect: %v", err)
	}
	output.Reset()
	if err := command.migrationAuthorityConversion.run(time.Time{}, &output); err != nil {
		t.Fatalf("run inspect CLI: %v", err)
	}
	summary.Action = ""
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("decode inspect summary: %v", err)
	}
	if summary.Action != "inspect" || summary.ReceiptSHA256 == "" {
		t.Fatalf("unexpected inspect summary: %+v", summary)
	}
}

// TestAuthorityConversionRejectsDrift keeps every source artifact untouched
// while proving that a mismatched native watermark or forked membership
// record fail closed before a receipt is published.
func TestAuthorityConversionRejectsDrift(t *testing.T) {
	f := newAuthorityConversionFixture(t)
	cases := []struct {
		name string
		edit func(*clusterruntime.AuthorityConversionSpec)
	}{
		{"native watermark", func(spec *clusterruntime.AuthorityConversionSpec) {
			second := filepath.Join(f.root, "native-migration-zero.json")
			source := filepath.Join(f.root, "native", "domain.db")
			if _, err := clusterruntime.PlanNativeMigrationFromAuthority(second, f.source, f.manifest.Destination,
				[]clusterruntime.NativeMigrationDomainSpec{{Name: "domain", SourcePath: source, Target: "domain.db", Applied: 0}}, f.now); err != nil {
				t.Fatalf("plan zero-watermark native manifest: %v", err)
			}
			spec.NativeManifest = second
		}},
		{"membership fork", func(spec *clusterruntime.AuthorityConversionSpec) {
			capture, err := clusterauthority.LoadMigrationSourceCapture(f.sourceCapturePath)
			if err != nil {
				t.Fatal(err)
			}
			forked := capture.Membership
			forked.CreatedAt = f.now.Format(time.RFC3339)
			path := filepath.Join(f.root, "membership-fork.json")
			if err := clusterauthority.PublishWeightedSourceMembershipEvidence(path, f.manifest, forked); err != nil {
				t.Fatal(err)
			}
			spec.SourceMembership = path
		}},
		{"native phase", func(spec *clusterruntime.AuthorityConversionSpec) {
			installed := f.native
			installed.Phase = "target_installed"
			raw, err := json.Marshal(installed)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(f.root, "native-migration-installed.json")
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			spec.NativeManifest = path
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := f.spec()
			spec.Receipt = filepath.Join(f.root, "rejected-"+tc.name+".json")
			spec.ImageDirectory = filepath.Join(f.root, "image-"+tc.name)
			if err := os.Mkdir(spec.ImageDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			tc.edit(&spec)
			if _, err := clusterruntime.PlanHashiCorpAuthorityConversion(spec); !errors.Is(err, clusterauthority.ErrMigrationMismatch) {
				t.Fatalf("drift accepted: %v", err)
			}
			if _, err := os.Lstat(spec.Receipt); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("drift published a receipt: %v", err)
			}
		})
	}
}
