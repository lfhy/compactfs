package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func TestMigrationAuthoritySeedCLIExecutesWeightedSeedAndFailsClosedWithoutMembership(t *testing.T) {
	fixture := newSeedCLIWeightedFixture(t)

	valid := fixture.command(t, filepath.Join(fixture.root, "dest-valid"), filepath.Join(fixture.root, "valid-inventory.json"), fixture.membershipPath)
	var output bytes.Buffer
	if err := valid.run(&output); err != nil {
		t.Fatalf("CLI seed failed: %v", err)
	}
	var summary struct {
		Action       string `json:"action"`
		Members      int    `json:"members"`
		MigrationID  string `json:"migration_id"`
		TargetDigest string `json:"target_digest"`
	}
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("decode CLI summary %q: %v", output.String(), err)
	}
	if summary.Action != "prepare" || summary.Members != 2 || summary.MigrationID == "" || summary.TargetDigest == "" {
		t.Fatalf("unexpected CLI summary: %+v", summary)
	}
	if _, err := authority.LoadHashiCorpAuthoritySeedInventory(filepath.Join(fixture.root, "valid-inventory.json"), fixture.target); err != nil {
		t.Fatalf("load published seed inventory: %v", err)
	}
	sidecarPrepare := fixture.command(t, filepath.Join(fixture.root, "dest-sidecar"), filepath.Join(fixture.root, "sidecar-inventory.json"), fixture.membershipPath)
	if err := sidecarPrepare.run(&bytes.Buffer{}); err != nil {
		t.Fatalf("seed for sidecar CLI failed: %v", err)
	}
	sidecar := *sidecarPrepare
	sidecar.action = "sidecar"
	sidecar.sourceFenceID = ""
	sidecar.sourceMembership = ""
	sidecar.sourceCapture = ""
	sidecar.imageDirectory = ""
	sidecar.quarantine = ""
	sidecar.inventory = filepath.Join(fixture.root, "sidecar-inventory.json")
	sidecar.bundle = filepath.Join(fixture.root, "first-start-bundle.json")
	var sidecarOutput bytes.Buffer
	if err := sidecar.run(&sidecarOutput); err != nil {
		t.Fatalf("sidecar CLI failed: %v", err)
	}
	memberDir := filepath.Join(fixture.root, "dest-sidecar", "member-a")
	if _, err := authority.LoadHashiCorpFirstStartRestore(authority.HashiCorpFirstStartRestorePath(memberDir)); err != nil {
		t.Fatalf("load published member sidecar: %v", err)
	}
	if _, err := authority.LoadHashiCorpFirstStartRestoreBundle(filepath.Join(fixture.root, "first-start-bundle.json")); err != nil {
		t.Fatalf("load published first-start bundle: %v", err)
	}
	rollback := *valid
	rollback.action = "rollback"
	rollback.authoritySource = ""
	rollback.sourceFenceID = ""
	rollback.sourceMembership = ""
	rollback.conversionReceipt = ""
	rollback.imageDirectory = ""
	rollback.quarantine = filepath.Join(fixture.root, "valid-rollback-quarantine")
	var rollbackOutput bytes.Buffer
	if err := rollback.run(&rollbackOutput); err != nil {
		t.Fatalf("CLI seed rollback failed: %v", err)
	}
	for _, member := range []string{"member-a", "member-b"} {
		if _, err := os.Stat(filepath.Join(fixture.root, "dest-valid", member)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("seed destination %s remains after CLI rollback: %v", member, err)
		}
	}
	entries, err := os.ReadDir(rollback.quarantine)
	if err != nil || len(entries) != 2 {
		t.Fatalf("CLI rollback quarantine entries=%d err=%v", len(entries), err)
	}

	missing := fixture.command(t, filepath.Join(fixture.root, "dest-missing-membership"), "", "")
	if err := missing.run(&bytes.Buffer{}); !errors.Is(err, authority.ErrMigrationMismatch) {
		t.Fatalf("missing membership was not rejected: %v", err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "dest-missing-membership", "member-a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing-membership rejection created destination: %v", err)
	}
}

func TestMigrationAuthoritySeedCLISidecarPreflightsAllArtifacts(t *testing.T) {
	fixture := newSeedCLIWeightedFixture(t)
	prepare := fixture.command(t, filepath.Join(fixture.root, "dest-preflight"), filepath.Join(fixture.root, "preflight-inventory.json"), fixture.membershipPath)
	if err := prepare.run(&bytes.Buffer{}); err != nil {
		t.Fatalf("seed for sidecar preflight failed: %v", err)
	}
	sidecar := *prepare
	sidecar.action = "sidecar"
	sidecar.quarantine = ""
	sidecar.bundle = filepath.Join(fixture.root, "preflight-bundle.json")
	memberA := filepath.Join(fixture.root, "dest-preflight", "member-a")
	memberB := filepath.Join(fixture.root, "dest-preflight", "member-b")
	if err := os.RemoveAll(memberB); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(memberB, []byte("member-b-is-not-a-directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.run(&bytes.Buffer{}); err == nil {
		t.Fatal("sidecar published with a non-directory member")
	}
	if _, err := os.Stat(authority.HashiCorpFirstStartRestorePath(memberA)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("member-a sidecar was written before member-b preflight failed: %v", err)
	}
	if _, err := os.Stat(sidecar.bundle); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bundle was written before member-b preflight failed: %v", err)
	}
	if err := os.Remove(memberB); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(memberB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.run(&bytes.Buffer{}); err != nil {
		t.Fatalf("exact sidecar retry failed: %v", err)
	}
	memberASidecarPath := authority.HashiCorpFirstStartRestorePath(memberA)
	memberBSidecarPath := authority.HashiCorpFirstStartRestorePath(memberB)
	memberASidecar, err := os.ReadFile(memberASidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	memberBSidecar, err := os.ReadFile(memberBSidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(memberASidecarPath, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.run(&bytes.Buffer{}); !errors.Is(err, authority.ErrMigrationMismatch) && !errors.Is(err, authority.ErrMigrationFork) {
		t.Fatalf("drifted sidecar error=%v, want migration mismatch or fork", err)
	}
	got, err := os.ReadFile(memberBSidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, memberBSidecar) {
		t.Fatal("member-b sidecar changed after member-a preflight rejection")
	}
	if err := os.WriteFile(memberASidecarPath, memberASidecar, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sidecar.bundle, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.run(&bytes.Buffer{}); !errors.Is(err, authority.ErrMigrationMismatch) && !errors.Is(err, authority.ErrMigrationFork) {
		t.Fatalf("drifted bundle error=%v, want migration mismatch or fork", err)
	}
	got, err = os.ReadFile(memberASidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, memberASidecar) {
		t.Fatal("member-a sidecar changed after bundle preflight rejection")
	}
	got, err = os.ReadFile(memberBSidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, memberBSidecar) {
		t.Fatal("member-b sidecar changed after bundle preflight rejection")
	}
	got, err = os.ReadFile(sidecar.bundle)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte("{}")) {
		t.Fatal("bundle changed after bundle preflight rejection")
	}
}

func TestMigrationAuthoritySeedCLISidecarPreflightsBundleParent(t *testing.T) {
	fixture := newSeedCLIWeightedFixture(t)
	prepare := fixture.command(t, filepath.Join(fixture.root, "dest-parent-preflight"), filepath.Join(fixture.root, "parent-preflight-inventory.json"), fixture.membershipPath)
	if err := prepare.run(&bytes.Buffer{}); err != nil {
		t.Fatalf("seed for sidecar parent preflight failed: %v", err)
	}
	sidecar := *prepare
	sidecar.action = "sidecar"
	sidecar.quarantine = ""
	sidecar.bundle = filepath.Join(fixture.root, "bundle-parent", "first-start-bundle.json")
	if err := os.MkdirAll(filepath.Dir(sidecar.bundle), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Dir(sidecar.bundle)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Dir(sidecar.bundle), []byte("parent-is-a-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.run(&bytes.Buffer{}); err == nil {
		t.Fatal("sidecar published with an unwritable bundle parent")
	}
	for _, member := range []string{"member-a", "member-b"} {
		path := authority.HashiCorpFirstStartRestorePath(filepath.Join(fixture.root, "dest-parent-preflight", member))
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("member %s sidecar was published before bundle-parent preflight: %v", member, err)
		}
	}
}

type seedCLIWeightedFixture struct {
	root              string
	source            string
	manifest          authority.AuthorityMigrationManifest
	target            authority.HashiCorpTargetManifest
	membershipPath    string
	sourceCapturePath string
	receiptPath       string
}

func (f seedCLIWeightedFixture) command(t *testing.T, destination, inventory, membership string) *migrationAuthoritySeedCommand {
	t.Helper()
	directoryMap := filepath.Join(f.root, filepath.Base(destination)+"-map.json")
	raw, err := json.Marshal(map[string]string{"member-a": filepath.Join(destination, "member-a"), "member-b": filepath.Join(destination, "member-b")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(directoryMap, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return &migrationAuthoritySeedCommand{
		action: "prepare", authoritySource: f.source,
		targetManifest: filepath.Join(f.root, "target-manifest.json"), sourceFenceID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		sourceMembership: membership, sourceCapture: f.sourceCapturePath, conversionReceipt: f.receiptPath, imageDirectory: filepath.Join(f.root, "image"), destinationDirs: directoryMap,
		quarantine: filepath.Join(f.root, filepath.Base(destination)+"-quarantine"), inventory: inventory,
	}
}

func newSeedCLIWeightedFixture(t *testing.T) seedCLIWeightedFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	cfg := authority.Config{
		Directory: source, ClusterID: "seed-cli-cluster", NodeID: "source-a", PeerNodeID: "raft:seed-cli",
		Incarnation: "seed-cli-incarnation", Epoch: 1, Role: authority.Leader, Weighted: true,
		ReplicationTimeout: time.Second,
	}
	a, err := authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var nativeSeq atomic.Uint64
	registerSeedCLIState(t, a, &nativeSeq)
	raftConfig := raft.Config{Directory: filepath.Join(source, "raft"), ClusterID: "seed-cli-cluster", NodeID: "source-a", Members: []raft.Member{{ID: "source-a", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted source did not activate: %+v", a.Status())
	}
	if _, err := a.Commit(context.Background(), "domain", []byte(`{"key":"value"}`)); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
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
	manifest, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("plan weighted-to-HashiCorp migration: %v", err)
	}
	a, err = authority.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerSeedCLIState(t, a, &nativeSeq)
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, authority.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted source did not reactivate after planning: %+v", a.Status())
	}
	fence := authority.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Destination: manifest.Destination,
		Source: manifest.Source,
	}
	evidence, err := a.CaptureWeightedSourceMembershipEvidence(context.Background(), manifest, fence.MigrationID, time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	// Source-capture v1 requires the explicit product/Raft group identity even
	// when this fixture happens to use the same value for both.
	evidence.FormatVersion = 2
	evidence.RaftGroupID = manifest.Source.ClusterID
	if err := authority.PublishWeightedSourceMembershipEvidence(filepath.Join(source, "membership.json"), manifest, evidence); err != nil {
		t.Fatal(err)
	}
	live := a.Status()
	capture := authority.MigrationSourceCapture{Version: authority.MigrationSourceCaptureVersion, AuthorityService: "meta",
		SourceFenceID: fence.MigrationID, MaxImageBytes: authority.SourceCaptureMaxImageBytes, Live: live, Authority: manifest,
		Membership: evidence, SourceImage: image, SourceImageSHA256: authority.AuthoritySnapshotImageSHA256(image),
		QuiesceEvidence: json.RawMessage(`{"fixture":"seed-cli-source-capture"}`)}
	capture.SHA256 = ""
	captureRaw, err := json.Marshal(capture)
	if err != nil {
		t.Fatal(err)
	}
	capture.SHA256 = authority.AuthoritySnapshotImageSHA256(captureRaw)
	captureRaw, err = authority.MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	sourceCapturePath := filepath.Join(root, "source-capture.json")
	if err := os.WriteFile(sourceCapturePath, captureRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := authority.PublishAuthoritySnapshotImageArtifact(imageDir, manifest, image, time.Date(2026, 11, 29, 12, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := authority.NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "seed-cli-target", 1, manifest.Source.Epoch, []authority.HashiCorpTargetMember{
		{NodeID: "member-a", Address: "127.0.0.1:19401", PeerNodeID: "raft:member-a", Incarnation: "seed-cli-target-inc", Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "member-b", Address: "127.0.0.1:19402", PeerNodeID: "raft:member-b", Incarnation: "seed-cli-target-inc", Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat("b", 64)},
	}, time.Date(2026, 11, 29, 12, 0, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	targetPath := filepath.Join(root, "target-manifest.json")
	if err := authority.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	decodedImage, err := authority.DecodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	nativeDomains := []authority.AuthorityConversionDomain{{Domain: "domain", Applied: decodedImage.DomainApplied["domain"], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("a", 64)}}
	receiptFence := fence
	receiptFence.Destination = manifest.Destination
	receipt, err := authority.NewAuthorityConversionReceipt(manifest, receiptFence, evidence, artifact, decodedImage, strings.Repeat("c", 64), nativeDomains, target, time.Date(2026, 11, 29, 12, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := authority.PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	return seedCLIWeightedFixture{root: root, source: source, manifest: manifest, target: target, membershipPath: filepath.Join(source, "membership.json"), sourceCapturePath: sourceCapturePath, receiptPath: receiptPath}
}

func registerSeedCLIState(t *testing.T, a *authority.Authority, nativeSeq *atomic.Uint64) {
	t.Helper()
	if err := a.Register("domain", func(_ context.Context, seq uint64, _ []byte) error {
		nativeSeq.Store(seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", func(context.Context) (uint64, error) { return nativeSeq.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterSnapshotParticipant("domain", authority.SnapshotParticipant{
		Capture: func(context.Context, authority.SnapshotDomain) ([]byte, error) {
			return []byte(`{"value":"seed"}`), nil
		},
		Restore: func(context.Context, authority.SnapshotDomain) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
}
