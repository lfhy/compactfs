package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const expectedNeutralSnapshotGoldenSHA256 = "09a9987bb25acb74c7d2a79b76f73edcc3fc75687732ea402897923c96af93fe"

/*
weighted-cpfsaus1-v2.golden was captured once from the pre-neutral weighted
implementation and is intentionally frozen. There is no in-tree weighted golden
generator: regenerating it from the current adapter would make the byte-
compatibility test self-fulfilling.
*/

func writeSnapshotTestdata(t *testing.T, name string, payload []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatal(err)
	}
}

func readSnapshotTestdata(t *testing.T, name string) []byte {
	t.Helper()
	payload, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func readWeightedSnapshotGolden(t *testing.T) []byte {
	t.Helper()
	return readSnapshotTestdata(t, "weighted-cpfsaus1-v2.golden")
}

func weightedMetadataFromLocal(header localSnapshotHeader) weightedSnapshotMetadata {
	return weightedSnapshotMetadata{
		NodeID: header.NodeID, PeerNodeID: header.PeerNodeID, Role: header.Authority.Role,
		Consensus: header.Consensus, Generation: header.RaftGeneration,
		LastIncludedIndex: header.LastIncludedIndex, LastIncludedTerm: header.LastIncludedTerm,
		Commit: header.RaftCommit, Applied: header.RaftApplied,
	}
}

func captureWeightedSnapshotFixture(t *testing.T, ctx context.Context) []byte {
	t.Helper()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-2")
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)
	snapshot, err := node.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.Payload
}

func TestWeightedSnapshotGoldenBytesAndRoundTrip(t *testing.T) {
	payload := readWeightedSnapshotGolden(t)
	if got, want := AuthoritySnapshotImageSHA256(payload), "e252ee5bf6c5e04a1b369d6472f6c4ee13ff37392e7c0f3d52374a526d087cc4"; got != want {
		t.Fatalf("weighted golden SHA-256=%s want=%s", got, want)
	}
	if bytes.Contains(payload, []byte(snapshotImageMagic)) {
		t.Fatal("CPFSAUS1 unexpectedly embeds a CPFSAIM1 envelope")
	}
	header, image, err := decodeLocalSnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotVersion || header.RaftGeneration != 1 || header.LastIncludedIndex != 4 ||
		header.LastIncludedTerm != 1 || header.RaftCommit != 4 || header.RaftApplied != 4 ||
		header.Authority.Last != 3 || header.Authority.Committed != 3 || header.Authority.Applied != 3 ||
		header.Authority.DomainApplied["alpha"] != 3 || header.Authority.DomainApplied["beta"] != 2 ||
		len(header.Domains) != 2 || len(image.Journal) != 3 {
		t.Fatalf("unexpected weighted golden header=%+v image=%+v", header, image)
	}
	for _, domain := range image.Domains {
		if domain.Applied != header.Authority.DomainApplied[domain.Domain] {
			t.Fatalf("weighted golden domain %q applied=%d header watermark=%d",
				domain.Domain, domain.Applied, header.Authority.DomainApplied[domain.Domain])
		}
	}
	reencoded, err := encodeWeightedLocalSnapshot(image, weightedMetadataFromLocal(header))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reencoded, payload) {
		t.Fatal("weighted golden decode/re-encode changed bytes")
	}
	if _, err := DecodeAuthoritySnapshotImage(payload); err == nil {
		t.Fatal("neutral decoder accepted CPFSAUS1 weighted bytes")
	}
}

func TestGenerateNeutralSnapshotGolden(t *testing.T) {
	if os.Getenv("UPDATE_CPFSAIM1_GOLDEN") == "" {
		t.Skip("set UPDATE_CPFSAIM1_GOLDEN=1 to regenerate the neutral snapshot golden")
	}
	_, image, err := decodeLocalSnapshotImage(readWeightedSnapshotGolden(t))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotTestdata(t, "neutral-cpfsaim1-v1.golden", payload)
}

func TestNeutralSnapshotGoldenRoundTripAndDigest(t *testing.T) {
	payload := readSnapshotTestdata(t, "neutral-cpfsaim1-v1.golden")
	digest := AuthoritySnapshotImageSHA256(payload)
	if digest != expectedNeutralSnapshotGoldenSHA256 {
		t.Fatalf("neutral golden SHA-256=%s want=%s", digest, expectedNeutralSnapshotGoldenSHA256)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if image.SourceNodeID != "meta" || image.ClusterID != "authority-snapshot" ||
		image.Applied != 3 || image.HeadHash != image.Journal[2].Hash ||
		image.DomainApplied["alpha"] != 3 || image.DomainApplied["beta"] != 2 ||
		len(image.Domains) != 2 || image.Domains[0].Domain != "alpha" || image.Domains[1].Domain != "beta" {
		t.Fatalf("unexpected neutral golden image=%+v", image)
	}
	for _, domain := range image.Domains {
		if domain.Applied != image.DomainApplied[domain.Domain] {
			t.Fatalf("neutral golden domain %q applied=%d header watermark=%d",
				domain.Domain, domain.Applied, image.DomainApplied[domain.Domain])
		}
	}
	reencoded, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reencoded, payload) {
		t.Fatal("neutral golden decode/re-encode changed bytes")
	}
	verified, err := VerifyAuthoritySnapshotImageSHA256(payload, digest)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(verified, image) {
		t.Fatal("digest verification changed the decoded neutral image")
	}
	if _, err = VerifyAuthoritySnapshotImageSHA256(payload, strings.Repeat("0", 64)); !errors.Is(err, ErrSnapshotImageDigestMismatch) {
		t.Fatalf("wrong neutral digest error=%v", err)
	}
	if _, err = VerifyAuthoritySnapshotImageSHA256(payload, strings.ToUpper(digest)); !errors.Is(err, ErrSnapshotImageDigestMismatch) {
		t.Fatalf("noncanonical neutral digest error=%v", err)
	}
	if _, _, _, err = decodeLocalSnapshot(payload); err == nil {
		t.Fatal("CPFSAUS1 decoder accepted standalone CPFSAIM1 bytes")
	}
}

func TestRealWeightedCaptureMatchesFrozenGolden(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := captureWeightedSnapshotFixture(t, ctx)
	golden := readWeightedSnapshotGolden(t)
	if !bytes.Equal(payload, golden) {
		t.Fatalf("weighted capture changed bytes: capture=%s golden=%s",
			AuthoritySnapshotImageSHA256(payload), AuthoritySnapshotImageSHA256(golden))
	}
	header, image, err := decodeLocalSnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := encodeWeightedLocalSnapshot(image, weightedMetadataFromLocal(header))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reencoded, payload) {
		t.Fatal("real weighted capture decode/re-encode changed bytes")
	}
}
