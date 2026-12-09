package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func rewriteReverseSource(t *testing.T, image []byte, consensus string, ready, active bool) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.db")
	if err := os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(stateBucket)
		var status Status
		if err := json.Unmarshal(bucket.Get(stateKey), &status); err != nil {
			return err
		}
		status.Consensus = consensus
		status.Ready = ready
		status.Active = active
		return putState(tx, status)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func injectReverseDeletionFence(t *testing.T, image []byte) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.db")
	if err := os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	fence := DeletionFence{
		Format: deletionFenceFormat, Version: deletionFenceVersion, Epoch: 1,
		ID: "0123456789abcdef", OwnerActivation: 1, MinAge: 0, Started: time.Now().UTC(),
	}
	raw, err := json.Marshal(fence)
	if err == nil {
		err = db.Update(func(tx *bolt.Tx) error {
			bucket, createErr := tx.CreateBucketIfNotExists(deletionFenceBucket)
			if createErr != nil {
				return createErr
			}
			return bucket.Put(deletionFenceCurrentKey, raw)
		})
	}
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestHashiCorpReverseGenesisRebuildsCutFromStableTargetJournal(t *testing.T) {
	image, expected := genesisJournal(t, false)
	source := rewriteReverseSource(t, image, string(EngineHashiCorpRaft), false, false)
	cut, err := InspectHashiCorpReverseCut(bytes.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	if cut.SourceEngine != EngineHashiCorpRaft || cut.Last != 7 || cut.Committed != 7 || cut.Applied != 7 ||
		cut.EntryCount != 7 || cut.HeadHash == "" || cut.DomainApplied["namespace"] != 7 {
		t.Fatalf("unexpected reverse cut: %+v", cut)
	}
	if !bytes.Equal(source, rewriteReverseSource(t, image, string(EngineHashiCorpRaft), false, false)) {
		t.Fatal("inspect mutated the source export")
	}

	root := t.TempDir()
	destination := filepath.Join(root, "reverse-authority")
	manifest, err := PrepareHashiCorpWeightedGenesis(bytes.NewReader(source), destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpReverseManifest(filepath.Join(destination, hashicorpReverseManifest), manifest); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{filename, authorityEngineFile, hashicorpReverseManifest, "raft"} {
		if _, err := os.Lstat(filepath.Join(destination, name)); err != nil {
			t.Fatalf("reverse artifact %s: %v", name, err)
		}
	}
	if _, err := PrepareHashiCorpWeightedGenesis(bytes.NewReader(source), destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group",
	}); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("repeated prepare err=%v, want reverse migration rejection", err)
	}

	a, err := Open(Config{
		Directory: destination, ClusterID: "application", NodeID: "reverse-a", PeerNodeID: "raft:reverse-a",
		Epoch: 9, Incarnation: "reverse-generation", Role: Follower, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var applied []uint64
	var payloads = make(map[uint64][]byte)
	var marker atomic.Uint64
	if err := a.Register("namespace", func(_ context.Context, sequence uint64, payload []byte) error {
		applied = append(applied, sequence)
		payloads[sequence] = append([]byte(nil), payload...)
		marker.Store(sequence)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return marker.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	raftConfig := raft.Config{Directory: filepath.Join(destination, "raft"), ClusterID: "reverse-group", NodeID: "reverse-a"}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for {
		if err := a.Check(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("reverse weighted authority did not activate: %+v", a.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reflect.DeepEqual(applied, []uint64{1, 2, 4, 5, 6, 7}) {
		t.Fatalf("reverse replay applied %v, want committed sequences", applied)
	}
	if a.Status().Applied != 7 || a.Status().DomainApplied["namespace"] != 7 {
		t.Fatalf("reverse replay cut=%+v, want applied 7", a.Status())
	}
	for _, entry := range expected {
		if entry.Decision == "abort" {
			if _, present := payloads[entry.Sequence]; present {
				t.Fatalf("aborted sequence %d was applied", entry.Sequence)
			}
			continue
		}
		if !bytes.Equal(payloads[entry.Sequence], entry.Payload) {
			t.Fatalf("reverse replay changed payload at sequence %d", entry.Sequence)
		}
	}
}

func TestHashiCorpReverseRejectsUnstableOrForeignCuts(t *testing.T) {
	stable, _ := genesisJournal(t, false)
	pending, _ := genesisJournal(t, true)
	tampered := append([]byte(nil), rewriteReverseSource(t, stable, string(EngineHashiCorpRaft), false, false)...)
	path := filepath.Join(t.TempDir(), "tampered.db")
	if err := os.WriteFile(path, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(stateBucket)
		var status Status
		if err := json.Unmarshal(bucket.Get(stateKey), &status); err != nil {
			return err
		}
		status.HeadHash = "tampered"
		return putState(tx, status)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	tampered, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stableHashicorp := rewriteReverseSource(t, stable, string(EngineHashiCorpRaft), false, false)
	for _, testcase := range []struct {
		name string
		body []byte
	}{
		{"weighted", rewriteReverseSource(t, stable, string(EngineWeightedRaft), false, false)},
		{"pending", rewriteReverseSource(t, pending, string(EngineHashiCorpRaft), false, false)},
		{"serving", rewriteReverseSource(t, stable, string(EngineHashiCorpRaft), true, true)},
		{"deletion-fence", injectReverseDeletionFence(t, stableHashicorp)},
		{"tampered", tampered},
	} {
		t.Run(testcase.name, func(t *testing.T) {
			if _, err := InspectHashiCorpReverseCut(bytes.NewReader(testcase.body)); !errors.Is(err, ErrReverseMigration) {
				t.Fatalf("inspect err=%v, want ErrReverseMigration", err)
			}
		})
	}
}

func TestHashiCorpReverseManifestDigestAndCutOrdering(t *testing.T) {
	image, _ := genesisJournal(t, false)
	source := rewriteReverseSource(t, image, string(EngineHashiCorpRaft), false, false)
	destination := filepath.Join(t.TempDir(), "reverse")
	manifest, err := PrepareHashiCorpWeightedGenesis(bytes.NewReader(source), destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group",
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(destination, hashicorpReverseManifest)
	if err := ValidateHashiCorpReverseManifest(path, manifest); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded HashiCorpReverseManifest
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	decoded.Cut.Last++
	decoded.Cut.Committed = decoded.Cut.Last
	decoded.Cut.Applied = decoded.Cut.Last
	if err := ValidateHashiCorpReverseManifest(path, decoded); err == nil {
		t.Fatal("tampered manifest accepted")
	}
	keys := make([]string, 0, len(manifest.Cut.DomainApplied))
	for domain := range manifest.Cut.DomainApplied {
		keys = append(keys, domain)
	}
	sort.Strings(keys)
	if !reflect.DeepEqual(keys, []string{"namespace"}) {
		t.Fatalf("reverse manifest domains=%v", keys)
	}
	v1 := manifest
	v1.FormatVersion = 1
	v1.Cut.FormatVersion = 1
	if err := sealHashiCorpReverseManifest(&v1); err != nil {
		t.Fatal(err)
	}
	v1Body, err := json.MarshalIndent(v1, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(v1Body, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpReverseManifest(path, v1); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("v1 reverse manifest err=%v, want ErrReverseMigration", err)
	}
}

func TestHashiCorpReversePreparedValidationAndQuarantineFailClosed(t *testing.T) {
	image, _ := genesisJournal(t, false)
	source := rewriteReverseSource(t, image, string(EngineHashiCorpRaft), false, false)
	root := t.TempDir()
	sourcePath := filepath.Join(root, "authority.db")
	if err := os.WriteFile(sourcePath, source, 0600); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "reverse-authority")
	members := []raft.Member{
		{ID: "reverse-c", Weight: 1, Priority: 10},
		{ID: "reverse-a", Weight: 2, Priority: 100},
		{ID: "reverse-b", Weight: 1, Priority: 20},
	}
	cut, err := InspectHashiCorpReverseCut(bytes.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	stage := destination + hashicorpReverseStagingTag + cut.JournalSHA256[:16]
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(stage, "operator-sentinel")
	if err := os.WriteFile(sentinel, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareHashiCorpWeightedGenesisFile(sourcePath, destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group", Members: members,
	}); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("staging collision err=%v, want ErrReverseMigration", err)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging collision published destination: %v", err)
	}
	if body, err := os.ReadFile(sentinel); err != nil || string(body) != "keep" {
		t.Fatalf("staging collision consumed sentinel: %q err=%v", body, err)
	}
	if err := os.RemoveAll(stage); err != nil {
		t.Fatal(err)
	}
	manifest, err := PrepareHashiCorpWeightedGenesisFile(sourcePath, destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group", Members: members,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := ValidatePreparedHashiCorpReverseGenesis(destination)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Digest != manifest.Digest {
		t.Fatalf("prepared manifest digest=%s want=%s", prepared.Digest, manifest.Digest)
	}
	if manifest.Destination.Members[1].ID != "reverse-b" || manifest.Destination.Members[2].ID != "reverse-c" || manifest.Destination.Members[0].ID != "reverse-a" ||
		manifest.Destination.Members[0].Weight != 2 || manifest.Destination.Members[0].Priority != 100 {
		t.Fatalf("reverse members were not normalized: %+v", manifest.Destination.Members)
	}
	if _, err := PrepareHashiCorpWeightedGenesisFile(sourcePath, destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group", Members: members,
	}); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("repeated file prepare err=%v, want ErrReverseMigration", err)
	}

	quarantine := filepath.Join(root, "reverse-quarantine")
	rolled, err := QuarantineHashiCorpReverseGenesis(destination, quarantine)
	if err != nil {
		t.Fatal(err)
	}
	if rolled.Digest != manifest.Digest {
		t.Fatalf("rolled manifest digest=%s want=%s", rolled.Digest, manifest.Digest)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after quarantine: %v", err)
	}
	validated, err := ValidateQuarantinedHashiCorpReverseGenesis(quarantine)
	if err != nil || validated.Digest != manifest.Digest {
		t.Fatalf("quarantine validation=%+v err=%v", validated, err)
	}
	if _, err := QuarantineHashiCorpReverseGenesis(destination, quarantine); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("repeated quarantine err=%v, want ErrReverseMigration", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, hashicorpReverseManifest)); err != nil {
		t.Fatalf("repeated quarantine changed artifact: %v", err)
	}
}

func TestHashiCorpReversePreparedValidationRejectsTampering(t *testing.T) {
	image, _ := genesisJournal(t, false)
	source := rewriteReverseSource(t, image, string(EngineHashiCorpRaft), false, false)
	root := t.TempDir()
	destination := filepath.Join(root, "reverse")
	if _, err := PrepareHashiCorpWeightedGenesis(bytes.NewReader(source), destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-generation",
		Epoch: 9, RaftClusterID: "reverse-group",
	}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(destination, filename)
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(stateBucket)
		var status Status
		if err := json.Unmarshal(bucket.Get(stateKey), &status); err != nil {
			return err
		}
		status.HeadHash = "tampered"
		return putState(tx, status)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ValidatePreparedHashiCorpReverseGenesis(destination); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("tampered destination validation err=%v, want ErrReverseMigration", err)
	}
	quarantine := filepath.Join(root, "quarantine")
	if _, err := QuarantineHashiCorpReverseGenesis(destination, quarantine); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("tampered destination quarantine err=%v, want ErrReverseMigration", err)
	}
	if _, err := os.Stat(filepath.Join(destination, hashicorpReverseManifest)); err != nil {
		t.Fatalf("failed quarantine removed destination: %v", err)
	}
	if _, err := os.Lstat(quarantine); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed quarantine created quarantine: %v", err)
	}

	manifestPath := filepath.Join(destination, hashicorpReverseManifest)
	body, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatal(err)
	}
	raw["unknown"] = true
	body, err = json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, append(body, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readHashiCorpReverseManifest(manifestPath); !errors.Is(err, ErrReverseMigration) {
		t.Fatalf("unknown manifest field err=%v, want ErrReverseMigration", err)
	}
}
