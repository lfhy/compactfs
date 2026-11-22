package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

type snapshotInstallFixture struct {
	top       *topology
	source    string
	image     []byte
	expect    SnapshotExpectation
	key       string
	payload   []byte
	namespace string
	records   int
}

func newSnapshotInstallFixture(t *testing.T) snapshotInstallFixture {
	t.Helper()
	ctx := context.Background()
	top := newTopology(t, 3)
	source := filepath.Join(t.TempDir(), "source.db")
	index := top.Open(t, source)
	const identity = "clusterstore/v1:snapshot-install-test"
	namespace := "tenant-a"
	view, err := index.Scope(namespace)
	if err != nil {
		t.Fatal(err)
	}
	var key string
	var payload []byte
	const records = 32
	for i := 0; i < records; i++ {
		body := []byte(fmt.Sprintf("placement snapshot installation payload %02d", i))
		objectKey, err := chunk.Key(chunk.Hash(body))
		if err != nil {
			t.Fatal(err)
		}
		if err = view.Put(ctx, objectKey, bytes.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			key, payload = objectKey, body
		}
	}
	mutation, err := json.Marshal(indexMutation{Version: 1, Init: true, Identity: identity})
	if err != nil {
		t.Fatal(err)
	}
	if err = index.Apply(ctx, 23, mutation); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err = index.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	if seq, err := index.AppliedSequence(ctx); err != nil || seq != 23 {
		t.Fatalf("source sequence=%d err=%v", seq, err)
	}
	if got := index.StorageIdentity(); got != identity {
		t.Fatalf("source identity=%q", got)
	}
	if err = index.Close(); err != nil {
		t.Fatal(err)
	}
	return snapshotInstallFixture{
		top: top, source: source, image: image.Bytes(),
		expect: SnapshotExpectation{AppliedSequence: 23, StorageIdentity: identity},
		key:    key, payload: payload, namespace: namespace, records: records,
	}
}

func installSnapshotLimits(image []byte) SnapshotLimits {
	return SnapshotLimits{MaxBytes: int64(len(image)), MaxRecords: 64, MaxObjectBytes: 1 << 20}
}

func snapshotLogicalFingerprintFile(t *testing.T, path string, limits SnapshotLimits) string {
	t.Helper()
	_, fingerprint, err := inspectSnapshotWithFingerprint(context.Background(), path, limits, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	return fingerprint
}

func snapshotLogicalFingerprintImage(t *testing.T, image []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "image.db")
	if err := os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	return snapshotLogicalFingerprintFile(t, path, participantLimits())
}

func assertNoSnapshotStaging(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".placement-install-") {
			t.Fatalf("private staging file %q was left behind", entry.Name())
		}
	}
}

func TestInstallSnapshotFreshTargetAndReopen(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	destination := filepath.Join(parent, "placement.db")
	digest := sha256.Sum256(fixture.image)
	expect := fixture.expect
	expect.Bytes = int64(len(fixture.image))
	expect.SHA256 = hex.EncodeToString(digest[:])
	info, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, expect, installSnapshotLimits(fixture.image))
	if err != nil {
		t.Fatal(err)
	}
	if info.Bytes != int64(len(fixture.image)) || info.Records != fixture.records || info.AppliedSequence != fixture.expect.AppliedSequence ||
		info.StorageIdentity != fixture.expect.StorageIdentity || info.SourceStorageIdentity != fixture.expect.StorageIdentity ||
		info.SHA256 != expect.SHA256 || !info.Published || !info.Durable {
		t.Fatalf("install info=%+v", info)
	}
	if stored := snapshotFileDigest(t, destination); stored != expect.SHA256 {
		t.Fatalf("same-identity install changed bytes: stored=%s source=%s", stored, expect.SHA256)
	}
	assertNoSnapshotStaging(t, parent)
	stat, err := os.Stat(destination)
	if err != nil {
		t.Fatal(err)
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm() != 0600 {
		t.Fatalf("installed mode=%v", stat.Mode())
	}
	if checked, err := CheckSnapshot(ctx, destination, installSnapshotLimits(fixture.image)); err != nil || checked.AppliedSequence != 23 || checked.StorageIdentity != fixture.expect.StorageIdentity {
		t.Fatalf("check installed=%+v err=%v", checked, err)
	}
	restored := fixture.top.Open(t, destination)
	defer restored.Close()
	if seq, err := restored.AppliedSequence(ctx); err != nil || seq != fixture.expect.AppliedSequence {
		t.Fatalf("installed sequence=%d err=%v", seq, err)
	}
	if got := restored.StorageIdentity(); got != fixture.expect.StorageIdentity {
		t.Fatalf("installed identity=%q", got)
	}
	if err = restored.WalkRecords(ctx, func(string, Record) error { return nil }); err != nil {
		t.Fatalf("installed records do not validate: %v", err)
	}
	view, err := restored.Scope(fixture.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("installed image cannot read its scoped object")
	}
}

func TestInstallSnapshotRebasesStorageIdentityAcrossPaths(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	sourceIdentity := fixture.expect.StorageIdentity
	sourceDigest := sha256.Sum256(fixture.image)
	sourceDigestText := hex.EncodeToString(sourceDigest[:])
	limits := participantLimits()

	installations := make([]struct {
		path     string
		identity string
	}, 2)
	for i := range installations {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("meta-%d", i), "placement.db")
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		identity := "clusterstore/v1:" + path
		expected := SnapshotExpectation{
			AppliedSequence:       fixture.expect.AppliedSequence,
			StorageIdentity:       identity,
			SourceStorageIdentity: sourceIdentity,
			Bytes:                 int64(len(fixture.image)),
			SHA256:                sourceDigestText,
		}
		info, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), path, expected, limits)
		if err != nil {
			t.Fatalf("install at %s: %v", path, err)
		}
		installedDigest := snapshotFileDigest(t, path)
		installedStat, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatal(statErr)
		}
		if info.StorageIdentity != identity || info.SourceStorageIdentity != sourceIdentity ||
			info.AppliedSequence != fixture.expect.AppliedSequence || info.Records != fixture.records ||
			info.Bytes != installedStat.Size() || info.SHA256 != installedDigest ||
			!info.Published || !info.Durable {
			t.Fatalf("install at %s info=%+v stored digest=%s", path, info, installedDigest)
		}
		if installedDigest == sourceDigestText {
			t.Fatalf("identity rebase at %s did not change the physical image", path)
		}
		checked, err := CheckSnapshot(ctx, path, limits)
		if err != nil || checked.StorageIdentity != identity || checked.AppliedSequence != fixture.expect.AppliedSequence || checked.Records != fixture.records {
			t.Fatalf("check at %s info=%+v err=%v", path, checked, err)
		}
		installed := fixture.top.Open(t, path)
		if got := installed.StorageIdentity(); got != identity {
			_ = installed.Close()
			t.Fatalf("opened identity=%q want %q", got, identity)
		}
		if err := installed.WalkRecords(ctx, func(string, Record) error { return nil }); err != nil {
			_ = installed.Close()
			t.Fatalf("installed records at %s: %v", path, err)
		}
		view, err := installed.Scope(fixture.namespace)
		if err != nil {
			_ = installed.Close()
			t.Fatal(err)
		}
		if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
			_ = installed.Close()
			t.Fatal("rebased image cannot read its scoped object")
		}
		if err := installed.Close(); err != nil {
			t.Fatal(err)
		}
		if afterOpen := snapshotFileDigest(t, path); afterOpen != installedDigest {
			t.Fatalf("opening rebased store changed its canonical bytes: %s != %s", afterOpen, installedDigest)
		}
		installations[i].path, installations[i].identity = path, identity
	}

	sourceFingerprint := snapshotLogicalFingerprintImage(t, fixture.image)
	firstFingerprint := snapshotLogicalFingerprintFile(t, installations[0].path, limits)
	secondFingerprint := snapshotLogicalFingerprintFile(t, installations[1].path, limits)
	if firstFingerprint != sourceFingerprint || secondFingerprint != sourceFingerprint {
		t.Fatalf("logical fingerprints differ after identity rebase: source=%s first=%s second=%s", sourceFingerprint, firstFingerprint, secondFingerprint)
	}
	if installations[0].identity == installations[1].identity {
		t.Fatal("test did not use distinct local identities")
	}
}

func TestVerifySnapshotRebaseRequiresIndependentSourceAndLocalEvidence(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	limits := participantLimits()
	sourceIdentity := fixture.expect.StorageIdentity
	sourceDigest := sha256.Sum256(fixture.image)
	sourceSHA := hex.EncodeToString(sourceDigest[:])
	parent := t.TempDir()
	destination := filepath.Join(parent, "meta-destination", "placement.db")
	if err := os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		t.Fatal(err)
	}
	localIdentity := "clusterstore/v1:" + destination
	expect := SnapshotExpectation{
		AppliedSequence:       fixture.expect.AppliedSequence,
		StorageIdentity:       localIdentity,
		SourceStorageIdentity: sourceIdentity,
		Bytes:                 int64(len(fixture.image)),
		SHA256:                sourceSHA,
	}
	installed, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, expect, limits)
	if err != nil {
		t.Fatal(err)
	}
	candidateSHA := snapshotFileDigest(t, destination)
	if installed.SHA256 != candidateSHA || candidateSHA == sourceSHA {
		t.Fatalf("installed candidate digest=%s source=%s", installed.SHA256, sourceSHA)
	}
	before := candidateSHA
	info, err := VerifySnapshotRebase(ctx, fixture.image, destination, expect, limits)
	if err != nil {
		t.Fatal(err)
	}
	candidateStat, err := os.Stat(destination)
	if err != nil {
		t.Fatal(err)
	}
	if info.Bytes != candidateStat.Size() || info.SHA256 != candidateSHA || info.Records != fixture.records ||
		info.AppliedSequence != fixture.expect.AppliedSequence || info.StorageIdentity != localIdentity ||
		info.SourceStorageIdentity != sourceIdentity {
		t.Fatalf("verified rebase info=%+v candidate digest=%s", info, candidateSHA)
	}
	if after := snapshotFileDigest(t, destination); after != before {
		t.Fatalf("verification mutated the candidate: %s != %s", after, before)
	}
	if checked, err := CheckSnapshot(ctx, destination, limits); err != nil || checked.StorageIdentity != localIdentity ||
		checked.AppliedSequence != fixture.expect.AppliedSequence || checked.Records != fixture.records {
		t.Fatalf("candidate after verification=%+v err=%v", checked, err)
	}

	candidateImage, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	tamperedCandidate := filepath.Join(parent, "tampered-candidate.db")
	tamperedImage := canonicalMutatedSnapshot(t, candidateImage, func(tx *bolt.Tx) error {
		bucket := tx.Bucket(objectsBucket)
		key, value := bucket.Cursor().First()
		var record Record
		if err := json.Unmarshal(value, &record); err != nil {
			return err
		}
		record.ModTime = record.ModTime.Add(time.Second)
		encoded, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return bucket.Put(key, encoded)
	})
	if err := os.WriteFile(tamperedCandidate, tamperedImage, 0600); err != nil {
		t.Fatal(err)
	}
	wrongSourceIdentity := expect
	wrongSourceIdentity.SourceStorageIdentity = "clusterstore/v1:untrusted-source"
	wrongLocalIdentity := expect
	wrongLocalIdentity.StorageIdentity = "clusterstore/v1:untrusted-local"
	wrongHash := expect
	wrongHash.SHA256 = "0" + sourceSHA[1:]
	if wrongHash.SHA256 == sourceSHA {
		wrongHash.SHA256 = "1" + sourceSHA[1:]
	}
	wrongSize := expect
	wrongSize.Bytes++
	cases := map[string]struct {
		source    []byte
		candidate string
		expect    SnapshotExpectation
	}{
		"source identity": {fixture.image, destination, wrongSourceIdentity},
		"source hash":     {fixture.image, destination, wrongHash},
		"source size":     {fixture.image, destination, wrongSize},
		"local identity":  {fixture.image, destination, wrongLocalIdentity},
		"logical content": {fixture.image, tamperedCandidate, expect},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := VerifySnapshotRebase(ctx, test.source, test.candidate, test.expect, limits); err == nil {
				t.Fatal("untrusted rebase evidence was accepted")
			}
			if after := snapshotFileDigest(t, destination); after != before {
				t.Fatalf("failed verification mutated the candidate: %s != %s", after, before)
			}
		})
	}
}

func TestInstallSnapshotRejectsWrongSourceIdentityBeforeRebase(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	destination := filepath.Join(parent, "placement.db")
	localIdentity := "clusterstore/v1:" + destination
	expected := SnapshotExpectation{
		AppliedSequence:       fixture.expect.AppliedSequence,
		StorageIdentity:       localIdentity,
		SourceStorageIdentity: "clusterstore/v1:not-the-source-image",
	}
	_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, expected, participantLimits())
	if err == nil || !strings.Contains(err.Error(), "source storage identity") {
		t.Fatalf("wrong source identity: %v", err)
	}
	if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("wrong source identity published a destination: %v", statErr)
	}
	assertNoSnapshotStaging(t, parent)
}

func TestSnapshotLogicalFingerprintIgnoresOnlyStorageIdentity(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	limits := participantLimits()
	rebased := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		return tx.Bucket(formatBucket).Put([]byte("storage-identity"), []byte("clusterstore/v1:other-path"))
	})
	rebasedPath := filepath.Join(t.TempDir(), "rebased.db")
	if err := os.WriteFile(rebasedPath, rebased, 0600); err != nil {
		t.Fatal(err)
	}
	sourceFingerprint := snapshotLogicalFingerprintImage(t, fixture.image)
	if got := snapshotLogicalFingerprintFile(t, rebasedPath, limits); got != sourceFingerprint {
		t.Fatalf("identity-only change altered logical fingerprint: %s != %s", got, sourceFingerprint)
	}

	for name, mutate := range map[string]func(*bolt.Tx) error{
		"record": func(tx *bolt.Tx) error {
			bucket := tx.Bucket(objectsBucket)
			key, value := bucket.Cursor().First()
			var record Record
			if err := json.Unmarshal(value, &record); err != nil {
				return err
			}
			record.ModTime = record.ModTime.Add(time.Second)
			encoded, err := json.Marshal(record)
			if err != nil {
				return err
			}
			return bucket.Put(key, encoded)
		},
		"volume": func(tx *bolt.Tx) error {
			bucket := tx.Bucket(volumesBucket)
			key, value := bucket.Cursor().First()
			var volume DataVolume
			if err := json.Unmarshal(value, &volume); err != nil {
				return err
			}
			volume.Epoch++
			encoded, err := json.Marshal(volume)
			if err != nil {
				return err
			}
			return bucket.Put(key, encoded)
		},
		"watermark": func(tx *bolt.Tx) error {
			var marker [8]byte
			binary.BigEndian.PutUint64(marker[:], fixture.expect.AppliedSequence+1)
			return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), marker[:])
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "changed.db")
			if err := os.WriteFile(path, canonicalMutatedSnapshot(t, fixture.image, mutate), 0600); err != nil {
				t.Fatal(err)
			}
			if got := snapshotLogicalFingerprintFile(t, path, limits); got == sourceFingerprint {
				t.Fatalf("%s change was omitted from logical fingerprint", name)
			}
		})
	}

	tampered := append([]byte(nil), fixture.image[:len(fixture.image)-1]...)
	destination := filepath.Join(t.TempDir(), "tampered.db")
	expected := SnapshotExpectation{
		AppliedSequence:       fixture.expect.AppliedSequence,
		StorageIdentity:       "clusterstore/v1:" + destination,
		SourceStorageIdentity: fixture.expect.StorageIdentity,
	}
	if _, err := InstallSnapshot(ctx, bytes.NewReader(tampered), destination, expected, limits); err == nil {
		t.Fatal("corrupt cross-identity payload was installed")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt cross-identity payload published: %v", err)
	}
}

func TestInstallSnapshotRejectsExistingDestinationAndLeavesItUntouched(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	active := fixture.top.Open(t, fixture.source)
	defer active.Close()
	_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), fixture.source, fixture.expect, installSnapshotLimits(fixture.image))
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing destination: %v", err)
	}
	if seq, err := active.AppliedSequence(ctx); err != nil || seq != fixture.expect.AppliedSequence {
		t.Fatalf("active sequence changed: %d %v", seq, err)
	}
	view, _ := active.Scope(fixture.namespace)
	if got := readObject(t, view, fixture.key); !bytes.Equal(got, fixture.payload) {
		t.Fatal("existing database content changed")
	}
	assertNoSnapshotStaging(t, filepath.Dir(fixture.source))
}

func TestInstallSnapshotPathContract(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	t.Run("missing parent", func(t *testing.T) {
		destination := filepath.Join(parent, "missing", "placement.db")
		_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, fixture.expect, installSnapshotLimits(fixture.image))
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing parent: %v", err)
		}
		if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("missing parent created a destination: %v", statErr)
		}
	})
	t.Run("parent is a file", func(t *testing.T) {
		blocker := filepath.Join(parent, "not-a-directory")
		if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), filepath.Join(blocker, "placement.db"), fixture.expect, installSnapshotLimits(fixture.image))
		if err == nil {
			t.Fatal("file parent accepted")
		}
	})
	t.Run("parent symlink", func(t *testing.T) {
		real := filepath.Join(parent, "real")
		if err := os.Mkdir(real, 0700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(parent, "linked")
		if err := os.Symlink(real, link); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), filepath.Join(link, "placement.db"), fixture.expect, installSnapshotLimits(fixture.image))
		if err == nil {
			t.Fatal("symlink parent accepted")
		}
	})
}

func canonicalMutatedSnapshot(t *testing.T, image []byte, mutate func(*bolt.Tx) error) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mutated.db")
	if err := os.WriteFile(path, image, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Update(mutate); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	var result bytes.Buffer
	if err = db.View(func(tx *bolt.Tx) error {
		written, err := tx.WriteTo(&result)
		if err == nil && written != tx.Size() {
			err = errors.New("incomplete mutated snapshot")
		}
		return err
	}); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	return result.Bytes()
}

func TestInstallSnapshotRejectsCorruptImages(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	checksum := append([]byte(nil), fixture.image...)
	checksum[72] ^= 0xff
	badPage := append([]byte(nil), fixture.image...)
	pageSize := uint64(binary.NativeEndian.Uint32(badPage[24:28]))
	root := binary.NativeEndian.Uint64(badPage[32:40])
	binary.NativeEndian.PutUint16(badPage[root*pageSize+8:root*pageSize+10], 0xff)
	truncatedPage := append([]byte(nil), fixture.image[:int(pageSize)*3]...)
	record := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		key, _ := tx.Bucket(objectsBucket).Cursor().First()
		return tx.Bucket(objectsBucket).Put(key, []byte("{"))
	})
	accounting := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		bucket := tx.Bucket(volumesBucket)
		key, value := bucket.Cursor().First()
		var volume DataVolume
		if err := json.Unmarshal(value, &volume); err != nil {
			return err
		}
		volume.Objects++
		encoded, err := json.Marshal(volume)
		if err != nil {
			return err
		}
		return bucket.Put(key, encoded)
	})
	marker := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), []byte{1, 2, 3})
	})
	emptyMarker := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		return tx.Bucket(formatBucket).Put([]byte("authority-sequence"), nil)
	})
	missingIdentity := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		return tx.Bucket(formatBucket).Delete([]byte("storage-identity"))
	})
	unknownSchema := canonicalMutatedSnapshot(t, fixture.image, func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("unexpected-v1"))
		return err
	})
	cases := map[string][]byte{
		"truncated":        fixture.image[:len(fixture.image)-1],
		"truncated page":   truncatedPage,
		"trailing":         append(append([]byte(nil), fixture.image...), 0),
		"meta checksum":    checksum,
		"bad page":         badPage,
		"bad record":       record,
		"bad accounting":   accounting,
		"bad marker":       marker,
		"empty marker":     emptyMarker,
		"missing identity": missingIdentity,
		"unknown schema":   unknownSchema,
	}
	for name, image := range cases {
		t.Run(name, func(t *testing.T) {
			destination := filepath.Join(parent, strings.ReplaceAll(name, " ", "-")+".db")
			limits := installSnapshotLimits(image)
			limits.MaxBytes++
			_, err := InstallSnapshot(ctx, bytes.NewReader(image), destination, fixture.expect, limits)
			if err == nil {
				t.Fatal("corrupt image was installed")
			}
			if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("corrupt image published: %v", statErr)
			}
			assertNoSnapshotStaging(t, parent)
		})
	}
}

func TestInstallSnapshotRejectsMarkerAndIdentityMismatch(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	for name, expect := range map[string]SnapshotExpectation{
		"sequence": {AppliedSequence: fixture.expect.AppliedSequence + 1, StorageIdentity: fixture.expect.StorageIdentity},
		"identity": {AppliedSequence: fixture.expect.AppliedSequence, StorageIdentity: "clusterstore/v1:another-identity"},
	} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			destination := filepath.Join(parent, "placement.db")
			_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, expect, installSnapshotLimits(fixture.image))
			if err == nil {
				t.Fatal("mismatched expectation was installed")
			}
			if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("mismatched image published: %v", statErr)
			}
			assertNoSnapshotStaging(t, parent)
		})
	}
}

type failingSnapshotReader struct {
	data []byte
	err  error
}

func (r *failingSnapshotReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

type cancelingSnapshotReader struct {
	data   []byte
	cancel context.CancelFunc
}

func (r *cancelingSnapshotReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	r.cancel()
	return n, nil
}

func TestInstallSnapshotReaderFailureAndCancellationCleanStaging(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	sourceFailure := errors.New("source read failed")
	parent := t.TempDir()
	failing := &failingSnapshotReader{data: append([]byte(nil), fixture.image[:4096]...), err: sourceFailure}
	_, err := InstallSnapshot(context.Background(), failing, filepath.Join(parent, "failed.db"), fixture.expect, installSnapshotLimits(fixture.image))
	if !errors.Is(err, sourceFailure) {
		t.Fatalf("source failure: %v", err)
	}
	assertNoSnapshotStaging(t, parent)
	ctx, cancel := context.WithCancel(context.Background())
	reader := &cancelingSnapshotReader{data: append([]byte(nil), fixture.image...), cancel: cancel}
	_, err = InstallSnapshot(ctx, reader, filepath.Join(parent, "canceled.db"), fixture.expect, installSnapshotLimits(fixture.image))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(parent, "canceled.db")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("canceled install published: %v", statErr)
	}
	assertNoSnapshotStaging(t, parent)
}

func TestInstallSnapshotConcurrentNoReplace(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	destination := filepath.Join(parent, "placement.db")
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, fixture.expect, installSnapshotLimits(fixture.image))
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		switch {
		case err == nil:
			success++
		case errors.Is(err, os.ErrExist):
		default:
			t.Fatalf("concurrent install: %v", err)
		}
	}
	if success != 1 {
		t.Fatalf("successful concurrent installs=%d", success)
	}
	assertNoSnapshotStaging(t, parent)
	info, err := CheckSnapshot(ctx, destination, installSnapshotLimits(fixture.image))
	if err != nil || info.AppliedSequence != fixture.expect.AppliedSequence || info.StorageIdentity != fixture.expect.StorageIdentity {
		t.Fatalf("published image=%+v err=%v", info, err)
	}
}

func TestInstallSnapshotZeroMarkerRequiresAbsentOrExact(t *testing.T) {
	ctx := context.Background()
	top := newTopology(t, 3)
	source := filepath.Join(t.TempDir(), "zero.db")
	index := top.Open(t, source)
	identity := index.StorageIdentity()
	var image bytes.Buffer
	if err := index.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	destination := filepath.Join(parent, "zero-installed.db")
	info, err := InstallSnapshot(ctx, bytes.NewReader(image.Bytes()), destination, SnapshotExpectation{StorageIdentity: identity}, installSnapshotLimits(image.Bytes()))
	if err != nil || info.AppliedSequence != 0 {
		t.Fatalf("zero-marker install=%+v err=%v", info, err)
	}
	otherParent := t.TempDir()
	_, err = InstallSnapshot(ctx, bytes.NewReader(image.Bytes()), filepath.Join(otherParent, "wrong.db"), SnapshotExpectation{AppliedSequence: 1, StorageIdentity: identity}, installSnapshotLimits(image.Bytes()))
	if err == nil {
		t.Fatal("expected non-zero sequence accepted an absent marker")
	}
}

func TestInstallSnapshotSizeLimit(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	limits := installSnapshotLimits(fixture.image)
	limits.MaxBytes--
	_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), filepath.Join(parent, "too-large.db"), fixture.expect, limits)
	if err == nil || !strings.Contains(fmt.Sprint(err), "size limit") {
		t.Fatalf("size limit: %v", err)
	}
	assertNoSnapshotStaging(t, parent)
}

func TestInstallSnapshotRequiresExplicitLimits(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	parent := t.TempDir()
	for name, limits := range map[string]SnapshotLimits{
		"unset":           {},
		"missing records": {MaxBytes: int64(len(fixture.image)), MaxObjectBytes: 1 << 20},
	} {
		t.Run(name, func(t *testing.T) {
			destination := filepath.Join(parent, strings.ReplaceAll(name, " ", "-")+".db")
			if _, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, fixture.expect, limits); err == nil {
				t.Fatal("implicit snapshot limits were accepted")
			}
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid limits published a target: %v", err)
			}
		})
	}
	assertNoSnapshotStaging(t, parent)
}

func TestInstallSnapshotRejectsDigestMismatch(t *testing.T) {
	ctx := context.Background()
	fixture := newSnapshotInstallFixture(t)
	digest := sha256.Sum256(fixture.image)
	badDigest := hex.EncodeToString(digest[:])
	if badDigest[0] == '0' {
		badDigest = "1" + badDigest[1:]
	} else {
		badDigest = "0" + badDigest[1:]
	}
	for name, expect := range map[string]SnapshotExpectation{
		"size":         {AppliedSequence: fixture.expect.AppliedSequence, StorageIdentity: fixture.expect.StorageIdentity, Bytes: int64(len(fixture.image)) + 1, SHA256: hex.EncodeToString(digest[:])},
		"digest":       {AppliedSequence: fixture.expect.AppliedSequence, StorageIdentity: fixture.expect.StorageIdentity, Bytes: int64(len(fixture.image)), SHA256: badDigest},
		"missing size": {AppliedSequence: fixture.expect.AppliedSequence, StorageIdentity: fixture.expect.StorageIdentity, SHA256: hex.EncodeToString(digest[:])},
	} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			destination := filepath.Join(parent, "placement.db")
			_, err := InstallSnapshot(ctx, bytes.NewReader(fixture.image), destination, expect, installSnapshotLimits(fixture.image))
			if err == nil {
				t.Fatal("mismatched stream expectation was installed")
			}
			if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("mismatched stream published: %v", statErr)
			}
			assertNoSnapshotStaging(t, parent)
		})
	}
}

func TestValidateSnapshotAcceptsSecondActiveMetaPage(t *testing.T) {
	fixture := newSnapshotInstallFixture(t)
	image := append([]byte(nil), fixture.image...)
	pageSize := int(binary.NativeEndian.Uint32(image[24:28]))
	if len(image) < 2*pageSize {
		t.Fatal("fixture lacks two meta pages")
	}
	metaSize := int(snapshotBoltPageHeaderSize + snapshotBoltMetaSize)
	first := append([]byte(nil), image[:metaSize]...)
	copy(image[:metaSize], image[pageSize:pageSize+metaSize])
	copy(image[pageSize:pageSize+metaSize], first)
	binary.NativeEndian.PutUint64(image[0:8], 0)
	binary.NativeEndian.PutUint64(image[pageSize:pageSize+8], 1)
	filename := filepath.Join(t.TempDir(), "second-meta.db")
	if err := os.WriteFile(filename, image, 0600); err != nil {
		t.Fatal(err)
	}
	if err := validateBoltSnapshot(context.Background(), filename); err != nil {
		t.Fatalf("valid second active meta page rejected: %v", err)
	}
}

func TestValidateSnapshotInlineBucketKeyOrder(t *testing.T) {
	page := func(keys ...string) []byte {
		const header = 16
		size := header + header*len(keys)
		for _, key := range keys {
			size += len(key)
		}
		buffer := make([]byte, size)
		binary.NativeEndian.PutUint16(buffer[8:10], snapshotBoltLeafPage)
		binary.NativeEndian.PutUint16(buffer[10:12], uint16(len(keys)))
		data := header + header*len(keys)
		for index, key := range keys {
			element := header + header*index
			binary.NativeEndian.PutUint32(buffer[element+4:element+8], uint32(data-element))
			binary.NativeEndian.PutUint32(buffer[element+8:element+12], uint32(len(key)))
			copy(buffer[data:data+len(key)], key)
			data += len(key)
		}
		return buffer
	}
	if err := validateSnapshotInlineBucket(context.Background(), page("a", "b"), 1024); err != nil {
		t.Fatalf("ordered inline bucket: %v", err)
	}
	for name, inline := range map[string][]byte{
		"duplicate":  page("a", "a"),
		"descending": page("b", "a"),
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateSnapshotInlineBucket(context.Background(), inline, 1024); err == nil {
				t.Fatal("unordered inline bucket accepted")
			}
		})
	}
}
