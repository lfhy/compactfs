package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

// The real Authority consumer validates its owned persisted journal. These
// tests exercise the registered native callback with caller-owned DTOs.
func TestAuthAuthoritySnapshotVerifyCompleteState(t *testing.T) {
	cfg := adminConfig(t)
	native := openSeedTestServer(t, cfg)
	if _, err := native.CreateNamespace(t.Context(), NamespacePolicy{Name: "verify-before", QuotaBytes: 4096}); err != nil {
		t.Fatal(err)
	}
	image := captureAuthTestCut(t, native)
	// Other domains may advance the global source beyond Auth's applied mark.
	replay := authority.NativeSnapshotReplay{Version: 1, SourceLast: image.Applied + 3}
	next := replay.SourceLast
	native.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		next += 2
		payload, err := prepare(ctx, next)
		if err != nil {
			return err
		}
		if err := native.Apply(ctx, next, payload); err != nil {
			return err
		}
		replay.Entries = append(replay.Entries, authority.Entry{Sequence: next, Domain: "auth", Decision: "commit", Payload: payload})
		replay.Applied = next
		return nil
	})
	if err := native.DisableKey(t.Context(), "client-ak"); err != nil {
		t.Fatal(err)
	}
	if _, err := native.CreateNamespace(t.Context(), NamespacePolicy{Name: "verify-after", QuotaBytes: 8192}); err != nil {
		t.Fatal(err)
	}
	// A native verifier cannot recurse through Authority Gate/committer. The
	// enclosing owner already supplies the real distributed apply barrier.
	native.gate = func(context.Context) error { panic("native verification entered Gate") }
	native.SetCommitter(func(context.Context, func(context.Context, uint64) ([]byte, error)) error {
		panic("native verification entered committer")
	})
	verify := native.SnapshotParticipant().Verify
	if verify == nil {
		t.Fatal("Auth participant has no online verification consumer")
	}
	scratchRoot := t.TempDir()
	t.Setenv("TMPDIR", scratchRoot)
	beforeRAM := native.snapshot.Load()
	beforeBytes, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	beforeTables, _, err := captureAuthStartupTables(t.Context(), native.db, replay.Applied)
	if err != nil {
		t.Fatal(err)
	}
	sourceBefore := bytes.Clone(image.Payload)
	entriesBefore := make([]authority.Entry, len(replay.Entries))
	for index, entry := range replay.Entries {
		entriesBefore[index] = entry
		entriesBefore[index].Payload = bytes.Clone(entry.Payload)
	}
	unchanged := func(t *testing.T) {
		t.Helper()
		afterBytes, err := os.ReadFile(cfg.StatePath)
		if err != nil || !bytes.Equal(beforeBytes, afterBytes) || native.snapshot.Load() != beforeRAM {
			t.Fatal("verification changed active native file bytes or published RAM", err)
		}
		after, _, err := captureAuthStartupTables(t.Context(), native.db, replay.Applied)
		if err != nil || !reflect.DeepEqual(beforeTables, after) {
			t.Fatal("verification rewrote original raw active records", err)
		}
		if !bytes.Equal(sourceBefore, image.Payload) || !reflect.DeepEqual(entriesBefore, replay.Entries) {
			t.Fatal("verification mutated the caller's source or journal entries")
		}
		remaining, err := os.ReadDir(scratchRoot)
		if err != nil || len(remaining) != 0 {
			t.Fatal("verification retained its private scratch database", remaining, err)
		}
	}
	if err := verify(t.Context(), image, replay); err != nil {
		t.Fatal(err)
	}
	unchanged(t)
	for _, name := range []string{"domain-version", "foreign-domain", "checksum", "domain-watermark"} {
		t.Run(name, func(t *testing.T) {
			candidate := image
			candidate.Payload = bytes.Clone(image.Payload)
			switch name {
			case "domain-version":
				candidate.Version++
			case "foreign-domain":
				candidate.Domain = "namespace"
			case "checksum":
				candidate.Payload[len(candidate.Payload)-1] ^= 1
			case "domain-watermark":
				candidate.Applied++
			}
			if err := verify(t.Context(), candidate, replay); err == nil {
				t.Fatal("accepted invalid source domain image")
			}
			unchanged(t)
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*authority.NativeSnapshotReplay)
	}{
		{"version", func(p *authority.NativeSnapshotReplay) { p.Version++ }},
		{"source-before-domain", func(p *authority.NativeSnapshotReplay) { p.SourceLast = image.Applied - 1 }},
		{"entry-at-source", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Sequence = p.SourceLast }},
		{"missing-tail", func(p *authority.NativeSnapshotReplay) { p.Entries = nil }},
		{"missing-last", func(p *authority.NativeSnapshotReplay) { p.Entries = p.Entries[:1] }},
		{"reversed-tail", func(p *authority.NativeSnapshotReplay) { p.Entries[0], p.Entries[1] = p.Entries[1], p.Entries[0] }},
		{"duplicate-sequence", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Sequence = p.Entries[0].Sequence }},
		{"foreign-domain", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Domain = "writerlease" }},
		{"abort", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Decision = "abort" }},
		{"future-entry", func(p *authority.NativeSnapshotReplay) { p.Entries[1].Sequence++ }},
		{"malformed-payload", func(p *authority.NativeSnapshotReplay) { p.Entries[0].Payload = []byte("broken Gob") }},
		{"mutation-version", func(p *authority.NativeSnapshotReplay) {
			var op mutation
			if err := decodeRecord(p.Entries[0].Payload, &op); err != nil {
				t.Fatal(err)
			}
			op.Version++
			var err error
			p.Entries[0].Payload, err = encodeRecord(op)
			if err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := replay
			candidate.Entries = append([]authority.Entry(nil), replay.Entries...)
			tc.change(&candidate)
			if err := verify(t.Context(), image, candidate); err == nil {
				t.Fatal("accepted invalid native verification replay")
			}
			unchanged(t)
		})
	}
	// Modify an earlier credential mutation. The final namespace mutation is
	// byte-identical, so both final applied sequence AND payload hash still
	// match. Only full-content verification can reject this alternative tail.
	changed := replay
	changed.Entries = append([]authority.Entry(nil), replay.Entries...)
	var op mutation
	if err := decodeRecord(changed.Entries[0].Payload, &op); err != nil || len(op.Credentials) != 1 {
		t.Fatal("fixture is not a credential mutation", err)
	}
	op.Credentials[0].Record.Secret = strings.Repeat("z", 32)
	changed.Entries[0].Payload, err = encodeRecord(op)
	if err != nil {
		t.Fatal(err)
	}
	const mismatch = "Auth startup native contents differ from snapshot and committed tail"
	if err := verify(t.Context(), image, changed); err == nil || err.Error() != mismatch {
		t.Fatalf("same-cut/same-final-hash credential divergence=%v", err)
	}
	unchanged(t)
	equalImage := captureAuthTestCut(t, native)
	zero := authority.NativeSnapshotReplay{Version: 1, SourceLast: replay.Applied + 2, Applied: replay.Applied}
	if err := verify(t.Context(), equalImage, zero); err != nil {
		t.Fatal("zero-tail full equality rejected", err)
	}
	// An unchanged domain mark is not permission to skip complete comparison.
	tables, err := decodeAuthAuthoritySnapshot(equalImage.Payload)
	if err != nil {
		t.Fatal(err)
	}
	for index := range tables[2] {
		if string(tables[2][index].key) == "client-ak" {
			var record credentialRecord
			if err := decodeRecord(tables[2][index].value, &record); err != nil {
				t.Fatal(err)
			}
			record.Secret = strings.Repeat("q", 32)
			tables[2][index].value, err = encodeRecord(record)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	candidate := equalImage
	candidate.Payload = encodeAuthTestTables(t, tables)
	if err := verify(t.Context(), candidate, zero); err == nil || err.Error() != mismatch {
		t.Fatalf("zero-tail same-watermark content divergence=%v", err)
	}
	unchanged(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := verify(canceled, image, replay); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled verification=%v", err)
	}
	unchanged(t)
	// A live native record can itself drift without advancing its applied mark.
	// The callback must reject it and preserve even those corrupted bytes/RAM.
	if err := native.db.Update(func(tx *bolt.Tx) error {
		var record credentialRecord
		bucket := tx.Bucket(credentialBucket)
		if err := decodeRecord(bucket.Get([]byte("client-ak")), &record); err != nil {
			return err
		}
		record.Secret = strings.Repeat("w", 32)
		return putRecord(bucket, []byte("client-ak"), record)
	}); err != nil {
		t.Fatal(err)
	}
	corruptedBytes, err := os.ReadFile(cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(t.Context(), image, replay); err == nil || err.Error() != mismatch {
		t.Fatalf("same-watermark active native content drift=%v", err)
	}
	afterBytes, err := os.ReadFile(cfg.StatePath)
	if err != nil || !bytes.Equal(corruptedBytes, afterBytes) || native.snapshot.Load() != beforeRAM {
		t.Fatal("failed verifier rewrote corrupted active state", err)
	}
	remaining, err := os.ReadDir(scratchRoot)
	if err != nil || len(remaining) != 0 {
		t.Fatal("failed verifier retained its private scratch database", remaining, err)
	}
}
