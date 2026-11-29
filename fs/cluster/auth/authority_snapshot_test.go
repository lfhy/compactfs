package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

func captureAuthTestCut(t *testing.T, s *Server) authority.SnapshotDomain {
	t.Helper()
	seq, err := s.AppliedSequence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cut := authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: "auth", Applied: seq}
	cut.Payload, err = s.SnapshotParticipant().Capture(context.Background(), cut)
	if err != nil {
		t.Fatal(err)
	}
	return cut
}

func encodeAuthTestTables(t *testing.T, tables authSnapshotTables) []byte {
	t.Helper()
	var out bytes.Buffer
	out.Write(authoritySnapshotMagic[:])
	for _, records := range tables {
		_ = binary.Write(&out, binary.BigEndian, uint32(len(records)))
		for _, record := range records {
			_ = binary.Write(&out, binary.BigEndian, uint32(len(record.key)))
			_ = binary.Write(&out, binary.BigEndian, uint32(len(record.value)))
			out.Write(record.key)
			out.Write(record.value)
		}
	}
	hash := sha256.Sum256(out.Bytes())
	out.Write(hash[:])
	return out.Bytes()
}

func TestAuthAuthoritySnapshotNonzeroHistoryAndExactReplay(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	source := openSeedTestServer(t, cfg)
	if _, err := source.CreateNamespace(ctx, NamespacePolicy{Name: "snapshot-team", QuotaBytes: 8192}); err != nil {
		t.Fatal(err)
	}
	if err := source.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	cut := captureAuthTestCut(t, source)
	if cut.Applied == 0 {
		t.Fatal("fixture has no native history")
	}
	fresh := cfg
	fresh.StatePath = filepath.Join(t.TempDir(), "fresh.db")
	target := openSeedTestServer(t, fresh)
	for i := 0; i < 2; i++ {
		if err := target.SnapshotParticipant().Restore(ctx, cut); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := source.ReplicationDigest(ctx)
	after, _ := target.ReplicationDigest(ctx)
	if before != after {
		t.Fatal("complete native state or original applied hash changed")
	}
	if _, err := target.Lookup("client-ak", ""); err == nil {
		t.Fatal("restored revoked key became usable")
	}
	if err := target.DisableKey(ctx, "old-ak"); err != nil {
		t.Fatal("restored store cannot continue its original sequence", err)
	}
	newer, _ := target.ReplicationDigest(ctx)
	previous := target.snapshot.Load()
	if err := target.SnapshotParticipant().Restore(ctx, cut); err != nil {
		t.Fatal("verified older prefix could not retain newer native state", err)
	}
	retained, _ := target.ReplicationDigest(ctx)
	if newer != retained || previous != target.snapshot.Load() {
		t.Fatal("older prefix changed newer native state")
	}
	if _, err := source.SnapshotParticipant().Capture(ctx, authority.SnapshotDomain{Version: cut.Version, Domain: "auth", Applied: cut.Applied + 1}); err == nil {
		t.Fatal("capture ignored the Authority domain watermark")
	}
}

func TestAuthAuthoritySnapshotFinalSizeIncludesEmptyTableHeaders(t *testing.T) {
	s := openSeedTestServer(t, adminConfig(t))
	cut := captureAuthTestCut(t, s)
	if err := s.db.View(func(tx *bolt.Tx) error {
		payload, err := encodeAuthSnapshotTx(context.Background(), tx, cut, len(cut.Payload))
		if err != nil || !bytes.Equal(payload, cut.Payload) {
			t.Fatal("exact byte limit rejected", err)
		}
		if _, err = encodeAuthSnapshotTx(context.Background(), tx, cut, len(cut.Payload)-1); err == nil {
			t.Fatal("trailing empty-table count escaped byte budget")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuthAuthoritySnapshotImmediatelyAfterFirstNamespace(t *testing.T) {
	s := openSeedTestServer(t, adminConfig(t))
	if err := s.DisableKey(context.Background(), "client-ak"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateNamespace(context.Background(), NamespacePolicy{Name: "first-team"}); err != nil {
		t.Fatal(err)
	}
	if err := s.db.View(func(tx *bolt.Tx) error {
		state, err := readSnapshot(tx)
		if err == nil {
			t.Logf("durable native sequence=%d namespace_count=%d MultiUser=%t", state.sequence, len(state.namespaces), state.header.MultiUser)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	_ = captureAuthTestCut(t, s)
}

func TestAuthAuthoritySnapshotFailuresLeaveNativeAndRAMUnchanged(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	cfg.Identity.MultiUser = true
	cfg.Identity.Namespaces = map[string]string{"": ""}
	source := openSeedTestServer(t, cfg)
	if err := source.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateNamespace(ctx, NamespacePolicy{Name: "validator-team"}); err != nil {
		t.Fatal(err)
	}
	cut := captureAuthTestCut(t, source)
	for _, name := range []string{"checksum", "version", "watermark", "generation", "signing-key", "multiuser-downgrade", "invalid-last-record", "incomplete-revocations", "revoked-credential-enabled", "cancel"} {
		t.Run(name, func(t *testing.T) {
			fresh := cfg
			fresh.StatePath = filepath.Join(t.TempDir(), "fresh.db")
			target := openSeedTestServer(t, fresh)
			before, _ := target.ReplicationDigest(ctx)
			previous := target.snapshot.Load()
			candidate := cut
			candidate.Payload = bytes.Clone(cut.Payload)
			callCtx := ctx
			tables, err := decodeAuthAuthoritySnapshot(candidate.Payload)
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "checksum":
				candidate.Payload[len(candidate.Payload)-1] ^= 1
			case "version":
				candidate.Version++
			case "watermark":
				candidate.Applied++
			case "generation", "signing-key", "multiuser-downgrade":
				for i := range tables[0] {
					if bytes.Equal(tables[0][i].key, headerKey) {
						var header storeHeader
						_ = decodeRecord(tables[0][i].value, &header)
						if name == "generation" {
							header.Generation.Incarnation = "other-generation"
						} else if name == "multiuser-downgrade" {
							header.MultiUser = false
						} else {
							for id, keys := range header.NodeKeys {
								keys.TokenKey += "changed"
								header.NodeKeys[id] = keys
							}
						}
						tables[0][i].value, _ = encodeRecord(header)
					}
				}
				candidate.Payload = encodeAuthTestTables(t, tables)
			case "invalid-last-record":
				tables[3][len(tables[3])-1].value = []byte("not a revocation")
				candidate.Payload = encodeAuthTestTables(t, tables)
			case "incomplete-revocations":
				tables[3] = nil
				candidate.Payload = encodeAuthTestTables(t, tables)
			case "revoked-credential-enabled":
				for i := range tables[2] {
					if string(tables[2][i].key) == "client-ak" {
						var record credentialRecord
						_ = decodeRecord(tables[2][i].value, &record)
						record.Info.Disabled = false
						tables[2][i].value, _ = encodeRecord(record)
					}
				}
				candidate.Payload = encodeAuthTestTables(t, tables)
			case "cancel":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				callCtx = canceled
			}
			if err := target.SnapshotParticipant().Restore(callCtx, candidate); err == nil {
				t.Fatal("invalid snapshot restored")
			}
			after, _ := target.ReplicationDigest(ctx)
			if before != after || previous != target.snapshot.Load() {
				t.Fatal("failed transaction changed persisted records or published RAM")
			}
			if err := target.SnapshotParticipant().Restore(ctx, cut); err != nil {
				t.Fatal("failure retained transaction ownership", err)
			}
		})
	}
}

func TestAuthAuthoritySnapshotPreservesRetiredAndRejectsEqualConflict(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	source := openSeedTestServer(t, cfg)
	if err := source.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	cut := captureAuthTestCut(t, source)
	tables, _ := decodeAuthAuthoritySnapshot(cut.Payload)
	for i := range tables[2] {
		if string(tables[2][i].key) == "client-ak" {
			var record credentialRecord
			_ = decodeRecord(tables[2][i].value, &record)
			record.Info.Retired, record.Info.Disabled, record.Secret = true, true, ""
			tables[2][i].value, _ = encodeRecord(record)
		}
	}
	retired := cut
	retired.Payload = encodeAuthTestTables(t, tables)
	fresh := cfg
	fresh.StatePath = filepath.Join(t.TempDir(), "fresh.db")
	target := openSeedTestServer(t, fresh)
	if err := target.SnapshotParticipant().Restore(ctx, retired); err != nil {
		t.Fatal(err)
	}
	before, _ := target.ReplicationDigest(ctx)
	if err := target.SnapshotParticipant().Restore(ctx, cut); err == nil {
		t.Fatal("snapshot erased an existing permanent retirement")
	}
	if err := source.db.Update(func(tx *bolt.Tx) error {
		var marker appliedRecord
		if err := decodeRecord(tx.Bucket(metaBucket).Get(appliedKey), &marker); err != nil {
			return err
		}
		marker.Hash[0] ^= 1
		return putRecord(tx.Bucket(metaBucket), appliedKey, marker)
	}); err != nil {
		t.Fatal(err)
	}
	conflict := captureAuthTestCut(t, source)
	otherCfg := cfg
	otherCfg.StatePath = filepath.Join(t.TempDir(), "other.db")
	other := openSeedTestServer(t, otherCfg)
	if err := other.SnapshotParticipant().Restore(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if err := other.SnapshotParticipant().Restore(ctx, conflict); err == nil {
		t.Fatal("equal native sequence accepted a conflicting original payload hash")
	}
	after, _ := target.ReplicationDigest(ctx)
	if before != after {
		t.Fatal("retired rejection modified native state")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := target.SnapshotParticipant().Capture(canceled, cut); !errors.Is(err, context.Canceled) {
		t.Fatal("capture cancellation ignored", err)
	}
}

func TestAuthAuthoritySnapshotRejectsDisabledIdentityRevival(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	source := openSeedTestServer(t, cfg)
	if err := source.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	cut := captureAuthTestCut(t, source)
	fresh := cfg
	fresh.StatePath = filepath.Join(t.TempDir(), "target.db")
	target := openSeedTestServer(t, fresh)
	if err := target.SnapshotParticipant().Restore(ctx, cut); err != nil {
		t.Fatal(err)
	}
	before, _ := target.ReplicationDigest(ctx)
	pointer := target.snapshot.Load()
	tables, _ := decodeAuthAuthoritySnapshot(cut.Payload)
	for i, row := range tables[0] {
		if bytes.Equal(row.key, appliedKey) {
			var marker appliedRecord
			_ = decodeRecord(row.value, &marker)
			marker.Sequence++
			marker.Hash[0] ^= 1
			tables[0][i].value, _ = encodeRecord(marker)
		}
		if bytes.Equal(row.key, revocationKey) {
			tables[0][i].value, _ = encodeRecord(uint64(2))
		}
	}
	for i, row := range tables[2] {
		if string(row.key) == "client-ak" {
			var record credentialRecord
			_ = decodeRecord(row.value, &record)
			record.Info.Revision++
			record.Info.Disabled = false
			tables[2][i].value, _ = encodeRecord(record)
		}
	}
	revocation, _ := encodeRecord(Revocation{Sequence: 2, AK: "client-ak", Revision: 3, Disabled: false})
	tables[3] = append(tables[3], authSnapshotRecord{sequenceKey(2), revocation})
	cut.Applied++
	cut.Payload = encodeAuthTestTables(t, tables)
	if err := target.SnapshotParticipant().Restore(ctx, cut); err == nil {
		t.Fatal("self-consistent newer snapshot revived permanently disabled AK")
	}
	after, _ := target.ReplicationDigest(ctx)
	if before != after || pointer != target.snapshot.Load() {
		t.Fatal("rejected disabled revival changed native or RAM state")
	}
}
