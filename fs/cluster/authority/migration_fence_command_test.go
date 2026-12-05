package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestMigrationFenceCommandCodecIsCanonicalAndStrict(t *testing.T) {
	fence := testMigrationFence()
	install := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandInstall, Fence: &fence}
	raw, err := encodeMigrationFenceCommand(install)
	if err != nil {
		t.Fatal(err)
	}
	decoded, recognized, err := decodeMigrationFenceCommand(raw)
	if err != nil || !recognized || decoded.Operation != migrationFenceCommandInstall || decoded.Fence == nil || *decoded.Fence != fence {
		t.Fatalf("decode install recognized=%t command=%+v err=%v", recognized, decoded, err)
	}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	fenced := fence
	fenced.OperationToken = token
	hold := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fenced, HoldToken: token}
	holdRaw, err := encodeMigrationFenceCommand(hold)
	if err != nil {
		t.Fatal(err)
	}
	holdDecoded, recognized, err := decodeMigrationFenceCommand(holdRaw)
	if err != nil || !recognized || holdDecoded.HoldToken != token || holdDecoded.Fence == nil || holdDecoded.Fence.OperationToken != token {
		t.Fatalf("decode hold recognized=%t command=%+v err=%v", recognized, holdDecoded, err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["unknown"] = json.RawMessage(`true`)
	unknown, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if _, recognized, err := decodeMigrationFenceCommand(unknown); !recognized || err == nil {
		t.Fatalf("unknown field accepted recognized=%t err=%v", recognized, err)
	}
	clear := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandClear, MigrationID: fence.MigrationID}
	clearRaw, err := encodeMigrationFenceCommand(clear)
	if err != nil {
		t.Fatal(err)
	}
	if _, recognized, err := decodeMigrationFenceCommand(append(clearRaw, []byte(" ")...)); !recognized || err == nil {
		t.Fatalf("noncanonical trailing whitespace accepted recognized=%t err=%v", recognized, err)
	}
	if _, _, err := decodeMigrationFenceCommand(bytes.Replace(clearRaw, []byte(`"operation":"clear"`), []byte(`"operation":"clear","operation":"clear"`), 1)); err == nil {
		t.Fatal("duplicate operation accepted")
	}
}

func TestMigrationFenceRetryUsesReplicatedControlMarker(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	fence := testMigrationFence()
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	readMarker := func() migrationFenceControlRecord {
		t.Helper()
		var record migrationFenceControlRecord
		if err := a.db.View(func(tx *bolt.Tx) error {
			return json.Unmarshal(tx.Bucket(migrationControlBucket).Get(migrationControlKey), &record)
		}); err != nil {
			t.Fatal(err)
		}
		return record
	}
	first := readMarker()
	if first.Operation != migrationFenceCommandInstall || first.Index == 0 || first.Engine != EngineHashiCorpRaft {
		t.Fatalf("unexpected install control marker: %+v", first)
	}
	markerRaw, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(migrationControlBucket).Put(migrationControlKey, append(markerRaw, '\n'))
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(context.Background(), fence); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered control marker was not rejected: %v", err)
	}
	if err := a.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(migrationControlBucket).Put(migrationControlKey, markerRaw)
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	second := readMarker()
	if second != first {
		t.Fatalf("same-fence retry appended or rewrote control marker: first=%+v second=%+v", first, second)
	}
	if err := a.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	cleared := readMarker()
	if cleared.Operation != migrationFenceCommandClear || cleared.MigrationID != fence.MigrationID || cleared.FenceSHA256 != "" {
		t.Fatalf("unexpected clear control marker: %+v", cleared)
	}
	if err := a.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil && !errors.Is(err, ErrNotReady) {
		t.Fatal(err)
	}
}
