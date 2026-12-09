package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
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
	if !reflect.DeepEqual(second, first) {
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

// TestMigrationFenceAtomicInstallHoldIsVersionedAndReplaySafe proves the new
// one-entry install+hold shape: the legacy v1 shape cannot create a fresh fence
// with a token, the v2 shape publishes both together, and a retained v2 command
// still replays after the exact token is ended and the fence is token-less.
func TestMigrationFenceAtomicInstallHoldIsVersionedAndReplaySafe(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Commit(ctx, "domain", []byte("atomic-install-hold")); err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	fence := testMigrationFence()
	fence.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation,
		Epoch: status.Epoch, Last: status.Last, Committed: status.Committed,
		Applied: status.Applied, HeadHash: status.HeadHash}
	token := strings.Repeat("a", 64)
	fenced := fence
	fenced.OperationToken = token
	apply := func(command migrationFenceCommand) error {
		t.Helper()
		raw, err := encodeMigrationFenceCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		return a.applyMigrationFenceCommand(ctx, command, migrationFenceControlMetadata{
			Index: status.Last + 1, Term: status.Term, PayloadSHA256: migrationFencePayloadDigest(raw),
		}, nil)
	}
	legacy := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fenced, HoldToken: token}
	if err := apply(legacy); !errors.Is(err, ErrMigrationOperationNotFound) {
		t.Fatalf("legacy fresh install with a token err=%v", err)
	}
	if current, ok := a.MigrationFence(); ok {
		t.Fatalf("rejected legacy command published a fence: %+v", current)
	}
	if err := validateMigrationFenceCommand(migrationFenceCommand{Format: migrationFenceCommandFormat,
		Version: migrationFenceCommandHoldVersion, Operation: migrationFenceCommandInstall, Fence: &fence}); err == nil {
		t.Fatal("version 2 install without a hold token was accepted")
	}
	atomic := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandHoldVersion,
		Operation: migrationFenceCommandInstall, Fence: &fenced, HoldToken: token}
	if err := apply(atomic); err != nil {
		t.Fatalf("atomic install+hold: %v", err)
	}
	if current, ok := a.MigrationFence(); !ok || current != fenced {
		t.Fatalf("atomic install+hold fence=%+v present=%t", current, ok)
	}
	cleared := fence
	end := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &cleared, HoldToken: token}
	if err := apply(end); err != nil {
		t.Fatalf("end retained token: %v", err)
	}
	if current, ok := a.MigrationFence(); !ok || current != cleared {
		t.Fatalf("ended fence=%+v present=%t", current, ok)
	}
	if err := validateMigrationFenceInstallTransition(&fenced, end); err != nil {
		t.Fatalf("startup replay rejected the exact hold-release transition: %v", err)
	}
	unauthenticated := end
	unauthenticated.HoldToken = ""
	if err := validateMigrationFenceInstallTransition(&fenced, unauthenticated); !errors.Is(err, ErrMigrationOperationHeld) {
		t.Fatalf("startup replay accepted token removal without the retained hold token: %v", err)
	}
	foreign := cleared
	foreign.NativeMigrationID = strings.Repeat("f", 32)
	foreignInstall := end
	foreignInstall.Fence = &foreign
	if err := validateMigrationFenceInstallTransition(&fenced, foreignInstall); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("startup replay accepted a different fence base: %v", err)
	}
	if err := a.replayOlderMigrationFenceCommand(atomic); err != nil {
		t.Fatalf("atomic install replay after End: %v", err)
	}
}
