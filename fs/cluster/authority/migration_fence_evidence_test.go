package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/utils/raft"
)

const testOwnerEvidence = `{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-a","version":1}`

func TestMigrationFenceEvidenceRejectsNonCanonicalOrUnboundedProofs(t *testing.T) {
	oversized := `{"blob":"` + strings.Repeat("a", MigrationFenceEvidenceMaxBytes) + `"}`
	cases := map[string]json.RawMessage{
		"empty":      nil,
		"null":       json.RawMessage(`null`),
		"array":      json.RawMessage(`[1]`),
		"scalar":     json.RawMessage(`"proof"`),
		"invalid":    json.RawMessage(`{"a":}`),
		"duplicate":  json.RawMessage(`{"a":1,"a":2}`),
		"whitespace": json.RawMessage(`{"a": 1}`),
		"unsorted":   json.RawMessage(`{"b":1,"a":2}`),
		"oversized":  json.RawMessage(oversized),
		"trailing":   json.RawMessage(`{"a":1}{}`),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if err := validateMigrationFenceEvidence(raw); err == nil {
				t.Fatalf("noncanonical owner evidence was accepted: %s", raw)
			}
		})
	}
	if err := validateMigrationFenceEvidence(json.RawMessage(testOwnerEvidence)); err != nil {
		t.Fatalf("canonical owner evidence was rejected: %v", err)
	}
}

func TestFenceAndBeginWithEvidencePersistsExactProof(t *testing.T) {
	root := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, root)
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Commit(ctx, "domain", []byte("owner-evidence-cut")); err != nil {
		t.Fatal(err)
	}
	template := testMigrationFence()
	template.Source = MigrationCut{}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	evidence := json.RawMessage(testOwnerEvidence)
	operation, err := a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, evidence)
	if err != nil {
		t.Fatalf("fence begin with evidence: %v", err)
	}
	durable, err := a.MigrationOperationEvidence(operation)
	if err != nil {
		t.Fatalf("durable evidence readback: %v", err)
	}
	if string(durable) != string(evidence) {
		t.Fatalf("durable evidence=%s want=%s", durable, evidence)
	}
	// An exact retry samples a different barrier; the proof committed with
	// the fence hold remains authoritative.
	if _, err := a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, json.RawMessage(`{"node_id":"meta-a","version":2}`)); err != nil {
		t.Fatalf("exact evidence-bearing retry: %v", err)
	}
	durable, err = a.MigrationOperationEvidence(operation)
	if err != nil || string(durable) != string(evidence) {
		t.Fatalf("retry replaced durable evidence: %s err=%v", durable, err)
	}
	// A token-only hold upgraded by the barrier retains that same proof.
	fence, ok := a.MigrationFence()
	if !ok || fence.OperationToken != token {
		t.Fatalf("fence drift: %+v present=%t", fence, ok)
	}
	recoveredFence, recoveredOperation, recoveredEvidence, err := a.MigrationFencedOperation(template.MigrationID, token)
	if err != nil {
		t.Fatalf("durable fenced operation readback: %v", err)
	}
	if recoveredFence != fence || recoveredOperation != operation || string(recoveredEvidence) != string(evidence) {
		t.Fatalf("recovery drift: fence=%+v op=%+v evidence=%s", recoveredFence, recoveredOperation, recoveredEvidence)
	}
	if _, _, _, err := a.MigrationFencedOperation(template.MigrationID, strings.Repeat("b", 64)); !errors.Is(err, ErrMigrationOperationNotFound) && !errors.Is(err, ErrMigrationOperationHeld) {
		t.Fatalf("wrong token readback error=%v", err)
	}
	// The snapshot must retain the same proof once older log entries are
	// compacted away.
	status := a.Status()
	snapshot, err := a.captureLocalSnapshot(ctx, raft.Snapshot{
		Generation: 1, LastIncludedIndex: status.Applied, LastIncludedTerm: status.Term,
		Commit: status.Committed, Applied: status.Applied,
	})
	if err != nil {
		t.Fatalf("capture fenced snapshot: %v", err)
	}
	header, _, _, err := decodeLocalSnapshot(snapshot)
	if err != nil {
		t.Fatalf("decode evidence snapshot: %v", err)
	}
	if header.Version != localSnapshotEvidenceVersion {
		t.Fatalf("snapshot version=%d want=%d", header.Version, localSnapshotEvidenceVersion)
	}
	if header.FenceControl == nil || string(header.FenceControl.Evidence) != string(evidence) {
		t.Fatalf("snapshot did not retain owner evidence: %+v", header.FenceControl)
	}
}

func TestMigrationFenceEvidenceCommandAndMarkerVersionsAreStrict(t *testing.T) {
	fence := testMigrationFence()
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	fence.OperationToken = token
	command := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandEvidenceVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence, HoldToken: token, Evidence: json.RawMessage(testOwnerEvidence)}
	raw, err := encodeMigrationFenceCommand(command)
	if err != nil {
		t.Fatalf("encode v3 evidence command: %v", err)
	}
	decoded, recognized, err := decodeMigrationFenceCommand(raw)
	if err != nil || !recognized || decoded.Version != migrationFenceCommandEvidenceVersion || string(decoded.Evidence) != testOwnerEvidence {
		t.Fatalf("v3 command round-trip: %+v recognized=%t err=%v", decoded, recognized, err)
	}
	missing := command
	missing.Evidence = nil
	if _, _, err := decodeMigrationFenceCommand(mustEncodeLoose(t, missing)); err == nil {
		t.Fatal("v3 install without owner evidence was accepted")
	}
	v2 := command
	v2.Version = migrationFenceCommandHoldVersion
	if _, err := encodeMigrationFenceCommand(v2); err == nil {
		t.Fatal("v2 command carrying owner evidence was accepted")
	}
	record, err := migrationFenceCommandRecord(command, migrationFenceControlMetadata{Index: 7, Term: 3, PayloadSHA256: strings.Repeat("a", 64)}, consensusEngine{ID: EngineHashiCorpRaft, Version: EngineVersionV1})
	if err != nil {
		t.Fatal(err)
	}
	if record.Version != migrationControlEvidenceVersion || string(record.Evidence) != testOwnerEvidence {
		t.Fatalf("evidence marker=%+v", record)
	}
	marker, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip migrationFenceControlRecord
	if err := decodeDurableMigrationFenceControl(marker, &roundTrip); err != nil {
		t.Fatalf("decode evidence marker: %v", err)
	}
	legacy := record
	legacy.Version = migrationControlVersion
	legacyRaw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := decodeDurableMigrationFenceControl(legacyRaw, &roundTrip); err == nil {
		t.Fatal("v1 control marker carrying evidence was accepted")
	}
	missingEvidence := record
	missingEvidence.Evidence = nil
	missingRaw, err := json.Marshal(missingEvidence)
	if err != nil {
		t.Fatal(err)
	}
	if err := decodeDurableMigrationFenceControl(missingRaw, &roundTrip); err == nil {
		t.Fatal("v2 control marker without evidence was accepted")
	}
}

func mustEncodeLoose(t *testing.T, command migrationFenceCommand) []byte {
	t.Helper()
	raw, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestTokenOnlyHoldRejectsEvidenceFreeResume(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Commit(ctx, "domain", []byte("token-only-cut")); err != nil {
		t.Fatal(err)
	}
	template := testMigrationFence()
	template.Source = MigrationCut{}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	operation, err := a.FenceAndBeginMigrationOperation(ctx, template, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.MigrationOperationEvidence(operation); !errors.Is(err, ErrMigrationEvidenceUnavailable) {
		t.Fatalf("token-only hold fabricated evidence: %v", err)
	}
	if _, _, _, err := a.MigrationFencedOperation(template.MigrationID, token); !errors.Is(err, ErrMigrationEvidenceUnavailable) {
		t.Fatalf("token-only recovery fabricated evidence: %v", err)
	}
	// Supplying the first proof through the same barrier upgrades the hold
	// instead of rewriting the immutable fence cut.
	if _, err := a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, json.RawMessage(testOwnerEvidence)); err != nil {
		t.Fatalf("evidence upgrade: %v", err)
	}
	if evidence, err := a.MigrationOperationEvidence(operation); err != nil || string(evidence) != testOwnerEvidence {
		t.Fatalf("upgraded evidence=%s err=%v", evidence, err)
	}
}
