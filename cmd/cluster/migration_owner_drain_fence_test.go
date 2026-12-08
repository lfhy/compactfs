package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationOwnerDrainSessionFencesAndBeginsInsideTheHeldBarrier(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	template := testOwnerDrainFence()
	template.Source = cm.MigrationCut{}
	template.OperationToken = ""
	token := strings.Repeat("b", 64)
	installed := testOwnerDrainFence()
	installed.OperationToken = token
	digest, err := cm.MigrationFenceSHA256(installed)
	if err != nil {
		t.Fatal(err)
	}
	op := cm.MigrationOperation{MigrationID: installed.MigrationID, Token: token, FenceSHA256: digest}
	var held atomic.Bool
	var plainCalls, fenceCalls atomic.Int32
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			plainCalls.Add(1)
			return cm.MigrationAdminResult{}, errors.New("plain begin must not run for a fence template")
		},
		BeginFence: func(_ context.Context, migrationID, gotToken string, got cm.MigrationFence, gotEvidence json.RawMessage) (cm.MigrationAdminResult, error) {
			fenceCalls.Add(1)
			if !held.Load() {
				t.Fatal("fence begin ran outside the owner barrier")
			}
			if migrationID != template.MigrationID || gotToken != token || got != template {
				t.Fatalf("fence begin input drift: migration=%q token=%q fence=%+v", migrationID, gotToken, got)
			}
			if string(gotEvidence) != `{"quiesce":"fenced-begin"}` {
				t.Fatalf("fence begin evidence=%s", gotEvidence)
			}
			installedCopy := installed
			return cm.MigrationAdminResult{Fence: &installedCopy, Operation: &op,
				Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: gotEvidence}, nil
		},
		Proof: func(context.Context) (json.RawMessage, error) {
			if !held.Load() {
				t.Fatal("owner proof was sampled outside the owner barrier")
			}
			return json.RawMessage(`{"quiesce":"fenced-begin"}`), nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			ended := installed
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.BeginFence(context.Background(), template.MigrationID, token, testOwnerDrainFence()); err == nil {
		t.Fatal("fence template with a source cut was accepted")
	}
	result, err := session.BeginFence(context.Background(), template.MigrationID, token, template)
	if err != nil {
		t.Fatalf("fence begin: %v", err)
	}
	if result.Operation == nil || *result.Operation != op {
		t.Fatalf("fence begin result=%+v", result)
	}
	if !result.Quiesced || result.ProofVersion != cm.MigrationProofVersion || string(result.QuiesceEvidence) != `{"quiesce":"fenced-begin"}` {
		t.Fatalf("fence begin did not carry in-barrier owner evidence: %+v", result)
	}
	if fenceCalls.Load() != 1 || plainCalls.Load() != 0 {
		t.Fatalf("fence calls=%d plain calls=%d", fenceCalls.Load(), plainCalls.Load())
	}
	other := template
	other.NativeMigrationID = strings.Repeat("4", 32)
	if _, err := session.BeginFence(context.Background(), other.MigrationID, token, other); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("different fence identity retry: %v", err)
	}
	if _, err := session.End(context.Background(), op); err != nil {
		t.Fatalf("end fenced operation: %v", err)
	}
}
