//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// metaFirstStartPrepareActivationTransition uses the original real product
// fixture at its held, completed-bootstrap cut. The durable intent is the only
// new publication until Resume; it is neither a serving grant nor Complete.
// Later retries run after actual business, failover and cold reopen without
// replacing the original inventory, activation timestamp or static evidence.
func metaFirstStartPrepareActivationTransition(t *testing.T, root string, authority cm.AuthorityMigrationManifest, target cm.HashiCorpTargetManifest, ids []string, roots, states map[string]string, receiptPath, imageDirectory string, hold cm.HashiCorpFirstStartActivationHold) func(string) {
	t.Helper()
	if len(ids) != 3 || len(roots) != len(ids) || len(states) != len(ids) || hold.AuthorityService != "meta" || hold.ServingProtocolVersion != cm.HashiCorpFirstStartServingHistoryProtocolVersion {
		t.Fatal("activation transition requires the original held protocol2 three-member meta fixture")
	}
	releaseAt, err := time.Parse(time.RFC3339, hold.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	intentPath := filepath.Join(root, "activation-transition-intent.json")
	inventoryPath := filepath.Join(root, "completed-inventory.json")
	spec := cm.HashiCorpFirstStartActivationTransitionSpec{
		Authority: authority, Target: target,
		ReceiptPath:          receiptPath,
		SeedInventoryPath:    filepath.Join(root, "seed-inventory.json"),
		RestoreBundlePath:    filepath.Join(root, "restore-bundle.json"),
		SourceImageDirectory: imageDirectory, InventoryPath: inventoryPath,
		AuthorityDirectories: roots, StateDirectories: states,
		AuthorityService: "meta", RolloutMigrationID: hold.RolloutMigrationID,
		ReleaseAt: releaseAt,
	}
	prepared := false
	defer func() {
		raw, err := json.Marshal(struct {
			Version             uint32 `json:"version"`
			Service             string `json:"service"`
			PreparedAndReleased bool   `json:"prepared_and_released"`
		}{1, "meta", prepared})
		if err != nil {
			t.Errorf("marshal activation preparation runtime: %v", err)
			return
		}
		metaFirstStartWriteWholeArtifact(t, filepath.Join(root, "activation-transition-prepare-runtime.json"), raw)
	}()
	assertAbsent := func(path string) {
		t.Helper()
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("activation intent published an unauthorized or premature record: %s %v", path, err)
		}
	}
	assertOnlyIntent := func() {
		t.Helper()
		assertAbsent(inventoryPath)
		assertAbsent(filepath.Join(root, "serving-release-plan.json"))
		for _, id := range ids {
			directory := roots[id]
			for _, path := range []string{
				cm.AuthorityConversionReceiptPath(directory),
				cm.AuthorityConversionInventoryPath(directory),
				cm.HashiCorpFirstStartActivationReleasePath(directory),
				cm.HashiCorpFirstStartActivationAttemptPath(directory),
				cm.HashiCorpFirstStartActivationCompletePath(directory),
				cm.HashiCorpFirstStartServingHistoryIntentPath(directory),
				cm.HashiCorpFirstStartServingAuthorizationPath(directory),
			} {
				assertAbsent(path)
			}
			history, err := cm.ReadHashiCorpFirstStartServingHistory(t.Context(), directory, id, "meta")
			if err != nil || history.AuthorizationAttempted || history.Granted {
				t.Fatalf("activation preparation crossed serving history: %s %+v %v", id, history, err)
			}
		}
	}
	assertOnlyIntent()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := cm.PrepareHashiCorpFirstStartActivationTransition(canceled, intentPath, spec); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, cm.HashiCorpFirstStartActivationTransitionIntent{}) {
		t.Fatalf("canceled initial preparation returned a result: %+v %v", got, err)
	}
	assertAbsent(intentPath)
	assertOnlyIntent()
	intent, err := cm.PrepareHashiCorpFirstStartActivationTransition(t.Context(), intentPath, spec)
	if err != nil {
		t.Fatalf("prepare actual held meta activation transition: %v", err)
	}
	intentRaw := metaFirstStartReadWholeArtifact(t, intentPath, 64<<20, false)
	canonical, err := cm.MarshalHashiCorpFirstStartActivationTransitionIntent(intent)
	if err != nil || !bytes.Equal(intentRaw, canonical) {
		t.Fatalf("persisted activation intent differs from original typed result: %v", err)
	}
	decoded, err := cm.DecodeHashiCorpFirstStartActivationTransitionIntent(intentRaw)
	if err != nil || !reflect.DeepEqual(decoded, intent) {
		t.Fatalf("activation intent canonical codec did not preserve original bytes: %v", err)
	}
	if bytes.Contains(intentRaw, []byte(`"source_image":`)) || bytes.Contains(intentRaw, []byte("secret_access_key")) {
		t.Fatal("activation intent disclosed source payload or credential fields")
	}
	originalInventory := append([]byte(nil), intent.Artifacts.CompletedInventory...)
	var inventory cm.HashiCorpTargetStateInventory
	if err := json.Unmarshal(originalInventory, &inventory); err != nil {
		t.Fatal(err)
	}
	inventoryRawSHA := sha256.Sum256(originalInventory)
	inventorySHA, err := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil || inventorySHA != intent.CompletedInventorySHA256 || hex.EncodeToString(inventoryRawSHA[:]) != intent.CompletedInventoryRawSHA256 || inventory.CreatedAt != hold.CreatedAt {
		t.Fatalf("activation intent lost exact inventory bytes/time or semantic binding: %v", err)
	}
	var release cm.HashiCorpFirstStartActivationRelease
	if err := json.Unmarshal(intent.Artifacts.ActivationRelease, &release); err != nil || release.ReleasedAt != hold.CreatedAt || release.CompletedInventorySHA256 != inventorySHA {
		t.Fatalf("activation intent did not fix the original hold time and inventory release: %v", err)
	}
	assertOnlyIntent()
	again, err := cm.PrepareHashiCorpFirstStartActivationTransition(t.Context(), intentPath, spec)
	if err != nil || !reflect.DeepEqual(again, intent) || !bytes.Equal(metaFirstStartReadWholeArtifact(t, intentPath, 64<<20, false), intentRaw) {
		t.Fatalf("exact prepared retry refreshed the original intent: %v", err)
	}
	wrongTime := spec
	wrongTime.ReleaseAt = releaseAt.Add(time.Second)
	if got, err := cm.PrepareHashiCorpFirstStartActivationTransition(t.Context(), intentPath, wrongTime); err == nil || !reflect.DeepEqual(got, cm.HashiCorpFirstStartActivationTransitionIntent{}) {
		t.Fatalf("activation intent accepted a replacement release timestamp: %+v %v", got, err)
	}
	if result, err := cm.ResumeHashiCorpFirstStartActivationTransition(canceled, intentPath, roots, states); !errors.Is(err, context.Canceled) || result.Version != 0 || result.IntentSHA256 != "" || result.Members != 0 || result.ActivationReleased {
		t.Fatalf("canceled activation resume returned a nonzero result: %+v %v", result, err)
	}
	assertOnlyIntent()
	if !bytes.Equal(metaFirstStartReadWholeArtifact(t, intentPath, 64<<20, false), intentRaw) {
		t.Fatal("refused activation attempts changed original intent bytes")
	}
	result, err := cm.ResumeHashiCorpFirstStartActivationTransition(t.Context(), intentPath, roots, states)
	if err != nil || result.Version != 1 || result.IntentSHA256 != intent.SHA256 || int(result.Members) != len(ids) || !result.ActivationReleased {
		t.Fatalf("resume actual held meta activation transition: %+v %v", result, err)
	}
	// Freeze all immutable publications. Live raft.db and snapshots are
	// deliberately excluded: real consensus and business are allowed to advance.
	originalFiles := map[string][]byte{
		intentPath:             intentRaw,
		inventoryPath:          originalInventory,
		receiptPath:            append([]byte(nil), intent.Artifacts.Receipt...),
		spec.SeedInventoryPath: append([]byte(nil), intent.Artifacts.SeedInventory...),
		spec.RestoreBundlePath: append([]byte(nil), intent.Artifacts.RestoreBundle...),
	}
	for _, id := range ids {
		directory, member := roots[id], intent.Artifacts.Members[id]
		for path, raw := range map[string][]byte{
			filepath.Join(directory, "authority-migration.json"):      intent.Artifacts.AuthorityMigration,
			cm.HashiCorpTargetManifestPath(directory):                 intent.Artifacts.TargetManifest,
			cm.AuthorityConversionReceiptPath(directory):              intent.Artifacts.Receipt,
			cm.AuthorityConversionInventoryPath(directory):            originalInventory,
			cm.HashiCorpFirstStartActivationHoldPath(directory):       intent.Artifacts.ActivationHold,
			cm.HashiCorpFirstStartActivationReleasePath(directory):    intent.Artifacts.ActivationRelease,
			cm.HashiCorpFirstStartRestorePath(directory):              member.Sidecar,
			cm.HashiCorpFirstStartServingHoldPath(directory):          member.ServingHold,
			cm.HashiCorpFirstStartServingHistoryOriginPath(directory): member.ServingHistoryOrigin,
			filepath.Join(states[id], "engine-identity.json"):         member.EngineIdentity,
			filepath.Join(states[id], "bootstrap-state.json"):         member.BootstrapState,
		} {
			originalFiles[path] = append([]byte(nil), raw...)
		}
	}
	resume := func(stage string) {
		t.Helper()
		switch stage {
		case "released", "business", "reelected", "cold":
		default:
			t.Fatalf("unknown activation transition recovery stage: %s", stage)
		}
		runtime := struct {
			Version                       uint32            `json:"version"`
			Service                       string            `json:"service"`
			Stage                         string            `json:"stage"`
			Status                        string            `json:"status"`
			IntentSHA256                  string            `json:"intent_sha256"`
			IntentRawSHA256               string            `json:"intent_raw_sha256"`
			InventorySHA256               string            `json:"inventory_sha256"`
			InventoryRawSHA256            string            `json:"inventory_raw_sha256"`
			ReleasedAt                    string            `json:"released_at"`
			HistoricalRawReadbackRejected bool              `json:"historical_raw_readback_rejected"`
			Files                         map[string]string `json:"files"`
		}{Version: 1, Service: "meta", Stage: stage, Status: "failed", IntentSHA256: intent.SHA256,
			InventorySHA256: inventorySHA, InventoryRawSHA256: intent.CompletedInventoryRawSHA256, ReleasedAt: hold.CreatedAt, Files: map[string]string{}}
		intentSum := sha256.Sum256(intentRaw)
		runtime.IntentRawSHA256 = hex.EncodeToString(intentSum[:])
		defer func() {
			raw, err := json.Marshal(runtime)
			if err != nil {
				t.Errorf("marshal activation recovery runtime: %v", err)
				return
			}
			metaFirstStartWriteWholeArtifact(t, filepath.Join(root, "activation-transition-"+stage+"-runtime.json"), raw)
		}()
		if stage == "business" {
			// Negative control only: this historical byte-for-byte validator is
			// the old recovery predicate. Actual Files/Auth business has already
			// advanced Raft. The new recovery below must consume the original
			// intent instead. This is never used to authorize or refresh it.
			if err := cm.ValidateHashiCorpTargetState(target, inventory, states); err == nil {
				t.Fatal("actual business did not expose the old historical raw-readback rejection")
			}
			runtime.HistoricalRawReadbackRejected = true
		}
		recovered, err := cm.PrepareHashiCorpFirstStartActivationTransition(t.Context(), intentPath, spec)
		if err != nil || !reflect.DeepEqual(recovered, intent) {
			t.Fatalf("exact activation intent recovery after %s refreshed or rejected original evidence: %v", stage, err)
		}
		result, err := cm.ResumeHashiCorpFirstStartActivationTransition(t.Context(), intentPath, roots, states)
		if err != nil || result.Version != 1 || result.IntentSHA256 != intent.SHA256 || int(result.Members) != len(ids) || !result.ActivationReleased {
			t.Fatalf("exact activation publication recovery after %s failed: %+v %v", stage, result, err)
		}
		for path, want := range originalFiles {
			got := metaFirstStartReadWholeArtifact(t, path, 64<<20, false)
			if !bytes.Equal(got, want) {
				t.Fatalf("activation recovery after %s changed the original publication: %s", stage, path)
			}
			sum := sha256.Sum256(got)
			runtime.Files[path] = hex.EncodeToString(sum[:])
		}
		runtime.Status = "passed"
		t.Logf("actual meta activation transition exact recovery stage=%s intent=%s inventory=%s members=%d", stage, intent.SHA256, inventorySHA, len(ids))
	}
	resume("released")
	prepared = true
	return resume
}
