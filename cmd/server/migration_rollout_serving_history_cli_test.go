package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMigrationRolloutCLIHistoryRequiresExplicitServingHold(t *testing.T) {
	base := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	if err := new(Command).Init(append(base, "--hashicorp-first-start-serving-history")...); err == nil {
		t.Fatal("history enabled without explicit serving hold")
	}
	args := append(append([]string(nil), base...), "--authority-service", "meta", "--auth-quiesce-evidence", "", "--hashicorp-first-start-restore-bundle", "/fixture/bundle.json", "--hashicorp-first-start-seed-inventory", "/fixture/seed.json", "--hashicorp-conversion-receipt", "/fixture/receipt.json", "--hashicorp-authority-destination-dirs", "/fixture/roots.json", "--hashicorp-authority-quarantine-dirs", "/fixture/quarantines.json", "--hashicorp-first-start-serving-hold")
	var legacy Command
	if err := legacy.Init(args...); err != nil || legacy.migrationRollout.hashicorpFirstStartServingHistory {
		t.Fatalf("legacy CLI changed history default: %v", err)
	}
	var explicit Command
	if err := explicit.Init(append(args, "--hashicorp-first-start-serving-history")...); err != nil || !explicit.migrationRollout.hashicorpFirstStartServingHistory {
		t.Fatalf("lost explicit history flag: %v", err)
	}
	config := filepath.Join(t.TempDir(), "history.toml")
	if err := os.WriteFile(config, []byte("[cluster.migration_rollout]\nhashicorp_first_start_serving_history = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var configured Command
	if err := configured.Init(append(args, "--config", config)...); err != nil || !configured.migrationRollout.hashicorpFirstStartServingHistory {
		t.Fatalf("lost TOML history policy: %v", err)
	}
	var override Command
	if err := override.Init(append(args, "--config", config, "--hashicorp-first-start-serving-history=false")...); err != nil || override.migrationRollout.hashicorpFirstStartServingHistory {
		t.Fatalf("CLI failed to override TOML history policy: %v", err)
	}
}
