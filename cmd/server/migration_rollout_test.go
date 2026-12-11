package server

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func migrationRolloutCLIArgs(t *testing.T, stop string) []string {
	t.Helper()
	root := t.TempDir()
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	args := []string{
		"migration-rollout", "step", "--config=",
		"--state", filepath.Join(root, "rollout.json"),
		"--authority-source", filepath.Join(root, "authority-source"),
		"--authority-destination", filepath.Join(root, "authority-destination"),
		"--native-manifest", filepath.Join(root, "native-migration.json"),
		"--native-destination", filepath.Join(root, "native-destination"),
		"--authority-quarantine", filepath.Join(root, "authority-quarantine"),
		"--native-quarantine", filepath.Join(root, "native-quarantine"),
		"--meta-quiesce-evidence", filepath.Join(root, "meta-quiesce-evidence"),
		"--auth-quiesce-evidence", filepath.Join(root, "auth-quiesce-evidence"),
		"--native-drain-evidence", filepath.Join(root, "native-drain-evidence"),
		"--hashicorp-target-manifest", filepath.Join(root, "hashicorp-target.json"),
		"--hashicorp-target-inventory", filepath.Join(root, "hashicorp-inventory.json"),
		"--hashicorp-target-state-dirs", filepath.Join(root, "hashicorp-state-dirs.json"),
		"--hashicorp-source-membership", filepath.Join(root, "hashicorp-source-membership.json"),
		"--hashicorp-target-quarantine", filepath.Join(root, "hashicorp-target-quarantine"),
		"--destination-engine", "hashicorp-raft", "--destination-version", "1",
		"--stop-command", stop, "--fence-command", string(command), "--start-command", string(command),
		"--confirm-command", string(command), "--rollback-command", string(command),
	}
	return args
}

func TestMigrationRolloutCLIParsesExplicitOperatorInputs(t *testing.T) {
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	var c Command
	if err := c.Init(migrationRolloutCLIArgs(t, string(command))...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.action != "step" || c.migrationRollout.destinationVersion != 1 {
		t.Fatalf("unexpected migration rollout command: %+v", c.migrationRollout)
	}
	if c.migrationRollout.timeout <= 0 || c.migrationRollout.destinationEngine != "hashicorp-raft" || c.migrationRollout.hashicorpSourceMembership == "" {
		t.Fatalf("unexpected rollout defaults: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIParsesPreflight(t *testing.T) {
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	args := migrationRolloutCLIArgs(t, string(command))
	args[1] = "preflight"
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.action != "preflight" {
		t.Fatalf("unexpected migration rollout preflight command: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIParsesConversionReceipt(t *testing.T) {
	receipt := filepath.Join(t.TempDir(), "receipt.json")
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-conversion-receipt", receipt)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpConversionReceipt != receipt {
		t.Fatalf("conversion receipt flag was not parsed: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIParsesSourceCapture(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source-capture.json")
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-source-capture", path)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpSourceCapture != path {
		t.Fatalf("source capture flag was not parsed: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIFreshFirstStartAllowsPerMemberRoots(t *testing.T) {
	root := t.TempDir()
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	args := migrationRolloutCLIArgs(t, string(command))
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--authority-destination" || args[i] == "--authority-quarantine" {
			args[i+1] = ""
		}
	}
	stateDirs := filepath.Join(root, "state-dirs.json")
	authorityDirs := filepath.Join(root, "authority-destinations.json")
	quarantineDirs := filepath.Join(root, "authority-quarantines.json")
	for path, body := range map[string]string{
		stateDirs:      `{"target-a":"` + filepath.Join(root, "state-a") + `"}`,
		authorityDirs:  `{"target-a":"` + filepath.Join(root, "authority-a") + `"}`,
		quarantineDirs: `{"target-a":"` + filepath.Join(root, "quarantine-a") + `"}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	args = append(args,
		"--hashicorp-conversion-receipt", filepath.Join(root, "receipt.json"),
		"--hashicorp-first-start-restore-bundle", filepath.Join(root, "first-start-bundle.json"),
		"--hashicorp-first-start-seed-inventory", filepath.Join(root, "first-start-seed.json"),
		"--hashicorp-target-state-dirs", stateDirs,
		"--hashicorp-authority-destination-dirs", authorityDirs,
		"--hashicorp-authority-quarantine-dirs", quarantineDirs,
	)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpFirstStartRestoreBundle == "" || c.migrationRollout.hashicorpFirstStartSeedInventory == "" {
		t.Fatalf("fresh first-start flags were not parsed: %+v", c.migrationRollout)
	}
	if _, err := c.migrationRollout.newRollout(); err != nil {
		t.Fatalf("fresh first-start rollout with per-member roots was rejected: %v", err)
	}
	for _, field := range []string{"restore-bundle", "seed-inventory", "destination-map", "quarantine-map", "conversion-receipt"} {
		t.Run("missing-"+field, func(t *testing.T) {
			incomplete := *c.migrationRollout
			switch field {
			case "restore-bundle":
				incomplete.hashicorpFirstStartRestoreBundle = ""
			case "seed-inventory":
				incomplete.hashicorpFirstStartSeedInventory = ""
			case "destination-map":
				incomplete.hashicorpAuthorityDestinationDirs = ""
			case "quarantine-map":
				incomplete.hashicorpAuthorityQuarantineDirs = ""
			case "conversion-receipt":
				incomplete.hashicorpConversionReceipt = ""
			}
			if _, err := incomplete.newRollout(); err == nil {
				t.Fatalf("fresh roots without %s were accepted", field)
			}
		})
	}
}

func TestMigrationRolloutCLIRejectsUnpairedFirstStartEvidence(t *testing.T) {
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-first-start-restore-bundle", filepath.Join(t.TempDir(), "bundle.json"))
	var c Command
	if err := c.Init(args...); err == nil || !strings.Contains(err.Error(), "bundle and seed inventory") {
		t.Fatalf("unpaired first-start evidence was accepted: %v", err)
	}
}

func TestMigrationRolloutCLIParsesAuthorityDestinationMap(t *testing.T) {
	root := t.TempDir()
	mapPath := filepath.Join(root, "authority-destinations.json")
	if err := os.WriteFile(mapPath, []byte(`{"target-a":"/srv/authority-a","target-b":"/srv/authority-b"}`), 0600); err != nil {
		t.Fatal(err)
	}
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-authority-destination-dirs", mapPath)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpAuthorityDestinationDirs != mapPath {
		t.Fatalf("authority destination map flag was not parsed: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIParsesAuthorityQuarantineMap(t *testing.T) {
	root := t.TempDir()
	mapPath := filepath.Join(root, "authority-quarantines.json")
	if err := os.WriteFile(mapPath, []byte(`{"target-a":"/srv/quarantine-a","target-b":"/srv/quarantine-b"}`), 0600); err != nil {
		t.Fatal(err)
	}
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-authority-quarantine-dirs", mapPath)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpAuthorityQuarantineDirs != mapPath {
		t.Fatalf("authority quarantine map flag was not parsed: %+v", c.migrationRollout)
	}
}

func TestMigrationRolloutCLIRejectsShellCommand(t *testing.T) {
	var c Command
	if err := c.Init(migrationRolloutCLIArgs(t, `["sh","-c","true"]`)...); err != nil {
		t.Fatal(err)
	}
	_, err := c.migrationRollout.newRollout()
	if err == nil || !strings.Contains(err.Error(), "shell") {
		t.Fatalf("shell command was accepted: %v", err)
	}
}

func TestMigrationRolloutCLIParsesRequiredTargetRuntimeConfigs(t *testing.T) {
	root := t.TempDir()
	mapPath := filepath.Join(root, "runtime-configs.json")
	sourceConfig := filepath.Join(root, "source-admin.json")
	args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	args = append(args, "--hashicorp-target-runtime-configs", mapPath, "--hashicorp-target-runtime-configs-required", "--hashicorp-target-production-preflight", "--source-authority-config", sourceConfig)
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.hashicorpTargetRuntimeConfigs != mapPath || !c.migrationRollout.hashicorpTargetRuntimeConfigsRequired || !c.migrationRollout.hashicorpTargetProductionPreflight || c.migrationRollout.sourceAuthorityConfig != sourceConfig {
		t.Fatalf("target runtime config flags were not parsed: %+v", c.migrationRollout)
	}
	var missingRequired Command
	badArgs := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	badArgs = append(badArgs, "--hashicorp-target-runtime-configs", mapPath, "--hashicorp-target-production-preflight", "--source-authority-config", sourceConfig)
	if err := missingRequired.Init(badArgs...); err == nil {
		t.Fatal("target production preflight without required runtime configs was accepted")
	}
	var missingSource Command
	noSource := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	noSource = append(noSource, "--hashicorp-target-runtime-configs", mapPath, "--hashicorp-target-runtime-configs-required", "--hashicorp-target-production-preflight")
	if err := missingSource.Init(noSource...); err == nil {
		t.Fatal("target production preflight without source quorum config was accepted")
	}
}

func TestMigrationRolloutCLIReadsTOML(t *testing.T) {
	root := t.TempDir()
	command, err := json.Marshal([]string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"})
	if err != nil {
		t.Fatal(err)
	}
	quote := strconv.Quote
	config := fmt.Sprintf("[cluster.migration_rollout]\n"+
		"state = %s\n"+
		"authority_source = %s\n"+
		"authority_destination = %s\n"+
		"native_manifest = %s\n"+
		"native_destination = %s\n"+
		"hashicorp_target_manifest = %s\n"+
		"hashicorp_target_inventory = %s\n"+
		"hashicorp_target_state_dirs = %s\n"+
		"hashicorp_target_quarantine = %s\n"+
		"hashicorp_source_capture = %s\n"+
		"hashicorp_target_runtime_configs = %s\n"+
		"hashicorp_target_runtime_configs_required = true\n"+
		"hashicorp_target_production_preflight = true\n"+
		"source_authority_config = %s\n"+
		"authority_quarantine = %s\n"+
		"meta_quiesce_evidence = %s\n"+
		"auth_quiesce_evidence = %s\n"+
		"native_drain_evidence = %s\n"+
		"native_quarantine = %s\n"+
		"destination_engine = %s\n"+
		"destination_version = 1\n"+
		"stop_command = %s\n"+
		"fence_command = %s\n"+
		"start_command = %s\n"+
		"confirm_command = %s\n"+
		"rollback_command = %s\n"+
		"timeout = %s\n",
		quote(filepath.Join(root, "rollout.json")), quote(filepath.Join(root, "authority-source")),
		quote(filepath.Join(root, "authority-destination")), quote(filepath.Join(root, "native-migration.json")),
		quote(filepath.Join(root, "native-destination")),
		quote(filepath.Join(root, "hashicorp-target.json")), quote(filepath.Join(root, "hashicorp-inventory.json")),
		quote(filepath.Join(root, "hashicorp-state-dirs.json")), quote(filepath.Join(root, "hashicorp-target-quarantine")), quote(filepath.Join(root, "source-capture.json")),
		quote(filepath.Join(root, "target-runtime-configs.json")), quote(filepath.Join(root, "source-admin.json")), quote(filepath.Join(root, "authority-quarantine")),
		quote(filepath.Join(root, "meta-quiesce-evidence")), quote(filepath.Join(root, "auth-quiesce-evidence")), quote(filepath.Join(root, "native-drain-evidence")),
		quote(filepath.Join(root, "native-quarantine")), quote("hashicorp-raft"),
		quote(string(command)), quote(string(command)), quote(string(command)), quote(string(command)), quote(string(command)), quote("2s"))
	configPath := filepath.Join(root, "config.toml")
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	var c Command
	if err := c.Init("migration-rollout", "step", "--config", configPath); err != nil {
		t.Fatal(err)
	}
	if c.migrationRollout == nil || c.migrationRollout.timeout != 2*time.Second || c.migrationRollout.destinationEngine != "hashicorp-raft" || c.migrationRollout.hashicorpSourceCapture != filepath.Join(root, "source-capture.json") || c.migrationRollout.hashicorpTargetRuntimeConfigs != filepath.Join(root, "target-runtime-configs.json") || !c.migrationRollout.hashicorpTargetRuntimeConfigsRequired || !c.migrationRollout.hashicorpTargetProductionPreflight || c.migrationRollout.sourceAuthorityConfig != filepath.Join(root, "source-admin.json") {
		t.Fatalf("TOML values were not applied: %+v", c.migrationRollout)
	}
}

func TestLoadHashiCorpTargetStateDirectoriesRequiresCanonicalMap(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "state-dirs.json")
	canonical := []byte(`{"target-a":"/srv/target-a","target-b":"/srv/target-b"}`)
	if err := os.WriteFile(path, canonical, 0600); err != nil {
		t.Fatal(err)
	}
	directories, err := loadHashiCorpTargetStateDirectories(path)
	if err != nil || len(directories) != 2 {
		t.Fatalf("canonical map rejected: dirs=%v err=%v", directories, err)
	}
	if err := os.WriteFile(path, append(canonical, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHashiCorpTargetStateDirectories(path); err == nil {
		t.Fatal("non-canonical map accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "missing"), path); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHashiCorpTargetStateDirectories(path); err == nil {
		t.Fatal("state-directory map symlink accepted")
	}
}
