package server

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationAuthoritySetCLIParsesPrepareAndRollback(t *testing.T) {
	root := t.TempDir()
	setPath := filepath.Join(root, "set.json")
	for _, action := range []string{"prepare", "rollback"} {
		command := &Command{}
		if err := command.Init("migration-authority-set", action, "--config=", "--set", setPath); err != nil {
			t.Fatalf("%s init: %v", action, err)
		}
		if command.migrationAuthoritySet == nil || command.migrationAuthoritySet.action != action || command.migrationAuthoritySet.setPath != setPath {
			t.Fatalf("%s parsed command=%+v", action, command.migrationAuthoritySet)
		}
	}
	for _, args := range [][]string{
		{"migration-authority-set", "prepare", "--config="},
		{"migration-authority-set", "prepare", "--config=", "--set", ""},
		{"migration-authority-set", "prepare", "--config=", "--set", setPath, "extra"},
		{"migration-authority-set", "recover", "--config=", "--set", setPath},
	} {
		if err := (&Command{}).Init(args...); err == nil {
			t.Fatalf("unexpected accepted migration-authority-set args %v", args)
		}
	}
}

func TestMigrationAuthoritySetCLIPrepareAndRollbackJSON(t *testing.T) {
	root := t.TempDir()
	set := clusterauthority.AuthorityMigrationSet{
		Format:        "compactfs-authority-migration-set",
		FormatVersion: 1,
		Destination:   clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
	}
	for index := 0; index < 3; index++ {
		id := []string{"meta-1", "meta-2", "meta-3"}[index]
		source := filepath.Join(root, "source", id, "authority")
		a, err := clusterauthority.Open(clusterauthority.Config{
			Directory: source, ClusterID: "migration-set-cli", NodeID: "node-" + id,
			PeerNodeID: "peer-" + id, Incarnation: "migration-set-incarnation", Epoch: 9, Role: clusterauthority.Leader,
			Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1, Weighted: true,
		})
		if err != nil {
			t.Fatalf("open source %s: %v", id, err)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("close source %s: %v", id, err)
		}
		if _, err := clusterauthority.PlanAuthorityMigrationTo(source, clusterauthority.EngineHashiCorpRaft, time.Now().UTC()); err != nil {
			t.Fatalf("plan source %s: %v", id, err)
		}
		set.Members = append(set.Members, clusterauthority.AuthorityMigrationSetMember{
			ID: id, Source: source,
			Destination: filepath.Join(root, "destination", id, "authority"),
			Quarantine:  filepath.Join(root, "quarantine", id),
		})
	}
	raw, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	setPath := filepath.Join(root, "set.json")
	if err := os.WriteFile(setPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	prepare := &migrationAuthoritySetCommand{action: "prepare", setPath: setPath}
	if err := prepare.run(&output); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	var prepared clusterauthority.AuthorityMigrationSetResult
	if err := json.Unmarshal(output.Bytes(), &prepared); err != nil {
		t.Fatalf("decode prepare output: %v", err)
	}
	if prepared.Mode != "prepare" || len(prepared.Members) != 3 || prepared.SetDigest == "" {
		t.Fatalf("unexpected prepare result: %+v", prepared)
	}
	output.Reset()
	rollback := &migrationAuthoritySetCommand{action: "rollback", setPath: setPath}
	if err := rollback.run(&output); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var rolledBack clusterauthority.AuthorityMigrationSetResult
	if err := json.Unmarshal(output.Bytes(), &rolledBack); err != nil {
		t.Fatalf("decode rollback output: %v", err)
	}
	if rolledBack.Mode != "rollback" || len(rolledBack.Members) != 3 || rolledBack.SetDigest != prepared.SetDigest {
		t.Fatalf("unexpected rollback result: %+v", rolledBack)
	}
	for _, member := range rolledBack.Members {
		if member.Action != "rolled-back" {
			t.Fatalf("member %s action=%q", member.ID, member.Action)
		}
	}
}
