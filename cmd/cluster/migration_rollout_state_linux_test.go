//go:build linux

package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationRolloutStateRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "state-target")
	path := filepath.Join(root, "state")
	if err := os.WriteFile(target, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	_, exists, err := readMigrationRolloutState(path)
	if exists || !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("symlink state exists=%t err=%v", exists, err)
	}
}

func TestNewMigrationRolloutRejectsManagedPathAncestorSymlink(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(root, "outside")
	if err := os.MkdirAll(outside, 0700); err != nil {
		t.Fatal(err)
	}
	redirect := filepath.Join(root, "redirect")
	if err := os.Symlink(outside, redirect); err != nil {
		t.Fatal(err)
	}
	command := []string{os.Args[0], "-test.run=^TestMigrationRolloutCommandHelper$"}
	base := MigrationRolloutConfig{
		StatePath:                     filepath.Join(root, "state.json"),
		AuthoritySourceDirectory:      filepath.Join(root, "authority-source"),
		AuthorityDestinationDirectory: filepath.Join(root, "authority-destination"),
		NativeManifestPath:            filepath.Join(root, "native-manifest.json"),
		NativeDestinationDirectory:    filepath.Join(root, "native-destination"),
		AuthorityQuarantineDirectory:  filepath.Join(root, "authority-quarantine"),
		NativeQuarantineDirectory:     filepath.Join(root, "native-quarantine"),
		MetaQuiesceEvidencePath:       filepath.Join(root, "meta-evidence"),
		AuthQuiesceEvidencePath:       filepath.Join(root, "auth-evidence"),
		NativeDrainEvidencePath:       filepath.Join(root, "native-evidence"),
		Destination:                   clusterauthority.MigrationEngine{Engine: clusterauthority.EnginePairedAuthority, Version: 1},
		StopCommand:                   command,
		FenceCommand:                  command,
		StartCommand:                  command,
		ConfirmCommand:                command,
		RollbackCommand:               command,
	}
	tests := []struct {
		name string
		set  func(*MigrationRolloutConfig)
	}{
		{name: "state", set: func(cfg *MigrationRolloutConfig) { cfg.StatePath = filepath.Join(redirect, "state.json") }},
		{name: "meta evidence", set: func(cfg *MigrationRolloutConfig) {
			cfg.MetaQuiesceEvidencePath = filepath.Join(redirect, "meta-evidence")
		}},
		{name: "auth evidence", set: func(cfg *MigrationRolloutConfig) {
			cfg.AuthQuiesceEvidencePath = filepath.Join(redirect, "auth-evidence")
		}},
		{name: "native evidence", set: func(cfg *MigrationRolloutConfig) {
			cfg.NativeDrainEvidencePath = filepath.Join(redirect, "native-evidence")
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := base
			test.set(&cfg)
			if _, err := NewMigrationRollout(cfg); !errors.Is(err, ErrMigrationRollout) {
				t.Fatalf("ancestor symlink accepted: %v", err)
			}
			if entries, err := os.ReadDir(outside); err != nil {
				t.Fatal(err)
			} else if len(entries) != 0 {
				t.Fatalf("managed path created files outside configured root: %v", entries)
			}
		})
	}
}
