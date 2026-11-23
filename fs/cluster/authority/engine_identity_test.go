package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func engineTestConfig(directory string, engine consensusEngine) Config {
	return Config{
		Directory: directory, ClusterID: "engine-cluster", NodeID: "node-a", PeerNodeID: "node-b",
		Incarnation: "engine-incarnation", Epoch: 7, Role: Leader,
		Engine: engine.ID, EngineVersion: engine.Version, Weighted: engine == weightedConsensusEngine,
	}
}

func writeLegacyAuthorityDatabase(t *testing.T, cfg Config, consensus string) {
	t.Helper()
	if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.Directory, authorityDatabaseFileName)
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 0})
	if err != nil {
		t.Fatal(err)
	}
	status := Status{
		Version: Version, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, PeerNodeID: cfg.PeerNodeID,
		Incarnation: cfg.Incarnation, Epoch: cfg.Epoch, Role: cfg.Role, Consensus: consensus,
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(stateBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(entriesBucket); err != nil {
			return err
		}
		return putState(tx, status)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		t.Fatal(err)
	}
	if err := utils.SyncDir(cfg.Directory); err != nil {
		t.Fatal(err)
	}
}

func testFileSHA256(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func TestAuthorityEngineMarkerCanonicalAndStrict(t *testing.T) {
	weighted := engineIdentityFor(weightedConsensusEngine)
	const canonical = `{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":1}`
	dir := t.TempDir()
	if err := writeEngineIdentity(dir, weighted, nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, authorityEngineFile)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != canonical {
		t.Fatalf("marker=%q, want canonical %q", raw, canonical)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("marker mode=%o, want 600", info.Mode().Perm())
	}
	loaded, exists, err := readEngineIdentity(dir)
	if err != nil || !exists || loaded != weighted {
		t.Fatalf("loaded=%+v exists=%t err=%v", loaded, exists, err)
	}

	invalid := map[string]string{
		"leading whitespace":  " " + canonical,
		"trailing newline":    canonical + "\n",
		"trailing value":      canonical + `{}`,
		"unknown field":       `{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":1,"extra":0}`,
		"duplicate field":     `{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":1,"engine":"weighted-raft"}`,
		"unknown format":      `{"format":"other","format_version":1,"engine":"weighted-raft","engine_version":1}`,
		"unknown format v":    `{"format":"compactfs-authority-engine","format_version":2,"engine":"weighted-raft","engine_version":1}`,
		"unknown engine":      `{"format":"compactfs-authority-engine","format_version":1,"engine":"hashicorp-raft-v1","engine_version":1}`,
		"unknown engine v":    `{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":2}`,
		"missing all fields":  `{}`,
		"JSON null":           `null`,
		"truncated":           canonical[:len(canonical)-1],
		"case-changed engine": `{"format":"compactfs-authority-engine","format_version":1,"engine":"Weighted-Raft","engine_version":1}`,
	}
	for name, contents := range invalid {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, authorityEngineFile), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := readEngineIdentity(dir); !errors.Is(err, ErrEngineIdentity) {
				t.Fatalf("err=%v", err)
			}
		})
	}

	t.Run("empty", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, authorityEngineFile), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readEngineIdentity(dir); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("oversize", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, authorityEngineFile), make([]byte, maxAuthorityEngineMarkerBytes+1), 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readEngineIdentity(dir); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("symlink", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.json")
		if err := os.WriteFile(target, []byte(canonical), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, authorityEngineFile)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readEngineIdentity(dir); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
	})
}

func TestAuthorityEngineResolutionIsExplicitAndCompatible(t *testing.T) {
	weighted, err := configuredConsensusEngine(Config{Weighted: true})
	if err != nil || weighted != weightedConsensusEngine {
		t.Fatalf("legacy weighted resolution=%+v err=%v", weighted, err)
	}
	paired, err := configuredConsensusEngine(Config{})
	if err != nil || paired != pairedConsensusEngine {
		t.Fatalf("legacy paired resolution=%+v err=%v", paired, err)
	}
	explicit, err := configuredConsensusEngine(Config{Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, Weighted: true})
	if err != nil || explicit != weightedConsensusEngine {
		t.Fatalf("explicit weighted resolution=%+v err=%v", explicit, err)
	}
	for name, cfg := range map[string]Config{
		"version without id": {EngineVersion: EngineVersionV1},
		"missing version":    {Engine: EngineWeightedRaft, Weighted: true},
		"unknown version":    {Engine: EngineWeightedRaft, EngineVersion: 2, Weighted: true},
		"unknown id":         {Engine: "future-engine", EngineVersion: EngineVersionV1},
		"weighted flag":      {Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1},
		"paired flag":        {Engine: EnginePairedAuthority, EngineVersion: EngineVersionV1, Weighted: true},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := configuredConsensusEngine(cfg); !errors.Is(err, ErrEngineIdentity) {
				t.Fatalf("err=%v", err)
			}
		})
	}

	status := Status{Consensus: string(EngineWeightedRaft)}
	got, err := restoredConsensusEngine(RestoreOptions{Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1}, status)
	if err != nil || got != weightedConsensusEngine {
		t.Fatalf("restore resolution=%+v err=%v", got, err)
	}
	if _, err := restoredConsensusEngine(RestoreOptions{Engine: EnginePairedAuthority, EngineVersion: EngineVersionV1}, status); !errors.Is(err, ErrEngineConflict) {
		t.Fatalf("cross-engine restore err=%v", err)
	}
}

func TestAuthorityOpenBackfillsRealLegacyJournals(t *testing.T) {
	for _, engine := range []consensusEngine{weightedConsensusEngine, pairedConsensusEngine} {
		t.Run(string(engine.ID), func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			cfg := engineTestConfig(directory, engine)
			writeLegacyAuthorityDatabase(t, cfg, consensusStatus(engine))
			a, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			identity, exists, err := readEngineIdentity(directory)
			if err != nil || !exists || identity != engineIdentityFor(engine) {
				t.Fatalf("backfilled marker=%+v exists=%t err=%v", identity, exists, err)
			}
			reopened, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAuthorityOpenRejectsInvalidUnmarkedJournalWithoutMutation(t *testing.T) {
	t.Run("unknown consensus", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "authority")
		cfg := engineTestConfig(directory, weightedConsensusEngine)
		writeLegacyAuthorityDatabase(t, cfg, "future-consensus")
		database := filepath.Join(directory, authorityDatabaseFileName)
		before := testFileSHA256(t, database)
		if _, err := Open(cfg); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
		if after := testFileSHA256(t, database); after != before {
			t.Fatalf("rejected database changed: before=%s after=%s", before, after)
		}
		if _, err := os.Lstat(filepath.Join(directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rejected journal received marker: %v", err)
		}
	})

	t.Run("cross engine", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "authority")
		weightedCfg := engineTestConfig(directory, weightedConsensusEngine)
		writeLegacyAuthorityDatabase(t, weightedCfg, consensusStatus(weightedConsensusEngine))
		database := filepath.Join(directory, authorityDatabaseFileName)
		before := testFileSHA256(t, database)
		pairedCfg := engineTestConfig(directory, pairedConsensusEngine)
		if _, err := Open(pairedCfg); !errors.Is(err, ErrEngineConflict) {
			t.Fatalf("err=%v", err)
		}
		if after := testFileSHA256(t, database); after != before {
			t.Fatalf("cross-engine rejection changed database: before=%s after=%s", before, after)
		}
		if _, err := os.Lstat(filepath.Join(directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("cross-engine rejection received marker: %v", err)
		}
	})

	t.Run("config identity differs", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "authority")
		cfg := engineTestConfig(directory, weightedConsensusEngine)
		writeLegacyAuthorityDatabase(t, cfg, consensusStatus(weightedConsensusEngine))
		cfg.Epoch++
		if _, err := Open(cfg); !errors.Is(err, ErrEngineIdentity) && !strings.Contains(err.Error(), "persisted authority identity differs") {
			t.Fatalf("err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("identity mismatch received marker: %v", err)
		}
	})

	t.Run("corrupt bbolt", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "authority")
		if err := os.MkdirAll(directory, 0700); err != nil {
			t.Fatal(err)
		}
		database := filepath.Join(directory, authorityDatabaseFileName)
		if err := os.WriteFile(database, []byte("not a bbolt database"), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := engineTestConfig(directory, weightedConsensusEngine)
		if _, err := Open(cfg); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("corrupt journal received marker: %v", err)
		}
	})
}

func TestAuthorityOpenRejectsForeignAndUnsafeDirectoryState(t *testing.T) {
	foreign := map[string]func(string) error{
		hashicorpEngineMarkerFileName: func(dir string) error {
			return os.WriteFile(filepath.Join(dir, hashicorpEngineMarkerFileName), []byte("{}"), 0600)
		},
		hashicorpStoreFileName: func(dir string) error {
			return os.WriteFile(filepath.Join(dir, hashicorpStoreFileName), []byte("raft"), 0600)
		},
		hashicorpSnapshotsDirName: func(dir string) error {
			return os.Mkdir(filepath.Join(dir, hashicorpSnapshotsDirName), 0700)
		},
		hashicorpBootstrapFile: func(dir string) error {
			return os.WriteFile(filepath.Join(dir, hashicorpBootstrapFile), []byte("{}"), 0600)
		},
	}
	for name, create := range foreign {
		t.Run(name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			if err := create(directory); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(engineTestConfig(directory, weightedConsensusEngine)); !errors.Is(err, ErrEngineConflict) {
				t.Fatalf("err=%v", err)
			}
			for _, path := range []string{authorityEngineFile, authorityDatabaseFileName} {
				if _, err := os.Lstat(filepath.Join(directory, path)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("foreign state created %s: %v", path, err)
				}
			}
		})
	}

	t.Run("symlink database", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "authority")
		cfg := engineTestConfig(directory, weightedConsensusEngine)
		writeLegacyAuthorityDatabase(t, cfg, consensusStatus(weightedConsensusEngine))
		os.Remove(filepath.Join(directory, authorityDatabaseFileName))
		target := filepath.Join(t.TempDir(), "target.db")
		if err := os.WriteFile(target, []byte("target"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(directory, authorityDatabaseFileName)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(cfg); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
		if body, err := os.ReadFile(target); err != nil || string(body) != "target" {
			t.Fatalf("symlink target changed body=%q err=%v", body, err)
		}
	})
}

func authorityImageForEngine(t *testing.T, engine consensusEngine) []byte {
	t.Helper()
	cfg := engineTestConfig(filepath.Join(t.TempDir(), "source-authority"), engine)
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err := a.Export(&image); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	return image.Bytes()
}

func TestAuthorityRestoreEntrancesPublishCanonicalEngineMarker(t *testing.T) {
	source := engineTestConfig(filepath.Join(t.TempDir(), "source"), weightedConsensusEngine)
	image := authorityImageForEngine(t, weightedConsensusEngine)

	t.Run("restore record", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "restored")
		opts := RestoreOptions{
			NodeID: "restore-a", PeerNodeID: "restore-b", Incarnation: "restored-incarnation", Epoch: source.Epoch + 1,
			Role: Leader, Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		}
		if _, err := RestoreRecord(bytes.NewReader(image), directory, opts); err != nil {
			t.Fatal(err)
		}
		identity, exists, err := readEngineIdentity(directory)
		if err != nil || !exists || identity != engineIdentityFor(weightedConsensusEngine) {
			t.Fatalf("marker=%+v exists=%t err=%v", identity, exists, err)
		}
	})

	t.Run("replica restore", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "replica")
		opts := RestoreOptions{
			NodeID: source.PeerNodeID, PeerNodeID: source.NodeID, Incarnation: source.Incarnation, Epoch: source.Epoch,
			Role: Follower, Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		}
		if _, err := ReplicaRestoreExactGeneration(bytes.NewReader(image), directory, opts); err != nil {
			t.Fatal(err)
		}
		identity, exists, err := readEngineIdentity(directory)
		if err != nil || !exists || identity != engineIdentityFor(weightedConsensusEngine) {
			t.Fatalf("marker=%+v exists=%t err=%v", identity, exists, err)
		}
	})

	t.Run("explicit mismatch removes fresh directory", func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "rejected")
		opts := RestoreOptions{
			NodeID: "restore-a", PeerNodeID: "restore-b", Incarnation: "restored-incarnation", Epoch: source.Epoch + 1,
			Role: Leader, Engine: EnginePairedAuthority, EngineVersion: EngineVersionV1,
		}
		if _, err := RestoreRecord(bytes.NewReader(image), directory, opts); !errors.Is(err, ErrEngineConflict) {
			t.Fatalf("err=%v", err)
		}
		if _, err := os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed restore directory remains: %v", err)
		}
	})
}

func authoritySnapshotBaseFixture(t *testing.T) (Config, raft.Snapshot) {
	t.Helper()
	cfg := snapshotBaseTestConfig(t.TempDir(), "snapshot-destination")
	cfg.Engine, cfg.EngineVersion, cfg.Weighted = EngineWeightedRaft, EngineVersionV1, true
	entries := snapshotBaseTestMutations(2)
	payload := snapshotBaseTestPayload(t, cfg, "snapshot-source", entries, []string{"alpha", "beta"})
	return cfg, snapshotBaseTestSnapshot(t, payload)
}

func TestAuthoritySnapshotBaseOwnershipGateAndMarker(t *testing.T) {
	t.Run("foreign HashiCorp marker", func(t *testing.T) {
		cfg, snapshot := authoritySnapshotBaseFixture(t)
		if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cfg.Directory, hashicorpEngineMarkerFileName), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := InstallSnapshotBase(t.Context(), cfg, snapshot); !errors.Is(err, ErrEngineConflict) {
			t.Fatalf("err=%v", err)
		}
		for _, path := range []string{authorityEngineFile, authorityDatabaseFileName} {
			if _, err := os.Lstat(filepath.Join(cfg.Directory, path)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected install created %s: %v", path, err)
			}
		}
	})

	t.Run("paired config rejects CPFSAUS1 base", func(t *testing.T) {
		cfg, snapshot := authoritySnapshotBaseFixture(t)
		cfg.Engine, cfg.EngineVersion, cfg.Weighted = EnginePairedAuthority, EngineVersionV1, false
		if _, err := InstallSnapshotBase(t.Context(), cfg, snapshot); !errors.Is(err, ErrEngineIdentity) {
			t.Fatalf("err=%v", err)
		}
		if _, err := os.Lstat(cfg.Directory); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rejected paired base created directory: %v", err)
		}
	})

	invalidMarker := map[string]func(string) error{
		"unknown version": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, authorityEngineFile), []byte(`{"format":"compactfs-authority-engine","format_version":2,"engine":"weighted-raft","engine_version":1}`), 0600)
		},
		"wrong engine": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, authorityEngineFile), []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"paired-authority","engine_version":1}`), 0600)
		},
		"symlink marker": func(dir string) error {
			target := filepath.Join(dir, "marker-target")
			if err := os.WriteFile(target, []byte(`{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":1}`), 0600); err != nil {
				return err
			}
			return os.Symlink(target, filepath.Join(dir, authorityEngineFile))
		},
	}
	for name, create := range invalidMarker {
		t.Run(name, func(t *testing.T) {
			cfg, snapshot := authoritySnapshotBaseFixture(t)
			if err := os.MkdirAll(cfg.Directory, 0700); err != nil {
				t.Fatal(err)
			}
			if err := create(cfg.Directory); err != nil {
				t.Fatal(err)
			}
			_, err := InstallSnapshotBase(t.Context(), cfg, snapshot)
			if !errors.Is(err, ErrEngineIdentity) && !errors.Is(err, ErrEngineConflict) {
				t.Fatalf("err=%v", err)
			}
			if _, err := os.Lstat(filepath.Join(cfg.Directory, authorityDatabaseFileName)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected install created authority database: %v", err)
			}
		})
	}

	t.Run("OpenWithSnapshot publishes marker before success", func(t *testing.T) {
		cfg, snapshot := authoritySnapshotBaseFixture(t)
		a, err := OpenWithSnapshot(t.Context(), cfg, &snapshot)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		identity, exists, err := readEngineIdentity(cfg.Directory)
		if err != nil || !exists || identity != engineIdentityFor(weightedConsensusEngine) {
			t.Fatalf("marker=%+v exists=%t err=%v", identity, exists, err)
		}
	})
}

func TestWeightedGenesisRejectsPairedSource(t *testing.T) {
	image := authorityImageForEngine(t, pairedConsensusEngine)
	cfg := raft.Config{
		Directory: t.TempDir(), ClusterID: "new-weighted-group", NodeID: "a",
		Members: []raft.Member{{ID: "a", Weight: 1, Priority: 1}},
	}
	if err := InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(image)); !errors.Is(err, ErrEngineConflict) {
		t.Fatalf("err=%v", err)
	}
}
