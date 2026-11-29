package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/utils"
)

const (
	authorityEngineFile           = "authority-engine.json"
	authorityEngineTemp           = ".authority-engine.tmp-"
	authorityEngineFormat         = "compactfs-authority-engine"
	authorityEngineFormatVersion  = uint32(1)
	maxAuthorityEngineMarkerBytes = int64(64 << 10)
	authorityDatabaseFileName     = "authority.db"
	hashicorpEngineMarkerFileName = "engine-identity.json"
	hashicorpStoreFileName        = "raft.db"
	hashicorpSnapshotsDirName     = "snapshots"
	hashicorpBootstrapFile        = "bootstrap-state.json"
)

var (
	// ErrEngineIdentity means the persisted consensus engine marker or the
	// legacy journal's implied engine is unknown, corrupt or inconsistent.
	ErrEngineIdentity = errors.New("authority consensus engine identity mismatch")

	// ErrEngineConflict means the directory contains state owned by a different
	// consensus engine. No Authority marker or database is created in that case.
	ErrEngineConflict = errors.New("authority directory belongs to another consensus engine")
)

type consensusEngine struct {
	ID      EngineID
	Version uint32
}

var (
	weightedConsensusEngine  = consensusEngine{ID: EngineWeightedRaft, Version: EngineVersionV1}
	pairedConsensusEngine    = consensusEngine{ID: EnginePairedAuthority, Version: EngineVersionV1}
	hashicorpConsensusEngine = consensusEngine{ID: EngineHashiCorpRaft, Version: EngineVersionV1}
)

type authorityEngineIdentity struct {
	Format        string   `json:"format"`
	FormatVersion uint32   `json:"format_version"`
	Engine        EngineID `json:"engine"`
	EngineVersion uint32   `json:"engine_version"`
}

type enginePublishHook func(stage string)

func configuredConsensusEngine(cfg Config) (consensusEngine, error) {
	if cfg.Engine == "" {
		if cfg.EngineVersion != 0 {
			return consensusEngine{}, fmt.Errorf("%w: engine version requires an engine id", ErrEngineIdentity)
		}
		if cfg.Hashicorp != nil {
			return consensusEngine{}, fmt.Errorf("%w: HashiCorp runtime configuration requires an engine id", ErrEngineIdentity)
		}
		if cfg.Weighted {
			return weightedConsensusEngine, nil
		}
		return pairedConsensusEngine, nil
	}
	if cfg.EngineVersion != EngineVersionV1 {
		return consensusEngine{}, fmt.Errorf("%w: unsupported engine version %d", ErrEngineIdentity, cfg.EngineVersion)
	}
	switch cfg.Engine {
	case EngineWeightedRaft:
		if cfg.Hashicorp != nil {
			return consensusEngine{}, fmt.Errorf("%w: weighted engine forbids HashiCorp runtime configuration", ErrEngineIdentity)
		}
		if !cfg.Weighted {
			return consensusEngine{}, fmt.Errorf("%w: weighted engine requires Weighted=true", ErrEngineIdentity)
		}
		return weightedConsensusEngine, nil
	case EnginePairedAuthority:
		if cfg.Hashicorp != nil {
			return consensusEngine{}, fmt.Errorf("%w: paired engine forbids HashiCorp runtime configuration", ErrEngineIdentity)
		}
		if cfg.Weighted {
			return consensusEngine{}, fmt.Errorf("%w: paired engine requires Weighted=false", ErrEngineIdentity)
		}
		return pairedConsensusEngine, nil
	case EngineHashiCorpRaft:
		if cfg.Weighted {
			return consensusEngine{}, fmt.Errorf("%w: HashiCorp engine requires Weighted=false", ErrEngineIdentity)
		}
		if cfg.Hashicorp == nil {
			return consensusEngine{}, fmt.Errorf("%w: HashiCorp engine requires runtime configuration", ErrEngineIdentity)
		}
		if err := cfg.Hashicorp.validate(cfg); err != nil {
			return consensusEngine{}, err
		}
		return hashicorpConsensusEngine, nil
	default:
		return consensusEngine{}, fmt.Errorf("%w: unsupported engine %q", ErrEngineIdentity, cfg.Engine)
	}
}

func consensusEngineFromStatus(status Status) (consensusEngine, error) {
	switch status.Consensus {
	case string(EngineWeightedRaft):
		return weightedConsensusEngine, nil
	case string(EngineHashiCorpRaft):
		return hashicorpConsensusEngine, nil
	case "":
		return pairedConsensusEngine, nil
	default:
		return consensusEngine{}, fmt.Errorf("%w: unknown persisted consensus %q", ErrEngineIdentity, status.Consensus)
	}
}

func consensusStatus(engine consensusEngine) string {
	if engine.ID == EngineWeightedRaft || engine.ID == EngineHashiCorpRaft {
		return string(engine.ID)
	}
	return ""
}

func engineIdentityFor(engine consensusEngine) authorityEngineIdentity {
	return authorityEngineIdentity{
		Format:        authorityEngineFormat,
		FormatVersion: authorityEngineFormatVersion,
		Engine:        engine.ID,
		EngineVersion: engine.Version,
	}
}

func (identity authorityEngineIdentity) consensusEngine() (consensusEngine, error) {
	if err := identity.validate(); err != nil {
		return consensusEngine{}, err
	}
	return consensusEngine{ID: identity.Engine, Version: identity.EngineVersion}, nil
}

func (identity authorityEngineIdentity) validate() error {
	if identity.Format != authorityEngineFormat {
		return fmt.Errorf("%w: unsupported marker format %q", ErrEngineIdentity, identity.Format)
	}
	if identity.FormatVersion != authorityEngineFormatVersion {
		return fmt.Errorf("%w: unsupported marker format version %d", ErrEngineIdentity, identity.FormatVersion)
	}
	if identity.EngineVersion != EngineVersionV1 {
		return fmt.Errorf("%w: unsupported engine version %d", ErrEngineIdentity, identity.EngineVersion)
	}
	switch identity.Engine {
	case EngineWeightedRaft, EnginePairedAuthority, EngineHashiCorpRaft:
		return nil
	default:
		return fmt.Errorf("%w: unsupported engine %q", ErrEngineIdentity, identity.Engine)
	}
}

// ensureConsensusEngineOwnership binds directory to exactly one engine before
// Authority creates or opens authority.db. cfg is required when an unmarked
// legacy database already exists so its complete Authority identity can be
// checked without mutation.
func ensureConsensusEngineOwnership(directory string, want consensusEngine, cfg *Config) error {
	return ensureConsensusEngineOwnershipWithHook(directory, want, cfg, nil)
}

func ensureConsensusEngineOwnershipWithHook(directory string, want consensusEngine, cfg *Config, hook enginePublishHook) error {
	release, err := lockAuthorityEngineDirectory(directory)
	if err != nil {
		return err
	}
	defer release()

	if err := rejectForeignConsensusEngine(directory, want); err != nil {
		return err
	}
	if err := cleanupEngineMarkerTemps(directory); err != nil {
		return err
	}
	if err := cleanupMigrationTemps(directory); err != nil {
		return err
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil {
		return err
	}
	if exists {
		got, err := identity.consensusEngine()
		if err != nil {
			return err
		}
		if got != want {
			// A marker change is only legal through a published migration
			// manifest that binds the current cut and a database already
			// carrying the destination engine's applied state.
			if err := acceptEngineMigration(directory, got, want, hook); err != nil {
				return err
			}
			identity, exists, err = readEngineIdentity(directory)
			if err != nil {
				return err
			}
			if !exists {
				return fmt.Errorf("%w: marker disappeared during migration", ErrEngineIdentity)
			}
			if got, err = identity.consensusEngine(); err != nil {
				return err
			}
			if got != want {
				return fmt.Errorf("%w: migration left engine %s/v%d", ErrEngineIdentity, got.ID, got.Version)
			}
		}
		return inspectAuthorityDatabaseFile(directory)
	}
	if err := inspectUnmarkedAuthorityDatabase(directory, want, cfg); err != nil {
		return err
	}
	return writeEngineIdentity(directory, engineIdentityFor(want), hook)
}

func rejectForeignConsensusEngine(directory string, want consensusEngine) error {
	if want.ID == EngineHashiCorpRaft {
		if _, err := os.Lstat(filepath.Join(directory, "raft")); err == nil {
			return fmt.Errorf("%w: weighted Raft state raft/ is present", ErrEngineConflict)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect weighted Raft state: %v", ErrEngineConflict, err)
		}
		return nil
	}
	for _, name := range []string{
		hashicorpStateDirName,
		hashicorpEngineMarkerFileName,
		hashicorpStoreFileName,
		hashicorpSnapshotsDirName,
		hashicorpBootstrapFile,
	} {
		if _, err := os.Lstat(filepath.Join(directory, name)); err == nil {
			return fmt.Errorf("%w: HashiCorp state %s is present", ErrEngineConflict, name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect %s: %v", ErrEngineConflict, name, err)
		}
	}
	return nil
}

// rejectForeignConsensusEngineForMigration keeps the destination ownership
// check strict while allowing a planner to inspect the source engine's own
// durable state. A weighted source necessarily has raft/; that directory is
// evidence of the source engine, not HashiCorp target state, once the source
// marker has been read and validated. The normal engine-open gate continues to
// use rejectForeignConsensusEngine and therefore cannot switch in place.
func rejectForeignConsensusEngineForMigration(directory string, source, want consensusEngine) error {
	if want.ID == EngineHashiCorpRaft && source.ID == EngineWeightedRaft {
		for _, name := range []string{
			hashicorpStateDirName,
			hashicorpEngineMarkerFileName,
			hashicorpStoreFileName,
			hashicorpSnapshotsDirName,
			hashicorpBootstrapFile,
		} {
			if _, err := os.Lstat(filepath.Join(directory, name)); err == nil {
				return fmt.Errorf("%w: HashiCorp state %s is present", ErrEngineConflict, name)
			} else if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: inspect %s: %v", ErrEngineConflict, name, err)
			}
		}
		return nil
	}
	return rejectForeignConsensusEngine(directory, want)
}

func cleanupEngineMarkerTemps(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("%w: list marker temp files: %v", ErrEngineIdentity, err)
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), authorityEngineTemp) || !entry.Type().IsRegular() {
			continue
		}
		if err := os.Remove(filepath.Join(directory, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: remove stale marker temp: %v", ErrEngineIdentity, err)
		}
	}
	return nil
}

func inspectUnmarkedAuthorityDatabase(directory string, want consensusEngine, cfg *Config) error {
	if err := inspectAuthorityDatabaseFile(directory); err != nil {
		return err
	}
	path := filepath.Join(directory, authorityDatabaseFileName)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if cfg == nil {
		return fmt.Errorf("%w: existing unmarked authority database requires a config", ErrEngineIdentity)
	}
	status, err := inspectUnmarkedAuthorityStatus(path)
	if err != nil {
		return err
	}
	got, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%w: legacy journal engine is %s/v%d, requested %s/v%d",
			ErrEngineConflict, got.ID, got.Version, want.ID, want.Version)
	}
	if err := authorityConfigMatchesStatus(*cfg, status); err != nil {
		return err
	}
	return nil
}

func inspectAuthorityDatabaseFile(directory string) error {
	path := filepath.Join(directory, authorityDatabaseFileName)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: inspect authority database: %v", ErrEngineIdentity, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: authority database is %s, want regular non-symlink file", ErrEngineIdentity, info.Mode().Type())
	}
	return nil
}

func inspectUnmarkedAuthorityStatus(path string) (Status, error) {
	status, err := readAuthorityStatus(path)
	if err != nil {
		return Status{}, err
	}
	if status.Version != Version || status.ClusterID == "" || status.NodeID == "" || status.PeerNodeID == "" ||
		status.NodeID == status.PeerNodeID || status.Incarnation == "" || status.Epoch == 0 ||
		(status.Role != Leader && status.Role != Follower) {
		return Status{}, fmt.Errorf("%w: invalid unmarked authority identity", ErrEngineIdentity)
	}
	return status, nil
}

func authorityConfigMatchesStatus(cfg Config, status Status) error {
	if status.Version != Version || status.ClusterID != cfg.ClusterID || status.NodeID != cfg.NodeID ||
		status.PeerNodeID != cfg.PeerNodeID || status.Incarnation != cfg.Incarnation ||
		status.Epoch != cfg.Epoch || status.Role != cfg.Role {
		return fmt.Errorf("%w: persisted authority identity differs from config", ErrEngineIdentity)
	}
	return nil
}

func readEngineIdentity(directory string) (authorityEngineIdentity, bool, error) {
	path := filepath.Join(directory, authorityEngineFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return authorityEngineIdentity{}, false, nil
	}
	if err != nil {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: inspect marker: %v", ErrEngineIdentity, err)
	}
	if !info.Mode().IsRegular() {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: marker is %s, want regular file", ErrEngineIdentity, info.Mode().Type())
	}
	if info.Size() <= 0 || info.Size() > maxAuthorityEngineMarkerBytes {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: marker size %d is outside 1..%d", ErrEngineIdentity, info.Size(), maxAuthorityEngineMarkerBytes)
	}
	file, err := os.Open(path)
	if err != nil {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: open marker: %v", ErrEngineIdentity, err)
	}
	opened, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: stat marker: %v", ErrEngineIdentity, err)
	}
	if !os.SameFile(info, opened) || !opened.Mode().IsRegular() {
		_ = file.Close()
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: marker changed while opening", ErrEngineIdentity)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxAuthorityEngineMarkerBytes+1))
	closeErr := file.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: read marker: %v", ErrEngineIdentity, err)
	}
	if int64(len(raw)) != info.Size() || len(raw) == 0 || int64(len(raw)) > maxAuthorityEngineMarkerBytes {
		return authorityEngineIdentity{}, false, fmt.Errorf("%w: marker changed while reading", ErrEngineIdentity)
	}
	identity, err := decodeEngineIdentity(raw)
	if err != nil {
		return authorityEngineIdentity{}, false, err
	}
	return identity, true, nil
}

func decodeEngineIdentity(raw []byte) (authorityEngineIdentity, error) {
	var identity authorityEngineIdentity
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&identity); err != nil {
		return identity, fmt.Errorf("%w: decode marker: %v", ErrEngineIdentity, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return identity, fmt.Errorf("%w: trailing marker data: %v", ErrEngineIdentity, err)
	}
	if err := identity.validate(); err != nil {
		return identity, err
	}
	canonical, err := json.Marshal(identity)
	if err != nil {
		return identity, fmt.Errorf("%w: encode marker: %v", ErrEngineIdentity, err)
	}
	if !bytes.Equal(raw, canonical) {
		return identity, fmt.Errorf("%w: marker is not canonical JSON", ErrEngineIdentity)
	}
	return identity, nil
}

func writeEngineIdentity(directory string, identity authorityEngineIdentity, hook enginePublishHook) error {
	if err := identity.validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		return fmt.Errorf("%w: encode marker: %v", ErrEngineIdentity, err)
	}
	if len(raw) == 0 || int64(len(raw)) > maxAuthorityEngineMarkerBytes {
		return fmt.Errorf("%w: encoded marker size %d", ErrEngineIdentity, len(raw))
	}
	path := filepath.Join(directory, authorityEngineFile)
	temp, err := os.CreateTemp(directory, authorityEngineTemp)
	if err != nil {
		return fmt.Errorf("%w: create marker temp: %v", ErrEngineIdentity, err)
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err := temp.Chmod(0600); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: chmod marker temp: %v", ErrEngineIdentity, err)
	}
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: write marker temp: %v", ErrEngineIdentity, err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: sync marker temp: %v", ErrEngineIdentity, err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("%w: close marker temp: %v", ErrEngineIdentity, err)
	}
	if hook != nil {
		hook("temp-synced")
	}
	if err := os.Link(tempName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			got, exists, readErr := readEngineIdentity(directory)
			if readErr != nil {
				return readErr
			}
			if !exists || got != identity {
				return fmt.Errorf("%w: concurrent marker publication differs", ErrEngineIdentity)
			}
			return nil
		}
		return fmt.Errorf("%w: publish marker: %v", ErrEngineIdentity, err)
	}
	if hook != nil {
		hook("linked")
	}
	if err := utils.SyncDir(directory); err != nil {
		return fmt.Errorf("%w: sync marker directory: %v", ErrEngineIdentity, err)
	}
	return nil
}
