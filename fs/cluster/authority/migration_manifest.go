package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// The migration manifest records the exact source cut and the intended
// destination engine before an Authority directory may change consensus engine.
// It is written once, never replaced by a different migration, and is validated
// again at the engine gate. The manifest is an audit record, not an executor:
// it cannot copy data, and it does not make a destination engine usable.
const (
	authorityMigrationFile      = "authority-migration.json"
	authorityMigrationTemp      = ".authority-migration.tmp-"
	authorityMigrationFormat    = "compactfs-authority-migration"
	authorityMigrationFormatVer = uint32(1)
	maxMigrationManifestBytes   = int64(64 << 10)
	currentMigrationSequence    = uint64(1)
	migrationIdentityLength     = 32
	migrationDigestHexLength    = 64
	// Authority journal entryHash currently uses xxh3-128, whose canonical
	// lowercase representation is 32 hex characters.  Keep accepting the
	// historical 64-character cut shape as well so manifests remain forward
	// compatible if the journal hash widens.
	migrationHeadHashHexLength     = 32
	maxMigrationIdentityCharacters = 64
)

var (
	// ErrMigrationRequired means the requested engine differs from the marker
	// but no migration manifest authorizes the change. It wraps
	// ErrEngineConflict so existing callers still classify the refusal as an
	// engine conflict.
	ErrMigrationRequired = fmt.Errorf("%w: consensus engine change requires a migration manifest", ErrEngineConflict)

	// ErrMigrationMismatch means the manifest does not describe the cut and
	// marker currently on disk.
	ErrMigrationMismatch = errors.New("authority migration manifest does not match the directory")

	// ErrMigrationFork means a different migration manifest is already published.
	ErrMigrationFork = errors.New("authority migration manifest conflicts with the published one")

	// ErrMigrationPending means the manifest is valid but the database still
	// carries the source engine's applied state; an executor must produce the
	// destination database before the gate can switch the marker.
	ErrMigrationPending = errors.New("authority migration has not been applied to the database")

	migrationIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// MigrationEngine identifies one consensus engine and its record version.
type MigrationEngine struct {
	Engine  EngineID `json:"engine"`
	Version uint32   `json:"engine_version"`
}

// MigrationCut is the stable identity of the source Authority state at the cut
// that a migration claims to move. HeadHash binds the applied journal prefix;
// Last/Committed/Applied bind the record watermarks. A non-empty cut must carry
// its exact 32- or 64-character lower-case head hash; an empty cut must carry none.
type MigrationCut struct {
	Engine        EngineID `json:"engine"`
	EngineVersion uint32   `json:"engine_version"`
	ClusterID     string   `json:"cluster_id"`
	NodeID        string   `json:"node_id"`
	Incarnation   string   `json:"incarnation"`
	Epoch         uint64   `json:"epoch"`
	Last          uint64   `json:"last"`
	Committed     uint64   `json:"committed"`
	Applied       uint64   `json:"applied"`
	HeadHash      string   `json:"head_hash"`
}

// MigrationOperationToken is a caller-owned, durable hold token for the
// interval between a fenced source cut and an explicit rollback/clear action.
// It is carried inside MigrationFence so snapshots and restarts retain the
// hold without a second, non-snapshotted state record.
const migrationOperationTokenHexLength = sha256.Size * 2

func validateMigrationOperationToken(token string) error {
	if len(token) != migrationOperationTokenHexLength {
		return fmt.Errorf("%w: migration operation token must be %d lowercase hex characters", ErrMigrationMismatch, migrationOperationTokenHexLength)
	}
	if token != strings.ToLower(token) {
		return fmt.Errorf("%w: migration operation token must be lowercase hex", ErrMigrationMismatch)
	}
	if _, err := hex.DecodeString(token); err != nil {
		return fmt.Errorf("%w: invalid migration operation token: %v", ErrMigrationMismatch, err)
	}
	return nil
}

// AuthorityMigrationManifest is the canonical on-disk migration record.
type AuthorityMigrationManifest struct {
	Format        string          `json:"format"`
	FormatVersion uint32          `json:"format_version"`
	MigrationID   string          `json:"migration_id"`
	Sequence      uint64          `json:"sequence"`
	Source        MigrationCut    `json:"source"`
	SourceDigest  string          `json:"source_digest"`
	Destination   MigrationEngine `json:"destination"`
	CreatedAt     string          `json:"created_at"`
}

func (manifest AuthorityMigrationManifest) destinationEngine() consensusEngine {
	return consensusEngine{ID: manifest.Destination.Engine, Version: manifest.Destination.Version}
}

func (manifest AuthorityMigrationManifest) sourceEngine() consensusEngine {
	return consensusEngine{ID: manifest.Source.Engine, Version: manifest.Source.EngineVersion}
}

// validate enforces the canonical, closed schema. It intentionally accepts only
// the engines this build can open; a future HashiCorp engine must add its own id
// and open path together rather than being smuggled through the manifest.
func (manifest AuthorityMigrationManifest) validate() error {
	if manifest.Format != authorityMigrationFormat {
		return fmt.Errorf("%w: unsupported manifest format %q", ErrMigrationMismatch, manifest.Format)
	}
	if manifest.FormatVersion != authorityMigrationFormatVer {
		return fmt.Errorf("%w: unsupported manifest format version %d", ErrMigrationMismatch, manifest.FormatVersion)
	}
	if !migrationIDPattern.MatchString(manifest.MigrationID) {
		return fmt.Errorf("%w: invalid migration id %q", ErrMigrationMismatch, manifest.MigrationID)
	}
	if manifest.Sequence != currentMigrationSequence {
		return fmt.Errorf("%w: unsupported migration sequence %d (only the first migration of a directory is defined)", ErrMigrationMismatch, manifest.Sequence)
	}
	if err := validatePlayableEngine(manifest.sourceEngine()); err != nil {
		return err
	}
	if err := validatePlayableEngine(manifest.destinationEngine()); err != nil {
		return err
	}
	if manifest.sourceEngine() == manifest.destinationEngine() {
		return fmt.Errorf("%w: source and destination engine are identical", ErrMigrationMismatch)
	}
	if manifest.Source.ClusterID == "" || manifest.Source.NodeID == "" || manifest.Source.Incarnation == "" || manifest.Source.Epoch == 0 {
		return fmt.Errorf("%w: incomplete source identity", ErrMigrationMismatch)
	}
	if manifest.Source.Applied > manifest.Source.Committed || manifest.Source.Committed > manifest.Source.Last {
		return fmt.Errorf("%w: inconsistent source watermarks", ErrMigrationMismatch)
	}
	if manifest.Source.Applied != manifest.Source.Committed || manifest.Source.Committed != manifest.Source.Last {
		return fmt.Errorf("%w: migration source cut must be stable", ErrMigrationMismatch)
	}
	if manifest.Source.Last == 0 {
		if manifest.Source.HeadHash != "" {
			return fmt.Errorf("%w: empty source cut must not carry a head hash", ErrMigrationMismatch)
		}
	} else if !isMigrationHeadHash(manifest.Source.HeadHash) {
		return fmt.Errorf("%w: non-empty source cut requires a 32- or 64-character lower-case head hash", ErrMigrationMismatch)
	}
	if want := migrationIdentity(manifest.Source, manifest.destinationEngine()); manifest.MigrationID != want {
		return fmt.Errorf("%w: migration id does not cover the recorded cut", ErrMigrationMismatch)
	}
	digest, err := migrationSourceDigest(manifest.Source)
	if err != nil {
		return err
	}
	if manifest.SourceDigest != digest {
		return fmt.Errorf("%w: source digest does not cover the recorded cut", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, manifest.CreatedAt)
	if err != nil {
		return fmt.Errorf("%w: invalid created_at: %v", ErrMigrationMismatch, err)
	}
	if created.UTC().Format(time.RFC3339) != manifest.CreatedAt {
		return fmt.Errorf("%w: created_at is not canonical UTC", ErrMigrationMismatch)
	}
	return nil
}

func isMigrationHeadHash(value string) bool {
	return isLowerHex(value, migrationHeadHashHexLength) || isLowerHex(value, migrationDigestHexLength)
}

func validatePlayableEngine(engine consensusEngine) error {
	if engine.Version != EngineVersionV1 {
		return fmt.Errorf("%w: unsupported engine version %d", ErrMigrationMismatch, engine.Version)
	}
	switch engine.ID {
	case EngineWeightedRaft, EnginePairedAuthority, EngineHashiCorpRaft:
		return nil
	default:
		return fmt.Errorf("%w: engine %q cannot be opened by this build", ErrMigrationMismatch, engine.ID)
	}
}

func isLowerHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func migrationSourceDigest(cut MigrationCut) (string, error) {
	raw, err := json.Marshal(cut)
	if err != nil {
		return "", fmt.Errorf("%w: encode source cut: %v", ErrMigrationMismatch, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// ValidateAuthoritySnapshotImageAtMigrationCut verifies that an engine-neutral
// snapshot carries the exact application cut recorded by a migration
// manifest. The neutral image intentionally has no consensus-engine field, so
// the manifest still owns source/destination engine validation; this helper
// binds the shared cluster identity, source incarnation/epoch, watermarks and
// journal head before a future executor materializes engine-specific state.
// It is read-only and does not authorize a writer or prove a consensus WAL.
func ValidateAuthoritySnapshotImageAtMigrationCut(image AuthoritySnapshotImage, manifest AuthorityMigrationManifest) error {
	if err := manifest.validate(); err != nil {
		return err
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return fmt.Errorf("%w: snapshot image is invalid: %v", ErrMigrationMismatch, err)
	}
	want := manifest.Source
	if image.ClusterID != want.ClusterID ||
		image.SourceNodeID != want.NodeID ||
		image.SourceIncarnation != want.Incarnation ||
		image.SourceEpoch != want.Epoch ||
		image.Last != want.Last ||
		image.Committed != want.Committed ||
		image.Applied != want.Applied ||
		image.HeadHash != want.HeadHash {
		return fmt.Errorf("%w: snapshot image cut differs from migration source", ErrMigrationMismatch)
	}
	return nil
}

func validateStableMigrationStatus(status Status) error {
	if status.Pending || status.Applied != status.Committed || status.Committed != status.Last {
		return fmt.Errorf("%w: migration requires stable Authority cut (last=%d committed=%d applied=%d pending=%t)",
			ErrMigrationMismatch, status.Last, status.Committed, status.Applied, status.Pending)
	}
	return nil
}

func migrationCutFromStatus(status Status, engine consensusEngine) MigrationCut {
	return MigrationCut{
		Engine:        engine.ID,
		EngineVersion: engine.Version,
		ClusterID:     status.ClusterID,
		NodeID:        status.NodeID,
		Incarnation:   status.Incarnation,
		Epoch:         status.Epoch,
		Last:          status.Last,
		Committed:     status.Committed,
		Applied:       status.Applied,
		HeadHash:      status.HeadHash,
	}
}

func migrationIdentity(cut MigrationCut, destination consensusEngine) string {
	sum := sha256.Sum256([]byte(string(cut.Engine) + "/" + fmt.Sprint(cut.EngineVersion) + "\x00" +
		cut.ClusterID + "\x00" + cut.NodeID + "\x00" + cut.Incarnation + "\x00" +
		fmt.Sprint(cut.Epoch) + "\x00" + fmt.Sprint(cut.Last) + "\x00" + fmt.Sprint(cut.Committed) + "\x00" +
		fmt.Sprint(cut.Applied) + "\x00" + cut.HeadHash + "\x00" +
		string(destination.ID) + "/" + fmt.Sprint(destination.Version)))
	return hex.EncodeToString(sum[:])[:migrationIdentityLength]
}

// readAuthorityStatus opens an Authority bbolt database read-only and returns
// its persisted status without any engine interpretation.
func readAuthorityStatus(path string) (Status, error) {
	status, _, err := readAuthorityStatusAndStamp(path)
	return status, err
}

// migrationStamp is written by the destination engine's migration executor into
// the new database. It proves the replacement database was produced by a writer
// that saw this manifest, not by merely flipping the consensus label.
type migrationStamp struct {
	Format        string          `json:"format"`
	FormatVersion uint32          `json:"format_version"`
	MigrationID   string          `json:"migration_id"`
	SourceDigest  string          `json:"source_digest"`
	Destination   MigrationEngine `json:"destination"`
}

const (
	migrationStampFormat    = "compactfs-authority-migration-stamp"
	migrationStampFormatVer = uint32(1)
	migrationStampBucket    = "authority-migration-v1"
	migrationStampKey       = "applied"
)

func (stamp migrationStamp) validate() error {
	if stamp.Format != migrationStampFormat || stamp.FormatVersion != migrationStampFormatVer {
		return fmt.Errorf("%w: unsupported migration stamp", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(stamp.MigrationID) || !isLowerHex(stamp.SourceDigest, migrationDigestHexLength) {
		return fmt.Errorf("%w: invalid migration stamp identity", ErrMigrationMismatch)
	}
	if err := validatePlayableEngine(consensusEngine{ID: stamp.Destination.Engine, Version: stamp.Destination.Version}); err != nil {
		return err
	}
	return nil
}

func readAuthorityStatusAndStamp(path string) (Status, migrationStamp, error) {
	var status Status
	var stamp migrationStamp
	var found bool
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return status, stamp, fmt.Errorf("%w: open authority database: %v", ErrEngineIdentity, err)
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		state := tx.Bucket(stateBucket)
		if state == nil {
			return errors.New("missing authority state bucket")
		}
		raw := state.Get(stateKey)
		if raw == nil {
			return errors.New("missing authority state")
		}
		if err := json.Unmarshal(raw, &status); err != nil {
			return err
		}
		if bucket := tx.Bucket([]byte(migrationStampBucket)); bucket != nil {
			if raw := bucket.Get([]byte(migrationStampKey)); raw != nil {
				if err := json.Unmarshal(raw, &stamp); err != nil {
					return fmt.Errorf("decode migration stamp: %v", err)
				}
				found = true
			}
		}
		return nil
	})
	if err != nil {
		return Status{}, migrationStamp{}, fmt.Errorf("%w: read authority state: %v", ErrEngineIdentity, err)
	}
	if found {
		if err := stamp.validate(); err != nil {
			return Status{}, migrationStamp{}, err
		}
	}
	return status, stamp, nil
}

func engineIndicatedByStatus(status Status, engine consensusEngine) bool {
	return status.Consensus == consensusStatus(engine)
}

// PlanAuthorityMigration records the current cut and the requested destination
// engine. It never changes the engine marker or the database. The planning
// process must run while no Authority owns the directory; the directory lock is
// shared with the engine gate, but a live bolt writer will make the read-only
// inspection fail closed.
func PlanAuthorityMigration(directory string, destination consensusEngine, now time.Time) (AuthorityMigrationManifest, error) {
	var manifest AuthorityMigrationManifest
	if err := validatePlayableEngine(destination); err != nil {
		return manifest, err
	}
	release, err := lockAuthorityEngineDirectory(directory)
	if err != nil {
		return manifest, err
	}
	defer release()

	if err := inspectAuthorityDatabaseFile(directory); err != nil {
		return manifest, err
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil {
		return manifest, err
	}
	if !exists {
		return manifest, fmt.Errorf("%w: directory has no engine marker to migrate from", ErrMigrationRequired)
	}
	source, err := identity.consensusEngine()
	if err != nil {
		return manifest, err
	}
	if err := rejectForeignConsensusEngineForMigration(directory, source, destination); err != nil {
		return manifest, err
	}
	if source == destination {
		return manifest, fmt.Errorf("%w: source and destination engine are identical", ErrMigrationMismatch)
	}
	path := filepath.Join(directory, authorityDatabaseFileName)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return manifest, fmt.Errorf("%w: directory has no authority database to migrate", ErrMigrationMismatch)
	}
	status, err := readAuthorityStatus(path)
	if err != nil {
		return manifest, err
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return manifest, err
	}
	if !engineIndicatedByStatus(status, source) {
		return manifest, fmt.Errorf("%w: database %q does not indicate source engine %s", ErrMigrationMismatch, status.Consensus, source.ID)
	}
	cut := migrationCutFromStatus(status, source)
	manifest, err = newAuthorityMigrationManifest(cut, MigrationEngine{Engine: destination.ID, Version: destination.Version}, now)
	if err != nil {
		return AuthorityMigrationManifest{}, err
	}
	if err := publishAuthorityMigration(directory, manifest, nil); err != nil {
		return manifest, err
	}
	return manifest, nil
}

// newAuthorityMigrationManifest is a pure constructor shared by offline
// planning and the explicit live source observation. It performs no I/O and
// confers no source authentication, fence, stop or serving permission. Preserve
// the existing planner's UTC second precision, including zero-time behavior.
func newAuthorityMigrationManifest(cut MigrationCut, destination MigrationEngine, createdAt time.Time) (AuthorityMigrationManifest, error) {
	digest, err := migrationSourceDigest(cut)
	if err != nil {
		return AuthorityMigrationManifest{}, err
	}
	manifest := AuthorityMigrationManifest{
		Format: authorityMigrationFormat, FormatVersion: authorityMigrationFormatVer,
		MigrationID: migrationIdentity(cut, consensusEngine{ID: destination.Engine, Version: destination.Version}),
		Sequence:    currentMigrationSequence, Source: cut, SourceDigest: digest,
		Destination: destination, CreatedAt: createdAt.UTC().Format(time.RFC3339),
	}
	if err := manifest.validate(); err != nil {
		return AuthorityMigrationManifest{}, err
	}
	return manifest, nil
}

// PlanAuthorityMigrationTo is the public operator entry point for planning a
// consensus-engine migration. It keeps the internal consensusEngine type
// private while still routing every request through the same stable-cut and
// canonical-manifest checks as the Authority engine gate.
func PlanAuthorityMigrationTo(directory string, destination EngineID, now time.Time) (AuthorityMigrationManifest, error) {
	target := consensusEngine{ID: destination, Version: EngineVersionV1}
	if err := validatePlayableEngine(target); err != nil {
		return AuthorityMigrationManifest{}, err
	}
	return PlanAuthorityMigration(directory, target, now)
}

// readAuthorityMigration reads and validates the published manifest. A missing
// file is not an error.
func readAuthorityMigration(directory string) (AuthorityMigrationManifest, bool, error) {
	var manifest AuthorityMigrationManifest
	path := filepath.Join(directory, authorityMigrationFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return manifest, false, nil
	}
	if err != nil {
		return manifest, false, fmt.Errorf("%w: inspect manifest: %v", ErrMigrationMismatch, err)
	}
	if !info.Mode().IsRegular() {
		return manifest, false, fmt.Errorf("%w: manifest is %s, want regular non-symlink file", ErrMigrationMismatch, info.Mode().Type())
	}
	if info.Size() <= 0 || info.Size() > maxMigrationManifestBytes {
		return manifest, false, fmt.Errorf("%w: manifest size %d is outside 1..%d", ErrMigrationMismatch, info.Size(), maxMigrationManifestBytes)
	}
	file, err := os.Open(path)
	if err != nil {
		return manifest, false, fmt.Errorf("%w: open manifest: %v", ErrMigrationMismatch, err)
	}
	opened, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return manifest, false, fmt.Errorf("%w: stat manifest: %v", ErrMigrationMismatch, err)
	}
	if !os.SameFile(info, opened) || !opened.Mode().IsRegular() {
		_ = file.Close()
		return manifest, false, fmt.Errorf("%w: manifest changed while opening", ErrMigrationMismatch)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxMigrationManifestBytes+1))
	closeErr := file.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return manifest, false, fmt.Errorf("%w: read manifest: %v", ErrMigrationMismatch, err)
	}
	if int64(len(raw)) != info.Size() || len(raw) == 0 || int64(len(raw)) > maxMigrationManifestBytes {
		return manifest, false, fmt.Errorf("%w: manifest changed while reading", ErrMigrationMismatch)
	}
	manifest, err = decodeAuthorityMigration(raw)
	if err != nil {
		return manifest, false, err
	}
	return manifest, true, nil
}

// LoadAuthorityMigrationManifest loads the canonical, published migration
// manifest from an Authority directory. It is read-only and fail-closed: a
// missing manifest is an explicit migration requirement rather than an empty
// cut that a caller could accidentally bind to native state.
func LoadAuthorityMigrationManifest(directory string) (AuthorityMigrationManifest, error) {
	manifest, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return AuthorityMigrationManifest{}, err
	}
	if !exists {
		return AuthorityMigrationManifest{}, fmt.Errorf("%w: published manifest is missing", ErrMigrationRequired)
	}
	return manifest, nil
}

func decodeAuthorityMigration(raw []byte) (AuthorityMigrationManifest, error) {
	var manifest AuthorityMigrationManifest
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("%w: decode manifest: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return manifest, fmt.Errorf("%w: trailing manifest data: %v", ErrMigrationMismatch, err)
	}
	if err := manifest.validate(); err != nil {
		return manifest, err
	}
	canonical, err := json.Marshal(manifest)
	if err != nil {
		return manifest, fmt.Errorf("%w: encode manifest: %v", ErrMigrationMismatch, err)
	}
	if !bytes.Equal(raw, canonical) {
		return manifest, fmt.Errorf("%w: manifest is not canonical JSON", ErrMigrationMismatch)
	}
	return manifest, nil
}

// rejectDuplicateJSONKeys walks the document and rejects repeated object keys,
// which encoding/json silently resolves to the last value.
func rejectDuplicateJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := walkJSONValue(decoder); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return fmt.Errorf("trailing manifest data: %v", err)
	}
	return nil
}

func walkJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("manifest object key is not a string")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("duplicate manifest field %q", key)
			}
			seen[key] = struct{}{}
			if err := walkJSONValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim('}') {
			return errors.New("manifest object is not closed")
		}
	case '[':
		for decoder.More() {
			if err := walkJSONValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil {
			return err
		}
		if closing != json.Delim(']') {
			return errors.New("manifest array is not closed")
		}
	default:
		return fmt.Errorf("unexpected manifest delimiter %q", delim)
	}
	return nil
}

// publishAuthorityMigration uses the same temp/file-fsync/hard-link NOREPLACE
// discipline as the engine marker. A semantically identical manifest is
// idempotent; anything else is a fork.
func publishAuthorityMigration(directory string, manifest AuthorityMigrationManifest, hook enginePublishHook) error {
	if err := manifest.validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("%w: encode manifest: %v", ErrMigrationMismatch, err)
	}
	if len(raw) == 0 || int64(len(raw)) > maxMigrationManifestBytes {
		return fmt.Errorf("%w: encoded manifest size %d", ErrMigrationMismatch, len(raw))
	}
	path := filepath.Join(directory, authorityMigrationFile)
	temp, err := os.CreateTemp(directory, authorityMigrationTemp)
	if err != nil {
		return fmt.Errorf("%w: create manifest temp: %v", ErrMigrationMismatch, err)
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err := temp.Chmod(0600); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: chmod manifest temp: %v", ErrMigrationMismatch, err)
	}
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: write manifest temp: %v", ErrMigrationMismatch, err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: sync manifest temp: %v", ErrMigrationMismatch, err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("%w: close manifest temp: %v", ErrMigrationMismatch, err)
	}
	if hook != nil {
		hook("migration-temp-synced")
	}
	if err := os.Link(tempName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			existing, exists, readErr := readAuthorityMigration(directory)
			if readErr != nil {
				return readErr
			}
			if !exists || !sameMigrationIdentity(existing, manifest) {
				return fmt.Errorf("%w: a different migration is already published", ErrMigrationFork)
			}
			return nil
		}
		return fmt.Errorf("%w: publish manifest: %v", ErrMigrationMismatch, err)
	}
	if hook != nil {
		hook("migration-linked")
	}
	if err := utils.SyncDir(directory); err != nil {
		return fmt.Errorf("%w: sync manifest directory: %v", ErrMigrationMismatch, err)
	}
	return nil
}

// sameMigrationIdentity ignores CreatedAt so re-planning the same logical
// migration is idempotent while any change to source, cut, or destination is a
// fork.
func sameMigrationIdentity(left, right AuthorityMigrationManifest) bool {
	left.CreatedAt, right.CreatedAt = "", ""
	return left == right
}

// acceptEngineMigration is called by the engine gate when the marker differs
// from the requested engine. It requires a manifest that binds the current
// marker and cut, and a database that already carries the destination engine's
// applied state. Only then is the marker replaced.
func acceptEngineMigration(directory string, marker, want consensusEngine, hook enginePublishHook) error {
	manifest, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: directory engine is %s/v%d, requested %s/v%d", ErrMigrationRequired, marker.ID, marker.Version, want.ID, want.Version)
	}
	if manifest.sourceEngine() != marker {
		return fmt.Errorf("%w: manifest source %s/v%d, marker %s/v%d", ErrMigrationMismatch,
			manifest.Source.Engine, manifest.Source.EngineVersion, marker.ID, marker.Version)
	}
	if manifest.destinationEngine() != want {
		return fmt.Errorf("%w: manifest destination %s/v%d, requested %s/v%d", ErrEngineConflict,
			manifest.Destination.Engine, manifest.Destination.Version, want.ID, want.Version)
	}
	path := filepath.Join(directory, authorityDatabaseFileName)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: destination database is missing", ErrMigrationPending)
	}
	status, stamp, err := readAuthorityStatusAndStamp(path)
	if err != nil {
		return err
	}
	if !engineIndicatedByStatus(status, want) {
		if engineIndicatedByStatus(status, marker) {
			return fmt.Errorf("%w: database still indicates %s", ErrMigrationPending, marker.ID)
		}
		return fmt.Errorf("%w: database consensus %q is neither source nor destination", ErrMigrationMismatch, status.Consensus)
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return err
	}
	wantStamp := migrationStamp{
		Format:        migrationStampFormat,
		FormatVersion: migrationStampFormatVer,
		MigrationID:   manifest.MigrationID,
		SourceDigest:  manifest.SourceDigest,
		Destination:   manifest.Destination,
	}
	if stamp != wantStamp {
		if stamp == (migrationStamp{}) {
			return fmt.Errorf("%w: destination database carries no migration stamp", ErrMigrationPending)
		}
		return fmt.Errorf("%w: destination migration stamp differs from the manifest", ErrMigrationMismatch)
	}
	cut := migrationCutFromStatus(status, marker)
	if cut != manifest.Source {
		return fmt.Errorf("%w: database cut %+v differs from manifest %+v", ErrMigrationMismatch, cut, manifest.Source)
	}
	if err := replaceEngineIdentity(directory, engineIdentityFor(want), hook); err != nil {
		return err
	}
	return nil
}

// replaceEngineIdentity atomically replaces an existing marker after a
// validated migration. The new marker is fsynced before rename and the
// directory is fsynced after, so a crash leaves either the old or the new
// marker, both consistent with the already-converted database.
func replaceEngineIdentity(directory string, identity authorityEngineIdentity, hook enginePublishHook) error {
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
		hook("migration-marker-synced")
	}
	if err := os.Rename(tempName, path); err != nil {
		return fmt.Errorf("%w: replace marker: %v", ErrEngineIdentity, err)
	}
	if hook != nil {
		hook("migration-marker-replaced")
	}
	if err := utils.SyncDir(directory); err != nil {
		return fmt.Errorf("%w: sync marker directory: %v", ErrEngineIdentity, err)
	}
	return nil
}

// cleanupMigrationTemps removes stale temp files left by a crash before the
// hard link. It must only run under the directory lock.
func cleanupMigrationTemps(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("%w: list manifest temp files: %v", ErrMigrationMismatch, err)
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), authorityMigrationTemp) || !entry.Type().IsRegular() {
			continue
		}
		if err := os.Remove(filepath.Join(directory, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: remove stale manifest temp: %v", ErrMigrationMismatch, err)
		}
	}
	return nil
}
