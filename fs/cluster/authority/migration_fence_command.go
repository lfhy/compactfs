package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

const (
	migrationFenceCommandFormat  = "compactfs-authority-migration-fence-command"
	migrationFenceCommandVersion = uint32(1)
	// migrationFenceCommandHoldVersion is an additive command shape: a fresh
	// install may carry the exact operation hold token so the fence and the
	// token become durable in one consensus entry. Version 1 records remain
	// valid and unchanged; a v1 reader fails closed on the v2 shape.
	migrationFenceCommandHoldVersion = uint32(2)
	// migrationFenceCommandEvidenceVersion is the additive v2 shape that also
	// carries the canonical owner-barrier proof captured before the fence and
	// hold were proposed. Version 2 remains unchanged and valid; a v2-only
	// reader fails closed on the v3 evidence field.
	migrationFenceCommandEvidenceVersion = uint32(3)
	migrationFenceCommandInstall         = "install"
	migrationFenceCommandClear           = "clear"
	migrationControlFormat               = "compactfs-authority-migration-control"
	migrationControlVersion              = uint32(1)
	// migrationControlEvidenceVersion marks a control marker that also retains
	// the owner evidence of an atomic fence/hold. Markers without evidence keep
	// the original version so existing snapshots stay readable.
	migrationControlEvidenceVersion = uint32(2)
)

func validMigrationControlVersion(version uint32) bool {
	return version == migrationControlVersion || version == migrationControlEvidenceVersion
}

var (
	errMigrationFenceCommand = errors.New("invalid migration fence control command")
	migrationControlKey      = []byte("last")
)

// migrationFenceCommand is a consensus control record. It is deliberately
// separate from Entry: installing or clearing a fence must not move the
// application journal cut that the fence names.
type migrationFenceCommand struct {
	Format      string          `json:"format"`
	Version     uint32          `json:"version"`
	Operation   string          `json:"operation"`
	MigrationID string          `json:"migration_id,omitempty"`
	Fence       *MigrationFence `json:"fence,omitempty"`
	// HoldToken authenticates an in-place operation-token transition. It is
	// empty for ordinary fence install/clear and for a hold begin it matches
	// Fence.OperationToken; for release it names the token being removed.
	HoldToken string `json:"hold_token,omitempty"`
	// Evidence is the bounded canonical owner-barrier proof sampled by the
	// serving generation that installed this fence and hold. Persisting it in
	// the same consensus entry lets a lost Begin response be resumed without a
	// live generation. It is only valid on an install that carries HoldToken.
	Evidence json.RawMessage `json:"evidence,omitempty"`
}

type migrationFenceControlMetadata struct {
	Index         uint64
	Term          uint64
	PayloadSHA256 string
}

type migrationFenceControlRecord struct {
	Format        string          `json:"format"`
	Version       uint32          `json:"version"`
	Engine        EngineID        `json:"engine"`
	EngineVersion uint32          `json:"engine_version"`
	Operation     string          `json:"operation"`
	MigrationID   string          `json:"migration_id"`
	FenceSHA256   string          `json:"fence_sha256,omitempty"`
	Evidence      json.RawMessage `json:"evidence,omitempty"`
	Index         uint64          `json:"index"`
	Term          uint64          `json:"term"`
	PayloadSHA256 string          `json:"payload_sha256,omitempty"`
}

func (r migrationFenceControlRecord) snapshot() *SnapshotFenceControl {
	control := &SnapshotFenceControl{Format: r.Format, Version: r.Version, Engine: r.Engine,
		EngineVersion: r.EngineVersion, Operation: r.Operation, MigrationID: r.MigrationID,
		FenceSHA256: r.FenceSHA256, Index: r.Index, Term: r.Term, PayloadSHA256: r.PayloadSHA256}
	if len(r.Evidence) != 0 {
		control.Evidence = append(json.RawMessage(nil), r.Evidence...)
	}
	return control
}

func (a *Authority) migrationFenceSnapshotControl(fence MigrationFence) (*SnapshotFenceControl, error) {
	var record migrationFenceControlRecord
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationControlBucket)
		if bucket == nil || len(bucket.Get(migrationControlKey)) == 0 {
			return errors.New("migration fence control marker is missing")
		}
		return decodeDurableMigrationFenceControl(bucket.Get(migrationControlKey), &record)
	})
	if err != nil {
		return nil, err
	}
	control := record.snapshot()
	image := AuthoritySnapshotImage{ClusterID: fence.Source.ClusterID, SourceNodeID: fence.Source.NodeID,
		SourceIncarnation: fence.Source.Incarnation, SourceEpoch: fence.Source.Epoch,
		Last: fence.Source.Last, Committed: fence.Source.Committed, Applied: fence.Source.Applied,
		HeadHash: fence.Source.HeadHash, Fence: &fence, FenceControl: control}
	if err := validateSnapshotFence(image); err != nil {
		return nil, err
	}
	return control, nil
}

func putSnapshotFenceTx(tx *bolt.Tx, fence *MigrationFence, control *SnapshotFenceControl) error {
	if fence == nil {
		return nil
	}
	if control == nil {
		return errors.New("snapshot fence control marker is missing")
	}
	image := AuthoritySnapshotImage{ClusterID: fence.Source.ClusterID, SourceNodeID: fence.Source.NodeID,
		SourceIncarnation: fence.Source.Incarnation, SourceEpoch: fence.Source.Epoch,
		Last: fence.Source.Last, Committed: fence.Source.Committed, Applied: fence.Source.Applied,
		HeadHash: fence.Source.HeadHash, Fence: fence, FenceControl: control}
	if err := validateSnapshotFence(image); err != nil {
		return err
	}
	bucket, err := tx.CreateBucketIfNotExists(migrationFenceBucket)
	if err != nil {
		return err
	}
	if raw := bucket.Get(migrationFenceKey); len(raw) != 0 {
		var current MigrationFence
		if err := decodeDurableMigrationFence(raw, &current); err != nil {
			return err
		}
		if current != *fence {
			return fmt.Errorf("%w: snapshot fence differs from the durable local fence", ErrMigrationMismatch)
		}
	}
	rawFence, err := json.Marshal(fence)
	if err != nil {
		return err
	}
	if err := bucket.Put(migrationFenceKey, rawFence); err != nil {
		return err
	}
	rawControl, err := json.Marshal(control)
	if err != nil {
		return err
	}
	controlBucket, err := tx.CreateBucketIfNotExists(migrationControlBucket)
	if err != nil {
		return err
	}
	return controlBucket.Put(migrationControlKey, rawControl)
}

func (a *Authority) persistSnapshotFence(fence *MigrationFence, control *SnapshotFenceControl, status Status) error {
	if fence == nil {
		return nil
	}
	if current, ok := a.migrationFenceSnapshot(); ok && current != *fence {
		return fmt.Errorf("%w: snapshot fence differs from the durable local fence", ErrMigrationMismatch)
	}
	if err := a.validateSnapshotFenceRestore(fence, control, status); err != nil {
		return err
	}
	if err := a.db.Update(func(tx *bolt.Tx) error { return putSnapshotFenceTx(tx, fence, control) }); err != nil {
		return err
	}
	a.mu.Lock()
	copy := *fence
	a.migrationFence = &copy
	weighted, hashicorp := a.raft, a.hashicorp
	a.mu.Unlock()
	if weighted != nil {
		weighted.activeTerm.Store(0)
	}
	if hashicorp != nil {
		hashicorp.activeTerm.Store(0)
		hashicorp.suspended.Store(true)
	}
	return nil
}

func (a *Authority) validateSnapshotFenceRestore(fence *MigrationFence, control *SnapshotFenceControl, status Status) error {
	current, active := a.migrationFenceSnapshot()
	if active {
		if fence == nil || current != *fence {
			return fmt.Errorf("%w: local migration fence differs from snapshot", ErrMigrationMismatch)
		}
	}
	if fence != nil {
		if err := validateSnapshotFence(AuthoritySnapshotImage{
			AuthorityVersion: status.Version, ClusterID: fence.Source.ClusterID, SourceNodeID: fence.Source.NodeID,
			SourceIncarnation: fence.Source.Incarnation, SourceEpoch: fence.Source.Epoch,
			Last: fence.Source.Last, Committed: fence.Source.Committed, Applied: fence.Source.Applied,
			HeadHash: fence.Source.HeadHash, Fence: fence, FenceControl: control,
		}); err != nil {
			return err
		}
		engine, err := consensusEngineFromStatus(status)
		if err != nil {
			return err
		}
		owner := MigrationEngine{Engine: control.Engine, Version: control.EngineVersion}
		local := MigrationEngine{Engine: engine.ID, Version: engine.Version}
		// Normal replication restores the original control owner. Neutral
		// migration images may also be installed into their explicit target;
		// their source control marker remains provenance, not target authority.
		if local != owner && local != fence.Destination {
			return fmt.Errorf("%w: snapshot fence belongs to neither local control owner nor target", ErrMigrationMismatch)
		}
	}
	return nil
}

func migrationFenceDigest(fence MigrationFence) (string, error) {
	raw, err := json.Marshal(fence)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func migrationFencePayloadDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func migrationFenceCommandRecord(command migrationFenceCommand, metadata migrationFenceControlMetadata, engine consensusEngine) (migrationFenceControlRecord, error) {
	record := migrationFenceControlRecord{
		Format: migrationControlFormat, Version: migrationControlVersion,
		Engine: engine.ID, EngineVersion: engine.Version,
		Operation: command.Operation, MigrationID: command.MigrationID,
		Index: metadata.Index, Term: metadata.Term, PayloadSHA256: metadata.PayloadSHA256,
	}
	if command.Fence != nil {
		digest, err := migrationFenceDigest(*command.Fence)
		if err != nil {
			return record, err
		}
		record.MigrationID = command.Fence.MigrationID
		record.FenceSHA256 = digest
		if len(command.Evidence) != 0 {
			record.Evidence = append(json.RawMessage(nil), command.Evidence...)
			record.Version = migrationControlEvidenceVersion
		}
	}
	return record, nil
}

func encodeMigrationFenceCommand(command migrationFenceCommand) ([]byte, error) {
	if err := validateMigrationFenceCommand(command); err != nil {
		return nil, err
	}
	return json.Marshal(command)
}

// decodeMigrationFenceCommand returns recognized=true when the JSON carries
// this command's format marker. A malformed recognized command is an error;
// callers must not fall back to treating it as a journal Entry.
func decodeMigrationFenceCommand(data []byte) (command migrationFenceCommand, recognized bool, err error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return command, false, err
	}
	var marker struct {
		Format string `json:"format"`
	}
	if err := json.Unmarshal(data, &marker); err != nil {
		return command, false, fmt.Errorf("%w: decode marker: %v", errMigrationFenceCommand, err)
	}
	if marker.Format != migrationFenceCommandFormat {
		return command, false, nil
	}
	for key := range fields {
		switch key {
		case "format", "version", "operation", "migration_id", "fence", "hold_token", "evidence":
		default:
			return command, true, fmt.Errorf("%w: unknown field %q", errMigrationFenceCommand, key)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&command); err != nil {
		return command, true, fmt.Errorf("%w: decode: %v", errMigrationFenceCommand, err)
	}
	if err := decoder.Decode(&struct{}{}); err == nil {
		return command, true, fmt.Errorf("%w: trailing JSON", errMigrationFenceCommand)
	} else if !errors.Is(err, io.EOF) {
		return command, true, fmt.Errorf("%w: trailing data: %v", errMigrationFenceCommand, err)
	}
	if err := validateMigrationFenceCommand(command); err != nil {
		return command, true, err
	}
	canonical, err := json.Marshal(command)
	if err != nil || !bytes.Equal(data, canonical) {
		return command, true, fmt.Errorf("%w: noncanonical JSON", errMigrationFenceCommand)
	}
	return command, true, nil
}

func validateMigrationFenceCommand(command migrationFenceCommand) error {
	if command.Format != migrationFenceCommandFormat || (command.Version != migrationFenceCommandVersion &&
		command.Version != migrationFenceCommandHoldVersion && command.Version != migrationFenceCommandEvidenceVersion) {
		return fmt.Errorf("%w: unsupported format or version", errMigrationFenceCommand)
	}
	if command.Version >= migrationFenceCommandHoldVersion && (command.Operation != migrationFenceCommandInstall || command.Fence == nil || command.HoldToken == "" || command.Fence.OperationToken != command.HoldToken) {
		return fmt.Errorf("%w: version 2/3 requires an install carrying the same hold token", errMigrationFenceCommand)
	}
	if command.Version == migrationFenceCommandEvidenceVersion {
		if err := validateMigrationFenceEvidence(command.Evidence); err != nil {
			return err
		}
	} else if len(command.Evidence) != 0 {
		return fmt.Errorf("%w: owner evidence requires a version 3 install", errMigrationFenceCommand)
	}
	switch command.Operation {
	case migrationFenceCommandInstall:
		if command.MigrationID != "" || command.Fence == nil {
			return fmt.Errorf("%w: install requires only a fence", errMigrationFenceCommand)
		}
		if err := command.Fence.validate(); err != nil {
			return err
		}
		if command.HoldToken != "" {
			if err := validateMigrationOperationToken(command.HoldToken); err != nil {
				return err
			}
			if command.Fence.OperationToken != "" && command.Fence.OperationToken != command.HoldToken {
				return fmt.Errorf("%w: hold token differs from fence token", errMigrationFenceCommand)
			}
		}
	case migrationFenceCommandClear:
		if command.Fence != nil || command.HoldToken != "" || !migrationIDPattern.MatchString(command.MigrationID) {
			return fmt.Errorf("%w: clear requires a migration id", errMigrationFenceCommand)
		}
	default:
		return fmt.Errorf("%w: unknown operation %q", errMigrationFenceCommand, command.Operation)
	}
	return nil
}

// validateMigrationFenceInstallTransition applies the exact hold-token rules
// for replacing an already durable fence with a new install command. It is a
// pure check shared by the live FSM transaction and cold-start control replay
// so both paths accept and reject the same committed history.
func validateMigrationFenceInstallTransition(current *MigrationFence, command migrationFenceCommand) error {
	if command.Operation != migrationFenceCommandInstall || command.Fence == nil {
		return errMigrationFenceCommand
	}
	next := command.Fence
	if current != nil && !migrationFenceBaseEqual(*current, *next) {
		return fmt.Errorf("%w: a different migration fence is already active", ErrMigrationFenced)
	}
	if current == nil && next.OperationToken != "" {
		// Only the versioned atomic install+hold shape may create a fresh
		// fence with a token; the legacy shape still requires an existing
		// fence before a hold can be added.
		if command.Version < migrationFenceCommandHoldVersion || command.HoldToken != next.OperationToken {
			return ErrMigrationOperationNotFound
		}
	}
	if next.OperationToken == "" && command.HoldToken != "" && (current == nil || current.OperationToken != command.HoldToken) {
		return ErrMigrationOperationNotFound
	}
	if current != nil && current.OperationToken != "" && next.OperationToken != "" && current.OperationToken != next.OperationToken {
		return ErrMigrationOperationHeld
	}
	if current != nil && current.OperationToken != "" && next.OperationToken == "" && command.HoldToken != current.OperationToken {
		// Only EndMigrationOperation may remove a token; this check is
		// repeated in the caller, and this FSM-side guard closes the
		// clear/update race at the committed log order.
		return ErrMigrationOperationHeld
	}
	return nil
}

// applyMigrationFenceCommand atomically updates the durable fence bucket and
// the Authority state. Every consensus member invokes this callback; the
// caller pre-retires its own activation window, and the committed transaction
// publishes the durable suspension to every member before the callback returns.
func (a *Authority) applyMigrationFenceCommand(ctx context.Context, command migrationFenceCommand, metadata migrationFenceControlMetadata, hook func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateMigrationFenceCommand(command); err != nil {
		return err
	}
	var next *MigrationFence
	status := a.journalStatusApply()
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	record, err := migrationFenceCommandRecord(command, metadata, engine)
	if err != nil {
		return err
	}
	recordRaw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	persisted := a.persistentState(status)
	err = a.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(migrationFenceBucket)
		if err != nil {
			return err
		}
		var current *MigrationFence
		if raw := bucket.Get(migrationFenceKey); len(raw) != 0 {
			var fence MigrationFence
			if err := decodeDurableMigrationFence(raw, &fence); err != nil {
				return err
			}
			current = &fence
		}
		switch command.Operation {
		case migrationFenceCommandInstall:
			if err := validateMigrationFenceInstallTransition(current, command); err != nil {
				return err
			}
			raw, err := json.Marshal(command.Fence)
			if err != nil {
				return err
			}
			if err := bucket.Put(migrationFenceKey, raw); err != nil {
				return err
			}
			copy := *command.Fence
			next = &copy
		case migrationFenceCommandClear:
			if current != nil {
				if current.MigrationID != command.MigrationID {
					return fmt.Errorf("%w: migration id differs", ErrMigrationFenced)
				}
				if err := bucket.Delete(migrationFenceKey); err != nil {
					return err
				}
			}
		}
		if err := putState(tx, persisted); err != nil {
			return err
		}
		control, err := tx.CreateBucketIfNotExists(migrationControlBucket)
		if err != nil {
			return err
		}
		if err := control.Put(migrationControlKey, recordRaw); err != nil {
			return err
		}
		if hook != nil {
			return hook(tx)
		}
		return nil
	})
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.state = persisted
	a.migrationFence = next
	weighted, hashicorp := a.raft, a.hashicorp
	a.mu.Unlock()
	if weighted != nil {
		weighted.activeTerm.Store(0)
	}
	if hashicorp != nil {
		hashicorp.activeTerm.Store(0)
		hashicorp.suspended.Store(next != nil)
	}
	a.migrationFencePending.Store(false)
	return nil
}

func decodeDurableMigrationFenceControl(raw []byte, record *migrationFenceControlRecord) error {
	if len(raw) == 0 {
		return errors.New("empty migration control marker")
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(record); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("migration control marker has trailing data")
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("migration control marker is not canonical JSON")
	}
	if record.Format != migrationControlFormat || !validMigrationControlVersion(record.Version) ||
		record.EngineVersion == 0 || !migrationIDPattern.MatchString(record.MigrationID) {
		return errors.New("migration control marker identity is invalid")
	}
	if err := validatePlayableEngine(consensusEngine{ID: record.Engine, Version: record.EngineVersion}); err != nil {
		return err
	}
	if record.Operation != migrationFenceCommandInstall && record.Operation != migrationFenceCommandClear {
		return errors.New("migration control marker operation is invalid")
	}
	if record.Operation == migrationFenceCommandInstall {
		if len(record.FenceSHA256) != sha256.Size*2 {
			return errors.New("migration control install marker lacks a fence digest")
		}
		if _, err := hex.DecodeString(record.FenceSHA256); err != nil {
			return errors.New("migration control install marker has an invalid fence digest")
		}
		if len(record.Evidence) != 0 {
			if err := validateMigrationFenceEvidence(record.Evidence); err != nil {
				return err
			}
		}
	} else if record.FenceSHA256 != "" {
		return errors.New("migration control clear marker has a fence digest")
	} else if len(record.Evidence) != 0 {
		return errors.New("migration control clear marker carries owner evidence")
	}
	if record.Version == migrationControlEvidenceVersion && (record.Operation != migrationFenceCommandInstall || len(record.Evidence) == 0) {
		return errors.New("migration control evidence marker lacks install owner evidence")
	}
	if record.Version == migrationControlVersion && len(record.Evidence) != 0 {
		return errors.New("migration control v1 marker carries owner evidence")
	}
	if record.PayloadSHA256 != "" {
		if len(record.PayloadSHA256) != sha256.Size*2 {
			return errors.New("migration control marker has an invalid payload digest")
		}
		if _, err := hex.DecodeString(record.PayloadSHA256); err != nil {
			return errors.New("migration control marker has an invalid payload digest")
		}
	}
	return nil
}

func (a *Authority) migrationFenceControlMatches(command migrationFenceCommand, engine consensusEngine) (bool, error) {
	var record migrationFenceControlRecord
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationControlBucket)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get(migrationControlKey)
		if len(raw) == 0 {
			return nil
		}
		return decodeDurableMigrationFenceControl(raw, &record)
	})
	wantMigrationID := command.MigrationID
	if command.Fence != nil {
		wantMigrationID = command.Fence.MigrationID
	}
	wantVersion := migrationControlVersion
	if len(command.Evidence) != 0 {
		wantVersion = migrationControlEvidenceVersion
	}
	if err != nil || record.Format != migrationControlFormat || record.Version != wantVersion ||
		record.Engine != engine.ID || record.EngineVersion != engine.Version || record.Operation != command.Operation || record.MigrationID != wantMigrationID {
		return false, err
	}
	if command.Fence == nil {
		return len(record.Evidence) == 0, nil
	}
	digest, err := migrationFenceDigest(*command.Fence)
	return err == nil && record.FenceSHA256 == digest && bytes.Equal(record.Evidence, command.Evidence), err
}

func (a *Authority) replayOlderMigrationFenceCommand(command migrationFenceCommand) error {
	if command.Operation == migrationFenceCommandInstall {
		current, ok := a.migrationFenceSnapshot()
		if ok && command.Fence != nil && migrationFenceBaseEqual(current, *command.Fence) && current.OperationToken != "" {
			// The retained log may contain the original install or an earlier
			// hold transition. The current durable token is the latest state.
			return nil
		}
		if command.HoldToken != "" && (!ok || command.Fence == nil || !migrationFenceBaseEqual(current, *command.Fence)) {
			return fmt.Errorf("%w: older migration operation hold does not match the durable fence", ErrRaftFSMReplay)
		}
	}
	// A control record below the persisted Raft watermark can only be safely
	// replayed when its exact marker and resulting state are still present.
	status := a.journalStatusApply()
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	matched, err := a.migrationFenceControlMatches(command, engine)
	if err != nil {
		return fmt.Errorf("%w: invalid migration control marker: %v", ErrRaftFSMReplay, err)
	}
	if !matched {
		// The marker stores the latest transition, while a retained log may
		// contain earlier transitions for this same immutable migration. Once
		// the final durable fence state is present (or cleared), accepting an
		// older command with the same migration identity is safe; a different
		// migration can never reuse that proof.
		var latest migrationFenceControlRecord
		if err := a.db.View(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(migrationControlBucket)
			if bucket == nil || len(bucket.Get(migrationControlKey)) == 0 {
				return errors.New("migration control marker is missing")
			}
			return decodeDurableMigrationFenceControl(bucket.Get(migrationControlKey), &latest)
		}); err != nil {
			return fmt.Errorf("%w: invalid migration control marker: %v", ErrRaftFSMReplay, err)
		}
		wantID := command.MigrationID
		if command.Fence != nil {
			wantID = command.Fence.MigrationID
		}
		if latest.MigrationID != wantID {
			return fmt.Errorf("%w: older migration fence control marker differs", ErrRaftFSMReplay)
		}
		if current, ok := a.migrationFenceSnapshot(); ok && current.MigrationID != wantID {
			return fmt.Errorf("%w: older migration fence state belongs to a different migration", ErrRaftFSMReplay)
		}
	}
	if command.Operation == migrationFenceCommandInstall {
		current, ok := a.migrationFenceSnapshot()
		// The durable fence may have advanced to a later hold transition or
		// back to a token-less fence after End. The base identity proves this
		// older install (now possibly an atomic install+hold) is present.
		if !ok || !migrationFenceBaseEqual(current, *command.Fence) {
			return fmt.Errorf("%w: older migration fence install is not durably present", ErrRaftFSMReplay)
		}
	} else if _, ok := a.migrationFenceSnapshot(); ok {
		return fmt.Errorf("%w: older migration fence clear did not remain cleared", ErrRaftFSMReplay)
	}
	return nil
}

// proposeMigrationFenceCommand submits the control record through the active
// consensus engine. It intentionally bypasses the ordinary migration fence
// admission check so Clear can recover a fenced runtime and Install can
// re-drive a locally durable fence to every member after a leader change.
func (a *Authority) proposeMigrationFenceCommand(ctx context.Context, command migrationFenceCommand, expectedApplied uint64, expectedHead string) error {
	data, err := encodeMigrationFenceCommand(command)
	if err != nil {
		return err
	}
	if len(data) > a.cfg.MaxEntryBytes {
		return ErrCommandTooLarge
	}
	if a.cfg.Weighted {
		r, err := a.weightedRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		v := r.engine.Status()
		if v.Role != "leader" || !v.Ready || v.Error != "" {
			return ErrNotLeader
		}
		if err := r.engine.ReadBarrier(call); err != nil {
			return errors.Join(ErrIndeterminate, authorityRaftError(err))
		}
		v = r.engine.Status()
		if v.Role != "leader" || !v.Ready || v.Error != "" {
			return ErrNotLeader
		}
		proof, err := r.engine.ProposeInTermProof(call, v.Term, data)
		if err != nil {
			return errors.Join(ErrIndeterminate, authorityRaftError(err))
		}
		if proof.Role != "leader" || proof.Term != v.Term || !proof.Ready {
			return ErrIndeterminate
		}
		return nil
	}
	if a.cfg.Hashicorp != nil {
		r, err := a.hashicorpRuntime()
		if err != nil {
			return err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		if err := r.node.VerifyLeader(call); err != nil {
			return mapHashicorpLeadershipError(err)
		}
		now := r.node.Status()
		if now.State != "Leader" || now.Term == 0 || !now.Ready {
			return ErrNotLeader
		}
		proposal, err := r.node.ProposeInTerm(call, now.Term, data)
		if err != nil {
			if errors.Is(err, hashicorpraft.ErrCommitted) {
				r.poison(err)
			}
			return mapHashicorpProposalError(err)
		}
		result, ok := proposal.Response.(RaftApplyResult)
		if !ok || result.Index != proposal.Index || result.Term != now.Term || result.Sequence != expectedApplied || result.HeadHash != expectedHead {
			err = fmt.Errorf("%w: migration fence proposal index=%d term=%d result=%T %+v", ErrDiverged, proposal.Index, proposal.Term, proposal.Response, proposal.Response)
			r.poison(err)
			return errors.Join(ErrIndeterminate, err)
		}
		return nil
	}
	return fmt.Errorf("%w: migration fence requires a consensus engine", ErrNotReady)
}
