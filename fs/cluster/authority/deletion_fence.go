package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

// A deletion fence is the replicated publication freeze used before an online
// GC sweep. It is deliberately separate from the migration fence: it never
// changes the engine, retires a serving generation or names a migration, and
// it is installed and cleared by the same consensus log that orders every
// metadata commit. The admission check lives at the Authority Transact prepare
// point, so a commit ordered after a begin cannot pass.
//
// This file is the control-record half. Snapshot images and publication
// admission are versioned in separate commits; until they land, capture
// refuses to run while a fence is active (see captureAppliedImage) so a
// compaction cannot silently drop the record.
const (
	deletionFenceFormat  = "compactfs-authority-deletion-fence"
	deletionFenceVersion = uint32(1)

	deletionFenceCommandBegin = "begin"
	deletionFenceCommandEnd   = "end"

	deletionFenceRecordFormat  = "compactfs-authority-deletion-fence-record"
	deletionFenceRecordVersion = uint32(1)

	maxDeletionFenceMinAge = 7 * 24 * time.Hour
)

var (
	errDeletionFenceCommand  = errors.New("invalid deletion fence control command")
	ErrDeletionFenced        = errors.New("a different deletion fence is already active")
	ErrDeletionFenceActive   = errors.New("deletion fence is active")
	ErrDeletionFenceNotFound = errors.New("deletion fence is not active")
	ErrDeletionFenceMismatch = errors.New("deletion fence identity differs")
	deletionFenceBucket      = []byte("authority-deletion-fence-v1")
	deletionFenceCurrentKey  = []byte("current")
	deletionFenceLastKey     = []byte("last")
	deletionFenceIDPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)
)

const (
	// MethodDeletionFenceStatus is an authenticated admin read of the applied
	// publication fence. MethodDeletionFenceEnd clears exactly one named fence.
	MethodDeletionFenceStatus = "authority.deletion_fence.status"
	MethodDeletionFenceEnd    = "authority.deletion_fence.end"
)

// DeletionFenceAdminResult is a diagnostic acknowledgement. It is sampled
// after the durable operation and is not a quorum proof.
type DeletionFenceAdminResult struct {
	Fence *DeletionFence `json:"fence"`
}

// DeletionFenceEndRequest names the exact fence an operator has inspected.
// There is no "clear whatever is active" form.
type DeletionFenceEndRequest struct {
	ID    string `json:"id"`
	Epoch uint64 `json:"epoch"`
}

// DeletionFence is the durable identity of one publication freeze. Epoch is
// monotonic across begin/end transitions; ID is unique per begin; MinAge is the
// minimum object age the sweep may delete; OwnerActivation names the serving
// activation that asked for the freeze.
type DeletionFence struct {
	Format          string        `json:"format"`
	Version         uint32        `json:"version"`
	Epoch           uint64        `json:"epoch"`
	ID              string        `json:"id"`
	OwnerActivation uint64        `json:"owner_activation"`
	MinAge          time.Duration `json:"min_age"`
	Started         time.Time     `json:"started"`
}

func (f DeletionFence) validate() error {
	if f.Format != deletionFenceFormat || f.Version != deletionFenceVersion {
		return fmt.Errorf("%w: unsupported fence format or version", errDeletionFenceCommand)
	}
	if f.Epoch == 0 || !deletionFenceIDPattern.MatchString(f.ID) || f.OwnerActivation == 0 {
		return fmt.Errorf("%w: fence requires epoch, id and owner activation", errDeletionFenceCommand)
	}
	if f.MinAge < 0 || f.MinAge > maxDeletionFenceMinAge {
		return fmt.Errorf("%w: fence minimum age is out of range", errDeletionFenceCommand)
	}
	if f.Started.IsZero() || f.Started.Location() != time.UTC {
		return fmt.Errorf("%w: fence start must be recorded in UTC", errDeletionFenceCommand)
	}
	return nil
}

type deletionFenceCommand struct {
	Format    string         `json:"format"`
	Version   uint32         `json:"version"`
	Operation string         `json:"operation"`
	Fence     *DeletionFence `json:"fence,omitempty"`
	ID        string         `json:"id,omitempty"`
	Epoch     uint64         `json:"epoch,omitempty"`
}

type deletionFenceControlMetadata struct {
	Index         uint64
	Term          uint64
	PayloadSHA256 string
}

// deletionFenceRecord is the durable form of the last accepted control
// command. It binds the state to the consensus log record that produced it.
type deletionFenceRecord struct {
	Format        string         `json:"format"`
	Version       uint32         `json:"version"`
	Engine        EngineID       `json:"engine"`
	EngineVersion uint32         `json:"engine_version"`
	Operation     string         `json:"operation"`
	Fence         *DeletionFence `json:"fence,omitempty"`
	ID            string         `json:"id,omitempty"`
	Epoch         uint64         `json:"epoch,omitempty"`
	Index         uint64         `json:"index"`
	Term          uint64         `json:"term"`
	PayloadSHA256 string         `json:"payload_sha256,omitempty"`
}

func validateDeletionFenceCommand(command deletionFenceCommand) error {
	if command.Format != deletionFenceFormat || command.Version != deletionFenceVersion {
		return fmt.Errorf("%w: unsupported format or version", errDeletionFenceCommand)
	}
	switch command.Operation {
	case deletionFenceCommandBegin:
		if command.Fence == nil || command.ID != "" || command.Epoch != 0 {
			return fmt.Errorf("%w: begin requires only a fence", errDeletionFenceCommand)
		}
		return command.Fence.validate()
	case deletionFenceCommandEnd:
		if command.Fence != nil || !deletionFenceIDPattern.MatchString(command.ID) || command.Epoch == 0 {
			return fmt.Errorf("%w: end requires the exact id and epoch", errDeletionFenceCommand)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown operation %q", errDeletionFenceCommand, command.Operation)
	}
}

func encodeDeletionFenceCommand(command deletionFenceCommand) ([]byte, error) {
	if err := validateDeletionFenceCommand(command); err != nil {
		return nil, err
	}
	return json.Marshal(command)
}

// decodeDeletionFenceCommand returns recognized=true when the JSON carries this
// command's format marker. A malformed recognized command is an error; callers
// must not fall back to treating it as a journal Entry.
func decodeDeletionFenceCommand(data []byte) (command deletionFenceCommand, recognized bool, err error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return command, false, err
	}
	var marker struct {
		Format string `json:"format"`
	}
	if err := json.Unmarshal(data, &marker); err != nil {
		return command, false, fmt.Errorf("%w: decode marker: %v", errDeletionFenceCommand, err)
	}
	if marker.Format != deletionFenceFormat {
		return command, false, nil
	}
	for key := range fields {
		switch key {
		case "format", "version", "operation", "fence", "id", "epoch":
		default:
			return command, true, fmt.Errorf("%w: unknown field %q", errDeletionFenceCommand, key)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&command); err != nil {
		return command, true, fmt.Errorf("%w: decode: %v", errDeletionFenceCommand, err)
	}
	if err := decoder.Decode(&struct{}{}); err == nil {
		return command, true, fmt.Errorf("%w: trailing JSON", errDeletionFenceCommand)
	} else if !errors.Is(err, io.EOF) {
		return command, true, fmt.Errorf("%w: trailing data: %v", errDeletionFenceCommand, err)
	}
	if err := validateDeletionFenceCommand(command); err != nil {
		return command, true, err
	}
	canonical, err := json.Marshal(command)
	if err != nil || !bytes.Equal(data, canonical) {
		return command, true, fmt.Errorf("%w: noncanonical JSON", errDeletionFenceCommand)
	}
	return command, true, nil
}

func decodeDurableDeletionFenceRecord(raw []byte, record *deletionFenceRecord) error {
	if len(raw) == 0 {
		return errors.New("empty deletion fence record")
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
		return errors.New("deletion fence record has trailing data")
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("deletion fence record is not canonical JSON")
	}
	if record.Format != deletionFenceRecordFormat || record.Version != deletionFenceRecordVersion ||
		record.Index == 0 || record.Term == 0 || record.EngineVersion == 0 {
		return errors.New("deletion fence record identity is invalid")
	}
	if err := validatePlayableEngine(consensusEngine{ID: record.Engine, Version: record.EngineVersion}); err != nil {
		return err
	}
	switch record.Operation {
	case deletionFenceCommandBegin:
		if record.Fence == nil || record.ID != "" || record.Epoch != 0 {
			return errors.New("deletion fence begin record is malformed")
		}
		return record.Fence.validate()
	case deletionFenceCommandEnd:
		if record.Fence != nil || !deletionFenceIDPattern.MatchString(record.ID) || record.Epoch == 0 {
			return errors.New("deletion fence end record is malformed")
		}
		return nil
	default:
		return errors.New("deletion fence record operation is invalid")
	}
}

// DeletionFenceState returns the fence loaded/applied by this process. It is a
// local view, not a linearized read; admission that needs ordering is checked
// inside the Authority Transact prepare.
func (a *Authority) DeletionFenceState() (DeletionFence, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.deletionFence == nil {
		return DeletionFence{}, false
	}
	return *a.deletionFence, true
}

func (a *Authority) deletionFenceActive() bool {
	_, ok := a.DeletionFenceState()
	return ok
}

// BeginDeletionFence proposes a replicated publication freeze from a stable
// leader cut. The returned fence is the durable applied state, not the caller's
// request. Retrying the same call after a lost response installs a second,
// distinct fence and is intentionally refused while one is active, so callers
// must re-read DeletionFenceState before retrying.
func (a *Authority) BeginDeletionFence(ctx context.Context, minAge time.Duration) (DeletionFence, error) {
	var zero DeletionFence
	if minAge < 0 || minAge > maxDeletionFenceMinAge {
		return zero, fmt.Errorf("%w: minimum age is out of range", errDeletionFenceCommand)
	}
	// Hold the Authority gate across the proposal so no Transact can prepare
	// between this fence's ordered commit and its own commit.
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	status := a.Status()
	if status.Role != Leader || !status.Active || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return zero, fmt.Errorf("%w: deletion fence begin requires an active stable leader cut", ErrNotReady)
	}
	if current, ok := a.DeletionFenceState(); ok {
		return current, ErrDeletionFenced
	}
	last, err := a.lastDeletionFenceEpoch()
	if err != nil {
		return zero, err
	}
	id, err := cluster.NewSecret()
	if err != nil {
		return zero, err
	}
	if deletionFenceIDPattern.MatchString(id) == false {
		return zero, errors.New("generated deletion fence id is not canonical")
	}
	fence := DeletionFence{
		Format: deletionFenceFormat, Version: deletionFenceVersion,
		Epoch: last + 1, ID: id, OwnerActivation: status.Activation,
		MinAge: minAge, Started: time.Now().UTC(),
	}
	command := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &fence}
	if err := a.proposeDeletionFenceCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return zero, err
	}
	current, ok := a.DeletionFenceState()
	if !ok || current.ID != fence.ID || current.Epoch != fence.Epoch {
		return zero, fmt.Errorf("%w: deletion fence begin did not publish the requested epoch", ErrIndeterminate)
	}
	return current, nil
}

// EndDeletionFence clears exactly the named fence. Ending an already-cleared
// fence with the same identity is idempotent; any other state fails closed.
func (a *Authority) EndDeletionFence(ctx context.Context, id string, epoch uint64) error {
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	status := a.Status()
	// A role loss, deactivation or pending consensus transition is not a
	// retryable cut blip: this instance cannot propose the end and a bounded
	// retry loop must fail closed instead of holding shutdown or the GC
	// goroutine for its whole deadline. Only a changing applied cut is
	// reported as ErrUnstableCut so callers can wait for it to settle.
	if status.Role != Leader {
		return fmt.Errorf("%w: deletion fence end requires the current leader", ErrNotLeader)
	}
	if !status.Active || !status.Ready {
		return fmt.Errorf("%w: deletion fence end requires an activated leader", ErrNotReady)
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return fmt.Errorf("%w: deletion fence end requires a stable applied cut", ErrUnstableCut)
	}
	command := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandEnd, ID: id, Epoch: epoch}
	if err := validateDeletionFenceCommand(command); err != nil {
		return err
	}
	// Check the applied identity before proposing. A mismatched admin request
	// must never enter the consensus log: the apply callback fails closed, and
	// a rejected apply would otherwise poison the running leader for a typo.
	if current, ok := a.DeletionFenceState(); ok {
		if current.ID != id || current.Epoch != epoch {
			return fmt.Errorf("%w: active epoch %d id differs", ErrDeletionFenceMismatch, current.Epoch)
		}
	} else {
		last, err := a.lastDeletionFenceRecord()
		if err != nil {
			return err
		}
		if last.Operation != deletionFenceCommandEnd || last.ID != id || last.Epoch != epoch {
			return ErrDeletionFenceNotFound
		}
		return nil
	}
	if err := a.proposeDeletionFenceCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return err
	}
	if current, ok := a.DeletionFenceState(); ok && current.ID == id && current.Epoch == epoch {
		return fmt.Errorf("%w: deletion fence end did not clear the fence", ErrIndeterminate)
	}
	return nil
}

func (a *Authority) lastDeletionFenceRecord() (deletionFenceRecord, error) {
	var record deletionFenceRecord
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(deletionFenceBucket)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get(deletionFenceLastKey)
		if len(raw) == 0 {
			return nil
		}
		return decodeDurableDeletionFenceRecord(raw, &record)
	})
	return record, err
}

func (a *Authority) lastDeletionFenceEpoch() (uint64, error) {
	if current, ok := a.DeletionFenceState(); ok {
		return current.Epoch, nil
	}
	var epoch uint64
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(deletionFenceBucket)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get(deletionFenceLastKey)
		if len(raw) == 0 {
			return nil
		}
		var record deletionFenceRecord
		if err := decodeDurableDeletionFenceRecord(raw, &record); err != nil {
			return err
		}
		if record.Fence != nil {
			epoch = record.Fence.Epoch
		} else {
			epoch = record.Epoch
		}
		return nil
	})
	return epoch, err
}

func loadDeletionFence(bucket *bolt.Bucket) (*DeletionFence, error) {
	if bucket == nil || len(bucket.Get(deletionFenceCurrentKey)) == 0 {
		return nil, nil
	}
	var fence DeletionFence
	if err := decodeDurableDeletionFence(bucket.Get(deletionFenceCurrentKey), &fence); err != nil {
		return nil, err
	}
	return &fence, nil
}

// decodeDurableDeletionFence validates a canonical fence payload stored as the
// active current record.
func decodeDurableDeletionFence(raw []byte, fence *DeletionFence) error {
	if len(raw) == 0 {
		return errors.New("empty deletion fence")
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(fence); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("deletion fence has trailing data")
	}
	canonical, err := json.Marshal(fence)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("deletion fence is not canonical JSON")
	}
	return fence.validate()
}

// persistSnapshotDeletionFence installs the fence carried by a restored image.
// It never clears an active local fence: an image older than a later begin is
// recovered by tail replay, and keeping the fence is the safe direction.
func (a *Authority) persistSnapshotDeletionFence(fence *DeletionFence) error {
	if fence == nil {
		return nil
	}
	if err := fence.validate(); err != nil {
		return err
	}
	if current, ok := a.DeletionFenceState(); ok {
		if current.ID != fence.ID || current.Epoch != fence.Epoch {
			return fmt.Errorf("%w: snapshot deletion fence differs from the durable local fence", ErrDeletionFenceMismatch)
		}
		return nil
	}
	raw, err := json.Marshal(fence)
	if err != nil {
		return err
	}
	if err := a.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(deletionFenceBucket)
		if err != nil {
			return err
		}
		return bucket.Put(deletionFenceCurrentKey, raw)
	}); err != nil {
		return err
	}
	copy := *fence
	a.mu.Lock()
	a.deletionFence = &copy
	a.mu.Unlock()
	return nil
}

// putDeletionFenceTx writes a fence carried by a snapshot in the same durable
// transaction as the restored cut. A different active local fence fails closed.
func putDeletionFenceTx(tx *bolt.Tx, fence *DeletionFence) error {
	if fence == nil {
		return nil
	}
	if err := fence.validate(); err != nil {
		return err
	}
	bucket, err := tx.CreateBucketIfNotExists(deletionFenceBucket)
	if err != nil {
		return err
	}
	if raw := bucket.Get(deletionFenceCurrentKey); len(raw) != 0 {
		var current DeletionFence
		if err := decodeDurableDeletionFence(raw, &current); err != nil {
			return err
		}
		if current.ID != fence.ID || current.Epoch != fence.Epoch {
			return fmt.Errorf("%w: snapshot deletion fence differs from the durable local fence", ErrDeletionFenceMismatch)
		}
	}
	raw, err := json.Marshal(fence)
	if err != nil {
		return err
	}
	return bucket.Put(deletionFenceCurrentKey, raw)
}

// applyDeletionFenceCommand atomically updates the durable fence bucket. Every
// consensus member invokes this callback; the caller supplies the transaction
// hook that persists its raft watermark in the same commit.
func (a *Authority) applyDeletionFenceCommand(ctx context.Context, command deletionFenceCommand, metadata deletionFenceControlMetadata, hook func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateDeletionFenceCommand(command); err != nil {
		return err
	}
	status := a.journalStatusApply()
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	record := deletionFenceRecord{
		Format: deletionFenceRecordFormat, Version: deletionFenceRecordVersion,
		Engine: engine.ID, EngineVersion: engine.Version,
		Operation: command.Operation, Index: metadata.Index, Term: metadata.Term,
		PayloadSHA256: metadata.PayloadSHA256,
	}
	if command.Fence != nil {
		copy := *command.Fence
		record.Fence = &copy
	}
	record.ID, record.Epoch = command.ID, command.Epoch
	recordRaw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	var next *DeletionFence
	var last deletionFenceRecord
	err = a.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(deletionFenceBucket)
		if err != nil {
			return err
		}
		current, err := loadDeletionFence(bucket)
		if err != nil {
			return err
		}
		if raw := bucket.Get(deletionFenceLastKey); len(raw) != 0 {
			if err := decodeDurableDeletionFenceRecord(raw, &last); err != nil {
				return err
			}
		}
		switch command.Operation {
		case deletionFenceCommandBegin:
			fence := *command.Fence
			if current != nil {
				// Replaying the exact same begin is an idempotent no-op; a
				// different fence must never preempt the active one. The last
				// record and the caller's watermark hook are still written so a
				// duplicate Raft index advances its durable proof.
				if current.ID == fence.ID && current.Epoch == fence.Epoch {
					next = current
					break
				}
				return fmt.Errorf("%w: epoch %d is active", ErrDeletionFenced, current.Epoch)
			}
			lastEpoch := last.Epoch
			if last.Fence != nil {
				lastEpoch = last.Fence.Epoch
			}
			if fence.Epoch <= lastEpoch {
				return fmt.Errorf("%w: fence epoch must advance", ErrDeletionFenceMismatch)
			}
			fenceRaw, err := json.Marshal(&fence)
			if err != nil {
				return err
			}
			if err := bucket.Put(deletionFenceCurrentKey, fenceRaw); err != nil {
				return err
			}
			next = &fence
		case deletionFenceCommandEnd:
			if current == nil {
				if last.Operation == deletionFenceCommandEnd && last.ID == command.ID && last.Epoch == command.Epoch {
					break
				}
				return ErrDeletionFenceNotFound
			}
			if current.ID != command.ID || current.Epoch != command.Epoch {
				return fmt.Errorf("%w: active epoch %d id differs", ErrDeletionFenceMismatch, current.Epoch)
			}
			if err := bucket.Delete(deletionFenceCurrentKey); err != nil {
				return err
			}
		}
		if err := bucket.Put(deletionFenceLastKey, recordRaw); err != nil {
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
	a.deletionFence = next
	a.mu.Unlock()
	return nil
}

func (a *Authority) replayOlderDeletionFenceCommand(command deletionFenceCommand) error {
	if command.Operation == deletionFenceCommandBegin {
		current, ok := a.DeletionFenceState()
		if !ok || command.Fence == nil || current.ID != command.Fence.ID || current.Epoch != command.Fence.Epoch {
			return fmt.Errorf("%w: older deletion fence begin is not durably present", ErrRaftFSMReplay)
		}
		return nil
	}
	if _, ok := a.DeletionFenceState(); ok {
		return fmt.Errorf("%w: older deletion fence end did not remain cleared", ErrRaftFSMReplay)
	}
	var last deletionFenceRecord
	if err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(deletionFenceBucket)
		if bucket == nil || len(bucket.Get(deletionFenceLastKey)) == 0 {
			return errors.New("deletion fence control marker is missing")
		}
		return decodeDurableDeletionFenceRecord(bucket.Get(deletionFenceLastKey), &last)
	}); err != nil {
		return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
	}
	if last.Operation != deletionFenceCommandEnd || last.ID != command.ID || last.Epoch != command.Epoch {
		return fmt.Errorf("%w: older deletion fence end differs", ErrRaftFSMReplay)
	}
	return nil
}

// proposeDeletionFenceCommand submits the control record through the active
// consensus engine. It deliberately bypasses ordinary application admission:
// a begin must be able to install the freeze that later admits the end.
func (a *Authority) proposeDeletionFenceCommand(ctx context.Context, command deletionFenceCommand, expectedApplied uint64, expectedHead string) error {
	data, err := encodeDeletionFenceCommand(command)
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
			err = fmt.Errorf("%w: deletion fence proposal index=%d term=%d result=%T %+v", ErrDiverged, proposal.Index, proposal.Term, proposal.Response, proposal.Response)
			r.poison(err)
			return errors.Join(ErrIndeterminate, err)
		}
		return nil
	}
	return fmt.Errorf("%w: deletion fence requires a consensus engine", ErrNotReady)
}
