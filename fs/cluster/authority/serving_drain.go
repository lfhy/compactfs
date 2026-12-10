package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

// A serving drain is the replicated record that one member's serving
// generation has been retired at an exact Authority cut. It is deliberately
// separate from the migration fence: ending a migration resumes the same
// engine, while a serving drain is a per-member stop that must survive process
// exit and may only be cleared by an exact operator end.
//
// The record is keyed by NodeID so a rolling restart can retire several
// members without one drain preempting another. Epoch is monotonic per node.
// The record does not itself stop a process; the product assembly must sample
// the local owner barrier and refuse activation while its NodeID has an active
// record. Until that assembly lands, this file is the replication-only control
// record and every snapshot retains the exact set of active drains.
const (
	servingDrainFormat          = "compactfs-authority-serving-drain"
	servingDrainVersionV1       = uint32(1)
	servingDrainVersion         = uint32(2)
	servingDrainPhaseServing    = "serving"
	servingDrainPhasePreserving = "preserving"

	servingDrainCommandBegin = "begin"
	servingDrainCommandEnd   = "end"

	servingDrainRecordFormat  = "compactfs-authority-serving-drain-record"
	servingDrainRecordVersion = uint32(1)

	servingDrainKeyMax = 256
)

var (
	errServingDrainCommand  = errors.New("invalid serving drain control command")
	ErrServingDrained       = errors.New("the member already has an active serving drain")
	ErrServingDrainNotFound = errors.New("serving drain is not active")
	ErrServingDrainMismatch = errors.New("serving drain identity differs")
	servingDrainBucket      = []byte("authority-serving-drain-v1")
	servingDrainIDPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)
	servingDrainActiveKey   = []byte("active/")
	servingDrainLastKey     = []byte("last/")
	// History keys retain a content digest of every applied begin. They are
	// never consulted for active state; they only let a restart prove that a
	// retained begin log below the FSM watermark was already applied. The
	// exact content digest also rejects a forged begin that reuses an ID/epoch.
	servingDrainHistoryKey = []byte("history/")
	// End history is a separate prefix because a begin replay treats any entry
	// below history/ as evidence of a different drain. Multiple begin/end
	// cycles for one member require retaining every exact end command, not only
	// the most recent end record: a later active begin must not make an older
	// retained end look like it was never applied.
	servingDrainEndHistoryKey = []byte("history-end/")
)

// ServingDrain binds one member's exclusion to the Authority cut that observed
// it. A serving-phase record retires an active Files generation and carries
// the canonical owner-barrier proof sampled at that cut. A preserving-phase
// record excludes a healthy follower before it ever serves, so it deliberately
// has no activation or Files evidence. The supervisor proof must be built from
// the durable record rather than caller-supplied state.
type ServingDrain struct {
	Format  string `json:"format"`
	Version uint32 `json:"version"`
	// Phase distinguishes an active serving-generation drain from a durable
	// pre-serving exclusion of a healthy follower. Version 1 records have no
	// phase and remain readable as serving drains.
	Phase string `json:"phase,omitempty"`
	// Epoch is monotonically increasing per NodeID across begin/end cycles.
	Epoch   uint64    `json:"epoch"`
	ID      string    `json:"id"`
	NodeID  string    `json:"node_id"`
	Started time.Time `json:"started"`
	// Generation identity sampled from the stable leader cut.
	Incarnation    string `json:"incarnation"`
	ConsensusEpoch uint64 `json:"consensus_epoch"`
	Term           uint64 `json:"term,omitempty"`
	Activation     uint64 `json:"activation"`
	Applied        uint64 `json:"applied"`
	HeadHash       string `json:"head_hash,omitempty"`
	// Evidence is the canonical local quiesce/backend-drain proof, when the
	// caller sampled one inside its owner barrier.
	Evidence json.RawMessage `json:"evidence,omitempty"`
}

func validateServingDrainKey(value, name string) error {
	if value == "" || len(value) > servingDrainKeyMax || !utf8.ValidString(value) {
		return fmt.Errorf("%w: %s must be a nonempty UTF-8 value of at most %d bytes", errServingDrainCommand, name, servingDrainKeyMax)
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: %s contains a control character", errServingDrainCommand, name)
		}
	}
	return nil
}

func (d ServingDrain) validate() error {
	if d.Format != servingDrainFormat {
		return fmt.Errorf("%w: unsupported format or version", errServingDrainCommand)
	}
	switch d.Version {
	case servingDrainVersionV1:
		if d.Phase != "" {
			return fmt.Errorf("%w: version 1 drain cannot carry a phase", errServingDrainCommand)
		}
		if d.Activation == 0 {
			return fmt.Errorf("%w: drain requires a consensus epoch and serving activation", errServingDrainCommand)
		}
	case servingDrainVersion:
		switch d.Phase {
		case servingDrainPhaseServing:
			if d.Activation == 0 {
				return fmt.Errorf("%w: serving drain requires serving activation", errServingDrainCommand)
			}
		case servingDrainPhasePreserving:
			if d.Term == 0 {
				return fmt.Errorf("%w: preserving drain requires the observed leader term", errServingDrainCommand)
			}
			if len(d.Evidence) != 0 {
				return fmt.Errorf("%w: preserving drain cannot carry serving evidence", errServingDrainCommand)
			}
		default:
			return fmt.Errorf("%w: version 2 drain requires a known phase", errServingDrainCommand)
		}
	default:
		return fmt.Errorf("%w: unsupported format or version", errServingDrainCommand)
	}
	if d.Epoch == 0 || !servingDrainIDPattern.MatchString(d.ID) {
		return fmt.Errorf("%w: drain requires epoch and id", errServingDrainCommand)
	}
	if err := validateServingDrainKey(d.NodeID, "node id"); err != nil {
		return err
	}
	if err := validateServingDrainKey(d.Incarnation, "incarnation"); err != nil {
		return err
	}
	if d.ConsensusEpoch == 0 {
		return fmt.Errorf("%w: drain requires a consensus epoch", errServingDrainCommand)
	}
	if d.Started.IsZero() || d.Started.Location() != time.UTC {
		return fmt.Errorf("%w: drain start must be recorded in UTC", errServingDrainCommand)
	}
	if len(d.Evidence) != 0 {
		if err := validateMigrationFenceEvidence(d.Evidence); err != nil {
			return fmt.Errorf("%w: drain evidence: %v", errServingDrainCommand, err)
		}
	}
	return nil
}

type servingDrainCommand struct {
	Format    string        `json:"format"`
	Version   uint32        `json:"version"`
	Operation string        `json:"operation"`
	Drain     *ServingDrain `json:"drain,omitempty"`
	NodeID    string        `json:"node_id,omitempty"`
	ID        string        `json:"id,omitempty"`
	Epoch     uint64        `json:"epoch,omitempty"`
}

type servingDrainControlMetadata struct {
	Index         uint64
	Term          uint64
	PayloadSHA256 string
}

type servingDrainRecord struct {
	Format        string        `json:"format"`
	Version       uint32        `json:"version"`
	Engine        EngineID      `json:"engine"`
	EngineVersion uint32        `json:"engine_version"`
	Operation     string        `json:"operation"`
	Drain         *ServingDrain `json:"drain,omitempty"`
	NodeID        string        `json:"node_id,omitempty"`
	ID            string        `json:"id,omitempty"`
	Epoch         uint64        `json:"epoch,omitempty"`
	Index         uint64        `json:"index"`
	Term          uint64        `json:"term"`
	PayloadSHA256 string        `json:"payload_sha256,omitempty"`
}

func validateServingDrainCommand(command servingDrainCommand) error {
	if command.Format != servingDrainFormat ||
		(command.Version != servingDrainVersionV1 && command.Version != servingDrainVersion) {
		return fmt.Errorf("%w: unsupported format or version", errServingDrainCommand)
	}
	switch command.Operation {
	case servingDrainCommandBegin:
		if command.Drain == nil || command.NodeID != "" || command.ID != "" || command.Epoch != 0 {
			return fmt.Errorf("%w: begin requires only a drain", errServingDrainCommand)
		}
		if command.Drain.Version != command.Version {
			return fmt.Errorf("%w: command and drain versions differ", errServingDrainCommand)
		}
		return command.Drain.validate()
	case servingDrainCommandEnd:
		if command.Drain != nil || command.ID == "" || command.Epoch == 0 {
			return fmt.Errorf("%w: end requires the exact node, id and epoch", errServingDrainCommand)
		}
		if err := validateServingDrainKey(command.NodeID, "node id"); err != nil {
			return err
		}
		if !servingDrainIDPattern.MatchString(command.ID) {
			return fmt.Errorf("%w: invalid drain id", errServingDrainCommand)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown operation %q", errServingDrainCommand, command.Operation)
	}
}

func encodeServingDrainCommand(command servingDrainCommand) ([]byte, error) {
	if err := validateServingDrainCommand(command); err != nil {
		return nil, err
	}
	return json.Marshal(command)
}

// decodeServingDrainCommand returns recognized=true when the JSON carries this
// command's format marker. A malformed recognized command is an error; callers
// must not fall back to treating it as a journal Entry.
func decodeServingDrainCommand(data []byte) (command servingDrainCommand, recognized bool, err error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return command, false, err
	}
	var marker struct {
		Format string `json:"format"`
	}
	if err := json.Unmarshal(data, &marker); err != nil {
		return command, false, fmt.Errorf("%w: decode marker: %v", errServingDrainCommand, err)
	}
	if marker.Format != servingDrainFormat {
		return command, false, nil
	}
	for key := range fields {
		switch key {
		case "format", "version", "operation", "drain", "node_id", "id", "epoch":
		default:
			return command, true, fmt.Errorf("%w: unknown field %q", errServingDrainCommand, key)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&command); err != nil {
		return command, true, fmt.Errorf("%w: decode: %v", errServingDrainCommand, err)
	}
	if err := decoder.Decode(&struct{}{}); err == nil {
		return command, true, fmt.Errorf("%w: trailing JSON", errServingDrainCommand)
	} else if !errors.Is(err, io.EOF) {
		return command, true, fmt.Errorf("%w: trailing data: %v", errServingDrainCommand, err)
	}
	if err := validateServingDrainCommand(command); err != nil {
		return command, true, err
	}
	canonical, err := json.Marshal(command)
	if err != nil || !bytes.Equal(data, canonical) {
		return command, true, fmt.Errorf("%w: noncanonical JSON", errServingDrainCommand)
	}
	return command, true, nil
}

func decodeDurableServingDrainRecord(raw []byte, record *servingDrainRecord) error {
	if len(raw) == 0 {
		return errors.New("empty serving drain record")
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
		return errors.New("serving drain record has trailing data")
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("serving drain record is not canonical JSON")
	}
	if record.Format != servingDrainRecordFormat || record.Version != servingDrainRecordVersion ||
		record.Index == 0 || record.Term == 0 || record.EngineVersion == 0 {
		return errors.New("serving drain record identity is invalid")
	}
	if err := validatePlayableEngine(consensusEngine{ID: record.Engine, Version: record.EngineVersion}); err != nil {
		return err
	}
	switch record.Operation {
	case servingDrainCommandBegin:
		if record.Drain == nil || record.NodeID != "" || record.ID != "" || record.Epoch != 0 {
			return errors.New("serving drain begin record is malformed")
		}
		return record.Drain.validate()
	case servingDrainCommandEnd:
		if record.Drain != nil || record.NodeID == "" || record.ID == "" || record.Epoch == 0 {
			return errors.New("serving drain end record is malformed")
		}
		return nil
	default:
		return errors.New("serving drain record operation is invalid")
	}
}

// ServingDrains returns the active drain records applied by this process. The
// result is a copy and is a local view, not a linearized read; activation and
// operator paths that need ordering must read the applied consensus state.
func (a *Authority) ServingDrains() map[string]ServingDrain {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.servingDrains) == 0 {
		return nil
	}
	out := make(map[string]ServingDrain, len(a.servingDrains))
	for node, drain := range a.servingDrains {
		out[node] = *drain
	}
	return out
}

// ServingDrain returns one active drain by member NodeID.
func (a *Authority) ServingDrain(nodeID string) (ServingDrain, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.servingDrains == nil || a.servingDrains[nodeID] == nil {
		return ServingDrain{}, false
	}
	return *a.servingDrains[nodeID], true
}

// BeginServingDrain records the local active leader's serving generation as
// drained at this stable cut. It is intentionally leader-self only: a follower
// cannot atomically sample its owner barrier and propose this record without a
// forwarding protocol, so refusing here is the fail-closed shape. Retrying a
// lost request returns the already-applied drain together with
// ErrServingDrained; callers must re-read rather than invent a second epoch.
func (a *Authority) BeginServingDrain(ctx context.Context, evidence json.RawMessage) (ServingDrain, error) {
	return a.beginServingDrain(ctx, nil, evidence)
}

// BeginServingDrainForMember records a durable pre-serving exclusion for a
// healthy follower. The contacted leader validates the target's exact applied
// identity and current voter membership before proposing the record. The
// target does not need a Files owner barrier because it is not serving; the
// record prevents that member from publishing a Files generation if it later
// wins leadership. A current active drain is returned with ErrServingDrained
// so a lost acknowledgement can be inspected without inventing a new epoch.
func (a *Authority) BeginServingDrainForMember(ctx context.Context, target Status) (ServingDrain, error) {
	return a.beginServingDrainForMember(ctx, target, nil)
}

// BeginServingDrainForMemberUnderMigration records the same durable
// pre-serving exclusion while an exact operator-held migration fence has
// retired serving. The contacted follower must have verified that it applied
// the same hold before forwarding its status. This lane requires the leader to
// be inactive but otherwise stable, and it never accepts an active leader as a
// substitute for the hold-aware leader-self path.
func (a *Authority) BeginServingDrainForMemberUnderMigration(ctx context.Context, operation MigrationOperation, target Status) (ServingDrain, error) {
	return a.beginServingDrainForMember(ctx, target, &operation)
}

func (a *Authority) beginServingDrainForMember(ctx context.Context, target Status, under *MigrationOperation) (ServingDrain, error) {
	var zero ServingDrain
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	status := a.Status()
	if under == nil {
		if status.Role != Leader || !status.Active || status.Pending ||
			status.Last != status.Committed || status.Committed != status.Applied {
			return zero, fmt.Errorf("%w: follower serving drain requires an active stable leader cut", ErrNotReady)
		}
	} else {
		if err := a.requireAppliedMigrationHold(*under); err != nil {
			return zero, fmt.Errorf("%w: follower serving drain under migration", err)
		}
		// The hold must have retired this stable leader generation. An active
		// leader uses the owner-barrier lane instead; accepting it here would
		// turn a hold-aware request into an activation bypass.
		if status.Role != Leader || status.Active || status.Activation == 0 || status.Pending ||
			status.Last != status.Committed || status.Committed != status.Applied {
			return zero, fmt.Errorf("%w: follower serving drain under migration requires a retired stable leader cut", ErrNotReady)
		}
	}
	if err := validatePreservingServingDrainTarget(status, target); err != nil {
		return zero, err
	}
	voter, err := a.currentVoter(ctx, target.NodeID)
	if err != nil {
		return zero, err
	}
	if !voter {
		return zero, fmt.Errorf("%w: target %q is not a current voter", ErrServingDrainMismatch, target.NodeID)
	}
	if current, ok := a.ServingDrain(target.NodeID); ok {
		return current, ErrServingDrained
	}
	if err := a.servingDrainV2CapabilityBarrier(ctx, status); err != nil {
		return zero, err
	}
	if _, err := consensusEngineFromStatus(status); err != nil {
		return zero, err
	}
	last, err := a.lastServingDrainEpoch(target.NodeID)
	if err != nil {
		return zero, err
	}
	id, err := cluster.NewSecret()
	if err != nil {
		return zero, err
	}
	if !servingDrainIDPattern.MatchString(id) {
		return zero, errors.New("generated serving drain id is not canonical")
	}
	drain := ServingDrain{
		Format: servingDrainFormat, Version: servingDrainVersion, Phase: servingDrainPhasePreserving,
		Epoch: last + 1, ID: id, NodeID: target.NodeID, Started: time.Now().UTC(),
		Incarnation: target.Incarnation, ConsensusEpoch: target.Epoch, Term: target.Term,
		Activation: target.Activation, Applied: target.Applied, HeadHash: target.HeadHash,
	}
	command := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &drain}
	if err := a.proposeServingDrainCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return zero, err
	}
	if under != nil {
		if err := a.requireAppliedMigrationHold(*under); err != nil {
			return zero, fmt.Errorf("%w: follower serving drain under migration changed during proposal", err)
		}
	}
	current, ok := a.ServingDrain(target.NodeID)
	if !ok || current.ID != drain.ID || current.Epoch != drain.Epoch {
		return zero, fmt.Errorf("%w: follower serving drain did not publish the requested epoch", ErrIndeterminate)
	}
	return current, nil
}

func validatePreservingServingDrainTarget(leader, target Status) error {
	if target.NodeID == "" || target.NodeID == leader.NodeID {
		return fmt.Errorf("%w: follower drain target must be a different nonempty member", ErrServingDrainMismatch)
	}
	if target.ClusterID == "" || target.ClusterID != leader.ClusterID {
		return fmt.Errorf("%w: follower drain target cluster differs", ErrServingDrainMismatch)
	}
	if target.Consensus != leader.Consensus {
		return fmt.Errorf("%w: follower drain target engine differs", ErrServingDrainMismatch)
	}
	if target.Epoch == 0 || target.Epoch != leader.Epoch {
		return fmt.Errorf("%w: follower drain target consensus epoch differs", ErrServingDrainMismatch)
	}
	if target.Incarnation == "" {
		return fmt.Errorf("%w: follower drain target has no incarnation", ErrServingDrainMismatch)
	}
	if target.Role != Follower || target.Pending || !target.VotingReady || !target.Ready || target.Active {
		return fmt.Errorf("%w: follower drain target is not a healthy applied voter", ErrNotReady)
	}
	if target.Term == 0 || target.Term != leader.Term || target.LeaderID != leader.NodeID {
		return fmt.Errorf("%w: follower drain target does not observe this exact leader term", ErrServingDrainMismatch)
	}
	if target.Last < target.Committed || target.Committed < target.Applied {
		return fmt.Errorf("%w: follower drain target has an invalid applied prefix", ErrServingDrainMismatch)
	}
	if target.Applied > leader.Applied {
		return fmt.Errorf("%w: follower drain target is ahead of the leader", ErrServingDrainMismatch)
	}
	return nil
}

func (a *Authority) currentVoter(ctx context.Context, nodeID string) (bool, error) {
	if a.cfg.Weighted {
		r, err := a.weightedRuntime()
		if err != nil {
			return false, err
		}
		for _, member := range r.engine.Members() {
			if member.ID == nodeID && member.Weight > 0 {
				return true, nil
			}
		}
		return false, nil
	}
	if a.cfg.Hashicorp != nil {
		r, err := a.hashicorpRuntime()
		if err != nil {
			return false, err
		}
		call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
		defer stop()
		members, err := r.node.Configuration(call)
		if err != nil {
			return false, err
		}
		for _, member := range members {
			if member.ID == nodeID {
				return true, nil
			}
		}
		return false, nil
	}
	return false, fmt.Errorf("%w: follower drain requires a consensus runtime", ErrNotReady)
}

// BeginServingDrainUnderMigration records a drain for the contacted leader
// after an operator-held migration fence has retired its serving generation.
// The ordinary active-leader lane stays closed while a member is fenced; this
// lane instead requires the exact applied hold (migration id, operation token
// and fence digest) and an inactive, already retired serving generation. That
// lets a supervisor record the drain it performs before the stop, and keeps the
// drain durable across the rollback until the operator ends the exact record.
// It never reactivates serving and never bypasses the fence.
func (a *Authority) BeginServingDrainUnderMigration(ctx context.Context, operation MigrationOperation, evidence json.RawMessage) (ServingDrain, error) {
	return a.beginServingDrain(ctx, &operation, evidence)
}

// requireAppliedMigrationHold proves that the caller names the currently
// applied operator hold. It reads the FSM-applied fence and validates the
// token, migration id and fence digest that were committed in the same entry as
// the retired serving generation; it never synthesizes a hold from status or
// from a local-only record.
func (a *Authority) requireAppliedMigrationHold(operation MigrationOperation) error {
	if !migrationIDPattern.MatchString(operation.MigrationID) {
		return fmt.Errorf("%w: invalid migration id", ErrMigrationMismatch)
	}
	if err := validateMigrationOperationToken(operation.Token); err != nil {
		return err
	}
	fence, ok := a.migrationFenceSnapshot()
	if !ok || fence.MigrationID != operation.MigrationID || fence.OperationToken != operation.Token {
		return ErrMigrationOperationNotFound
	}
	if err := validateMigrationOperationFenceDigest(fence, operation); err != nil {
		return err
	}
	return nil
}

func (a *Authority) beginServingDrain(ctx context.Context, under *MigrationOperation, evidence json.RawMessage) (ServingDrain, error) {
	var zero ServingDrain
	if len(evidence) != 0 {
		if err := validateMigrationFenceEvidence(evidence); err != nil {
			return zero, fmt.Errorf("%w: serving drain evidence: %v", errServingDrainCommand, err)
		}
	}
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	if under != nil {
		if err := a.requireAppliedMigrationHold(*under); err != nil {
			return zero, fmt.Errorf("%w: serving drain under migration", err)
		}
	}
	status := a.Status()
	if status.Role != Leader || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return zero, fmt.Errorf("%w: serving drain begin requires an active stable leader cut", ErrNotReady)
	}
	if under == nil {
		if !status.Active {
			return zero, fmt.Errorf("%w: serving drain begin requires an active stable leader cut", ErrNotReady)
		}
	} else {
		// The applied migration fence already retired this serving generation.
		// Requiring an inactive member keeps this lane from acting as an
		// ordinary active-leader bypass; the hold token is still mandatory.
		if status.Active || status.Activation == 0 {
			return zero, fmt.Errorf("%w: serving drain under migration requires a retired serving generation", ErrNotReady)
		}
	}
	if current, ok := a.ServingDrain(status.NodeID); ok {
		return current, ErrServingDrained
	}
	if err := a.servingDrainV2CapabilityBarrier(ctx, status); err != nil {
		return zero, err
	}
	if _, err := consensusEngineFromStatus(status); err != nil {
		return zero, err
	}
	last, err := a.lastServingDrainEpoch(status.NodeID)
	if err != nil {
		return zero, err
	}
	id, err := cluster.NewSecret()
	if err != nil {
		return zero, err
	}
	if !servingDrainIDPattern.MatchString(id) {
		return zero, errors.New("generated serving drain id is not canonical")
	}
	drain := ServingDrain{
		Format: servingDrainFormat, Version: servingDrainVersion, Phase: servingDrainPhaseServing,
		Epoch: last + 1, ID: id, NodeID: status.NodeID, Started: time.Now().UTC(),
		Incarnation: status.Incarnation, ConsensusEpoch: status.Epoch, Term: status.Term,
		Activation: status.Activation, Applied: status.Applied, HeadHash: status.HeadHash,
		Evidence: append(json.RawMessage(nil), evidence...),
	}
	command := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &drain}
	if err := a.proposeServingDrainCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return zero, err
	}
	current, ok := a.ServingDrain(status.NodeID)
	if !ok || current.ID != drain.ID || current.Epoch != drain.Epoch {
		return zero, fmt.Errorf("%w: serving drain begin did not publish the requested epoch", ErrIndeterminate)
	}
	return current, nil
}

// EndServingDrain clears exactly the named drain for one member. The caller may
// be any current leader so an operator can release a drained member after its
// process has stopped. Repeating the exact end is idempotent.
func (a *Authority) EndServingDrain(ctx context.Context, nodeID, id string, epoch uint64) error {
	return a.endServingDrain(ctx, nil, nodeID, id, epoch)
}

// EndServingDrainUnderMigration clears exactly one active drain while the
// stable leader remains retired by the exact applied migration hold. This is a
// control-record change only: the fence, token, activation and serving state
// stay unchanged. It lets an operator release a follower exclusion recorded by
// the hold-aware lane without pretending the retired leader is active.
func (a *Authority) EndServingDrainUnderMigration(ctx context.Context, operation MigrationOperation, nodeID, id string, epoch uint64) error {
	return a.endServingDrain(ctx, &operation, nodeID, id, epoch)
}

func (a *Authority) endServingDrain(ctx context.Context, under *MigrationOperation, nodeID, id string, epoch uint64) error {
	if err := validateServingDrainKey(nodeID, "node id"); err != nil {
		return err
	}
	if !servingDrainIDPattern.MatchString(id) || epoch == 0 {
		return fmt.Errorf("%w: invalid serving drain end identity", errServingDrainCommand)
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	if under != nil {
		if err := a.requireAppliedMigrationHold(*under); err != nil {
			return fmt.Errorf("%w: serving drain end under migration", err)
		}
	}
	status := a.Status()
	if status.Role != Leader {
		return fmt.Errorf("%w: serving drain end requires the current leader", ErrNotLeader)
	}
	if !status.Ready {
		return fmt.Errorf("%w: serving drain end requires a ready leader", ErrNotReady)
	}
	// A drained member cannot republish its Files generation, so after a
	// failover its activation hook can never mark this exact term Active. When
	// that member is the only surviving leader, requiring Active here would
	// make its own durable drain impossible to clear. Permit the contacted
	// leader to release exactly its own active drain without activation; ending
	// any other member's record still requires an activated leader.
	selfRelease := false
	if current, ok := a.ServingDrain(nodeID); ok && nodeID == status.NodeID && current.ID == id && current.Epoch == epoch {
		selfRelease = true
	}
	if under == nil {
		if !status.Active && !selfRelease {
			return fmt.Errorf("%w: serving drain end requires an activated leader", ErrNotReady)
		}
	} else if status.Active {
		return fmt.Errorf("%w: serving drain end under migration requires a retired stable leader", ErrNotReady)
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return fmt.Errorf("%w: serving drain end requires a stable applied cut", ErrUnstableCut)
	}
	current, active := a.ServingDrain(nodeID)
	if !active {
		last, err := a.lastServingDrainRecord(nodeID)
		if err != nil {
			return err
		}
		if last.Operation != servingDrainCommandEnd || last.NodeID != nodeID || last.ID != id || last.Epoch != epoch {
			return ErrServingDrainNotFound
		}
		return nil
	}
	if current.ID != id || current.Epoch != epoch {
		return fmt.Errorf("%w: active epoch %d id differs for %q", ErrServingDrainMismatch, current.Epoch, nodeID)
	}
	// Preserve the command version of a legacy active record. In particular, a
	// v1 end remains decodable by an old voter that cannot consume v2 commands;
	// only the new v2 record needs the all-voter protocol gate below.
	command := servingDrainCommand{Format: servingDrainFormat, Version: current.Version,
		Operation: servingDrainCommandEnd, NodeID: nodeID, ID: id, Epoch: epoch}
	if err := validateServingDrainCommand(command); err != nil {
		return err
	}
	if current.Version >= servingDrainVersion {
		if err := a.servingDrainV2CapabilityBarrier(ctx, status); err != nil {
			return err
		}
	}
	if err := a.proposeServingDrainCommand(ctx, command, status.Applied, status.HeadHash); err != nil {
		return err
	}
	if under != nil {
		if err := a.requireAppliedMigrationHold(*under); err != nil {
			return fmt.Errorf("%w: serving drain end under migration changed during proposal", err)
		}
	}
	if current, ok := a.ServingDrain(nodeID); ok && current.ID == id && current.Epoch == epoch {
		return fmt.Errorf("%w: serving drain end did not clear the record", ErrIndeterminate)
	}
	return nil
}

func servingDrainActiveNodeKey(nodeID string) []byte {
	key := make([]byte, 0, len(servingDrainActiveKey)+len(nodeID))
	key = append(key, servingDrainActiveKey...)
	return append(key, nodeID...)
}

func servingDrainLastNodeKey(nodeID string) []byte {
	key := make([]byte, 0, len(servingDrainLastKey)+len(nodeID))
	key = append(key, servingDrainLastKey...)
	return append(key, nodeID...)
}

func (a *Authority) lastServingDrainRecord(nodeID string) (servingDrainRecord, error) {
	var record servingDrainRecord
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(servingDrainBucket)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get(servingDrainLastNodeKey(nodeID))
		if len(raw) == 0 {
			return nil
		}
		return decodeDurableServingDrainRecord(raw, &record)
	})
	return record, err
}

func (a *Authority) lastServingDrainEpoch(nodeID string) (uint64, error) {
	if current, ok := a.ServingDrain(nodeID); ok {
		return current.Epoch, nil
	}
	last, err := a.lastServingDrainRecord(nodeID)
	if err != nil {
		return 0, err
	}
	if last.Drain != nil {
		return last.Drain.Epoch, nil
	}
	return last.Epoch, nil
}

func loadServingDrains(bucket *bolt.Bucket) (map[string]*ServingDrain, error) {
	if bucket == nil {
		return nil, nil
	}
	cursor := bucket.Cursor()
	out := make(map[string]*ServingDrain)
	for key, raw := cursor.Seek(servingDrainActiveKey); key != nil && bytes.HasPrefix(key, servingDrainActiveKey); key, raw = cursor.Next() {
		if len(raw) == 0 {
			return nil, errors.New("empty serving drain record")
		}
		var drain ServingDrain
		if err := decodeDurableServingDrain(raw, &drain); err != nil {
			return nil, err
		}
		node := string(key[len(servingDrainActiveKey):])
		if node != drain.NodeID {
			return nil, fmt.Errorf("%w: bucket key %q differs from drain node %q", ErrServingDrainMismatch, node, drain.NodeID)
		}
		copy := drain
		out[node] = &copy
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func decodeDurableServingDrain(raw []byte, drain *ServingDrain) error {
	if len(raw) == 0 {
		return errors.New("empty serving drain")
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(drain); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("serving drain has trailing data")
	}
	canonical, err := json.Marshal(drain)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("serving drain is not canonical JSON")
	}
	return drain.validate()
}

// applyServingDrainCommand atomically updates the durable drain bucket. Every
// consensus member invokes this callback; the caller supplies the transaction
// hook that persists its raft watermark in the same commit.
func (a *Authority) applyServingDrainCommand(ctx context.Context, command servingDrainCommand, metadata servingDrainControlMetadata, hook func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateServingDrainCommand(command); err != nil {
		return err
	}
	status := a.journalStatusApply()
	engine, err := consensusEngineFromStatus(status)
	if err != nil {
		return err
	}
	record := servingDrainRecord{
		Format: servingDrainRecordFormat, Version: servingDrainRecordVersion,
		Engine: engine.ID, EngineVersion: engine.Version,
		Operation: command.Operation, Index: metadata.Index, Term: metadata.Term,
		PayloadSHA256: metadata.PayloadSHA256,
	}
	if command.Drain != nil {
		copy := *command.Drain
		record.Drain = &copy
	}
	record.NodeID, record.ID, record.Epoch = command.NodeID, command.ID, command.Epoch
	if command.Drain != nil {
		record.NodeID = ""
	}
	recordRaw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	commandRaw, err := encodeServingDrainCommand(command)
	if err != nil {
		return err
	}
	var next map[string]*ServingDrain
	err = a.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists(servingDrainBucket)
		if err != nil {
			return err
		}
		current, err := loadServingDrains(bucket)
		if err != nil {
			return err
		}
		if current == nil {
			current = make(map[string]*ServingDrain)
		}
		next = cloneServingDrains(current)
		if next == nil {
			next = make(map[string]*ServingDrain)
		}
		var last servingDrainRecord
		if raw := bucket.Get(servingDrainLastNodeKey(commandNodeID(command))); len(raw) != 0 {
			if err := decodeDurableServingDrainRecord(raw, &last); err != nil {
				return err
			}
		}
		node := commandNodeID(command)
		switch command.Operation {
		case servingDrainCommandBegin:
			drain := *command.Drain
			if existing := next[node]; existing != nil {
				if existing.ID == drain.ID && existing.Epoch == drain.Epoch {
					break
				}
				return fmt.Errorf("%w: epoch %d is active for %q", ErrServingDrained, existing.Epoch, node)
			}
			lastEpoch := last.Epoch
			if last.Drain != nil {
				lastEpoch = last.Drain.Epoch
			}
			if drain.Epoch <= lastEpoch {
				return fmt.Errorf("%w: drain epoch must advance", ErrServingDrainMismatch)
			}
			raw, err := json.Marshal(&drain)
			if err != nil {
				return err
			}
			if err := bucket.Put(servingDrainActiveNodeKey(node), raw); err != nil {
				return err
			}
			if err := bucket.Put(servingDrainHistoryEntryKey(raw), []byte{1}); err != nil {
				return err
			}
			copy := drain
			next[node] = &copy
		case servingDrainCommandEnd:
			if next[node] == nil {
				if last.Operation == servingDrainCommandEnd && last.NodeID == node && last.ID == command.ID && last.Epoch == command.Epoch {
					break
				}
				return ErrServingDrainNotFound
			}
			if next[node].ID != command.ID || next[node].Epoch != command.Epoch {
				return fmt.Errorf("%w: active epoch %d id differs for %q", ErrServingDrainMismatch, next[node].Epoch, node)
			}
			if err := bucket.Delete(servingDrainActiveNodeKey(node)); err != nil {
				return err
			}
			delete(next, node)
		}
		if command.Operation == servingDrainCommandEnd {
			if err := bucket.Put(servingDrainEndHistoryEntryKey(commandRaw), []byte{1}); err != nil {
				return err
			}
		}
		if err := bucket.Put(servingDrainLastNodeKey(node), recordRaw); err != nil {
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
	a.servingDrains = next
	a.mu.Unlock()
	return nil
}

func commandNodeID(command servingDrainCommand) string {
	if command.Drain != nil {
		return command.Drain.NodeID
	}
	return command.NodeID
}

func servingDrainHistoryEntryKey(canonicalDrain []byte) []byte {
	return servingDrainHashedHistoryKey(servingDrainHistoryKey, canonicalDrain)
}

func servingDrainEndHistoryEntryKey(canonicalCommand []byte) []byte {
	return servingDrainHashedHistoryKey(servingDrainEndHistoryKey, canonicalCommand)
}

func servingDrainHashedHistoryKey(prefix, value []byte) []byte {
	sum := sha256.Sum256(value)
	key := make([]byte, 0, len(prefix)+len(sum)*2)
	key = append(key, prefix...)
	return append(key, []byte(fmt.Sprintf("%x", sum[:]))...)
}

func (a *Authority) servingDrainEndHistoryContains(canonicalCommand []byte) (bool, error) {
	exact := false
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(servingDrainBucket)
		if bucket != nil {
			exact = bucket.Get(servingDrainEndHistoryEntryKey(canonicalCommand)) != nil
		}
		return nil
	})
	return exact, err
}

func (a *Authority) servingDrainHistoryContains(canonicalDrain []byte) (exact, any bool, err error) {
	err = a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(servingDrainBucket)
		if bucket == nil {
			return nil
		}
		exact = bucket.Get(servingDrainHistoryEntryKey(canonicalDrain)) != nil
		cursor := bucket.Cursor()
		key, _ := cursor.Seek(servingDrainHistoryKey)
		any = key != nil && bytes.HasPrefix(key, servingDrainHistoryKey)
		return nil
	})
	return exact, any, err
}

func cloneServingDrains(in map[string]*ServingDrain) map[string]*ServingDrain {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*ServingDrain, len(in))
	for node, drain := range in {
		if drain == nil {
			continue
		}
		copy := *drain
		copy.Evidence = append(json.RawMessage(nil), drain.Evidence...)
		out[node] = &copy
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// putServingDrainsTx replaces the complete active-drain set carried by a
// snapshot. Last-per-node epoch records are deliberately retained: they are not
// rewritten by an older image and a stale local active entry cannot survive
// because the restored cut plus its retained tail is the only authority state.
func putServingDrainsTx(tx *bolt.Tx, drains map[string]*ServingDrain) error {
	bucket, err := tx.CreateBucketIfNotExists(servingDrainBucket)
	if err != nil {
		return err
	}
	var keys [][]byte
	cursor := bucket.Cursor()
	for key, _ := cursor.Seek(servingDrainActiveKey); key != nil && bytes.HasPrefix(key, servingDrainActiveKey); key, _ = cursor.Next() {
		keys = append(keys, append([]byte(nil), key...))
	}
	for _, key := range keys {
		if err := bucket.Delete(key); err != nil {
			return err
		}
	}
	for node, drain := range drains {
		if drain == nil || drain.NodeID != node {
			return fmt.Errorf("%w: snapshot drain key differs from its node", ErrServingDrainMismatch)
		}
		if err := drain.validate(); err != nil {
			return err
		}
		raw, err := json.Marshal(drain)
		if err != nil {
			return err
		}
		if err := bucket.Put(servingDrainActiveNodeKey(node), raw); err != nil {
			return err
		}
	}
	return nil
}

// persistSnapshotServingDrains installs the exact active set carried by a
// restored image. The retained tail replay is what re-validates any command
// above the image cut; this function never invents an end record.
func (a *Authority) persistSnapshotServingDrains(drains map[string]*ServingDrain) error {
	err := a.db.Update(func(tx *bolt.Tx) error { return putServingDrainsTx(tx, drains) })
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.servingDrains = cloneServingDrains(drains)
	a.mu.Unlock()
	return nil
}

func (a *Authority) replayOlderServingDrainCommand(command servingDrainCommand) error {
	node := commandNodeID(command)
	last, err := a.lastServingDrainRecord(node)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
	}
	switch command.Operation {
	case servingDrainCommandBegin:
		current, ok := a.ServingDrain(node)
		if ok && command.Drain != nil && sameServingDrain(current, *command.Drain) {
			return nil
		}
		if command.Drain != nil {
			raw, err := json.Marshal(command.Drain)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
			}
			exact, any, err := a.servingDrainHistoryContains(raw)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
			}
			if exact {
				return nil
			}
			if any {
				return fmt.Errorf("%w: older serving drain begin differs from durable history", ErrRaftFSMReplay)
			}
		}
		// Databases written before the content-addressed history retain only the
		// last end identity. The random 128-bit ID plus per-node epoch still
		// proves that this exact ended begin preceded the marker.
		if command.Drain != nil && last.Operation == servingDrainCommandEnd && last.NodeID == node &&
			last.ID == command.Drain.ID && last.Epoch == command.Drain.Epoch {
			return nil
		}
		return fmt.Errorf("%w: older serving drain begin is not durably present", ErrRaftFSMReplay)
	case servingDrainCommandEnd:
		raw, err := encodeServingDrainCommand(command)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
		}
		exact, err := a.servingDrainEndHistoryContains(raw)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrRaftFSMReplay, err)
		}
		if exact {
			return nil
		}
		if _, ok := a.ServingDrain(node); ok {
			return fmt.Errorf("%w: older serving drain end did not remain cleared", ErrRaftFSMReplay)
		}
		if last.Operation != servingDrainCommandEnd || last.NodeID != node || last.ID != command.ID || last.Epoch != command.Epoch {
			return fmt.Errorf("%w: older serving drain end differs", ErrRaftFSMReplay)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown serving drain operation", ErrRaftFSMReplay)
	}
}

// proposeServingDrainCommand submits the control record through the active
// consensus engine. It bypasses ordinary application admission on purpose: the
// record must be installable while the serving generation is still active and
// must remain clearable after that generation retired.
func (a *Authority) proposeServingDrainCommand(ctx context.Context, command servingDrainCommand, expectedApplied uint64, expectedHead string) error {
	data, err := encodeServingDrainCommand(command)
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
			return mapHashicorpProposalError(err)
		}
		result, ok := proposal.Response.(RaftApplyResult)
		if !ok || result.Index != proposal.Index || result.Term != now.Term || result.Sequence != expectedApplied || result.HeadHash != expectedHead {
			err = fmt.Errorf("%w: serving drain proposal index=%d term=%d result=%T %+v", ErrDiverged, proposal.Index, proposal.Term, proposal.Response, proposal.Response)
			r.poison(err)
			return errors.Join(ErrIndeterminate, err)
		}
		return nil
	}
	return fmt.Errorf("%w: serving drain requires a consensus engine", ErrNotReady)
}
