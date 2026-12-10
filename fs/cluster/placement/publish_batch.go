package placement

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/zeebo/xxh3"
)

const MaxPublishBatch = clustermeta.MaxTransactBatchEntries

var ErrPublishBatchUnsupported = errors.New("placement publication batch is not supported")

// A private prepare result, never a consensus outcome. Exact equality and the
// callback's completed no-op plan distinguish it from every engine error.
var errPublicationBatchUnchanged = errors.New("publication batch is already canonical")

// Publication borrows one caller-owned plan and its externally verified durable
// receipts. All PUT workers must have joined before PublishBatch. The caller
// must not mutate these inputs or abort their reservations during the call.
type Publication struct {
	Prepared Prepared
	Receipts []clusterdata.Receipt
}

// BatchCommitFunc invokes prepare once under the shared Authority gate and
// commits its ordered original placement commands as one bounded Raft range.
// It returns nil only after every native Apply and Sync finishes. Errors after
// Raft index allocation or uncertain consensus must preserve indeterminacy; no
// scalar retry
// or implicit replay is permitted. An error returned by prepare is propagated
// unchanged. The committer must not retain prepare or its payload slices after
// return, though consensus may finish applying its own copied commands later.
//
// Placement plans return the "placement" domain. A dependent plan may append
// its own registered domain, so the committer must preserve caller domains
// instead of relabeling the whole range.
type BatchCommitFunc func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error

// BatchWithProofCommitFunc has BatchCommitFunc's commit and error contract. On
// complete success it may return one Authority batch proof naming the exact
// applied range tail; nil keeps the ordinary fresh-read/native-Sync fallback.
type BatchWithProofCommitFunc func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) (*clustermeta.PostCommitProof, error)

// SetBatchCommitter, like SetCommitter, runs before exposing any root or scope.
// Only an engine with an explicit durable range primitive may install it.
func (s *Store) SetBatchCommitter(commit BatchCommitFunc) { s.batchCommit = commit }

// SetBatchWithProofCommitter installs an independent exact-proof lane. The
// original Scalar and Batch APIs never use it.
func (s *Store) SetBatchWithProofCommitter(commit BatchWithProofCommitFunc) {
	s.batchProofCommit = commit
}

// SupportsPublishBatch reports installed capability, never current readiness,
// quorum, ownership or a durability proof. All scopes share the same callback.
func (s *Store) SupportsPublishBatch() bool { return s.batchCommit != nil }

// SupportsPublishBatchWithProof reports only that the proof-enabled range lane
// was installed. The returned proof is still checked against the live Engine.
func (s *Store) SupportsPublishBatchWithProof() bool { return s.batchProofCommit != nil }

// BatchDependency is an additional ordered Authority command that depends on
// the canonical records selected by one placement publication plan. Extend
// creates Commands and, when it allocates local state, a matching Abort function.
// Publish runs only after the complete ordered range is durably applied; Abort
// runs on every earlier outcome and must release the dependent local state
// without retrying or publishing it.
type BatchDependency struct {
	Commands []clustermeta.DomainPayload
	Publish  func() error
	// PublishWithProof is used only by PublishBatchWithProof. It receives nil
	// when the range committed without an exact proof; on success it must run
	// the original full publication path in that case. It must not retain the
	// proof after return. Publish remains the compatibility path.
	PublishWithProof func(*clustermeta.PostCommitProof) error
	Abort            func()
}

// BatchExtender plans a dependent command after placement has selected its
// canonical records and before Authority allocates indices. nextSequence is the
// exact application sequence the first returned dependency command will receive.
// It is called at most once while the common Authority gate is held. On error,
// it must release any state it allocated itself. Returned commands remain
// borrowed until the batch call returns.
type BatchExtender func(context.Context, []Record, uint64) (BatchDependency, error)

// PublishBatch publishes at most MaxPublishBatch plans in input order. Same-key
// candidates select the first canonical record, including a record selected by
// an earlier command in this group. Success returns independently owned records;
// no mapping is committed here. Mapping admission must happen after success.
//
// Planning failures append nothing. Consensus failures may leave a durable
// prefix or late Apply, so an error returns no confirmed records and never
// retries. Once allocation is acquired the call consumes only its exact input
// reservations on every outcome; uploaded entities and their original protection
// deadlines survive. Only complete success releases sibling content reservations.
func (s *Store) PublishBatch(ctx context.Context, publications []Publication) ([]Record, error) {
	return s.publishBatch(ctx, publications, nil)
}

// PublishBatchWith is PublishBatch with one caller-ordered dependent Authority
// command group. It lets a file mapping follow placement publication in the same
// Raft proposal while both original native domains still perform their own
// ordered Apply and Sync. It is an ordered prefix, not an atomic cross-domain
// business transaction. The dependency Publish is never called before the whole
// range succeeds, and no scalar retry is attempted after proposal ambiguity.
func (s *Store) PublishBatchWith(ctx context.Context, publications []Publication, extend BatchExtender) ([]Record, error) {
	if extend == nil {
		return nil, errors.New("publication batch dependency extender required")
	}
	return s.publishBatch(ctx, publications, extend)
}

// PublishBatchWithProof is an independent optional lane for an exact dependent
// proof consumer. It has PublishBatchWith's records, errors, reservations and
// ordered Apply/Sync boundaries. A returned proof names the complete committed
// range and remains owned by the caller, who must Revoke it at the operation
// boundary; nil proof means the consumer must retain its original full path.
// The whole range still applies and natively syncs every command before return.
func (s *Store) PublishBatchWithProof(ctx context.Context, publications []Publication, extend BatchExtender) ([]Record, *clustermeta.PostCommitProof, error) {
	if extend == nil {
		return nil, nil, errors.New("publication batch dependency extender required")
	}
	if !s.SupportsPublishBatchWithProof() {
		return nil, nil, ErrPublishBatchUnsupported
	}
	return s.publishBatchMode(ctx, publications, extend, true)
}

func (s *Store) publishBatch(ctx context.Context, publications []Publication, extend BatchExtender) ([]Record, error) {
	records, _, err := s.publishBatchMode(ctx, publications, extend, false)
	return records, err
}

func (s *Store) publishBatchMode(ctx context.Context, publications []Publication, extend BatchExtender, withProof bool) ([]Record, *clustermeta.PostCommitProof, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if len(publications) == 0 {
		return nil, nil, nil
	}
	if len(publications) > MaxPublishBatch {
		return nil, nil, errors.New("publication batch exceeds count limit")
	}
	if !s.SupportsPublishBatch() || withProof && !s.SupportsPublishBatchWithProof() {
		return nil, nil, ErrPublishBatchUnsupported
	}
	if err := s.beginOperation(ctx); err != nil {
		return nil, nil, err
	}
	defer s.endOperation()
	admission := s.publicationAdmission()
	owned := make([]Publication, len(publications))
	keys := make([]string, len(publications))
	for i, publication := range publications {
		if len(publication.Receipts) > Replicas || len(publication.Prepared.Record.Replicas) > Replicas {
			return nil, nil, errors.New("publication batch item exceeds replica limit")
		}
		owned[i] = publication
		owned[i].Prepared.Record.Replicas = append([]Replica(nil), publication.Prepared.Record.Replicas...)
		owned[i].Receipts = append([]clusterdata.Receipt(nil), publication.Receipts...)
		key, err := s.validatePreparedScope(owned[i].Prepared)
		if err != nil {
			return nil, nil, err
		}
		keys[i] = key
	}
	unlockKeys, err := s.lockPublicationKeys(ctx, keys)
	if err != nil {
		return nil, nil, err
	}
	defer unlockKeys()
	unlock, err := s.lockAllocation(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer unlock()
	// A prepared plan's reservation is the only proof that its uploaded
	// objects still belong to this exact batch attempt. Planning can fail
	// before any proposal (for example a dependency or volume-epoch check),
	// and the caller may then retry each item through its scalar lane. Keep
	// the reservations for that definite no-proposal outcome; consume them
	// only once the approved command range is handed to the authority.
	releaseReservations := false
	defer func() {
		if releaseReservations {
			for i := range owned {
				s.releasePublicationReservation(owned[i].Prepared, keys[i])
			}
		}
	}()
	var records []Record
	published := make(map[publicationContent]bool)
	unchanged := false
	prepared := 0
	dependencyCreated := false
	dependencyPublished := false
	var dependency BatchDependency
	var proof *clustermeta.PostCommitProof
	proofHandedOff := false
	defer func() {
		if proof != nil && !proofHandedOff {
			proof.Revoke()
		}
	}()
	defer func() {
		if dependencyCreated && !dependencyPublished && dependency.Abort != nil {
			dependency.Abort()
		}
	}()
	s.operationMu.beginCommit()
	err = func() error {
		defer s.operationMu.endCommit()
		prepareRange := func(call context.Context, first uint64) ([]clustermeta.DomainPayload, error) {
			prepared++
			if prepared != 1 {
				return nil, errors.New("publication batch prepare repeated")
			}
			if admission != nil {
				if err := admission(call); err != nil {
					return nil, err
				}
			}
			var payloads [][]byte
			var planErr error
			records, payloads, planErr = s.planPublicationBatch(call, owned, keys, clustermeta.MaxTransactBatchBytes, published)
			if planErr != nil {
				return nil, planErr
			}
			commands := make([]clustermeta.DomainPayload, len(payloads))
			for i, payload := range payloads {
				commands[i] = clustermeta.DomainPayload{Domain: "placement", Payload: payload}
			}
			if extend != nil {
				dependency, planErr = extend(call, append([]Record(nil), records...), first+uint64(len(commands)))
				if planErr != nil {
					return nil, planErr
				}
				dependencyCreated = true
				if withProof && dependency.PublishWithProof == nil {
					return nil, errors.New("proof publication dependency must provide PublishWithProof")
				}
				if len(commands)+len(dependency.Commands) > clustermeta.MaxTransactBatchEntries {
					return nil, errors.New("publication dependency batch exceeds count limit")
				}
				total := 0
				for _, command := range commands {
					total += len(command.Payload)
				}
				for _, command := range dependency.Commands {
					if command.Domain == "" || len(command.Payload) == 0 || total > clustermeta.MaxTransactBatchBytes-len(command.Payload) {
						return nil, errors.New("publication dependency batch exceeds byte limit or lacks a domain")
					}
					total += len(command.Payload)
					commands = append(commands, command)
				}
			}
			if len(commands) == 0 {
				unchanged = true
				releaseReservations = true
				return nil, errPublicationBatchUnchanged
			}
			releaseReservations = true
			return commands, nil
		}
		if withProof {
			var commitErr error
			proof, commitErr = s.batchProofCommit(ctx, prepareRange)
			return commitErr
		}
		return s.batchCommit(ctx, prepareRange)
	}()
	if err != nil && !(unchanged && err == errPublicationBatchUnchanged) {
		return nil, nil, err
	}
	if unchanged && proof != nil {
		proof.Revoke()
		proof = nil
	}
	if prepared != 1 || len(records) != len(owned) {
		return nil, nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("publication batch committer did not complete one plan"))
	}
	if dependencyCreated {
		if withProof {
			if pubErr := dependency.PublishWithProof(proof); pubErr != nil {
				return nil, nil, errors.Join(clustermeta.ErrIndeterminate, pubErr)
			}
		} else if dependency.Publish != nil {
			if pubErr := dependency.Publish(); pubErr != nil {
				return nil, nil, errors.Join(clustermeta.ErrIndeterminate, pubErr)
			}
		}
		dependencyPublished = true
	}
	dependencyPublished = true
	for content := range published {
		s.releaseContentReservations(content.key, content.hash)
	}
	proofHandedOff = true
	return records, proof, nil
}

// Acquiring distinct keys individually is insufficient: different keys can
// share one of the 128 stripes. Sort and acquire each numeric stripe once.
func (s *Store) lockPublicationKeys(ctx context.Context, keys []string) (func(), error) {
	selected := make(map[int]bool, len(keys))
	var slots []int
	for _, key := range keys {
		slot := int(xxh3.HashString(key) % uint64(len(s.locks)))
		if !selected[slot] {
			selected[slot] = true
			slots = append(slots, slot)
		}
	}
	sort.Ints(slots)
	locked := 0
	unlock := func() {
		for locked > 0 {
			locked--
			<-s.locks[slots[locked]]
		}
	}
	for _, slot := range slots {
		select {
		case s.locks[slot] <- struct{}{}:
			locked++
		case <-ctx.Done():
			unlock()
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (s *Store) releasePublicationReservation(p Prepared, physical string) {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	if current, ok := s.reservations[p.UploadID]; ok && current.key == physical && current.volume == p.Record.DataVolumeID && current.epoch == p.VolumeEpoch && current.descriptor == p.Record.Descriptor {
		s.releaseReservationLocked(p.UploadID)
	}
}

func (s *Store) validatePreparedScope(p Prepared) (string, error) {
	if p.indexEpoch != s.indexEpoch {
		return "", ErrPlacementChanged
	}
	if p.Expires.IsZero() || !time.Now().Before(p.Expires) {
		return "", errors.New("prepared publication lease expired")
	}
	physical, err := s.scopedKey(p.Key)
	if err != nil {
		return "", err
	}
	if p.Record.Descriptor.NamespaceID != s.namespaceID {
		return "", errors.New("prepared record outside placement namespace")
	}
	return physical, nil
}

type publicationContent struct{ key, hash string }

type publicationCanonical struct {
	record Record
	exists bool
}

func (s *Store) planPublicationBatch(ctx context.Context, input []Publication, keys []string, maxBytes int, published map[publicationContent]bool) ([]Record, [][]byte, error) {
	if err := s.routingError(); err != nil {
		return nil, nil, err
	}
	canonical := make(map[string]publicationCanonical, len(input))
	volumes := make(map[string]DataVolume)
	loadVolume := func(id string) (DataVolume, error) {
		if v, ok := volumes[id]; ok {
			return v, nil
		}
		v, err := s.resolveVolume(ctx, id)
		if err == nil {
			volumes[id] = v
		}
		return v, err
	}
	results := make([]Record, len(input))
	var commands [][]byte
	total := 0
	for i, publication := range input {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		physical, err := s.validatePreparedScope(publication.Prepared)
		if err != nil || physical != keys[i] {
			if err == nil {
				err = ErrPlacementChanged
			}
			return nil, nil, err
		}
		current, ok := canonical[physical]
		if !ok {
			r, err := s.record(ctx, publication.Prepared.Key)
			if err != nil && !errors.Is(err, backend.ErrNotFound) {
				return nil, nil, err
			}
			current = publicationCanonical{r, err == nil}
			canonical[physical] = current
		}
		record, mutation, err := s.planPublication(ctx, publication.Prepared, publication.Receipts, physical, current.record, current.exists)
		if err != nil {
			return nil, nil, err
		}
		if mutation != nil {
			// Model the scalar native transaction's decrements and capacity check
			// before proposing any command, including replacements sharing a volume.
			if !current.exists || !sameStoredRecord(current.record, record) {
				if current.exists {
					v, err := loadVolume(current.record.DataVolumeID)
					if err != nil {
						return nil, nil, err
					}
					v.Objects--
					v.EncodedBytes -= current.record.Descriptor.EncodedSize
					if err := validateVolume(v); err != nil {
						return nil, nil, err
					}
					volumes[v.ID] = v
				}
				v, err := loadVolume(record.DataVolumeID)
				if err != nil {
					return nil, nil, err
				}
				if v.Epoch != mutation.VolumeEpoch || v.Objects >= s.cfg.DataVolumeObjects || record.Descriptor.EncodedSize > s.cfg.DataVolumeBytes-v.EncodedBytes {
					return nil, nil, ErrPlacementChanged
				}
				v.Objects++
				v.EncodedBytes += record.Descriptor.EncodedSize
				if err := validateVolume(v); err != nil {
					return nil, nil, err
				}
				volumes[v.ID] = v
			}
			mutation.Version = 1
			s.identityMu.RLock()
			mutation.Identity = s.identity
			s.identityMu.RUnlock()
			payload, err := json.Marshal(mutation)
			if err != nil {
				return nil, nil, err
			}
			if len(payload) > 64<<10 || len(payload) > maxBytes-total {
				return nil, nil, errors.New("publication batch exceeds byte limit")
			}
			total += len(payload)
			commands = append(commands, payload)
			published[publicationContent{physical, record.Descriptor.RawHash}] = true
			canonical[physical] = publicationCanonical{record, true}
		}
		record.Replicas = append([]Replica(nil), record.Replicas...)
		results[i] = record
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return results, commands, nil
}
