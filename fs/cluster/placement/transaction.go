package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	bolt "go.etcd.io/bbolt"
)

// CommitFunc serializes this mutation in the same authority log as namespace
// changes. prepare is evaluated under that authority's write gate.
type CommitFunc func(context.Context, func(context.Context, uint64) ([]byte, error)) error

type indexMutation struct {
	Version        int         `json:"version"`
	Identity       string      `json:"identity,omitempty"`
	Init           bool        `json:"init,omitempty"`
	Key            string      `json:"key"`
	Record         *Record     `json:"record,omitempty"`
	Delete         bool        `json:"delete,omitempty"`
	Expected       string      `json:"expected,omitempty"`
	Volume         *DataVolume `json:"volume,omitempty"`
	VolumeExpected string      `json:"volume_expected,omitempty"`
	VolumeEpoch    uint64      `json:"volume_epoch,omitempty"`
}

// SetCommitter must be called before exposing the store or starting core.
func (s *Store) SetCommitter(commit CommitFunc) { s.commit = commit }

// AdmissionFunc is evaluated inside the Authority prepare callback, before
// this store assigns or persists a mutation. It must return an error to refuse
// the publication; the sweep variant is used only by online GC's own pruning
// commit, which has to proceed while its replicated deletion fence is active.
type AdmissionFunc func(context.Context) error

// SetAdmission installs the publication gate used by every scalar and batch
// mutation. It must be called before the store is exposed. Nil keeps the
// original local/testing behavior.
func (s *Store) SetAdmission(admit AdmissionFunc) {
	s.admissionMu.Lock()
	s.admission = admit
	s.admissionMu.Unlock()
}

// SetSweepAdmission installs the gate for GC's own placement-pruning commit.
// It normally checks the same generation but deliberately ignores the fence.
func (s *Store) SetSweepAdmission(admit AdmissionFunc) {
	s.admissionMu.Lock()
	s.sweepAdmission = admit
	s.admissionMu.Unlock()
}

func (s *Store) publicationAdmission() AdmissionFunc {
	s.admissionMu.RLock()
	admit := s.admission
	s.admissionMu.RUnlock()
	return admit
}

func (s *Store) pruningAdmission() AdmissionFunc {
	s.admissionMu.RLock()
	admit := s.sweepAdmission
	if admit == nil {
		// Fail closed: a fence-aware store that forgot to install the sweep
		// admission keeps the ordinary publication gate.
		admit = s.admission
	}
	s.admissionMu.RUnlock()
	return admit
}

// commitPrepare brackets every production CommitFunc invocation. Authority
// applies synchronously from inside these callbacks; the operation gate uses
// this counter to admit that Apply without weakening replacement exclusion.
func (s *Store) commitPrepare(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
	return s.commitAdmitted(ctx, prepare, s.publicationAdmission())
}

// commitPrepareSweep is the only commit path allowed to pass an active
// replicated deletion fence. It still applies the sweep admission so a stale
// Meta generation cannot delete placement records after losing ownership.
func (s *Store) commitPrepareSweep(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
	return s.commitAdmitted(ctx, prepare, s.pruningAdmission())
}

func (s *Store) commitAdmitted(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error), admit AdmissionFunc) error {
	s.operationMu.beginCommit()
	defer s.operationMu.endCommit()
	guarded := func(call context.Context, sequence uint64) ([]byte, error) {
		if admit != nil {
			if err := admit(call); err != nil {
				return nil, err
			}
		}
		return prepare(call, sequence)
	}
	return s.commit(ctx, guarded)
}

func (s *Store) lockApply(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.applyMu <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.applyMu
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) unlockApply() { <-s.applyMu }

// Apply atomically records the authority sequence with the mutation. Replaying
// an already applied prefix cannot restore an older object index.
func (s *Store) Apply(ctx context.Context, sequence uint64, payload []byte) error {
	if err := s.beginAuthorityApply(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	return s.apply(ctx, sequence, payload)
}

func (s *Store) apply(ctx context.Context, sequence uint64, payload []byte) error {
	var m indexMutation
	if len(payload) > 64<<10 || json.Unmarshal(payload, &m) != nil || m.Version != 1 {
		return errors.New("invalid replicated object-index mutation")
	}
	objectMutation := m.Record != nil || m.Delete
	if !m.Init && !objectMutation && m.Volume == nil {
		return errors.New("missing index or volume mutation")
	}
	if objectMutation {
		namespace, _, err := splitScopedKey(m.Key)
		if err != nil {
			return err
		}
		if m.Record != nil && (s.validateRecord(*m.Record) != nil || m.Record.Descriptor.NamespaceID != namespace || m.Delete) {
			return clusterdata.ErrIntegrity
		}
	}
	if m.Volume != nil && validateVolume(*m.Volume) != nil {
		return clusterdata.ErrIntegrity
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Serialize Sync and RAM publication with native commits so another Apply
	// cannot publish a newer route and then be overwritten by this older one.
	if err := s.lockApply(ctx); err != nil {
		return err
	}
	defer s.unlockApply()
	s.identityMu.RLock()
	pinnedIdentity, localIdentity := s.identityPinned, s.identity
	s.identityMu.RUnlock()
	writeIdentity := m.Identity != "" && (!pinnedIdentity || m.Identity == localIdentity)
	// A previous native transaction may already contain this authority sequence
	// even though its Sync failed. Flush and rebuild before the replay-prefix
	// shortcut; otherwise a duplicate Apply would leave RAM permanently stale.
	if s.routingError() != nil {
		if err := s.syncIndex(); err != nil {
			return s.failRouting(err)
		}
		if err := s.loadVolumes(); err != nil {
			return s.failRouting(err)
		}
	}
	changed := make(map[string]DataVolume)
	applied := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		f := tx.Bucket(formatBucket)
		if last := f.Get([]byte("authority-sequence")); len(last) == 8 && sequence > 0 && sequence <= binary.BigEndian.Uint64(last) {
			return nil
		}
		b := tx.Bucket(objectsBucket)
		if objectMutation && m.Expected != "" && chunk.Hash(b.Get([]byte(m.Key))) != m.Expected {
			return ErrPlacementChanged
		}
		if m.Volume != nil {
			v := *m.Volume
			vb := tx.Bucket(volumesBucket)
			old := vb.Get([]byte(v.ID))
			encoded, err := json.Marshal(v)
			if err != nil {
				return err
			}
			if m.VolumeExpected != "" {
				if old == nil || chunk.Hash(old) != m.VolumeExpected {
					return ErrPlacementChanged
				}
				previous, err := volumeInTx(tx, v.ID)
				if err != nil || previous.NamespaceID != v.NamespaceID {
					return clusterdata.ErrIntegrity
				}
			} else if old != nil && !bytes.Equal(old, encoded) {
				return ErrPlacementChanged
			}
			if err := vb.Put([]byte(v.ID), encoded); err != nil {
				return err
			}
			changed[v.ID] = v
		}
		if objectMutation {
			oldBytes := b.Get([]byte(m.Key))
			var old Record
			if oldBytes != nil {
				if json.Unmarshal(oldBytes, &old) != nil || s.validateRecord(old) != nil {
					return clusterdata.ErrIntegrity
				}
			}
			unchanged := m.Record != nil && oldBytes != nil && sameStoredRecord(old, *m.Record)
			if !unchanged {
				if oldBytes != nil {
					v, err := accountRecord(tx, old, -1)
					if err != nil {
						return err
					}
					changed[v.ID] = v
				}
				if m.Delete {
					if err := b.Delete([]byte(m.Key)); err != nil {
						return err
					}
				} else {
					v, err := volumeInTx(tx, m.Record.DataVolumeID)
					if err != nil {
						return err
					}
					if m.VolumeEpoch != 0 && (v.Epoch != m.VolumeEpoch || v.Objects >= s.cfg.DataVolumeObjects || m.Record.Descriptor.EncodedSize > s.cfg.DataVolumeBytes-v.EncodedBytes) {
						return ErrPlacementChanged
					}
					v, err = accountRecord(tx, *m.Record, 1)
					if err != nil {
						return err
					}
					changed[v.ID] = v
					data, err := marshalStoredRecord(*m.Record)
					if err != nil {
						return err
					}
					if err := b.Put([]byte(m.Key), data); err != nil {
						return err
					}
				}
			}
		}
		if writeIdentity {
			if err := f.Put([]byte("storage-identity"), []byte(m.Identity)); err != nil {
				return err
			}
		}
		if sequence > 0 {
			var seq [8]byte
			binary.BigEndian.PutUint64(seq[:], sequence)
			if err := f.Put([]byte("authority-sequence"), seq[:]); err != nil {
				return err
			}
		}
		applied = true
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.syncIndex(); err != nil {
		return s.failRouting(err)
	}
	if !applied {
		return nil
	}
	s.mutationEpoch.Add(1)
	for _, v := range changed {
		s.publishVolume(v)
	}
	if writeIdentity {
		s.identityMu.Lock()
		s.identity = m.Identity
		s.identityMu.Unlock()
	}
	return nil
}
func (s *Store) mutation(ctx context.Context, m indexMutation) error {
	if err := s.routingError(); err != nil {
		return err
	}
	m.Version = 1
	s.identityMu.RLock()
	m.Identity = s.identity
	s.identityMu.RUnlock()
	if s.commit != nil {
		return s.commitPrepare(ctx, func(context.Context, uint64) ([]byte, error) { return json.Marshal(m) })
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return s.apply(ctx, 0, data)
}

// Lookup returns an immutable placement record. Endpoint changes are resolved
// from Registry without rewriting the persisted replica identities.
func (s *Store) Lookup(ctx context.Context, key string) (Record, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Record{}, err
	}
	defer s.endOperation()
	r, err := s.record(ctx, key)
	if err != nil {
		return r, err
	}
	return s.preferRegion(r, s.cfg.Nodes()), nil
}

func (s *Store) preferRegion(r Record, members []Member) Record {
	if s.cfg.Region == "" {
		return r
	}
	var local [Replicas]bool
	for i, replica := range r.Replicas {
		for _, m := range members {
			if m.Region == s.cfg.Region && m.Healthy && m.NodeID == replica.NodeID && m.StorageIncarnation == replica.StorageIncarnation {
				local[i] = true
				break
			}
		}
	}
	r.Replicas = append([]Replica(nil), r.Replicas...)
	var ordered [Replicas]Replica
	position := 0
	for i, replica := range r.Replicas {
		if local[i] {
			ordered[position] = replica
			position++
		}
	}
	for i, replica := range r.Replicas {
		if !local[i] {
			ordered[position] = replica
			position++
		}
	}
	copy(r.Replicas, ordered[:len(r.Replicas)])
	return r
}
func (s *Store) Members() []Member { return s.cfg.Nodes() }

// Ready reports whether the current registry snapshot can sustain an RF3
// placement for the largest permitted object. It applies the same eligibility
// rules as Placement, without reserving a volume or touching a Data node. The
// Meta health endpoint uses this before advertising the file service as ready;
// ordinary writes must still validate the registry when they are admitted.
func (s *Store) Ready() error {
	if s == nil || s.storeState == nil || s.cfg.Nodes == nil {
		return ErrInsufficientNodes
	}
	_, err := placementSize("cpfs-placement-readiness", s.cfg.Nodes(), s.cfg.MaxObjectBytes)
	return err
}

type Prepared struct {
	Key         string    `json:"key"`
	Record      Record    `json:"record"`
	UploadID    string    `json:"upload_id"`
	AttemptID   string    `json:"attempt_id"`
	Existing    bool      `json:"existing"`
	Expires     time.Time `json:"expires"`
	VolumeEpoch uint64    `json:"volume_epoch"`
	Expected    string    `json:"expected,omitempty"`
	indexEpoch  uint64
}

func (s *Store) Prepare(ctx context.Context, key string, d clusterdata.Descriptor) (Prepared, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Prepared{}, err
	}
	defer s.endOperation()
	return s.prepareObject(ctx, key, d, false, true)
}

func (s *Store) prepareObject(ctx context.Context, key string, d clusterdata.Descriptor, replace, protect bool) (Prepared, error) {
	key, err := cleanKey(key)
	if err != nil {
		return Prepared{}, err
	}
	if err := d.Validate(s.cfg.MaxObjectBytes); err != nil {
		return Prepared{}, err
	}
	if d.NamespaceID != s.namespaceID {
		return Prepared{}, errors.New("descriptor outside placement namespace")
	}
	unlock, err := s.lockAllocation(ctx)
	if err != nil {
		return Prepared{}, err
	}
	defer unlock()
	s.expireReservations(time.Now())
	var expected string
	if r, e := s.record(ctx, key); e == nil {
		if !replace || r.Descriptor == d {
			if r.Descriptor.RawHash != d.RawHash || r.Descriptor.RawSize != d.RawSize {
				if !replace {
					return Prepared{}, clusterdata.ErrConflict
				}
			} else {
				expires := time.Now().Add(s.cfg.PrepareTTL)
				var err error
				if protect {
					expires, err = s.protectPrepared(r.Descriptor)
				}
				return Prepared{Key: key, Record: r, Existing: true, Expires: expires, indexEpoch: s.indexEpoch}, err
			}
		}
		expected = fingerprint(r)
	} else if !errors.Is(e, backend.ErrNotFound) {
		return Prepared{}, e
	}
	if s.reservationCount() >= s.cfg.MaxListEntries {
		return Prepared{}, errors.New("pending data volume upload limit reached")
	}
	physical, err := s.scopedKey(key)
	if err != nil {
		return Prepared{}, err
	}
	v, shared, err := s.pendingVolume(ctx, physical, d)
	if err != nil {
		return Prepared{}, err
	}
	if !shared {
		v, err = s.allocateVolume(ctx, physical, d.EncodedSize)
	}
	if err != nil {
		return Prepared{}, err
	}
	upload, err := newID()
	if err != nil {
		return Prepared{}, err
	}
	attempt, err := newID()
	if err != nil {
		return Prepared{}, err
	}
	expires := time.Now().Add(s.cfg.PrepareTTL)
	if protect {
		expires, err = s.protectPrepared(d)
		if err != nil {
			return Prepared{}, err
		}
	}
	r := Record{Version: 1, DataVolumeID: v.ID, Descriptor: d, Replicas: append([]Replica(nil), v.Replicas...), ModTime: time.Now().UTC()}
	s.reservationMu.Lock()
	s.reservations[upload] = volumeReservation{volume: v.ID, epoch: v.Epoch, key: physical, descriptor: d, expires: expires}
	s.rebuildPendingVolumes()
	s.reservationMu.Unlock()
	return Prepared{Key: key, Record: r, UploadID: upload, AttemptID: attempt, Expires: expires, VolumeEpoch: v.Epoch, Expected: expected, indexEpoch: s.indexEpoch}, nil
}

// Publish accepts externally verified durable receipts. The content-key lock
// selects one canonical representation and logical volume across all racers.
func (s *Store) Publish(ctx context.Context, p Prepared, receipts []clusterdata.Receipt) (Record, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Record{}, err
	}
	defer s.endOperation()
	return s.publishPrepared(ctx, p, receipts, false)
}

func (s *Store) publishPrepared(ctx context.Context, p Prepared, receipts []clusterdata.Receipt, keyLocked bool) (Record, error) {
	physical, err := s.validatePreparedScope(p)
	if err != nil {
		return Record{}, err
	}
	if !keyLocked {
		unlock, err := s.keyLock(ctx, physical)
		if err != nil {
			return Record{}, err
		}
		defer unlock()
	}
	unlock, err := s.lockAllocation(ctx)
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	defer s.releaseReservation(p.UploadID)
	current, err := s.record(ctx, p.Key)
	if err != nil && !errors.Is(err, backend.ErrNotFound) {
		return Record{}, err
	}
	result, mutation, err := s.planPublication(ctx, p, receipts, physical, current, err == nil)
	if err != nil {
		return Record{}, err
	}
	if mutation == nil {
		return result, nil
	}
	if err := s.mutation(ctx, *mutation); err != nil {
		return Record{}, err
	}
	s.releaseContentReservations(physical, p.Record.Descriptor.RawHash)
	// The serialized mutation already identifies this publication's canonical
	// record. Return an owned slice without reading a later database version.
	result.Replicas = append([]Replica(nil), result.Replicas...)
	return result, nil
}

// planPublication performs the original scalar publication checks without
// committing, releasing reservations or publishing RAM. Its caller holds the
// physical key stripe and allocation gate; a batch supplies a virtual current
// record selected by preceding commands in input order.
func (s *Store) planPublication(ctx context.Context, p Prepared, receipts []clusterdata.Receipt, physical string, current Record, exists bool) (Record, *indexMutation, error) {
	if exists {
		r := current
		if p.Expected == "" {
			return r, nil, nil
		}
		if fingerprint(r) != p.Expected {
			return Record{}, nil, ErrPlacementChanged
		}
	} else if p.Expected != "" {
		return Record{}, nil, ErrPlacementChanged
	}
	s.reservationMu.Lock()
	reservation, ok := s.reservations[p.UploadID]
	s.reservationMu.Unlock()
	if !ok || reservation.key != physical || reservation.volume != p.Record.DataVolumeID || reservation.epoch != p.VolumeEpoch || reservation.descriptor != p.Record.Descriptor || !time.Now().Before(reservation.expires) {
		return Record{}, nil, ErrPlacementChanged
	}
	v, err := s.resolveVolume(ctx, p.Record.DataVolumeID)
	if err != nil {
		return Record{}, nil, err
	}
	if v.Epoch != p.VolumeEpoch || !sameReplicas(v.Replicas, p.Record.Replicas) {
		return Record{}, nil, ErrPlacementChanged
	}
	if p.Existing || len(receipts) != Replicas || len(p.Record.Replicas) != Replicas {
		return Record{}, nil, errors.New("three planned durable receipts required")
	}
	seen := map[string]bool{}
	for _, r := range receipts {
		if seen[r.NodeID] || r.Descriptor != p.Record.Descriptor || r.UploadID != p.UploadID || r.AttemptID != p.AttemptID || r.DurableAt.IsZero() {
			return Record{}, nil, errors.New("receipt outside upload plan")
		}
		matched := false
		for _, replica := range v.Replicas {
			if r.NodeID == replica.NodeID && r.StorageIncarnation == replica.StorageIncarnation {
				matched = true
				break
			}
		}
		if !matched {
			return Record{}, nil, errors.New("unplanned replica")
		}
		seen[r.NodeID] = true
	}
	if err := s.validateRecord(p.Record); err != nil {
		return Record{}, nil, err
	}

	return p.Record, &indexMutation{Key: physical, Record: &p.Record, Expected: p.Expected, VolumeEpoch: p.VolumeEpoch}, nil
}

// Abort releases only the in-memory capacity reservation. Uploaded entities and
// descriptor protection remain until normal root-aware GC can reclaim them.
// It intentionally bypasses the replacement gate: it touches no bbolt state and
// must always be able to release a bounded reservation, including while a
// replacement writer waits or after the store has been poisoned.
func (s *Store) Abort(ctx context.Context, p Prepared) error {
	return s.abort(ctx, p)
}

func (s *Store) abort(ctx context.Context, p Prepared) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	if reservation, ok := s.reservations[p.UploadID]; ok && reservation.volume == p.Record.DataVolumeID && reservation.descriptor == p.Record.Descriptor {
		s.releaseReservationLocked(p.UploadID)
	}
	return nil
}

// ReleasePrepared is idempotent and only releases the bounded RAM capacity
// reservation. Descriptor/Data protection keeps its original expiry.
func (s *Store) ReleasePrepared(p Prepared) { _ = s.Abort(context.Background(), p) }

// BindAuthorityIdentity publishes the stable backend identity before namespace
// initialization, including on an empty volume replicated to another path.
func (s *Store) BindAuthorityIdentity(ctx context.Context) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	return s.mutation(ctx, indexMutation{Init: true})
}

// AppliedSequence is the placement-domain replay marker, not global WAL head.
// An absent marker is the zero watermark. A present marker must be exactly eight
// bytes; a malformed local marker is an explicit integrity error, never 0.
func (s *Store) AppliedSequence(ctx context.Context) (seq uint64, err error) {
	if err = s.beginOperation(ctx); err != nil {
		return 0, err
	}
	defer s.endOperation()
	return s.appliedSequence(ctx)
}

func (s *Store) appliedSequence(ctx context.Context) (seq uint64, err error) {
	if err = s.routingError(); err != nil {
		return
	}
	if err = ctx.Err(); err != nil {
		return
	}
	return appliedSequenceDB(s.db)
}

func appliedSequenceDB(db *bolt.DB) (seq uint64, err error) {
	err = db.View(func(tx *bolt.Tx) error {
		format := tx.Bucket(formatBucket)
		if format == nil {
			return errors.New("cluster store index has no format bucket")
		}
		v := format.Get([]byte("authority-sequence"))
		if v == nil {
			return nil
		}
		if len(v) != 8 {
			return fmt.Errorf("invalid cluster index authority sequence marker length %d, want 8", len(v))
		}
		seq = binary.BigEndian.Uint64(v)
		return nil
	})
	return
}
