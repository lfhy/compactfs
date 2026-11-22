package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// DataVolume is one stable logical address and its current complete RF3 group.
// It owns no bytes itself: immutable Data object identities stay content based.
type DataVolume struct {
	ID           string    `json:"id"`
	NamespaceID  string    `json:"namespace_id,omitempty"`
	Epoch        uint64    `json:"epoch"`
	Replicas     []Replica `json:"replicas"`
	Sealed       bool      `json:"sealed"`
	Objects      int       `json:"objects"`
	EncodedBytes int64     `json:"encoded_bytes"`
	Slot         int       `json:"slot"`
}

type volumeSlot struct {
	namespace string
	slot      int
}
type volumePending struct {
	objects int
	bytes   int64
}
type volumeReservation struct {
	volume     string
	epoch      uint64
	key        string
	descriptor clusterdata.Descriptor
	expires    time.Time
}

func validateVolume(v DataVolume) error {
	if chunk.ValidateHash(v.ID) != nil || clusterdata.ValidateNamespaceID(v.NamespaceID) != nil || v.Epoch == 0 || len(v.Replicas) != Replicas || v.Objects < 0 || v.EncodedBytes < 0 || v.Slot < 0 || v.Slot >= 4096 {
		return clusterdata.ErrIntegrity
	}
	seen := map[string]bool{}
	for _, r := range v.Replicas {
		if r.NodeID == "" || r.StorageIncarnation == "" || seen[r.NodeID] {
			return clusterdata.ErrIntegrity
		}
		seen[r.NodeID] = true
	}
	return nil
}

func cloneVolume(v DataVolume) DataVolume {
	v.Replicas = append([]Replica(nil), v.Replicas...)
	return v
}

func volumeInTx(tx *bolt.Tx, id string) (DataVolume, error) {
	var v DataVolume
	bucket := tx.Bucket(volumesBucket)
	if bucket == nil {
		return v, clusterdata.ErrIntegrity
	}
	b := bucket.Get([]byte(id))
	if b == nil {
		return v, backend.ErrNotFound
	}
	if len(b) > 16<<10 || json.Unmarshal(b, &v) != nil || v.ID != id || validateVolume(v) != nil {
		return v, clusterdata.ErrIntegrity
	}
	return v, nil
}

// hydrateRecord must use the same transaction as its object row. Snapshot
// readers must never combine an old row with a newer in-memory routing table.
func hydrateRecord(tx *bolt.Tx, r *Record) error {
	v, err := volumeInTx(tx, r.DataVolumeID)
	if err != nil {
		return err
	}
	if v.NamespaceID != r.Descriptor.NamespaceID {
		return clusterdata.ErrIntegrity
	}
	r.Replicas = append([]Replica(nil), v.Replicas...)
	return nil
}

func marshalStoredRecord(r Record) ([]byte, error) {
	r.Replicas = nil
	return json.Marshal(r)
}

func volumeFingerprint(v DataVolume) string { b, _ := json.Marshal(v); return chunk.Hash(b) }

type volumeState struct {
	identity      string
	volumes       map[string]DataVolume
	activeVolumes map[volumeSlot]string
}

func (s *Store) loadVolumeState(db *bolt.DB) (volumeState, error) {
	state := volumeState{
		volumes:       make(map[string]DataVolume),
		activeVolumes: make(map[volumeSlot]string),
	}
	loaded := make(map[string]DataVolume)
	err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(volumesBucket)
		format := tx.Bucket(formatBucket)
		if b == nil || format == nil {
			return clusterdata.ErrIntegrity
		}
		state.identity = string(format.Get([]byte("storage-identity")))
		if state.identity == "" {
			return clusterdata.ErrIntegrity
		}
		return b.ForEach(func(k, v []byte) error {
			if len(loaded) >= s.volumeLimit {
				return ErrListLimit
			}
			volume, err := volumeInTx(tx, string(k))
			if err != nil {
				return err
			}
			loaded[volume.ID] = volume
			return nil
		})
	})
	if err != nil {
		return volumeState{}, err
	}
	state.volumes = loaded
	for id, v := range loaded {
		if !v.Sealed {
			slot := volumeSlot{v.NamespaceID, v.Slot}
			if current := state.activeVolumes[slot]; current == "" || id > current {
				state.activeVolumes[slot] = id
			}
		}
	}
	return state, nil
}

func (s *Store) publishVolumeState(state volumeState) {
	s.identityMu.Lock()
	s.identity = state.identity
	s.identityMu.Unlock()
	s.volumeMu.Lock()
	s.volumes = state.volumes
	s.routingErr = nil
	s.activeVolumes = state.activeVolumes
	s.volumeMu.Unlock()
}

func (s *Store) loadVolumes() error {
	state, err := s.loadVolumeState(s.db)
	if err != nil {
		return err
	}
	s.publishVolumeState(state)
	return nil
}

func (s *Store) publishVolume(v DataVolume) {
	s.volumeMu.Lock()
	s.volumes[v.ID] = cloneVolume(v)
	slot := volumeSlot{v.NamespaceID, v.Slot}
	if v.Sealed {
		if s.activeVolumes[slot] == v.ID {
			delete(s.activeVolumes, slot)
		}
	} else {
		s.activeVolumes[slot] = v.ID
	}
	s.volumeMu.Unlock()
}

// ResolveVolume is an O(1) in-memory lookup. Returned slices belong to the
// caller; a scoped view cannot resolve another namespace's volume.
func (s *Store) ResolveVolume(ctx context.Context, id string) (DataVolume, error) {
	if err := s.beginOperation(ctx); err != nil {
		return DataVolume{}, err
	}
	defer s.endOperation()
	return s.resolveVolume(ctx, id)
}

func (s *Store) resolveVolume(ctx context.Context, id string) (DataVolume, error) {
	if err := ctx.Err(); err != nil {
		return DataVolume{}, err
	}
	if chunk.ValidateHash(id) != nil {
		return DataVolume{}, clusterdata.ErrIntegrity
	}
	s.volumeMu.RLock()
	v, ok := s.volumes[id]
	routingErr := s.routingErr
	s.volumeMu.RUnlock()
	if routingErr != nil {
		return DataVolume{}, routingErr
	}
	if !ok {
		return DataVolume{}, backend.ErrNotFound
	}
	if v.NamespaceID != s.namespaceID {
		return DataVolume{}, backend.ErrNotFound
	}
	return cloneVolume(v), nil
}

// ResolveReference derives an exact immutable representation from the file's
// approved reference, then resolves only its logical volume in RAM. It does not
// probe the per-content object index or read Data bytes.
func (s *Store) ResolveReference(ctx context.Context, ref chunk.Ref) (Record, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Record{}, err
	}
	defer s.endOperation()
	if ref.Codec == chunk.CDCCodec || ref.Manifest != "" || ref.RawSize < 1 || ref.RawSize > s.cfg.MaxObjectBytes {
		return Record{}, clusterdata.ErrIntegrity
	}
	v, err := s.resolveVolume(ctx, ref.DataVolumeID)
	if err != nil {
		return Record{}, err
	}
	version := clusterdata.Version
	if s.namespaceID != "" {
		version = clusterdata.ScopedVersion
	}
	d := clusterdata.Descriptor{Version: version, NamespaceID: s.namespaceID, RawHash: ref.Hash, RawSize: ref.RawSize, Codec: ref.Codec, WireVersion: 1, EncodedHash: ref.EncodedHash, EncodedSize: ref.StoredSize}
	d.ObjectID = d.ID()
	if err := d.Validate(s.cfg.MaxObjectBytes); err != nil {
		return Record{}, err
	}
	r := Record{Version: 1, DataVolumeID: v.ID, Descriptor: d, Replicas: v.Replicas}
	return r, nil
}

// Region is the configured read preference. ResolveReference itself never
// snapshots membership; batch callers can select locality from one snapshot.
func (s *Store) Region() string { return s.cfg.Region }

func (s *Store) routingError() error {
	s.volumeMu.RLock()
	defer s.volumeMu.RUnlock()
	return s.routingErr
}

func (s *Store) failRouting(err error) error {
	err = fmt.Errorf("placement routing unavailable until durable replay: %w", err)
	s.volumeMu.Lock()
	s.routingErr = err
	s.volumeMu.Unlock()
	return err
}

func (r Record) Reference() chunk.Ref {
	return chunk.Ref{Hash: r.Descriptor.RawHash, RawSize: r.Descriptor.RawSize, StoredSize: r.Descriptor.EncodedSize, Codec: r.Descriptor.Codec, DataVolumeID: r.DataVolumeID, EncodedHash: r.Descriptor.EncodedHash}
}

func CanonicalReference(r Record) chunk.Ref { return r.Reference() }

// ResolveChunkReference supplies the already chosen codec and locator after
// content deduplication. The namespace remains the store view's authenticated
// scope; a caller cannot widen it by choosing a hash or volume.
func (s *Store) ResolveChunkReference(ctx context.Context, hash string, rawSize int64) (chunk.Ref, error) {
	if err := s.beginOperation(ctx); err != nil {
		return chunk.Ref{}, err
	}
	defer s.endOperation()
	key, err := chunk.Key(hash)
	if err != nil {
		return chunk.Ref{}, err
	}
	r, err := s.record(ctx, key)
	if err != nil {
		return chunk.Ref{}, err
	}
	if r.Descriptor.RawHash != hash || r.Descriptor.RawSize != rawSize {
		return chunk.Ref{}, clusterdata.ErrIntegrity
	}
	return r.Reference(), nil
}

// PutChunk publishes the exact representation supplied by chunk.Store. Unlike
// the opaque Backend.Put interface, it preserves the original content identity
// and wire codec rather than treating encoded bytes as a new raw chunk.
func (s *Store) PutChunk(ctx context.Context, ref chunk.Ref, encoded io.Reader) error {
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	if ref.Manifest != "" || ref.Codec == chunk.CDCCodec || ref.RawSize < 0 || ref.RawSize > s.cfg.MaxObjectBytes || ref.StoredSize < 0 || ref.StoredSize > s.cfg.MaxObjectBytes || chunk.ValidateHash(ref.Hash) != nil {
		return clusterdata.ErrIntegrity
	}
	key, err := chunk.Key(ref.Hash)
	if err != nil {
		return err
	}
	physical, err := s.scopedKey(key)
	if err != nil {
		return err
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer func() { <-s.slots }()
	unlock, err := s.keyLock(ctx, physical)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := s.record(ctx, key); err == nil {
		return backend.ErrExists
	} else if !errors.Is(err, backend.ErrNotFound) {
		return err
	}
	payload := make([]byte, int(ref.StoredSize))
	if _, err := io.ReadFull(contextReader{ctx, encoded}, payload); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := io.ReadFull(contextReader{ctx, encoded}, extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		return clusterdata.ErrIntegrity
	}
	d, err := clusterdata.NewScopedDescriptor(s.namespaceID, ref.Hash, ref.RawSize, ref.Codec, payload)
	if err != nil {
		return err
	}
	if ref.EncodedHash != "" && ref.EncodedHash != d.EncodedHash {
		return clusterdata.ErrIntegrity
	}
	p, err := s.prepareObject(ctx, key, d, false, false)
	if err != nil {
		return err
	}
	if p.Existing {
		return backend.ErrExists
	}
	return s.uploadPrepared(ctx, p, payload)
}

func (s *Store) lockAllocation(ctx context.Context) (func(), error) {
	select {
	case s.allocation <- struct{}{}:
		return func() { <-s.allocation }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Allocation serializes admission, while reservationMu only owns bounded RAM
// accounting. It is never held over authority, Sync, network or callback I/O,
// so abort/close can free reservations without waiting for a publication.
func (s *Store) expireReservations(now time.Time) {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	changed := false
	for id, p := range s.reservations {
		if !now.Before(p.expires) {
			delete(s.reservations, id)
			changed = true
		}
	}
	if changed {
		s.rebuildPendingVolumes()
	}
}
func (s *Store) releaseReservation(id string) {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	s.releaseReservationLocked(id)
}

func (s *Store) releaseReservationLocked(id string) {
	if _, ok := s.reservations[id]; !ok {
		return
	}
	delete(s.reservations, id)
	s.rebuildPendingVolumes()
}

func (s *Store) releaseContentReservations(key, hash string) {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	for id, p := range s.reservations {
		if p.key == key && p.descriptor.RawHash == hash {
			delete(s.reservations, id)
		}
	}
	s.rebuildPendingVolumes()
}

func (s *Store) releaseVolumeReservations(volume string) {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	for id, p := range s.reservations {
		if p.volume == volume {
			delete(s.reservations, id)
		}
	}
	s.rebuildPendingVolumes()
}

func (s *Store) reservationCount() int {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	return len(s.reservations)
}

func (s *Store) volumePending(id string) volumePending {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	return s.pendingVolumes[id]
}

// Competing encodings of one content key reserve one logical object and the
// largest candidate size, and always upload to the same logical volume. This
// prevents a rollover race from scattering identical bytes across extra groups.
func (s *Store) rebuildPendingVolumes() {
	type charge struct {
		volume string
		bytes  int64
	}
	contents := make(map[string]charge)
	for _, p := range s.reservations {
		key := p.key + "\x00" + p.descriptor.RawHash
		c := contents[key]
		c.volume = p.volume
		c.bytes = max(c.bytes, p.descriptor.EncodedSize)
		contents[key] = c
	}
	s.pendingVolumes = make(map[string]volumePending)
	for _, c := range contents {
		p := s.pendingVolumes[c.volume]
		p.objects++
		p.bytes += c.bytes
		s.pendingVolumes[c.volume] = p
	}
}

func (s *Store) pendingVolume(ctx context.Context, key string, d clusterdata.Descriptor) (DataVolume, bool, error) {
	var chosen *volumeReservation
	var reserved int64
	s.reservationMu.Lock()
	for _, p := range s.reservations {
		if p.key == key && p.descriptor.RawHash == d.RawHash {
			if p.descriptor.RawSize != d.RawSize {
				s.reservationMu.Unlock()
				return DataVolume{}, true, clusterdata.ErrIntegrity
			}
			copy := p
			chosen = &copy
			reserved = max(reserved, p.descriptor.EncodedSize)
		}
	}
	if chosen == nil {
		s.reservationMu.Unlock()
		return DataVolume{}, false, nil
	}
	v, err := s.resolveVolume(ctx, chosen.volume)
	if err != nil {
		s.reservationMu.Unlock()
		return v, true, err
	}
	// Capture the charge and node totals with the reservation used to compute
	// delta. A concurrent abort must not remove the base charge between them.
	p := s.pendingVolumes[v.ID]
	nodePending := make(map[string]int64, len(v.Replicas))
	for _, r := range v.Replicas {
		nodePending[r.NodeID] = s.nodePendingLocked(r.NodeID)
	}
	s.reservationMu.Unlock()
	if v.Epoch != chosen.epoch {
		return v, true, ErrPlacementChanged
	}
	delta := max(0, d.EncodedSize-reserved)
	if delta > s.cfg.DataVolumeBytes-v.EncodedBytes-p.bytes {
		return v, true, errors.New("concurrent representation exceeds reserved data volume capacity")
	}
	members := s.cfg.Nodes()
	for _, r := range v.Replicas {
		m, ok := findMember(members, r)
		if !ok || m.Draining || m.Capacity > 0 && delta+nodePending[m.NodeID] > m.FreeBytes {
			return v, true, ErrUnavailable
		}
	}
	return v, true, nil
}

func (s *Store) nodePending(node string) int64 {
	s.reservationMu.Lock()
	defer s.reservationMu.Unlock()
	return s.nodePendingLocked(node)
}

func (s *Store) nodePendingLocked(node string) int64 {
	var n int64
	s.volumeMu.RLock()
	defer s.volumeMu.RUnlock()
	for id, p := range s.pendingVolumes {
		for _, r := range s.volumes[id].Replicas {
			if r.NodeID == node {
				n += p.bytes
				break
			}
		}
	}
	return n
}

func (s *Store) volumeWritable(v DataVolume, size int64, members []Member) bool {
	p := s.volumePending(v.ID)
	if v.Sealed || v.Objects+p.objects >= s.cfg.DataVolumeObjects || size > s.cfg.DataVolumeBytes-v.EncodedBytes-p.bytes {
		return false
	}
	for _, r := range v.Replicas {
		m, ok := findMember(members, r)
		if !ok || m.Draining || m.Capacity > 0 && m.FreeBytes < size+s.nodePending(m.NodeID) {
			return false
		}
	}
	return true
}

// allocateVolume runs under the allocation gate. Sealing preserves its epoch so
// already admitted uploads can finish; maintenance seals with a new epoch to
// invalidate every outstanding publication before fixing its object set.
func (s *Store) allocateVolume(ctx context.Context, key string, size int64) (DataVolume, error) {
	slot := volumeSlot{s.namespaceID, int(xxh3.HashString(key) % uint64(s.cfg.DataVolumeSlots))}
	members := s.cfg.Nodes()
	s.volumeMu.RLock()
	active := s.activeVolumes[slot]
	v, exists := s.volumes[active]
	count := len(s.volumes)
	s.volumeMu.RUnlock()
	if exists && s.volumeWritable(v, size, members) {
		return cloneVolume(v), nil
	}
	if exists && !v.Sealed {
		sealed := cloneVolume(v)
		sealed.Sealed = true
		if err := s.mutation(ctx, indexMutation{Volume: &sealed, VolumeExpected: volumeFingerprint(v)}); err != nil {
			return DataVolume{}, err
		}
	}
	if count >= s.volumeLimit {
		return DataVolume{}, ErrListLimit
	}
	id, err := newID()
	if err != nil {
		return DataVolume{}, err
	}
	eligible := append([]Member(nil), members...)
	for i := range eligible {
		if eligible[i].Capacity > 0 {
			eligible[i].FreeBytes = max(0, eligible[i].FreeBytes-s.nodePending(eligible[i].NodeID))
		}
	}
	targets, err := placementSize(id, eligible, size)
	if err != nil {
		return DataVolume{}, err
	}
	v = DataVolume{ID: id, NamespaceID: s.namespaceID, Epoch: 1, Slot: slot.slot}
	for _, m := range targets {
		v.Replicas = append(v.Replicas, Replica{m.NodeID, m.StorageIncarnation})
	}
	if err := s.mutation(ctx, indexMutation{Volume: &v}); err != nil {
		return DataVolume{}, err
	}
	return v, nil
}

// accountRecord updates the volume's current canonical object counters in the
// same transaction as its content row. Routes are published after Sync by Apply.
func accountRecord(tx *bolt.Tx, r Record, delta int) (DataVolume, error) {
	v, err := volumeInTx(tx, r.DataVolumeID)
	if err != nil {
		return v, err
	}
	if v.NamespaceID != r.Descriptor.NamespaceID {
		return v, clusterdata.ErrIntegrity
	}
	v.Objects += delta
	v.EncodedBytes += int64(delta) * r.Descriptor.EncodedSize
	if validateVolume(v) != nil {
		return v, clusterdata.ErrIntegrity
	}
	b, err := json.Marshal(v)
	if err != nil {
		return v, err
	}
	return v, tx.Bucket(volumesBucket).Put([]byte(v.ID), b)
}

func sameStoredRecord(a, b Record) bool {
	x, _ := marshalStoredRecord(a)
	y, _ := marshalStoredRecord(b)
	return bytes.Equal(x, y)
}
