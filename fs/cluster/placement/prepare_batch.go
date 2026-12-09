package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/zeebo/xxh3"
)

// PrepareVolumeRequest identifies one caller-owned placement preparation. The
// request carries no reservation; it only describes which volume slot the
// eventual scalar Prepare will use and how much capacity it must find.
type PrepareVolumeRequest struct {
	Key        string
	Descriptor clusterdata.Descriptor
}

// ErrPrimeUnsupported means the current volume geometry cannot safely express
// the group as one priming range. Callers must run the ordinary scalar
// prepare path; no mutation or reservation was created.
var ErrPrimeUnsupported = errors.New("prepare volume priming unsupported")

// PrimePrepareVolumes makes a best-effort capacity reservation for a bounded
// group of upcoming Prepare calls. It never creates a Prepared plan and never
// consumes a caller reservation. When the store has an explicit batch
// committer, every seal/create mutation needed by the distinct volume slots is
// committed in one ordered Authority range. A caller that receives an error
// must fall back to the ordinary scalar Prepare path; no capacity claim is
// implied on failure.
//
// This removes the cold-start per-file volume allocation transaction that a
// K-file begin/prepare batch would otherwise produce when every file hashes to
// a different volume slot. It does not merge descriptors, upload IDs, attempt
// IDs, reservations, leases, CAS expectations or publication ownership. Each
// subsequent Prepare still independently checks conflicts and allocates or
// reuses a volume under the ordinary allocation gate.
func (s *Store) PrimePrepareVolumes(ctx context.Context, requests []PrepareVolumeRequest) error {
	if len(requests) == 0 {
		return nil
	}
	if len(requests) > MaxApplyBatch {
		return fmt.Errorf("%w: request count exceeds batch limit", ErrPrimeUnsupported)
	}
	if s == nil || s.storeState == nil {
		return errors.New("placement store is not open")
	}
	if s.batchCommit == nil {
		// Scalar stores keep their existing allocation path. Priming would only
		// add work without reducing a transaction.
		return nil
	}
	if err := s.beginOperation(ctx); err != nil {
		return err
	}
	defer s.endOperation()

	type slotDemand struct {
		count int
		bytes int64
	}
	demand := make(map[volumeSlot]*slotDemand)
	unsupported := func(err error) error {
		return fmt.Errorf("%w: %w", ErrPrimeUnsupported, err)
	}
	for _, request := range requests {
		key, err := cleanKey(request.Key)
		if err != nil {
			return unsupported(err)
		}
		if err := request.Descriptor.Validate(s.cfg.MaxObjectBytes); err != nil {
			return unsupported(err)
		}
		if request.Descriptor.NamespaceID != s.namespaceID {
			return unsupported(errors.New("descriptor outside placement namespace"))
		}
		physical, err := s.scopedKey(key)
		if err != nil {
			return unsupported(err)
		}
		slot := volumeSlot{s.namespaceID, int(xxh3.HashString(physical) % uint64(s.cfg.DataVolumeSlots))}
		d := demand[slot]
		if d == nil {
			d = &slotDemand{}
			demand[slot] = d
		}
		d.count++
		d.bytes += request.Descriptor.EncodedSize
	}

	slots := make([]volumeSlot, 0, len(demand))
	for slot := range demand {
		slots = append(slots, slot)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i].slot < slots[j].slot })

	unlock, err := s.lockAllocation(ctx)
	if err != nil {
		return err
	}
	// Hold the allocation gate through the batch commit, exactly like the
	// scalar allocation path and PublishBatch. The gate is local admission
	// serialization for volume choices, not a distributed consistency
	// mechanism; releasing it early would let another allocator invalidate the
	// CAs expectations below and turn a benign race into an unnecessary refusal.
	defer unlock()
	s.expireReservations(time.Now())
	members := s.cfg.Nodes()
	var mutations []indexMutation
	for _, slot := range slots {
		d := demand[slot]
		if d.count > s.cfg.DataVolumeObjects {
			return unsupported(errors.New("slot group exceeds volume object capacity"))
		}
		s.volumeMu.RLock()
		active := s.activeVolumes[slot]
		v, exists := s.volumes[active]
		count := len(s.volumes)
		s.volumeMu.RUnlock()
		if exists && s.volumeWritableGroup(v, d.count, d.bytes, members) {
			continue
		}
		if exists && !v.Sealed {
			sealed := cloneVolume(v)
			sealed.Sealed = true
			mutations = append(mutations, indexMutation{Volume: &sealed, VolumeExpected: volumeFingerprint(v)})
		}
		if count >= s.volumeLimit {
			return unsupported(ErrListLimit)
		}
		id, err := newID()
		if err != nil {
			return err
		}
		eligible := append([]Member(nil), members...)
		for i := range eligible {
			if eligible[i].Capacity > 0 {
				eligible[i].FreeBytes = max(0, eligible[i].FreeBytes-s.nodePending(eligible[i].NodeID))
			}
		}
		targets, err := placementSize(id, eligible, d.bytes)
		if err != nil {
			return unsupported(err)
		}
		volume := DataVolume{ID: id, NamespaceID: s.namespaceID, Epoch: 1, Slot: slot.slot}
		for _, member := range targets {
			volume.Replicas = append(volume.Replicas, Replica{member.NodeID, member.StorageIncarnation})
		}
		mutations = append(mutations, indexMutation{Volume: &volume})
	}
	if len(mutations) <= 1 {
		// One scalar allocation is not worth an extra range: the following
		// Prepare would commit exactly one mutation anyway. Leaving it to that
		// path also preserves the historical two-range shape for single-slot
		// fixtures and warm stores.
		return nil
	}

	// Mirror the publication range's admission and operation bracketing: the
	// batch committer applies synchronously, and every mutation remains an
	// ordinary placement command with its own sequence and CAS expectation.
	s.operationMu.beginCommit()
	defer s.operationMu.endCommit()
	admit := s.publicationAdmission()
	err = s.batchCommit(ctx, func(call context.Context, _ uint64) ([]clustermeta.DomainPayload, error) {
		if admit != nil {
			if err := admit(call); err != nil {
				return nil, err
			}
		}
		s.identityMu.RLock()
		identity := s.identity
		s.identityMu.RUnlock()
		commands := make([]clustermeta.DomainPayload, len(mutations))
		for i, mutation := range mutations {
			mutation.Version = 1
			mutation.Identity = identity
			payload, err := json.Marshal(mutation)
			if err != nil {
				return nil, err
			}
			commands[i] = clustermeta.DomainPayload{Domain: "placement", Payload: payload}
		}
		return commands, nil
	})
	if err != nil {
		return fmt.Errorf("prime prepare volumes: %w", err)
	}
	return nil
}

// volumeWritableGroup is volumeWritable for a whole upcoming slot group. It
// counts the group's objects and bytes against the volume and the pending
// reservations already charged to it, and requires every replica member to
// retain the complete group's bytes.
func (s *Store) volumeWritableGroup(v DataVolume, objects int, bytes int64, members []Member) bool {
	p := s.volumePending(v.ID)
	if v.Sealed || v.Objects+p.objects+objects > s.cfg.DataVolumeObjects ||
		v.EncodedBytes+p.bytes+bytes > s.cfg.DataVolumeBytes {
		return false
	}
	for _, replica := range v.Replicas {
		m, ok := findMember(members, replica)
		if !ok || m.Draining || m.Capacity > 0 && bytes+s.nodePending(m.NodeID) > m.FreeBytes {
			return false
		}
	}
	return true
}
