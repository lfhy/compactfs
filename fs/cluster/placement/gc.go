package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

var ErrGCGenerationChanged = errors.New("GC root generation changed")

type preparedProtection struct {
	descriptor clusterdata.Descriptor
	expires    time.Time
}

func (s *Store) protectPrepared(descriptor clusterdata.Descriptor) (time.Time, error) {
	s.prepareMu.Lock()
	defer s.prepareMu.Unlock()
	now := time.Now()
	if !now.Before(s.nextPrepareSweep) || len(s.prepared) >= s.cfg.MaxListEntries {
		for id, protection := range s.prepared {
			if !now.Before(protection.expires) {
				delete(s.prepared, id)
			}
		}
		interval := min(s.cfg.PrepareTTL, time.Minute)
		s.nextPrepareSweep = now.Add(interval)
	}
	if _, exists := s.prepared[descriptor.ObjectID]; !exists && len(s.prepared) >= s.cfg.MaxListEntries {
		return time.Time{}, errors.New("prepared-object protection limit reached")
	}
	expires := now.Add(s.cfg.PrepareTTL)
	s.prepared[descriptor.ObjectID] = preparedProtection{descriptor, expires}
	return expires, nil
}

// GCRoots must describe every namespace's current, historical and persistent
// backup references. Generation names the exact authority/catalog capture;
// it must change whenever a root can be added, removed or rebound.
type GCRoots struct {
	Generation  string
	Descriptors []clusterdata.Descriptor
}
type GCOptions struct {
	PlacementCursor string
	NodeID          string
	Cursor          string
	Grace           time.Duration
	MaxObjects      int
	MaxBytes        int64
	MaxDuration     time.Duration
	PageSize        int
	// Freeze MUST prevent Prepare, Publish, data-volume route changes and
	// metadata/root publication until fn returns, including during network I/O. A sequence check outside
	// this freeze cannot prevent a deletion/publication race. Root capture may
	// briefly take an authority barrier, but must release it before network I/O.
	// Freeze, Roots, Validate and Check run inside this admitted operation. The
	// supplied context carries the operation session, so a callback that calls a
	// public Store method is joined to the existing admission instead of waiting
	// behind a queued replacement writer. A callback must still not start
	// InstallActiveSnapshot or Close, and must release any authority barrier
	// before network I/O.
	Freeze   func(context.Context, func() error) error
	Roots    func(context.Context) (GCRoots, error)
	Validate func(context.Context, string) error
	Check    func(context.Context) error
}
type GCReport struct {
	NextPlacement     string `json:"next_placement,omitempty"`
	NextNode          string `json:"next_node,omitempty"`
	NextCursor        string `json:"next_cursor,omitempty"`
	Epoch             string `json:"epoch"`
	Generation        string `json:"generation"`
	Scanned           int    `json:"scanned"`
	Deleted           int    `json:"deleted"`
	Retained          int    `json:"retained"`
	Protected         int    `json:"protected"`
	RemovedPlacements int    `json:"removed_placements"`
	Bytes             int64  `json:"bytes"`
	Truncated         bool   `json:"truncated"`
}

// GC has separate mark and sweep phases inside a mandatory publication freeze.
// It first removes unreferenced index records using CAS, then captures a fresh
// generation and sweeps only exact old immutable entities absent from all roots.
// Root descriptors conservatively retain every physical copy, including copies
// still referenced by an old backup placement. New/prepared/in-flight objects
// have independent Store and Data protection leases. The operation is bounded
// and never deletes a failed migration's old entity as part of that migration.
func (s *Store) GC(ctx context.Context, opts GCOptions) (report GCReport, result error) {
	if s.namespaceID != "" || opts.Freeze == nil || opts.Roots == nil || opts.Validate == nil || opts.Check == nil {
		return report, errors.New("GC requires root store, complete roots, authority validation and publication freeze")
	}
	if err := s.beginOperation(ctx); err != nil {
		return report, err
	}
	defer s.endOperation()
	// Freeze/Roots/Validate/Check execute inside this admitted operation. A
	// context-carried session lets a callback's public Store reads or writes
	// (for example the production Roots -> WalkRecords path) join the existing
	// admission instead of blocking a queued replacement writer.
	ctx, session := s.withOperationSession(ctx)
	defer session.invalidate()
	if opts.Grace == 0 {
		opts.Grace = 24 * time.Hour
	}
	if opts.MaxObjects == 0 {
		opts.MaxObjects = 128
	}
	if opts.MaxBytes == 0 {
		opts.MaxBytes = 64 << 20
	}
	if opts.MaxDuration == 0 {
		opts.MaxDuration = 15 * time.Second
	}
	if opts.PageSize == 0 {
		opts.PageSize = 128
	}
	if opts.Grace < 0 || opts.MaxObjects < 1 || opts.MaxObjects > 10000 || opts.MaxBytes < 1 || opts.MaxDuration <= 0 || opts.MaxDuration >= 5*time.Minute || opts.PageSize < 1 || opts.PageSize > 1024 {
		return report, errors.New("invalid bounded GC limits")
	}
	ctx, cancel := context.WithTimeout(ctx, opts.MaxDuration)
	defer cancel()
	unlock, err := s.lockMaintenance(ctx)
	if err != nil {
		return report, err
	}
	defer unlock()
	report.Epoch, err = newID()
	if err != nil {
		return report, err
	}
	before := time.Now().UTC().Add(-opts.Grace)
	result = opts.Freeze(ctx, func() error {
		roots, err := opts.Roots(ctx)
		if err != nil {
			return err
		}
		live, err := s.gcLive(roots)
		if err != nil {
			return err
		}
		if err := opts.Check(ctx); err != nil {
			return err
		}
		if err := opts.Validate(ctx, roots.Generation); err != nil {
			return errors.Join(ErrGCGenerationChanged, err)
		}
		// CAS pruning only touches a bounded index page. Store.Delete already
		// removes many dead entries during normal operation; physical inventory
		// sweeps also find failed uploads and superseded representations.
		entries, more, err := s.maintenancePage(ctx, opts.PlacementCursor, opts.MaxObjects)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if live[entry.record.Descriptor.ObjectID] {
				continue
			}
			if err := opts.Check(ctx); err != nil {
				return err
			}
			if err := s.gcPrune(ctx, entry); err != nil {
				return err
			}
			report.RemovedPlacements++
		}
		if more && len(entries) > 0 {
			report.NextPlacement = entries[len(entries)-1].key
		}
		// Pruning advances the placement authority sequence. Capture again so
		// Validate distinguishes our completed mark writes from later changes.
		roots, err = opts.Roots(ctx)
		if err != nil {
			return err
		}
		live, err = s.gcLive(roots)
		if err != nil {
			return err
		}
		report.Generation = roots.Generation
		members := s.cfg.Nodes()
		if _, err := rankedMembers("gc-member-validation", members, 0); err != nil {
			return err
		}
		sort.Slice(members, func(i, j int) bool { return members[i].NodeID < members[j].NodeID })
		started := opts.NodeID == ""
		for _, member := range members {
			if !started && member.NodeID != opts.NodeID {
				continue
			}
			started = true
			if !member.Healthy {
				continue
			}
			request := clusterdata.InventoryRequest{Epoch: report.Epoch, Before: before, Limit: opts.PageSize}
			if member.NodeID == opts.NodeID {
				request.Cursor = opts.Cursor
			}
			// A fresh mark must be established with an empty cursor, even when
			// resuming the bounded scan at a later object.
			if request.Cursor != "" {
				if err := opts.Check(ctx); err != nil {
					return err
				}
				if err := opts.Validate(ctx, roots.Generation); err != nil {
					return errors.Join(ErrGCGenerationChanged, err)
				}
				first := request
				first.Cursor = ""
				first.Limit = 1
				if _, err := s.cfg.Client.InventoryAt(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, member.StorageIncarnation, first); err != nil {
					return err
				}
			}
			for {
				if err := opts.Check(ctx); err != nil {
					return err
				}
				if err := opts.Validate(ctx, roots.Generation); err != nil {
					return errors.Join(ErrGCGenerationChanged, err)
				}
				current, ok := findMember(s.cfg.Nodes(), Replica{member.NodeID, member.StorageIncarnation})
				if !ok {
					return ErrPlacementChanged
				}
				page, err := s.cfg.Client.InventoryAt(ctx, clusterdata.Node{NodeID: current.NodeID, Endpoints: current.Endpoints}, current.StorageIncarnation, request)
				if err != nil {
					return err
				}
				if page.Epoch != report.Epoch || !page.Before.Equal(before) || page.Next != "" && page.Next <= request.Cursor || len(page.Objects) > opts.PageSize {
					return clusterdata.ErrIntegrity
				}
				for _, object := range page.Objects {
					if report.Scanned == opts.MaxObjects {
						report.Truncated = true
						report.NextNode, report.NextCursor = member.NodeID, request.Cursor
						return nil
					}
					report.Scanned++
					if object.Descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
						return clusterdata.ErrIntegrity
					}
					if live[object.Descriptor.ObjectID] {
						report.Retained++
						request.Cursor = object.Descriptor.ObjectID
						continue
					}
					if object.DurableAt.IsZero() || !object.DurableAt.Before(before) || time.Now().Before(object.ProtectedUntil) {
						report.Protected++
						request.Cursor = object.Descriptor.ObjectID
						continue
					}
					if object.Descriptor.EncodedSize > opts.MaxBytes-report.Bytes {
						report.Truncated = true
						report.NextNode, report.NextCursor = member.NodeID, request.Cursor
						if report.Bytes == 0 {
							return errors.New("GC byte budget is smaller than the next object")
						}
						return nil
					}
					if err := opts.Check(ctx); err != nil {
						return err
					}
					if err := opts.Validate(ctx, roots.Generation); err != nil {
						return errors.Join(ErrGCGenerationChanged, err)
					}
					if _, ok := findMember(s.cfg.Nodes(), Replica{member.NodeID, member.StorageIncarnation}); !ok {
						return ErrPlacementChanged
					}
					tr := clusterdata.Transfer{Descriptor: object.Descriptor, NodeID: member.NodeID, StorageIncarnation: member.StorageIncarnation}
					if err := s.cfg.Client.DeleteObject(ctx, clusterdata.Node{NodeID: current.NodeID, Endpoints: current.Endpoints}, tr, clusterdata.DeleteCondition{Epoch: report.Epoch, Before: before}); err != nil {
						if errors.Is(err, clusterdata.ErrProtected) {
							report.Protected++
							request.Cursor = object.Descriptor.ObjectID
							continue
						}
						return fmt.Errorf("GC %s/%s: %w", member.NodeID, object.Descriptor.ObjectID, err)
					}
					report.Deleted++
					report.Bytes += object.Descriptor.EncodedSize
					request.Cursor = object.Descriptor.ObjectID
				}
				if page.Next == "" {
					break
				}
				request.Cursor = page.Next
			}
		}
		if !started {
			return ErrPlacementChanged
		}
		return nil
	})
	return report, result
}
func (s *Store) gcLive(roots GCRoots) (map[string]bool, error) {
	if roots.Generation == "" || len(roots.Descriptors) > s.cfg.MaxListEntries {
		return nil, errors.New("complete bounded GC roots and generation required")
	}
	live := make(map[string]bool, len(roots.Descriptors))
	for _, descriptor := range roots.Descriptors {
		if descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
			return nil, clusterdata.ErrIntegrity
		}
		live[descriptor.ObjectID] = true
	}
	s.prepareMu.Lock()
	defer s.prepareMu.Unlock()
	now := time.Now()
	for id, protection := range s.prepared {
		if now.Before(protection.expires) {
			live[id] = true
		} else {
			delete(s.prepared, id)
		}
	}
	return live, nil
}
func (s *Store) gcPrune(ctx context.Context, entry maintenanceEntry) error {
	unlock, err := s.keyLock(ctx, entry.key)
	if err != nil {
		return err
	}
	defer unlock()
	namespace, logical, err := UnscopeKey(entry.key)
	if err != nil {
		return err
	}
	view, _ := s.Scope(namespace)
	prepare := func(ctx context.Context, _ uint64) ([]byte, error) {
		latest, err := view.record(ctx, logical)
		if err != nil || fingerprint(latest) != fingerprint(entry.record) {
			return nil, ErrPlacementChanged
		}
		s.identityMu.RLock()
		identity := s.identity
		s.identityMu.RUnlock()
		return json.Marshal(indexMutation{Version: 1, Identity: identity, Key: entry.key, Delete: true, Expected: fingerprint(entry.record)})
	}
	if s.commit != nil {
		return s.commitPrepareSweep(ctx, prepare)
	}
	data, err := prepare(ctx, 0)
	if err != nil {
		return err
	}
	return s.apply(ctx, 0, data)
}
