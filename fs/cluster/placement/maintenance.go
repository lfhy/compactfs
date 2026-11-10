package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	bolt "go.etcd.io/bbolt"
)

var ErrPlacementChanged = errors.New("placement changed during maintenance")

// MaintenanceOptions bounds one all-namespace scan. VerifyReceipt must verify
// the durable signature with the target node's receipt key. Check must enforce
// the current metadata authority gate; it runs before I/O and before submitting
// the replacement to CommitFunc, which enforces admission under its own gate.
// Check is never reentered from a commit callback. OnResult reports background
// iterations; it must not modify the store from inside a commit callback.
type MaintenanceOptions struct {
	Cursor        string
	MaxObjects    int
	MaxBytes      int64
	MaxDuration   time.Duration
	VerifyReceipt func(clusterdata.Receipt) error
	Check         func(context.Context) error
	OnResult      func(MaintenanceReport, error)
}

type MaintenanceReport struct {
	Next        string `json:"next,omitempty"`
	Scanned     int    `json:"scanned"`
	Repaired    int    `json:"repaired"`
	Moved       int    `json:"moved"`
	Copied      int    `json:"copied"`
	Unavailable int    `json:"unavailable"`
	Bytes       int64  `json:"bytes"`
}

type maintenanceEntry struct {
	key    string
	record Record
}

func maintenanceLimits(opts MaintenanceOptions) (MaintenanceOptions, error) {
	if opts.MaxObjects == 0 {
		opts.MaxObjects = 128
	}
	if opts.MaxBytes == 0 {
		opts.MaxBytes = 64 << 20
	}
	if opts.MaxDuration == 0 {
		opts.MaxDuration = 30 * time.Second
	}
	if opts.MaxObjects < 1 || opts.MaxObjects > 10000 || opts.MaxBytes < 1 || opts.MaxBytes > 1<<40 || opts.MaxDuration < 0 || opts.VerifyReceipt == nil || opts.Check == nil {
		return opts, errors.New("bounded maintenance requires authority and durable receipt verification")
	}
	return opts, nil
}

func (s *Store) maintenancePage(ctx context.Context, after string, limit int) ([]maintenanceEntry, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	var entries []maintenanceEntry
	more := false
	err := s.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(objectsBucket).Cursor()
		key, value := cursor.First()
		if after != "" {
			key, value = cursor.Seek([]byte(after))
			if bytes.Equal(key, []byte(after)) {
				key, value = cursor.Next()
			}
		}
		for ; key != nil; key, value = cursor.Next() {
			if len(entries) == limit {
				more = true
				break
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var record Record
			namespace, _, err := UnscopeKey(string(key))
			if err != nil || len(value) > 16<<10 || json.Unmarshal(value, &record) != nil || s.validateRecord(record) != nil || record.Descriptor.NamespaceID != namespace {
				return clusterdata.ErrIntegrity
			}
			entries = append(entries, maintenanceEntry{string(key), record})
		}
		return nil
	})
	return entries, more, err
}

// Repair restores three verified replicas while preserving healthy placements.
// Rebalance additionally moves objects onto their current weighted rendezvous
// targets, including evacuation of draining nodes. Both retain old entities;
// only the placement reference changes after all new durable receipts pass.
func (s *Store) Repair(ctx context.Context, opts MaintenanceOptions) (MaintenanceReport, error) {
	return s.maintain(ctx, opts, false)
}
func (s *Store) Rebalance(ctx context.Context, opts MaintenanceOptions) (MaintenanceReport, error) {
	return s.maintain(ctx, opts, true)
}

func (s *Store) maintain(ctx context.Context, opts MaintenanceOptions, rebalance bool) (report MaintenanceReport, result error) {
	if s.namespaceID != "" {
		return report, errors.New("maintenance requires the root placement store")
	}
	opts, err := maintenanceLimits(opts)
	if err != nil {
		return report, err
	}
	unlock, err := s.lockMaintenance(ctx)
	if err != nil {
		return report, err
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(ctx, opts.MaxDuration)
	defer cancel()
	if err := opts.Check(ctx); err != nil {
		return report, err
	}
	entries, more, err := s.maintenancePage(ctx, opts.Cursor, opts.MaxObjects)
	if err != nil {
		return report, err
	}
	previous := opts.Cursor
	for _, entry := range entries {
		if entry.record.Descriptor.EncodedSize > opts.MaxBytes-report.Bytes {
			report.Next = previous
			if report.Scanned == 0 {
				return report, errors.New("maintenance byte budget is smaller than the next object")
			}
			return report, result
		}
		if err := opts.Check(ctx); err != nil {
			report.Next = previous
			return report, errors.Join(result, err)
		}
		changed, copied, err := s.repairOne(ctx, entry, opts, rebalance)
		report.Scanned++
		report.Bytes += entry.record.Descriptor.EncodedSize
		previous = entry.key
		if changed {
			if rebalance {
				report.Moved++
			} else {
				report.Repaired++
			}
		}
		report.Copied += copied // Failed CAS copies remain invisible orphans.
		if err != nil {
			report.Unavailable++
			result = errors.Join(result, fmt.Errorf("maintain %q: %w", entry.key, err))
			if ctx.Err() != nil {
				report.Next = previous
				return report, result
			}
		}
	}
	if more {
		report.Next = previous
	}
	return report, result
}

func (s *Store) repairOne(ctx context.Context, entry maintenanceEntry, opts MaintenanceOptions, rebalance bool) (bool, int, error) {
	if err := s.acquire(ctx); err != nil {
		return false, 0, err
	}
	defer func() { <-s.slots }()
	unlock, err := s.keyLock(ctx, entry.key)
	if err != nil {
		return false, 0, err
	}
	defer unlock()
	namespace, logical, err := UnscopeKey(entry.key)
	if err != nil {
		return false, 0, err
	}
	view, _ := s.Scope(namespace)
	current, err := view.record(ctx, logical)
	if err != nil {
		return false, 0, err
	}
	if fingerprint(current) != fingerprint(entry.record) {
		return false, 0, ErrPlacementChanged
	}
	members := s.cfg.Nodes()
	if _, err := rankedMembers(entry.key, members, current.Descriptor.EncodedSize); err != nil {
		return false, 0, err
	}
	valid := map[string]Replica{}
	failed := map[string]bool{}
	var payload []byte
	var failures []error
	for _, replica := range current.Replicas {
		member, ok := findMember(members, replica)
		if !ok {
			failed[replica.NodeID] = true
			continue
		}
		tr := clusterdata.Transfer{Descriptor: current.Descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation}
		data, err := s.cfg.Client.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, tr)
		if err != nil {
			failed[replica.NodeID] = true
			failures = append(failures, err)
			continue
		}
		valid[replica.NodeID] = replica
		if payload == nil {
			payload = data
		}
	}
	if len(valid) == 0 {
		return false, 0, errors.Join(append([]error{ErrUnavailable}, failures...)...)
	}
	eligible := make([]Member, 0, len(members))
	for _, m := range members {
		// A replacement disk may reuse an unavailable NodeID, but never counts
		// as that replica; it is populated by a fresh authenticated PUT below.
		if failed[m.NodeID] {
			oldIncarnation := ""
			for _, r := range current.Replicas {
				if r.NodeID == m.NodeID {
					oldIncarnation = r.StorageIncarnation
				}
			}
			if oldIncarnation == m.StorageIncarnation {
				continue
			}
		}
		// Rebalance does not evict an already durable copy merely because its
		// disk filled after publication. Free space gates additional allocation;
		// stable capacity weights prevent heartbeat-driven placement churn.
		if rebalance && valid[m.NodeID] == (Replica{m.NodeID, m.StorageIncarnation}) && m.Capacity > 0 && m.FreeBytes < current.Descriptor.EncodedSize && m.Capacity >= current.Descriptor.EncodedSize {
			m.FreeBytes = current.Descriptor.EncodedSize
		}
		eligible = append(eligible, m)
	}
	ranked, err := rankedMembers(entry.key, eligible, current.Descriptor.EncodedSize)
	if err != nil {
		return false, 0, err
	}
	var targets []Replica
	if !rebalance {
		for _, r := range current.Replicas {
			if _, ok := valid[r.NodeID]; ok {
				targets = append(targets, r)
			}
		}
	}
	for _, m := range ranked {
		if len(targets) == Replicas {
			break
		}
		present := false
		for _, target := range targets {
			present = present || target.NodeID == m.NodeID
		}
		if !present {
			targets = append(targets, Replica{m.NodeID, m.StorageIncarnation})
		}
	}
	if len(targets) != Replicas {
		return false, 0, ErrInsufficientNodes
	}
	if sameReplicas(current.Replicas, targets) {
		return false, 0, nil
	}
	upload, err := newID()
	if err != nil {
		return false, 0, err
	}
	attempt, err := newID()
	if err != nil {
		return false, 0, err
	}
	copied := 0
	for _, target := range targets {
		if valid[target.NodeID] == target {
			continue
		}
		if err := opts.Check(ctx); err != nil {
			return false, copied, err
		}
		member, ok := findMember(s.cfg.Nodes(), target)
		if !ok || member.Draining {
			return false, copied, ErrPlacementChanged
		}
		tr := clusterdata.Transfer{Descriptor: current.Descriptor, NodeID: target.NodeID, StorageIncarnation: target.StorageIncarnation, UploadID: upload, AttemptID: attempt}
		receipt, err := s.cfg.Client.Put(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, tr, bytes.NewReader(payload))
		if err != nil {
			return false, copied, err
		}
		if receipt.Transfer != tr || receipt.DurableAt.IsZero() || receipt.Signature == "" {
			return false, copied, clusterdata.ErrIntegrity
		}
		if err := opts.VerifyReceipt(receipt); err != nil {
			return false, copied, err
		}
		copied++
	}
	replacement := current
	replacement.Replicas, replacement.ModTime = targets, time.Now().UTC()
	prepare := func(ctx context.Context, _ uint64) ([]byte, error) {
		latest, err := view.record(ctx, logical)
		if err != nil || fingerprint(latest) != fingerprint(current) {
			return nil, ErrPlacementChanged
		}
		for _, r := range targets {
			member, ok := findMember(s.cfg.Nodes(), r)
			if !ok || rebalance && member.Draining {
				return nil, ErrPlacementChanged
			}
		}
		s.identityMu.RLock()
		identity := s.identity
		s.identityMu.RUnlock()
		return json.Marshal(indexMutation{Version: 1, Identity: identity, Key: entry.key, Record: &replacement, Expected: fingerprint(current)})
	}
	if err := opts.Check(ctx); err != nil {
		return false, copied, err
	}
	if s.commit != nil {
		err = s.commit(ctx, prepare)
	} else {
		var data []byte
		data, err = prepare(ctx, 0)
		if err == nil {
			err = s.Apply(ctx, 0, data)
		}
	}
	return err == nil, copied, err
}

func fingerprint(record Record) string {
	b, _ := json.Marshal(record)
	return chunk.Hash(b)
}
func (s *Store) lockMaintenance(ctx context.Context) (func(), error) {
	select {
	case s.maintenance <- struct{}{}:
		return func() { <-s.maintenance }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func findMember(members []Member, replica Replica) (Member, bool) {
	var found Member
	n := 0
	for _, member := range members {
		if member.Healthy && member.NodeID == replica.NodeID && member.StorageIncarnation == replica.StorageIncarnation {
			found, n = member, n+1
		}
	}
	return found, n == 1
}
func sameReplicas(a, b []Replica) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[Replica]bool{}
	for _, r := range a {
		seen[r] = true
	}
	for _, r := range b {
		if !seen[r] {
			return false
		}
	}
	return true
}

// RunMaintenance repairs and rebalances bounded pages until cancellation.
// Temporary failures are reported and retried on the next interval; invalid
// configuration fails before the loop. The caller owns the goroutine and must
// cancel and join it before closing the root Store or its borrowed Client.
func (s *Store) RunMaintenance(ctx context.Context, interval time.Duration, limits MaintenanceOptions) error {
	limits, err := maintenanceLimits(limits)
	if err != nil || interval <= 0 || s.namespaceID != "" {
		return errors.Join(err, errors.New("maintenance requires a root store and positive interval"))
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cursors := [2]string{}
	for {
		for i := range cursors {
			options := limits
			options.Cursor = cursors[i]
			report, err := s.maintain(ctx, options, i == 1)
			cursors[i] = report.Next
			if limits.OnResult != nil {
				limits.OnResult(report, err)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
