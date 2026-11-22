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
// Check and VerifyReceipt run inside this admitted pass. The supplied context
// carries the operation session, so a callback that reads this Store joins the
// existing admission rather than failing behind a queued replacement writer.
// Callbacks must not start InstallActiveSnapshot or Close. OnResult reports
// background iterations after maintain returns.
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
	if err := s.routingError(); err != nil {
		return nil, false, err
	}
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
			if err != nil || len(value) > 16<<10 || json.Unmarshal(value, &record) != nil || hydrateRecord(tx, &record) != nil || s.validateRecord(record) != nil || record.Descriptor.NamespaceID != namespace {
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
	if err := s.beginOperation(ctx); err != nil {
		return report, err
	}
	defer s.endOperation()
	// Check/VerifyReceipt run inside this admitted pass; a callback that uses
	// the supplied context to read this Store joins the admission instead of
	// failing behind a queued replacement writer.
	ctx, session := s.withOperationSession(ctx)
	defer session.invalidate()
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
	volumes, more, err := s.volumePage(ctx, opts.Cursor, opts.MaxObjects)
	if err != nil {
		return report, err
	}
	previous := opts.Cursor
	for _, volume := range volumes {
		if volume.Objects > opts.MaxObjects-report.Scanned || volume.EncodedBytes > opts.MaxBytes-report.Bytes {
			report.Next = previous
			if report.Scanned == 0 {
				return report, errors.New("maintenance budget is smaller than the next complete data volume")
			}
			return report, result
		}
		if err := opts.Check(ctx); err != nil {
			report.Next = previous
			return report, errors.Join(result, err)
		}
		changed, copied, err := s.repairVolume(ctx, volume, opts, rebalance)
		report.Scanned += volume.Objects
		report.Bytes += volume.EncodedBytes
		report.Copied += copied
		previous = volume.ID
		if changed {
			if rebalance {
				report.Moved++
			} else {
				report.Repaired++
			}
		}
		if err != nil {
			report.Unavailable++
			result = errors.Join(result, fmt.Errorf("maintain volume %q: %w", volume.ID, err))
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

func (s *Store) volumePage(ctx context.Context, after string, limit int) ([]DataVolume, bool, error) {
	if err := s.routingError(); err != nil {
		return nil, false, err
	}
	var volumes []DataVolume
	more := false
	err := s.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(volumesBucket).Cursor()
		key, _ := cursor.First()
		if after != "" {
			key, _ = cursor.Seek([]byte(after))
			if bytes.Equal(key, []byte(after)) {
				key, _ = cursor.Next()
			}
		}
		for ; key != nil; key, _ = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			v, err := volumeInTx(tx, string(key))
			if err != nil {
				return err
			}
			if v.Objects == 0 {
				continue
			}
			if len(volumes) == limit {
				more = true
				break
			}
			volumes = append(volumes, v)
		}
		return nil
	})
	return volumes, more, err
}

func (s *Store) volumeRecords(ctx context.Context, v DataVolume) ([]maintenanceEntry, error) {
	if err := s.routingError(); err != nil {
		return nil, err
	}
	var entries []maintenanceEntry
	var total int64
	err := s.db.View(func(tx *bolt.Tx) error {
		latest, err := volumeInTx(tx, v.ID)
		if err != nil {
			return err
		}
		if volumeFingerprint(latest) != volumeFingerprint(v) {
			return ErrPlacementChanged
		}
		return tx.Bucket(objectsBucket).ForEach(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var r Record
			if len(value) > 16<<10 || json.Unmarshal(value, &r) != nil {
				return clusterdata.ErrIntegrity
			}
			if r.DataVolumeID != v.ID {
				return nil
			}
			if len(entries) >= s.cfg.MaxListEntries {
				return ErrListLimit
			}
			if err := hydrateRecord(tx, &r); err != nil {
				return err
			}
			if s.validateRecord(r) != nil || r.Descriptor.NamespaceID != v.NamespaceID {
				return clusterdata.ErrIntegrity
			}
			entries = append(entries, maintenanceEntry{string(key), r})
			total += r.Descriptor.EncodedSize
			return nil
		})
	})
	if err == nil && (len(entries) != v.Objects || total != v.EncodedBytes) {
		err = clusterdata.ErrIntegrity
	}
	return entries, err
}

func (s *Store) repairVolume(ctx context.Context, volume DataVolume, opts MaintenanceOptions, rebalance bool) (bool, int, error) {
	if err := s.acquire(ctx); err != nil {
		return false, 0, err
	}
	defer func() { <-s.slots }()
	entries, err := s.volumeRecords(ctx, volume)
	if err != nil {
		return false, 0, err
	}
	if len(entries) == 0 {
		return false, 0, nil
	}
	members := s.cfg.Nodes()
	if _, err := rankedMembers(volume.ID, members, volume.EncodedBytes); err != nil {
		return false, 0, err
	}
	// Validate each physical copy. Keep only small identity sets between objects;
	// large encoded buffers are released before the next object is downloaded.
	valid := make([]map[string]Replica, len(entries))
	complete := make(map[string]Replica)
	failed := make(map[string]bool)
	for _, r := range volume.Replicas {
		complete[r.NodeID] = r
	}
	for i, entry := range entries {
		valid[i] = make(map[string]Replica)
		var failures []error
		for _, replica := range volume.Replicas {
			if err := opts.Check(ctx); err != nil {
				return false, 0, err
			}
			member, ok := findMember(members, replica)
			if !ok {
				failed[replica.NodeID] = true
				delete(complete, replica.NodeID)
				continue
			}
			tr := clusterdata.Transfer{Descriptor: entry.record.Descriptor, NodeID: member.NodeID, StorageIncarnation: member.StorageIncarnation}
			_, err := s.cfg.Client.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, tr)
			if err != nil {
				failed[member.NodeID] = true
				delete(complete, member.NodeID)
				failures = append(failures, err)
				continue
			}
			valid[i][member.NodeID] = replica
		}
		if len(valid[i]) == 0 {
			return false, 0, errors.Join(append([]error{ErrUnavailable}, failures...)...)
		}
	}
	eligible := make([]Member, 0, len(members))
	for _, m := range members {
		if failed[m.NodeID] {
			oldIncarnation := ""
			for _, r := range volume.Replicas {
				if r.NodeID == m.NodeID {
					oldIncarnation = r.StorageIncarnation
				}
			}
			if oldIncarnation == m.StorageIncarnation {
				continue
			}
		}
		if rebalance && complete[m.NodeID] == (Replica{m.NodeID, m.StorageIncarnation}) && m.Capacity > 0 && m.FreeBytes < volume.EncodedBytes && m.Capacity >= volume.EncodedBytes {
			m.FreeBytes = volume.EncodedBytes
		}
		eligible = append(eligible, m)
	}
	ranked, err := rankedMembers(volume.ID, eligible, volume.EncodedBytes)
	if err != nil {
		return false, 0, err
	}
	var targets []Replica
	if !rebalance {
		for _, r := range volume.Replicas {
			if complete[r.NodeID] == r {
				targets = append(targets, r)
			}
		}
	}
	for _, m := range ranked {
		if len(targets) == Replicas {
			break
		}
		present := false
		for _, r := range targets {
			present = present || r.NodeID == m.NodeID
		}
		if !present {
			targets = append(targets, Replica{m.NodeID, m.StorageIncarnation})
		}
	}
	if len(targets) != Replicas {
		return false, 0, ErrInsufficientNodes
	}
	if sameReplicas(targets, volume.Replicas) {
		return false, 0, nil
	}
	// Fencing pending publishers fixes the volume's complete content set. Reads
	// continue on the old RF3 while copies are prepared; no per-object route flips.
	unlock, err := s.lockAllocation(ctx)
	if err != nil {
		return false, 0, err
	}
	view, _ := s.Scope(volume.NamespaceID)
	current, err := view.resolveVolume(ctx, volume.ID)
	if err == nil && volumeFingerprint(current) != volumeFingerprint(volume) {
		err = ErrPlacementChanged
	}
	sealed := cloneVolume(volume)
	sealed.Sealed = true
	sealed.Epoch++
	if err == nil {
		err = s.mutation(ctx, indexMutation{Volume: &sealed, VolumeExpected: volumeFingerprint(volume)})
	}
	if err == nil {
		installed, e := view.resolveVolume(ctx, volume.ID)
		if e != nil || volumeFingerprint(installed) != volumeFingerprint(sealed) {
			err = ErrPlacementChanged
		}
	}
	if err == nil {
		s.releaseVolumeReservations(volume.ID)
	}
	unlock()
	if err != nil {
		return false, 0, err
	}
	if _, err := s.volumeRecords(ctx, sealed); err != nil {
		return false, 0, err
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
	for i, entry := range entries {
		needCopy := false
		for _, r := range targets {
			if valid[i][r.NodeID] != r {
				needCopy = true
			}
		}
		if !needCopy {
			continue
		}
		var payload []byte
		var failures []error
		for _, r := range volume.Replicas {
			if valid[i][r.NodeID] != r {
				continue
			}
			m, ok := findMember(s.cfg.Nodes(), r)
			if !ok {
				continue
			}
			tr := clusterdata.Transfer{Descriptor: entry.record.Descriptor, NodeID: m.NodeID, StorageIncarnation: m.StorageIncarnation}
			payload, err = s.cfg.Client.Get(ctx, clusterdata.Node{NodeID: m.NodeID, Endpoints: m.Endpoints}, tr)
			if err == nil {
				break
			}
			failures = append(failures, err)
		}
		if payload == nil {
			return false, copied, errors.Join(append([]error{ErrUnavailable}, failures...)...)
		}
		for _, r := range targets {
			if valid[i][r.NodeID] == r {
				continue
			}
			if err := opts.Check(ctx); err != nil {
				return false, copied, err
			}
			m, ok := findMember(s.cfg.Nodes(), r)
			if !ok || m.Draining {
				return false, copied, ErrPlacementChanged
			}
			tr := clusterdata.Transfer{Descriptor: entry.record.Descriptor, NodeID: m.NodeID, StorageIncarnation: m.StorageIncarnation, UploadID: upload, AttemptID: attempt}
			receipt, err := s.cfg.Client.Put(ctx, clusterdata.Node{NodeID: m.NodeID, Endpoints: m.Endpoints}, tr, bytes.NewReader(payload))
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
	}
	replacement := cloneVolume(sealed)
	replacement.Replicas = targets
	replacement.Epoch++
	prepare := func(ctx context.Context, _ uint64) ([]byte, error) {
		current, err := view.resolveVolume(ctx, sealed.ID)
		if err != nil || volumeFingerprint(current) != volumeFingerprint(sealed) {
			return nil, ErrPlacementChanged
		}
		if _, err := s.volumeRecords(ctx, sealed); err != nil {
			return nil, err
		}
		for _, entry := range entries {
			namespace, logical, err := UnscopeKey(entry.key)
			if err != nil {
				return nil, err
			}
			scoped, _ := s.Scope(namespace)
			current, err := scoped.record(ctx, logical)
			if err != nil || fingerprint(current) != fingerprint(entry.record) {
				return nil, ErrPlacementChanged
			}
		}
		for _, r := range targets {
			m, ok := findMember(s.cfg.Nodes(), r)
			if !ok || rebalance && m.Draining {
				return nil, ErrPlacementChanged
			}
		}
		s.identityMu.RLock()
		identity := s.identity
		s.identityMu.RUnlock()
		return json.Marshal(indexMutation{Version: 1, Identity: identity, Volume: &replacement, VolumeExpected: volumeFingerprint(sealed)})
	}
	if err := opts.Check(ctx); err != nil {
		return false, copied, err
	}
	if s.commit != nil {
		err = s.commitPrepare(ctx, prepare)
	} else {
		var data []byte
		data, err = prepare(ctx, 0)
		if err == nil {
			err = s.apply(ctx, 0, data)
		}
	}
	return err == nil, copied, err
}

func fingerprint(record Record) string {
	b, _ := marshalStoredRecord(record)
	return chunk.Hash(b)
}
func (s *Store) lockMaintenance(ctx context.Context) (func(), error) {
	select {
	case s.maintenance <- struct{}{}:
		return func() { <-s.maintenance }, nil
	default:
		if s.hasOperationSession(ctx) {
			return nil, ErrActiveSnapshotBusy
		}
	}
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
