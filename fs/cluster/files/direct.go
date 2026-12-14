package files

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type wireRef struct {
	chunk.Ref
	Manifest []byte `json:"manifest,omitempty"`
}

func toWire(r chunk.Ref) wireRef { return wireRef{r, []byte(r.Manifest)} }
func (w wireRef) ref() chunk.Ref { r := w.Ref; r.Manifest = string(w.Manifest); return r }

type dataGrant struct {
	Node        clusterdata.Node     `json:"node"`
	Transfer    clusterdata.Transfer `json:"transfer"`
	Credentials cluster.Credentials  `json:"credentials"`
}
type directPlan struct {
	GrantFormat int                    `json:"grant_format,omitempty"`
	ID          string                 `json:"id,omitempty"`
	LeaseEpoch  uint64                 `json:"lease_epoch,omitempty"`
	LeaseFence  uint64                 `json:"lease_fence,omitempty"`
	Version     string                 `json:"version"`
	Size        int64                  `json:"size"`
	Index       int                    `json:"index"`
	Ref         wireRef                `json:"ref"`
	Leaves      map[string][]dataGrant `json:"leaves,omitempty"`
	Expires     time.Time              `json:"expires"`
	RenewAfter  time.Time              `json:"renew_after,omitempty"`
}
type directObject struct {
	ID       string      `json:"id"`
	Ref      wireRef     `json:"ref"`
	Existing bool        `json:"existing"`
	Grants   []dataGrant `json:"grants,omitempty"`
}

type contentProbe struct {
	Hash    string `json:"hash"`
	RawSize int64  `json:"raw_size"`
}
type preparedObject struct {
	prepared  clusterstore.Prepared
	ref       chunk.Ref
	published bool
}
type writeLease struct {
	plan            directPlan
	file            *sharedFile
	session, handle string
	end             int64
	append          bool
	window          bool
	objects         map[string]*preparedObject
	pendingObjects  int
	durable         *writerlease.Record
	cleanupSlot     bool
	// createFirst is set only when this lease was adopted from the exact
	// create-with-lease reservation for this handle's first full window. It is
	// local routing evidence; durable lease/admission checks still run below.
	createFirst bool
}
type externalFile interface {
	ExternalSnapshot(context.Context) (meta.Entry, error)
	CommitExternalBeforeAdmitted(context.Context, string, int64, []core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error)
	CommitExternalWindowAdmitted(context.Context, int64, chunk.Ref, core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error)
}

type directExternalFile interface {
	externalFile
	ExternalSnapshotForDirect(context.Context) (meta.Entry, error)
	CommitExternalDirectBeforeAdmitted(context.Context, string, int64, []core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error)
	CommitExternalWindowDirectAdmitted(context.Context, string, int64, chunk.Ref, core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error)
}

type versionedDirectExternalFile interface {
	ExternalSnapshotForDirectWithVersion(context.Context) (meta.Entry, string, error)
}

type createdDirectSnapshotFile interface {
	ExternalSnapshotForDirectCreatedWithVersion(context.Context) (meta.Entry, string, bool, error)
}

var _ createdDirectSnapshotFile = (*core.File)(nil)

func directExternalSnapshot(ctx context.Context, f externalFile) (meta.Entry, string, error) {
	if created, ok := f.(createdDirectSnapshotFile); ok {
		entry, version, ready, err := created.ExternalSnapshotForDirectCreatedWithVersion(ctx)
		if err != nil {
			return meta.Entry{}, "", err
		}
		if ready {
			return entry, version, nil
		}
	}
	if versioned, ok := f.(versionedDirectExternalFile); ok {
		return versioned.ExternalSnapshotForDirectWithVersion(ctx)
	}
	if direct, ok := f.(directExternalFile); ok {
		entry, err := direct.ExternalSnapshotForDirect(ctx)
		if err != nil {
			return meta.Entry{}, "", err
		}
		return entry, core.ExternalVersion(entry), nil
	}
	entry, err := f.ExternalSnapshot(ctx)
	if err != nil {
		return meta.Entry{}, "", err
	}
	return entry, core.ExternalVersion(entry), nil
}

func directCommitExternal(ctx context.Context, f externalFile, version string, size int64, patches []core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	if direct, ok := f.(directExternalFile); ok {
		return direct.CommitExternalDirectBeforeAdmitted(ctx, version, size, patches, expires, admit)
	}
	return f.CommitExternalBeforeAdmitted(ctx, version, size, patches, expires, admit)
}

func directCommitExternalWindow(ctx context.Context, f externalFile, version string, size int64, previous chunk.Ref, patch core.ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	if direct, ok := f.(directExternalFile); ok {
		return direct.CommitExternalWindowDirectAdmitted(ctx, version, size, previous, patch, expires, admit)
	}
	return f.CommitExternalWindowAdmitted(ctx, size, previous, patch, expires, admit)
}

type storedReferences interface {
	StoredReference(context.Context, string, int64) (chunk.Ref, error)
	VerifyStoredReference(context.Context, chunk.Ref) error
}

func (s *Server) liveLease(f *sharedFile) bool {
	return s.conflictingLease(f, -1)
}

// index < 0 requests exclusive ownership of the complete inode. Incoming
// ordinary writes inside EOF may reserve a single independent window.
func (s *Server) conflictingLease(f *sharedFile, index int) bool {
	if f.pendingBegin != nil {
		return true
	}
	return s.activeConflictingLease(f, index)
}

// The provisional begin owner uses this after its snapshot to decide whether
// extending EOF conflicts with an already active window, excluding itself.
func (s *Server) activeConflictingLease(f *sharedFile, index int) bool {
	now := time.Now()
	for id, l := range s.leases {
		if !now.Before(l.plan.Expires) {
			s.dropLease(id)
			continue
		}
		if l.file == f && (index < 0 || !l.window || index == l.plan.Index) {
			return true
		}
	}
	return false
}
func (s *Server) revokeLeases(handle, session string) {
	for id, l := range s.leases {
		if handle != "" && l.handle == handle || session != "" && l.session == session {
			s.dropLease(id)
		}
	}
	for _, f := range s.files {
		if reserved := f.createLease; reserved != nil &&
			(handle != "" && reserved.handle == handle || session != "" && reserved.session == session) {
			s.releaseCreateLeaseLocked(f)
		}
	}
}

func (s *Server) dropLease(id string) {
	if l := s.leases[id]; l != nil {
		if s.cfg.Store != nil {
			for _, obj := range l.objects {
				s.cfg.Store.ReleasePrepared(obj.prepared)
			}
		}
		if l.durable != nil {
			s.releaseDurableLeaseMode(*l.durable, l.cleanupSlot, l.createFirst)
		}
	}
	delete(s.leases, id)
}

// dropLeaseCommitted removes a lease whose exact relocatable release was
// already applied inside the publish range. It releases local prepared objects
// and returns the reserved cleanup permit, but must not enqueue a second
// durable release or goroutine.
func (s *Server) dropLeaseCommitted(id string) {
	if l := s.leases[id]; l != nil {
		if s.cfg.Store != nil {
			for _, obj := range l.objects {
				s.cfg.Store.ReleasePrepared(obj.prepared)
			}
		}
		if l.cleanupSlot {
			<-s.cleanupSlots
		}
	}
	delete(s.leases, id)
}

// releaseDurableLease runs off the server request lock. A failed release is
// safe because admission rejects the plan at its recorded expiry.
func (s *Server) releaseDurableLease(record writerlease.Record, reserved bool) {
	s.releaseDurableLeaseMode(record, reserved, false)
}

// releaseDurableLeaseMode queues an exact token for the asynchronous cleanup
// worker. coalesce is only a scheduling hint for create-with-lease tokens; the
// durable release identity, expiry and fence checks are unchanged.
func (s *Server) releaseDurableLeaseMode(record writerlease.Record, reserved, coalesce bool) {
	if s.cfg.Leases == nil {
		if reserved {
			<-s.cleanupSlots
		}
		return
	}
	// A lone create has nobody to wait for: dispatch immediately and keep the
	// post-commit lease visible for no longer than the old queue hand-off. Only
	// while another create still holds its cleanup permit does this release
	// volunteer for the bounded window, because a sibling release is likely to
	// arrive within it.
	if coalesce && len(s.cleanupSlots) < 2 {
		coalesce = false
	}
	s.releaseWG.Add(1)
	if reserved {
		// A permit was reserved before Acquire and is transferred exactly
		// once. At most cap(queue)-1 other jobs can be queued, so this send
		// cannot block and never needs overflow work or a dropped record.
		s.cleanupQueue <- leaseCleanup{record: record, deadline: time.Now().Add(5 * time.Second), coalesce: coalesce}
		return
	}
	leases := s.cfg.Leases
	go func() {
		defer s.releaseWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = leases.Release(ctx, record.ID, record.Epoch)
	}()
}

// buildGrants derives the exact replica targets and unsigned grant scopes for
// one prepared object. It performs no Authority admission. The scalar caller
// signs the result immediately; a bounded begin/prepare batch may collect all
// objects first and sign them in one generation view.
func (s *Server) buildGrants(rec clusterstore.Record, op clusterdata.Operation, planID, upload, attempt string, expiry time.Time) ([]dataGrant, []cluster.Grant, error) {
	result := make([]dataGrant, 0, len(rec.Replicas))
	grants := make([]cluster.Grant, 0, len(rec.Replicas))
	// Keep one registry snapshot for this call. Each replica still needs its
	// exact healthy incarnation, and the next request reads membership again.
	members := s.cfg.Store.Members()
	for _, replica := range rec.Replicas {
		var node clusterdata.Node
		for _, m := range members {
			if m.NodeID == replica.NodeID && m.StorageIncarnation == replica.StorageIncarnation && m.Healthy {
				node = clusterdata.Node{NodeID: m.NodeID, Endpoints: m.Endpoints}
				break
			}
		}
		if node.NodeID == "" {
			continue
		}
		t := clusterdata.Transfer{Descriptor: rec.Descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: upload, AttemptID: attempt}
		grants = append(grants, cluster.Grant{NamespaceID: s.cfg.NamespaceID, TargetNodeID: t.NodeID, StorageIncarnation: t.StorageIncarnation, Operation: string(op), VolumeID: s.cfg.FileSystem.VolumeID(), PlanID: planID, UploadID: upload, AttemptID: attempt, Objects: []cluster.ObjectScope{clusterdata.TransferObject(t)}, Expires: expiry})
		result = append(result, dataGrant{Node: node, Transfer: t})
	}
	if len(result) == 0 || op == clusterdata.Write && len(result) != clusterstore.Replicas {
		return nil, nil, errors.New("required replicas unavailable")
	}
	return result, grants, nil
}

func (s *Server) grants(ctx context.Context, p cluster.Principal, rec clusterstore.Record, op clusterdata.Operation, planID, upload, attempt string, expiry time.Time) ([]dataGrant, error) {
	result, grants, err := s.buildGrants(rec, op, planID, upload, attempt, expiry)
	if err != nil {
		return nil, err
	}
	credentials, err := s.issueBatch(ctx, p.AccessKeyID, grants)
	if err != nil {
		return nil, err
	}
	for i := range result {
		result[i].Credentials = credentials[i]
	}
	return result, nil
}

const readGrantObjects = 256
const directGrantFormat = 2

// readGrants batches only immutable reads from one approved file version. Write
// upload/attempt identities remain isolated in grants above.
func (s *Server) readGrants(ctx context.Context, p cluster.Principal, records []clusterstore.Record, planID string, expiry time.Time) (map[string][]dataGrant, error) {
	type target struct{ node, incarnation string }
	type pending struct {
		hash  string
		grant dataGrant
	}
	nodes := make(map[target]clusterdata.Node)
	regions := make(map[target]string)
	for _, member := range s.cfg.Store.Members() {
		if member.Healthy {
			key := target{member.NodeID, member.StorageIncarnation}
			nodes[key] = clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}
			regions[key] = member.Region
		}
	}
	groups := make(map[target][]pending)
	preferred := make(map[string]map[target]int)
	seen := make(map[string]bool)
	for _, record := range records {
		d := record.Descriptor
		if d.NamespaceID != s.cfg.NamespaceID || d.Validate(0) != nil {
			return nil, errors.New("read object outside namespace or invalid representation")
		}
		if seen[d.ObjectID] {
			continue
		}
		seen[d.ObjectID] = true
		preferred[d.RawHash] = make(map[target]int, len(record.Replicas))
		available := false
		for rank, replica := range record.Replicas {
			key := target{replica.NodeID, replica.StorageIncarnation}
			preferred[d.RawHash][key] = rank
			if node, ok := nodes[key]; ok {
				t := clusterdata.Transfer{Descriptor: d, NodeID: key.node, StorageIncarnation: key.incarnation}
				groups[key] = append(groups[key], pending{d.RawHash, dataGrant{Node: node, Transfer: t}})
				available = true
			}
		}
		if !available {
			return nil, errors.New("required replicas unavailable")
		}
	}
	order := make([]target, 0, len(groups))
	for key := range groups {
		order = append(order, key)
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].node != order[j].node {
			return order[i].node < order[j].node
		}
		return order[i].incarnation < order[j].incarnation
	})
	result := make(map[string][]dataGrant)
	// Bound each issuer call and the pending page scopes to RF3's three
	// grants. Batch-capable issuers can validate these approved read scopes
	// against one fresh Authority view; scalar issuers retain their old path.
	type grantPage struct {
		items []pending
		grant cluster.Grant
	}
	pages := make([]grantPage, 0, clusterstore.Replicas)
	flush := func() error {
		if len(pages) == 0 {
			return nil
		}
		grants := make([]cluster.Grant, len(pages))
		for i := range pages {
			grants[i] = pages[i].grant
		}
		credentials, err := s.issueBatch(ctx, p.AccessKeyID, grants)
		if err != nil {
			return err
		}
		for i, page := range pages {
			for _, item := range page.items {
				item.grant.Credentials = credentials[i]
				result[item.hash] = append(result[item.hash], item.grant)
			}
		}
		clear(pages)
		pages = pages[:0]
		return nil
	}
	for _, key := range order {
		items := groups[key]
		for start := 0; start < len(items); start += readGrantObjects {
			page := items[start:min(start+readGrantObjects, len(items))]
			objects := make([]cluster.ObjectScope, len(page))
			for i, item := range page {
				objects[i] = clusterdata.TransferObject(item.grant.Transfer)
			}
			pages = append(pages, grantPage{items: page, grant: cluster.Grant{NamespaceID: s.cfg.NamespaceID, TargetNodeID: key.node, StorageIncarnation: key.incarnation, Operation: string(clusterdata.Read), VolumeID: s.cfg.FileSystem.VolumeID(), PlanID: planID, Objects: objects, Expires: expiry}})
			if len(pages) == clusterstore.Replicas {
				if err := flush(); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	for hash, grants := range result {
		ranks := preferred[hash]
		region := s.cfg.Store.Region()
		sort.SliceStable(grants, func(i, j int) bool {
			a, b := grants[i].Transfer, grants[j].Transfer
			ak, bk := target{a.NodeID, a.StorageIncarnation}, target{b.NodeID, b.StorageIncarnation}
			if region != "" && (regions[ak] == region) != (regions[bk] == region) {
				return regions[ak] == region
			}
			return ranks[ak] < ranks[bk]
		})
	}
	return result, nil
}
func (s *Server) makeDirectPlan(ctx context.Context, p cluster.Principal, q request, f *sharedFile, e meta.Entry, writing bool) (directPlan, error) {
	return s.makeDirectPlanWithVersion(ctx, p, q, f, e, core.ExternalVersion(e), writing)
}

// directWriteVersion binds raw-first direct plans to logical chunk identity.
// Representation-only CAS changes from the independent compactor must not
// invalidate an append, while legacy synchronous plans retain the complete
// representation-sensitive ExternalVersion token.
func (s *Server) directWriteVersion(e meta.Entry) string {
	if s.asyncCompactionEnabled() {
		return core.ExternalLogicalVersion(e)
	}
	return core.ExternalVersion(e)
}

func (s *Server) makeDirectPlanWithVersion(ctx context.Context, p cluster.Principal, q request, f *sharedFile, e meta.Entry, version string, writing bool) (directPlan, error) {
	if q.GrantFormat != 0 && q.GrantFormat != 1 && q.GrantFormat != directGrantFormat {
		return directPlan{}, syscall.EPROTONOSUPPORT
	}
	if q.Offset < 0 || q.Size < 1 || q.Size > int64(s.cfg.MaxIO) || q.Offset > int64(^uint64(0)>>1)-q.Size {
		return directPlan{}, syscall.EINVAL
	}
	cs := int64(s.cfg.FileSystem.ChunkSize())
	index := int(q.Offset / cs)
	if q.Size > cs-q.Offset%cs {
		return directPlan{}, syscall.EINVAL
	}
	plan := directPlan{Version: version, Size: e.Size, Index: index, Leaves: map[string][]dataGrant{}, Expires: time.Now().Add(s.cfg.PlanTTL)}
	if q.GrantFormat == directGrantFormat {
		plan.GrantFormat = directGrantFormat
	}
	if index < len(e.Chunks) && e.Chunks[index].Hash != "" {
		ref := e.Chunks[index]
		plan.Ref = toWire(ref)
		if writing && q.Offset%cs == 0 && q.Size >= ref.RawSize {
			return plan, nil
		}
		leaves, err := chunk.LeafRefs(ref)
		if err != nil {
			return directPlan{}, err
		}
		var records []clusterstore.Record
		seen := make(map[string]bool)
		for _, leaf := range leaves {
			if seen[leaf.Hash] {
				continue
			}
			seen[leaf.Hash] = true
			rec, err := s.cfg.Store.ResolveReference(ctx, leaf)
			if err != nil {
				return directPlan{}, err
			}
			if plan.GrantFormat == directGrantFormat {
				records = append(records, rec)
				continue
			}
			g, err := s.grants(ctx, p, rec, clusterdata.Read, plan.Version, "", "", plan.Expires)
			if err != nil {
				return directPlan{}, err
			}
			plan.Leaves[leaf.Hash] = g
		}
		if plan.GrantFormat == directGrantFormat {
			plan.Leaves, err = s.readGrants(ctx, p, records, plan.Version, plan.Expires)
			if err != nil {
				return directPlan{}, err
			}
		}
	}
	return plan, nil
}

func (s *Server) writerLeaseTTL() time.Duration {
	return min(max(s.cfg.PlanTTL, writerlease.MinTTL), writerlease.MaxTTL)
}

func renewAfter(now, expires time.Time) time.Time {
	if !now.Before(expires) {
		return expires
	}
	return now.Add(expires.Sub(now) / 2)
}

func applyWriterLease(plan *directPlan, record writerlease.Record) {
	plan.LeaseEpoch, plan.LeaseFence = record.Epoch, record.Fence
	plan.Expires = record.Expires
	plan.RenewAfter = renewAfter(time.Now(), record.Expires)
}

// readGrantsForPlan signs the immutable preimage again after a durable lease
// renewal. Keeping the old ref is intentional: a range lease protects exactly
// that window and disjoint windows may commit independently.
func (s *Server) readGrantsForPlan(ctx context.Context, p cluster.Principal, plan directPlan) (map[string][]dataGrant, error) {
	ref := plan.Ref.ref()
	if ref.Hash == "" {
		return map[string][]dataGrant{}, nil
	}
	leaves, err := chunk.LeafRefs(ref)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]dataGrant)
	var records []clusterstore.Record
	seen := make(map[string]bool)
	for _, leaf := range leaves {
		if seen[leaf.Hash] {
			continue
		}
		seen[leaf.Hash] = true
		record, err := s.cfg.Store.ResolveReference(ctx, leaf)
		if err != nil {
			return nil, err
		}
		if plan.GrantFormat == directGrantFormat {
			records = append(records, record)
			continue
		}
		grants, err := s.grants(ctx, p, record, clusterdata.Read, plan.Version, "", "", plan.Expires)
		if err != nil {
			return nil, err
		}
		result[leaf.Hash] = grants
	}
	if plan.GrantFormat == directGrantFormat {
		result, err = s.readGrants(ctx, p, records, plan.Version, plan.Expires)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// renewWriteLease persists the next writerlease epoch. A caller must validate
// any prepared object before invoking it so an invalid object ID never consumes
// an epoch. Once Renew succeeds the caller must install the record before any
// best-effort ticket signing; a later local error cannot roll back the epoch.
func (s *Server) renewWriteLease(ctx context.Context, l *writeLease, q request) (writerlease.Record, error) {
	if s.cfg.Leases == nil {
		return writerlease.Record{}, syscall.ENOTSUP
	}
	if l.durable == nil || q.LeaseEpoch == 0 || q.LeaseFence == 0 || q.LeaseEpoch != l.durable.Epoch || q.LeaseFence != l.durable.Fence {
		return writerlease.Record{}, syscall.ESTALE
	}
	previous := *l.durable
	record, err := s.cfg.Leases.Renew(ctx, l.plan.ID, q.LeaseEpoch, s.writerLeaseTTL())
	if err != nil {
		return writerlease.Record{}, s.leaseError(err)
	}
	if record.ID != previous.ID || record.NamespaceID != previous.NamespaceID || record.FileID != previous.FileID ||
		record.WriterID != previous.WriterID || record.SessionID != previous.SessionID || record.HandleID != previous.HandleID ||
		record.Start != previous.Start || record.End != previous.End || record.Exclusive != previous.Exclusive ||
		record.Fence != previous.Fence || record.Epoch <= previous.Epoch || !time.Now().Before(record.Expires) {
		return writerlease.Record{}, errors.New("invalid renewed writer lease")
	}
	return record, nil
}

// directHandle is called while both the session and inode gates are held.
// Read-only plans are normally dispatched through handleFileOperation so that
// Server.mu is released before external snapshot and grant resolution.
func (s *Server) directHandle(ctx context.Context, p cluster.Principal, method string, q request, f *sharedFile) (reply, error) {
	if s.cfg.Store == nil {
		return failure(syscall.ENOSYS), nil
	}
	if s.asyncCompactionEnabled() {
		ctx = core.WithExternalLogicalVersion(ctx)
	}
	ef, ok := f.file.(externalFile)
	if !ok {
		return failure(syscall.ENOSYS), nil
	}
	if method == "direct.read" {
		return s.directRead(ctx, p, q, f)
	}
	if method == "direct.begin" || method == "direct.append" {
		writing, appending := true, method == "direct.append"
		cs := int64(s.cfg.FileSystem.ChunkSize())
		if q.Size < 1 || q.Size > int64(s.cfg.MaxIO) {
			if appending {
				return failure(syscall.EFBIG), nil
			}
			return failure(syscall.EINVAL), nil
		}
		index := -1
		if !appending {
			if q.Offset < 0 || q.Offset > math.MaxInt64-q.Size || q.Size > cs-q.Offset%cs || q.Offset/cs > math.MaxInt {
				return failure(syscall.EINVAL), nil
			}
			index = int(q.Offset / cs)
		}
		if writing && (s.conflictingLease(f, index) || len(s.leases)+s.pendingBegins+s.pendingBatchSlots >= s.cfg.MaxPlans) {
			return failure(syscall.EAGAIN), nil
		}
		e, version, err := directExternalSnapshot(ctx, ef)
		if err != nil {
			return failure(err), nil
		}
		if appending {
			if e.Size > math.MaxInt64-q.Size || (e.Size+q.Size-1)/cs > math.MaxInt {
				return failure(syscall.EFBIG), nil
			}
			q.Offset = e.Size
		}
		end := q.Offset + q.Size
		window := writing && !appending && end <= e.Size
		if writing && !appending && !window && s.liveLease(f) {
			return failure(syscall.EAGAIN), nil
		}
		if appending {
			if (end-1)/cs-e.Size/cs+1 > 4096 {
				return failure(syscall.E2BIG), nil
			}
			// Only the first window can contain existing data. The full extent
			// belongs to the lease, but no EOF changes before the final CAS.
			q.Size = min(q.Size, cs-e.Size%cs)
		}
		var id string
		var durable *writerlease.Record
		var cleanupSlot bool
		if writing {
			id, err = cluster.NewSecret()
			if err != nil {
				return failure(err), nil
			}
			if s.cfg.Leases != nil {
				if s.cleanupSlots != nil {
					select {
					case s.cleanupSlots <- struct{}{}:
						cleanupSlot = true
					default:
						s.flushLeaseCleanup()
						return failure(syscall.EAGAIN), nil
					}
				}
				// Append retains its original scalar/locked path. Do not leave
				// its predecessor cleanup waiting for a direct.begin borrower.
				s.flushLeaseCleanup()
				record, err := s.cfg.Leases.Acquire(ctx, writerlease.Request{ID: id, NamespaceID: s.cfg.NamespaceID, FileID: f.file.Inode(), WriterID: p.ID, SessionID: q.Session, HandleID: q.Handle, Start: q.Offset, End: end, Exclusive: !window, TTL: s.writerLeaseTTL()})
				if err != nil {
					if cleanupSlot {
						<-s.cleanupSlots
					}
					return failure(s.leaseError(err)), nil
				}
				durable = &record
			}
		}
		dp, err := s.makeDirectPlanWithVersion(ctx, p, q, f, e, version, writing)
		if err != nil {
			if durable != nil {
				s.releaseDurableLease(*durable, cleanupSlot)
			}
			return failure(err), nil
		}
		if durable != nil {
			applyWriterLease(&dp, *durable)
		}
		if writing {
			dp.ID = id
			s.leases[id] = &writeLease{plan: dp, file: f, session: q.Session, handle: q.Handle, end: end, append: appending, window: window, objects: map[string]*preparedObject{}, durable: durable, cleanupSlot: cleanupSlot}
			// The inode and state locks serialize this transition with HTTP
			// write admission. Keep existing completed ACKs replayable; pending
			// signers and uncommitted plans will reject the old token instead.
			f.writeEpoch = &writePlanEpoch{}
		}
		return reply{Direct: &dp}, nil
	}
	l := s.leases[q.Lease]
	if l == nil || l.handle != q.Handle || l.session != q.Session || l.file != f || !time.Now().Before(l.plan.Expires) {
		return failure(syscall.ESTALE), nil
	}
	if method == "direct.abort" {
		s.dropLease(q.Lease)
		return reply{}, nil
	}
	switch method {
	case "direct.renew":
		record, err := s.renewWriteLease(ctx, l, q)
		if err != nil {
			return failure(err), nil
		}
		// The durable epoch is already committed. Install it before any
		// best-effort ticket signing so a sign failure cannot leave the server
		// on a superseded epoch or pair old read credentials with a new expiry.
		plan := l.plan
		applyWriterLease(&plan, record)
		plan.Leaves = map[string][]dataGrant{}
		l.durable, l.plan = &record, plan
		// Renewal must refresh the signed read credentials as well as the local
		// deadline. Otherwise a slow append would still hold tokens that expire
		// on the old duration even though admission accepted the new epoch.
		leaves, err := s.readGrantsForPlan(ctx, p, plan)
		if err != nil {
			return failure(err), nil
		}
		l.plan.Leaves = leaves
		return reply{Direct: &l.plan}, nil
	case "direct.renew_object":
		if q.ObjectID == "" || len(q.ObjectID) > 128 {
			return failure(syscall.EINVAL), nil
		}
		obj := l.objects[q.ObjectID]
		if obj == nil || obj.published || obj.prepared.Existing || obj.ref != obj.prepared.Record.Reference() ||
			obj.prepared.UploadID == "" || obj.prepared.AttemptID == "" ||
			obj.prepared.Record.Descriptor.NamespaceID != s.cfg.NamespaceID ||
			obj.prepared.Record.Descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
			return failure(syscall.EINVAL), nil
		}
		if !time.Now().Before(obj.prepared.Expires) {
			return failure(syscall.ESTALE), nil
		}
		record, err := s.renewWriteLease(ctx, l, q)
		if err != nil {
			return failure(err), nil
		}
		plan := l.plan
		applyWriterLease(&plan, record)
		plan.Leaves = map[string][]dataGrant{}
		l.durable, l.plan = &record, plan
		expires := record.Expires
		if obj.prepared.Expires.Before(expires) {
			expires = obj.prepared.Expires
		}
		grants, err := s.grants(ctx, p, obj.prepared.Record, clusterdata.Write, plan.ID, obj.prepared.UploadID, obj.prepared.AttemptID, expires)
		if err != nil {
			// The durable epoch is already committed and cannot be rolled back.
			// Keep the server aligned with it, but return no partial object grant.
			return failure(s.leaseError(err)), nil
		}
		leaves, err := s.readGrantsForPlan(ctx, p, plan)
		if err != nil {
			return failure(s.leaseError(err)), nil
		}
		plan.Leaves = leaves
		l.plan = plan
		return reply{Direct: &l.plan, Object: &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Grants: grants}}, nil
	case "direct.lookup":
		if len(q.Contents) < 1 || len(q.Contents) > readGrantObjects {
			return failure(syscall.EINVAL), nil
		}
		objects := make([]directObject, len(q.Contents))
		for i, probe := range q.Contents {
			obj, err := s.lookupContent(ctx, l, probe)
			if err != nil {
				return failure(err), nil
			}
			objects[i] = obj
		}
		return reply{Objects: objects}, nil
	case "direct.publish":
		obj, err := s.publishDirectObject(ctx, l, q)
		if err != nil {
			return failure(err), nil
		}
		return reply{Object: &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}}, nil
	case "direct.publish_commit":
		return s.publishCommitDirect(ctx, ef, l, q), nil
	case "direct.publish_commit_close":
		return s.publishCommitCloseDirect(ctx, p, ef, f, l, q), nil
	case "direct.publish_batch":
		return s.publishDirectBatch(ctx, l, q), nil
	case "direct.commit":
		refs := q.References
		if !l.append {
			if len(refs) != 0 {
				return failure(syscall.EINVAL), nil
			}
			refs = []wireRef{q.Reference}
		}
		if err := s.commitDirect(ctx, ef, l, refs); err != nil {
			// Admission failures are ownership outcomes, not generic I/O. Keep
			// ESTALE visible through the wire so a delayed writer can distinguish a
			// fenced commit from an ambiguous backend error.
			return failure(s.leaseError(err)), nil
		}
		s.dropLease(q.Lease)
		return reply{}, nil
	}
	return failure(syscall.EINVAL), nil
}

func (s *Server) commitDirect(ctx context.Context, ef externalFile, l *writeLease, refs []wireRef) error {
	newSize := max(l.plan.Size, l.end)
	cs := int64(s.cfg.FileSystem.ChunkSize())
	count := int64(1)
	if l.append {
		count = (l.end-1)/cs - int64(l.plan.Index) + 1
	}
	if int64(len(refs)) != count {
		return syscall.EINVAL
	}
	var published map[chunk.Ref]struct{}
	var singlePublished chunk.Ref
	singlePublishedOK := false
	if len(l.objects) == 1 {
		for _, o := range l.objects {
			if o.published {
				singlePublished, singlePublishedOK = o.ref, true
			}
		}
	} else if len(l.objects) > 1 {
		published = make(map[chunk.Ref]struct{}, len(l.objects))
		for _, o := range l.objects {
			if o.published {
				published[o.ref] = struct{}{}
			}
		}
	}
	patches := make([]core.ExternalChunk, len(refs))
	for i, wire := range refs {
		ref := wire.ref()
		index := l.plan.Index + i
		wantSize := min(cs, newSize-int64(index)*cs)
		if ref.RawSize != wantSize || chunk.ValidateHash(ref.Hash) != nil {
			return syscall.EINVAL
		}
		leaves, err := chunk.LeafRefs(ref)
		if err != nil {
			return err
		}
		for _, leaf := range leaves {
			found := singlePublishedOK && leaf == singlePublished
			if !found && published != nil {
				_, found = published[leaf]
			}
			if !found {
				return syscall.EACCES
			}
		}
		if ref.Codec == chunk.CDCCodec {
			verifier, ok := s.cfg.FileSystem.(storedReferences)
			if !ok {
				return syscall.ENOTSUP
			}
			if err := verifier.VerifyStoredReference(ctx, ref); err != nil {
				return err
			}
		}
		patches[i] = core.ExternalChunk{Index: index, Ref: ref}
	}
	if l.window {
		_, err := directCommitExternalWindow(ctx, ef, l.plan.Version, l.plan.Size, l.plan.Ref.ref(), patches[0], l.plan.Expires, s.leaseAdmission(l))
		if err == nil {
			s.enqueueCompaction(l, []chunk.Ref{patches[0].Ref})
		}
		return err
	}
	_, err := directCommitExternal(ctx, ef, l.plan.Version, newSize, patches, l.plan.Expires, s.leaseAdmission(l))
	if err == nil {
		refs := make([]chunk.Ref, len(patches))
		for index, patch := range patches {
			refs[index] = patch.Ref
		}
		s.enqueueCompaction(l, refs)
	}
	return err
}

func (s *Server) leaseAdmission(l *writeLease) meta.CommitAdmission {
	if s.cfg.Leases == nil {
		return nil
	}
	if l.durable == nil {
		return func(context.Context) error { return writerlease.ErrStale }
	}
	record := *l.durable
	return func(ctx context.Context) error {
		if s.cfg.DirectCommitAdmission != nil {
			if err := s.cfg.DirectCommitAdmission(ctx); err != nil {
				return err
			}
		}
		return s.cfg.Leases.Validate(ctx, record)
	}
}

func (s *Server) leaseError(err error) error {
	switch {
	case errors.Is(err, writerlease.ErrConflict), errors.Is(err, writerlease.ErrCapacity):
		return errors.Join(syscall.EAGAIN, err)
	case errors.Is(err, writerlease.ErrStale):
		return errors.Join(syscall.ESTALE, err)
	default:
		return err
	}
}

func (s *Server) lookupContent(ctx context.Context, l *writeLease, probe contentProbe) (directObject, error) {
	if chunk.ValidateHash(probe.Hash) != nil || probe.RawSize < 1 || probe.RawSize > int64(s.cfg.FileSystem.ChunkSize()) {
		return directObject{}, syscall.EINVAL
	}
	for _, obj := range l.objects {
		if obj.published && obj.ref.Hash == probe.Hash && obj.ref.RawSize == probe.RawSize {
			return directObject{Ref: toWire(obj.ref), Existing: true}, nil
		}
	}
	key, _ := chunk.Key(probe.Hash)
	rec, err := s.cfg.Store.Lookup(ctx, key)
	if errors.Is(err, backend.ErrNotFound) {
		return directObject{}, nil
	}
	if err != nil {
		return directObject{}, err
	}
	if rec.Descriptor.RawHash != probe.Hash || rec.Descriptor.RawSize != probe.RawSize {
		return directObject{}, syscall.EIO
	}
	if len(l.objects)+l.pendingObjects >= 4096 {
		return directObject{}, syscall.ENOSPC
	}
	pr, err := s.cfg.Store.Prepare(ctx, key, rec.Descriptor)
	if err != nil {
		return directObject{}, err
	}
	if !pr.Existing {
		s.cfg.Store.ReleasePrepared(pr)
		return directObject{}, syscall.EAGAIN
	}
	id, err := cluster.NewSecret()
	if err != nil {
		s.cfg.Store.ReleasePrepared(pr)
		return directObject{}, err
	}
	ref := pr.Record.Reference()
	l.objects[id] = &preparedObject{prepared: pr, ref: ref, published: true}
	return directObject{ID: id, Ref: toWire(ref), Existing: true}, nil
}

// Quiesce blocks new mutating admissions and drains mutable file owners, then
// flushes every shared file, the filesystem, and runs capture. The callback
// may acquire the unified authority barrier. Read-only admissions continue
// while the barrier is installed.
func (s *Server) Quiesce(ctx context.Context, capture func() error) error {
	s.namespaceMu.RLock()
	defer s.namespaceMu.RUnlock()
	children := s.namespaceChildrenLocked()
	services := make([]*Server, 0, 1+len(children))
	services = append(services, s)
	services = append(services, children...)
	var quiesce func(int) error
	quiesce = func(i int) error {
		if i == len(children) {
			return s.quiesce(ctx, func() error {
				scope := &quiesceProofScope{services: services}
				s.mu.Lock()
				s.quiesceProofScope = scope
				s.mu.Unlock()
				defer func() {
					s.mu.Lock()
					s.quiesceProofScope = nil
					s.mu.Unlock()
				}()
				return capture()
			})
		}
		return children[i].Quiesce(ctx, func() error { return quiesce(i + 1) })
	}
	return quiesce(0)
}

func (s *Server) quiesce(ctx context.Context, capture func() error) error {
	release, err := s.beginQuiesce(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := s.flushFilesystem(ctx); err != nil {
		return err
	}
	return capture()
}

func lockContext(ctx context.Context, mu *sync.Mutex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mu.TryLock() {
		return nil
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mu.TryLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func lockRWContext(ctx context.Context, mu *sync.RWMutex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mu.TryLock() {
		return nil
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mu.TryLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func lockRContext(ctx context.Context, mu *sync.RWMutex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mu.TryRLock() {
		return nil
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mu.TryRLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
