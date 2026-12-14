package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/core"
)

func (c *Client) dataClient(grant dataGrant) (*clusterdata.Client, error) {
	return c.dataClientForGrants([]dataGrant{grant}, 3)
}

// dataClientForGrants keeps one bounded client and one immutable credential
// lookup table for the grants used by a single direct operation. The HTTP
// transport was already shared, but constructing a Client per RF3 grant also
// rebuilt its slots channel and authentication closures. Transfer is the map
// key so credentials cannot be selected by node or object fields alone.
func (c *Client) dataClientForGrants(grants []dataGrant, maxConcurrent int) (*clusterdata.Client, error) {
	if maxConcurrent < 1 {
		return nil, errors.New("invalid data client concurrency")
	}
	credentials := make(map[clusterdata.Transfer]cluster.Credentials, len(grants))
	for _, grant := range grants {
		if previous, ok := credentials[grant.Transfer]; ok && previous != grant.Credentials {
			return nil, errors.New("conflicting direct grant credentials")
		}
		credentials[grant.Transfer] = grant.Credentials
	}
	credentialFor := func(t clusterdata.Transfer) (cluster.Credentials, error) {
		grant, ok := credentials[t]
		if !ok {
			return cluster.Credentials{}, errors.New("direct grant transfer not found")
		}
		return grant, nil
	}
	return clusterdata.NewClient(clusterdata.ClientConfig{HTTPClient: c.http, MaxObjectBytes: int64(c.ChunkSize()), MaxConcurrent: maxConcurrent, Authorize: func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
		grant, err := credentialFor(t)
		if err != nil {
			return err
		}
		id, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, grant, cluster.RequestScope{TargetNodeID: t.NodeID, Operation: string(op), Object: clusterdata.TransferObject(t), RequestID: id})
	}, VerifyResponse: func(r *http.Response, op clusterdata.Operation, t clusterdata.Transfer) error {
		grant, err := credentialFor(t)
		if err != nil {
			return err
		}
		return clusterdata.VerifyResponse(grant.SecretAccessKey, r, op, t)
	}, VerifyReceipt: func(r clusterdata.Receipt) error { return nil }})
}
func (c *Client) grantNode(g dataGrant) clusterdata.Node {
	if c.route == "proxy" {
		g.Node.Endpoints = []string{c.base + "/nodes/" + g.Node.NodeID}
	}
	return g.Node
}
func (c *Client) readWindow(ctx context.Context, p directPlan) ([]byte, error) {
	ref := p.Ref.ref()
	if ref.Hash == "" {
		return nil, nil
	}
	var grants []dataGrant
	for _, leafGrants := range p.Leaves {
		grants = append(grants, leafGrants...)
	}
	client, err := c.dataClientForGrants(grants, 3)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return c.readWindowWithClient(ctx, p, client)
}

func (c *Client) readWindowWithClient(ctx context.Context, p directPlan, client *clusterdata.Client) ([]byte, error) {
	ref := p.Ref.ref()
	leaves, err := chunk.LeafRefs(ref)
	if err != nil {
		return nil, err
	}
	if ref.RawSize < 1 || ref.RawSize > int64(c.ChunkSize()) {
		return nil, errors.New("invalid raw window size")
	}
	raw := make([]byte, 0, int(ref.RawSize))
	for _, leaf := range leaves {
		rawCanonical := rawReadVerifiedByTransfer(leaf)
		var data []byte
		var last error
		for _, g := range p.Leaves[leaf.Hash] {
			encoded, e := client.Get(ctx, c.grantNode(g), g.Transfer)
			if e != nil {
				last = e
				continue
			}
			if rawCanonical {
				// clusterdata.Get already checked the exact placement descriptor's
				// EncodedHash and length. A canonical raw representation has the
				// same encoded and logical identity, so decoding would hash the
				// entire window a second time without adding a new proof.
				data, e = encoded, nil
			} else {
				data, e = chunk.DecodeVerified(ctx, leaf, encoded)
			}
			if e == nil {
				last = nil
				break
			}
			last = e
		}
		if last != nil {
			return nil, last
		}
		if data == nil {
			return nil, errors.New("missing readable replica")
		}
		if len(leaves) == 1 && leaf.Hash == ref.Hash && leaf.RawSize == ref.RawSize {
			// The Data transfer (and DecodeVerified for encoded leaves) checked
			// this complete window. Return its owned bytes without another copy.
			return data, nil
		}
		if len(raw)+len(data) > int(ref.RawSize) {
			return nil, errors.New("invalid window layout")
		}
		raw = append(raw, data...)
	}
	if int64(len(raw)) != ref.RawSize || chunk.Hash(raw) != ref.Hash {
		return nil, errors.New("raw window integrity mismatch")
	}
	return raw, nil
}

func rawReadVerifiedByTransfer(ref chunk.Ref) bool {
	return chunk.IsRawCodec(ref.Codec) && ref.StoredSize == ref.RawSize && ref.EncodedHash == ref.Hash
}

func (f *File) directReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	f.client.connectionMu.RLock()
	info := f.client.info
	f.client.connectionMu.RUnlock()
	cs := int64(info.Format.ChunkSize)
	if cs < 1 || cs > math.MaxInt || info.MaxIO < 1 {
		return 0, errors.New("invalid direct read geometry")
	}
	total := 0
	for len(p) > 0 {
		if n := directReadBatchSize(info, off, len(p), cs); n > 0 {
			r, err := f.call(ctx, "direct.read", request{Offset: off, Size: int64(n), GrantFormat: directGrantFormat})
			if err != nil {
				return total, err
			}
			read, err := f.readDirectPlans(ctx, p[:n], off, r.DirectPlans, cs)
			total += read
			off += int64(read)
			p = p[read:]
			if err != nil {
				return total, err
			}
			continue
		}
		n := min(len(p), info.MaxIO, int(cs-off%cs))
		r, err := f.call(ctx, "direct.read", request{Offset: off, Size: int64(n), GrantFormat: directGrantFormat})
		if err != nil {
			return total, err
		}
		if r.Direct == nil {
			return total, errors.New("missing direct read plan")
		}
		dp := *r.Direct
		if off >= dp.Size {
			return total, io.EOF
		}
		n = min(n, int(dp.Size-off))
		raw, err := f.client.readWindow(ctx, dp)
		if err != nil {
			return total, err
		}
		clear(p[:n])
		start := int(off % cs)
		if start < len(raw) {
			copy(p[:n], raw[start:min(len(raw), start+n)])
		}
		total += n
		off += int64(n)
		p = p[n:]
	}
	return total, nil
}

const directWriteWindowParallelism = 8

func (f *File) directWriteAlignedWindows(ctx context.Context, p []byte, off int64) (int, error) {
	cs := int64(f.client.ChunkSize())
	if cs < 1 || int64(len(p))%cs != 0 {
		return 0, errors.New("invalid parallel direct write geometry")
	}
	windows := len(p) / int(cs)
	if windows < 1 {
		return 0, nil
	}
	type result struct {
		index int
		err   error
	}
	jobs := make(chan int)
	results := make(chan result, windows)
	workers := min(directWriteWindowParallelism, windows)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				start := index * int(cs)
				end := start + int(cs)
				results <- result{index: index, err: f.writeWindow(ctx, p[start:end], off+int64(start))}
			}
		}()
	}
	for index := 0; index < windows; index++ {
		jobs <- index
	}
	close(jobs)
	wg.Wait()
	close(results)
	errs := make([]error, windows)
	for result := range results {
		errs[result.index] = result.err
	}
	for index, err := range errs {
		if err != nil {
			return index * int(cs), err
		}
	}
	return len(p), nil
}

// canPipelineRawWrite proves that a multi-window request is wholly inside the
// current EOF before starting independent window commits. Extending EOF still
// uses the scalar loop because those commits have an ordered size/version
// dependency; a failed read-only Stat simply keeps the conservative path.
func (f *File) canPipelineRawWrite(ctx context.Context, p []byte, off int64) bool {
	if len(p) <= f.client.ChunkSize() {
		return false
	}
	entry, err := f.Stat(ctx)
	if err != nil || off > math.MaxInt64-int64(len(p)) {
		return false
	}
	return off+int64(len(p)) <= entry.Size
}

func directReadBatchSize(info VolumeInfo, off int64, want int, cs int64) int {
	if !info.DirectReadBatch || info.Format.Chunking != "fixed" || off < 0 || off%cs != 0 || want <= int(cs) {
		return 0
	}
	limit := int64(info.MaxIO)
	if max := int64(directReadBatchMaxPlans) * cs; max > 0 && limit > max {
		limit = max
	}
	if limit <= cs {
		return 0
	}
	if int64(want) < limit {
		limit = int64(want)
	}
	return int(limit)
}

func (f *File) readDirectPlans(ctx context.Context, p []byte, off int64, plans []directPlan, cs int64) (int, error) {
	if len(plans) == 0 || len(plans) > directReadBatchMaxPlans || cs < 1 || off < 0 || off%cs != 0 {
		return 0, errors.New("invalid direct read plans")
	}
	if off > math.MaxInt64-int64(len(p)) {
		return 0, errors.New("direct read range overflow")
	}
	fileSize := plans[0].Size
	if fileSize < 0 {
		return 0, errors.New("invalid direct read file size")
	}
	version := plans[0].Version
	for i, plan := range plans {
		if plan.GrantFormat != directGrantFormat || plan.Version != version || plan.Size != fileSize || plan.Index < 0 || int64(plan.Index) > math.MaxInt64/cs || int64(plan.Index) != off/cs+int64(i) {
			return 0, errors.New("invalid direct read plan sequence")
		}
	}
	if off >= fileSize {
		return 0, io.EOF
	}
	end := off + int64(len(p))
	availableEnd := end
	if availableEnd > fileSize {
		availableEnd = fileSize
	}
	last := (availableEnd - 1) / cs
	if int64(plans[len(plans)-1].Index) < last {
		return 0, errors.New("incomplete direct read plan sequence")
	}

	raw := make([][]byte, len(plans))
	errs := make([]error, len(plans))
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, plan := range plans {
		if plan.Ref.ref().Hash == "" {
			continue
		}
		wg.Add(1)
		go func(i int, plan directPlan) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			raw[i], errs[i] = f.client.readWindow(ctx, plan)
			<-sem
		}(i, plan)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	for _, err := range errs {
		if err != nil {
			return 0, err
		}
	}
	for i, plan := range plans {
		start := int64(plan.Index) * cs
		end := start + cs
		if end < start {
			return 0, errors.New("direct read plan offset overflow")
		}
		if end > fileSize {
			end = fileSize
		}
		copyStart := max(off, start)
		copyEnd := min(availableEnd, end)
		if copyEnd <= copyStart {
			continue
		}
		dstStart := int(copyStart - off)
		length := int(copyEnd - copyStart)
		clear(p[dstStart : dstStart+length])
		if len(raw[i]) == 0 {
			continue
		}
		rawStart := int(copyStart - start)
		if rawStart < 0 || rawStart+length > len(raw[i]) {
			return 0, errors.New("direct read window is shorter than its plan")
		}
		copy(p[dstStart:dstStart+length], raw[i][rawStart:rawStart+length])
	}
	n := int(availableEnd - off)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (f *File) directWriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	parallelCap := f.canParallelRawWrite(p, off)
	if parallelCap && len(p) > f.client.ChunkSize() {
		if f.canPipelineRawWrite(ctx, p, off) {
			return f.directWriteAlignedWindows(ctx, p, off)
		}
		parallelCap = false
	}
	if !parallelCap {
		f.writeMu.Lock()
		defer f.writeMu.Unlock()
	}
	total := 0
	cs := int64(f.client.ChunkSize())
	for len(p) > 0 {
		n := min(len(p), f.client.info.MaxIO, int(cs-off%cs))
		err := f.writeWindow(ctx, p[:n], off)
		if err != nil {
			return total, err
		}
		total += n
		off += int64(n)
		p = p[n:]
	}
	return total, nil
}

// canParallelRawWrite is deliberately narrower than the server's window
// lease capability. A raw-first fixed-chunk session can publish independent
// complete windows concurrently; partial writes still need the local ordering
// of writeMu because they may read and preserve a preimage. A whole-file
// create lease also stays on writeMu so its fused close path cannot race a
// normal WriteAt on the same handle. The server-side lease/fence/CAS remains
// authoritative for every request; this only removes an unnecessary client
// serialization point for disjoint windows.
func (f *File) canParallelRawWrite(p []byte, off int64) bool {
	if len(p) == 0 || off < 0 {
		return false
	}
	f.mu.RLock()
	createLease := f.createPlan != nil
	f.mu.RUnlock()
	if createLease {
		return false
	}
	f.client.connectionMu.RLock()
	info := f.client.info
	f.client.connectionMu.RUnlock()
	cs := int64(info.Format.ChunkSize)
	return info.RawFirst && info.BeginPrepare && info.PublishCommit && info.BeginPrepareFullWindow &&
		info.Format.Chunking == "fixed" && cs > 0 && int64(info.MaxIO) >= cs && int64(info.MaxIO)%cs == 0 &&
		off%cs == 0 && int64(len(p))%cs == 0
}
func (f *File) writeWindow(ctx context.Context, body []byte, off int64) (err error) {
	var dp directPlan
	var prepared *directObject
	if f.beginPrepareSupported(off, len(body)) {
		var r reply
		r, err = f.beginPrepareAt(ctx, body, off)
		if err != nil {
			return err
		}
		if r.BeginPrepareStatus == beginPreparePrepared {
			dp, prepared = *r.Direct, r.Object
		}
	}
	if prepared == nil {
		dp, err = f.beginDirect(ctx, "direct.begin", off, len(body))
	}
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.abortDirect(dp.ID)
		}
	}()
	dp, err = f.renewDirectIfNeeded(ctx, dp)
	if err != nil {
		return err
	}
	if prepared != nil {
		obj, receipts, err := f.uploadPreparedObject(ctx, &dp, body, *prepared)
		if err != nil {
			return err
		}
		return f.finishRawWindow(ctx, &dp, prepared.Ref.Hash, int64(len(body)), obj, receipts)
	}
	if f.publishCommitSupported() {
		return f.writeFinalRawWindow(ctx, &dp, body, off)
	}
	ref, err := f.uploadWindow(ctx, &dp, body, off)
	if err != nil {
		return err
	}
	dp, err = f.renewDirectIfNeeded(ctx, dp)
	if err != nil {
		return err
	}
	_, err = f.call(ctx, "direct.commit", request{Lease: dp.ID, Reference: ref})
	return err
}

// Append selects EOF at the Meta service and publishes the whole request in
// one inode transaction. Its size cannot exceed the negotiated MaxIO. It works
// with either direct Data endpoints or the Data proxy.
func (f *File) Append(ctx context.Context, p []byte) (offset int64, n int, err error) {
	if len(p) == 0 {
		return 0, 0, nil
	}
	f.client.connectionMu.RLock()
	supported := f.client.info.AtomicAppend
	f.client.connectionMu.RUnlock()
	if !supported {
		return 0, 0, syscall.EOPNOTSUPP
	}
	if len(p) > f.client.info.MaxIO {
		return 0, 0, syscall.EFBIG
	}
	done := f.client.metadataCache.beginMutation()
	defer done()
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	dp, err := f.beginDirect(ctx, "direct.append", 0, len(p))
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		if err != nil {
			f.abortDirect(dp.ID)
		}
	}()
	cs := int64(f.client.ChunkSize())
	if dp.Size < 0 || dp.Size > math.MaxInt64-int64(len(p)) || int64(dp.Index) != dp.Size/cs {
		return 0, 0, errors.New("invalid append plan")
	}
	end := dp.Size + int64(len(p))
	count := (end-1)/cs - int64(dp.Index) + 1
	if count > 4096 {
		return 0, 0, syscall.E2BIG
	}
	refs := make([]wireRef, 0, int(count))
	for off := dp.Size; off < end; {
		dp, err = f.renewDirectIfNeeded(ctx, dp)
		if err != nil {
			return 0, 0, err
		}
		window := directPlan{ID: dp.ID, GrantFormat: dp.GrantFormat, LeaseEpoch: dp.LeaseEpoch, LeaseFence: dp.LeaseFence, Version: dp.Version, Size: dp.Size, Index: int(off / cs), Expires: dp.Expires, RenewAfter: dp.RenewAfter}
		if off == dp.Size {
			window.Ref, window.Leaves = dp.Ref, dp.Leaves
		}
		size := min(len(p), int(cs-off%cs))
		ref, err := f.uploadWindow(ctx, &window, p[:size], off)
		if err != nil {
			return 0, 0, err
		}
		mergeDirectLease(&dp, window)
		refs = append(refs, ref)
		off += int64(size)
		p = p[size:]
	}
	dp, err = f.renewDirectIfNeeded(ctx, dp)
	if err != nil {
		return 0, 0, err
	}
	if _, err := f.call(ctx, "direct.commit", request{Lease: dp.ID, References: refs}); err != nil {
		return 0, 0, errors.Join(core.ErrAppendOutcomeUnknown, err)
	}
	return dp.Size, int(end - dp.Size), nil
}

// renewDirectIfNeeded refreshes the durable half-life before another upload or
// the final metadata commit. direct.renew is a mutation and is never replayed
// by reconnect handling after an unknown transport outcome.
func (f *File) renewDirectIfNeeded(ctx context.Context, dp directPlan) (directPlan, error) {
	f.client.connectionMu.RLock()
	supported := f.client.info.WriterRenew
	f.client.connectionMu.RUnlock()
	if !supported || dp.LeaseEpoch == 0 || dp.RenewAfter.IsZero() || time.Now().Before(dp.RenewAfter) {
		return dp, nil
	}
	r, err := f.call(ctx, "direct.renew", request{Lease: dp.ID, LeaseEpoch: dp.LeaseEpoch, LeaseFence: dp.LeaseFence})
	if err != nil {
		return dp, err
	}
	if !validRenewedDirectPlan(dp, r.Direct) {
		return dp, errors.New("invalid renewed direct write lease")
	}
	return *r.Direct, nil
}

func validRenewedDirectPlan(previous directPlan, next *directPlan) bool {
	return next != nil && next.ID == previous.ID && next.GrantFormat == previous.GrantFormat &&
		next.Version == previous.Version && next.Size == previous.Size && next.Index == previous.Index &&
		next.Ref.ref() == previous.Ref.ref() && next.LeaseEpoch > previous.LeaseEpoch &&
		next.LeaseFence == previous.LeaseFence && next.RenewAfter.After(time.Now()) && next.Expires.After(time.Now())
}

func validRenewedDirectObjectPlan(previous directPlan, next *directPlan) bool {
	// An Append window has its own Index and, after the first window, no
	// preimage Ref. The server response describes the original full plan, so
	// object-ticket renewal checks only identity and the common lease fields.
	return next != nil && next.ID == previous.ID && next.GrantFormat == previous.GrantFormat &&
		next.Version == previous.Version && next.Size == previous.Size &&
		next.LeaseEpoch > previous.LeaseEpoch && next.LeaseFence == previous.LeaseFence &&
		next.RenewAfter.After(time.Now()) && next.Expires.After(time.Now())
}

// mergeDirectLease installs the domain-wide lease fields from a refreshed
// plan. It intentionally leaves a call-local window's index and preimage
// grant map untouched, so Append can refresh one upload without replacing the
// window that identifies the leaf currently being written.
func mergeDirectLease(dst *directPlan, src directPlan) {
	dst.ID = src.ID
	dst.GrantFormat = src.GrantFormat
	dst.LeaseEpoch = src.LeaseEpoch
	dst.LeaseFence = src.LeaseFence
	dst.Version = src.Version
	dst.Size = src.Size
	dst.Expires = src.Expires
	dst.RenewAfter = src.RenewAfter
	if src.Leaves != nil {
		dst.Leaves = src.Leaves
	}
}

// renewDirectObjectIfNeeded refreshes an already prepared, unpublished upload
// attempt before a later PUT or retry. It deliberately uses a separate method
// so a server that only supports plan renewal cannot silently claim that the
// bearer write ticket was re-signed.
func (f *File) renewDirectObjectIfNeeded(ctx context.Context, lease *directPlan, obj directObject) (directObject, error) {
	f.client.connectionMu.RLock()
	supported := f.client.info.WriterRenewObjects
	f.client.connectionMu.RUnlock()
	if !supported || obj.Existing || obj.ID == "" || lease.LeaseEpoch == 0 || lease.RenewAfter.IsZero() || time.Now().Before(lease.RenewAfter) {
		return obj, nil
	}
	return f.renewDirectObjectTicket(ctx, lease, obj)
}

func (f *File) renewDirectObjectSupported() bool {
	f.client.connectionMu.RLock()
	defer f.client.connectionMu.RUnlock()
	return f.client.info.WriterRenewObjects
}

// renewDirectObjectTicket is non-replayable. An ambiguous control response
// leaves the caller on its previous epoch and is never retried as part of the
// Data PUT recovery path.
func (f *File) renewDirectObjectTicket(ctx context.Context, lease *directPlan, obj directObject) (directObject, error) {
	previous := *lease
	r, err := f.call(ctx, "direct.renew_object", request{Lease: lease.ID, LeaseEpoch: lease.LeaseEpoch, LeaseFence: lease.LeaseFence, ObjectID: obj.ID})
	if err != nil {
		return obj, err
	}
	if !validRenewedDirectObjectPlan(previous, r.Direct) || r.Object == nil {
		return obj, errors.New("invalid renewed direct object lease")
	}
	if err := validRenewedDirectObject(obj, *r.Object, r.Direct.Expires); err != nil {
		return obj, err
	}
	mergeDirectLease(lease, *r.Direct)
	return *r.Object, nil
}

func validRenewedDirectObject(previous, next directObject, planExpires time.Time) error {
	if next.ID != previous.ID || next.Ref.ref() != previous.Ref.ref() || next.Existing || len(previous.Grants) != 3 || len(next.Grants) != 3 {
		return errors.New("renewed direct object identity changed")
	}
	expected := make(map[string]dataGrant, len(previous.Grants))
	for _, grant := range previous.Grants {
		key := grant.Node.NodeID + "\x00" + grant.Transfer.StorageIncarnation
		if grant.Node.NodeID == "" || grant.Transfer.NodeID != grant.Node.NodeID || expected[key].Node.NodeID != "" {
			return errors.New("invalid direct object grant set")
		}
		expected[key] = grant
	}
	seen := make(map[string]bool, len(next.Grants))
	now := time.Now()
	for _, grant := range next.Grants {
		key := grant.Node.NodeID + "\x00" + grant.Transfer.StorageIncarnation
		old, ok := expected[key]
		if !ok || seen[key] || grant.Node.NodeID == "" || grant.Transfer != old.Transfer ||
			!grant.Credentials.Expiration.After(now) || grant.Credentials.Expiration.After(planExpires) {
			return errors.New("renewed direct object grant scope changed")
		}
		seen[key] = true
	}
	return nil
}

// directObjectUpload shares one non-replayable renewal across the three
// concurrent RF3 PUTs. Once a renewal has been attempted, every worker either
// adopts the returned grants or fails; no worker starts a second renewal.
type directObjectUpload struct {
	mu             sync.Mutex
	plan           *directPlan
	object         directObject
	renewAttempted bool
	err            error
}

func newDirectObjectUpload(plan *directPlan, object directObject) *directObjectUpload {
	return &directObjectUpload{plan: plan, object: object}
}

func (u *directObjectUpload) retryGrant(ctx context.Context, f *File, failed dataGrant) (dataGrant, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.renewAttempted {
		u.renewAttempted = true
		if !f.renewDirectObjectSupported() {
			u.err = errors.New("direct object renewal is not supported")
		} else {
			renewed, err := f.renewDirectObjectTicket(ctx, u.plan, u.object)
			if err != nil {
				u.err = err
			} else {
				u.object = renewed
			}
		}
	}
	if u.err != nil {
		return dataGrant{}, u.err
	}
	return renewedDirectGrant(u.object, failed)
}

func renewedDirectGrant(object directObject, failed dataGrant) (dataGrant, error) {
	for _, grant := range object.Grants {
		if grant.Node.NodeID != failed.Node.NodeID || grant.Transfer.StorageIncarnation != failed.Transfer.StorageIncarnation {
			continue
		}
		if grant.Transfer != failed.Transfer {
			return dataGrant{}, errors.New("renewed direct object transfer changed")
		}
		if !time.Now().Before(grant.Credentials.Expiration) {
			return dataGrant{}, errors.New("renewed direct object ticket already expired")
		}
		return grant, nil
	}
	return dataGrant{}, errors.New("renewed direct object grant is missing")
}

// directPutAuthRetryable deliberately excludes transport failures, HTTP
// conflicts/busy responses and unclassified server errors. A server 403 is
// retryable only when it carries the control layer's unauthenticated code,
// which is emitted before the Data service reads the PUT body. The local
// SignRequest error is accepted only for complete, already-expired credentials.
func directPutAuthRetryable(grant dataGrant, err error) bool {
	if clusterdata.IsAuthenticationFailure(err) {
		return true
	}
	var rpc *cluster.RPCError
	if !errors.As(err, &rpc) || rpc.Code != cluster.CodeUnauthenticated || rpc.Message != "missing or expired credentials" {
		return false
	}
	credentials := grant.Credentials
	return credentials.AccessKeyID != "" && credentials.SecretAccessKey != "" && credentials.SecurityToken != "" &&
		!time.Now().Before(credentials.Expiration)
}

func (f *File) putDirectGrant(ctx context.Context, grant dataGrant, encoded []byte) (clusterdata.Receipt, error) {
	client, err := f.client.dataClient(grant)
	if err != nil {
		return clusterdata.Receipt{}, err
	}
	defer client.Close()
	return f.putDirectGrantWithClient(ctx, client, grant, encoded)
}

func (f *File) putDirectGrantWithClient(ctx context.Context, client *clusterdata.Client, grant dataGrant, encoded []byte) (clusterdata.Receipt, error) {
	node, err := f.client.writeNode(ctx, client, grant)
	if err != nil {
		return clusterdata.Receipt{}, err
	}
	receipt, err := client.Put(ctx, node, grant.Transfer, bytes.NewReader(encoded))
	if err != nil {
		f.client.forgetWriteRoute(grant)
	}
	return receipt, err
}

func (f *File) putDirectObjectGrant(ctx context.Context, upload *directObjectUpload, client *clusterdata.Client, grant dataGrant, encoded []byte) (clusterdata.Receipt, error) {
	receipt, err := f.putDirectGrantWithClient(ctx, client, grant, encoded)
	if err == nil || !directPutAuthRetryable(grant, err) {
		return receipt, err
	}
	renewed, renewErr := upload.retryGrant(ctx, f, grant)
	if renewErr != nil {
		return clusterdata.Receipt{}, errors.Join(err, renewErr)
	}
	return f.putDirectGrant(ctx, renewed, encoded)
}

func (f *File) beginDirect(ctx context.Context, method string, off int64, size int) (directPlan, error) {
	var r reply
	var err error
	// Only a confirmed busy reply is retried. An RPC/network error may have
	// allocated a lease and must never replay a mutation speculatively.
	deadline := time.NewTimer(2 * time.Minute)
	retry := time.NewTimer(time.Hour)
	if !retry.Stop() {
		<-retry.C
	}
	defer func() {
		deadline.Stop()
		if !retry.Stop() {
			select {
			case <-retry.C:
			default:
			}
		}
	}()
	for {
		r, err = f.call(ctx, method, request{Offset: off, Size: int64(size), GrantFormat: directGrantFormat})
		if !errors.Is(err, syscall.EAGAIN) {
			break
		}
		retry.Reset(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			return directPlan{}, ctx.Err()
		case <-deadline.C:
			return directPlan{}, syscall.EAGAIN
		case <-retry.C:
		}
	}
	if err != nil {
		return directPlan{}, err
	}
	if r.Direct == nil || r.Direct.ID == "" {
		return directPlan{}, errors.New("missing direct write lease")
	}
	return *r.Direct, nil
}

func (f *File) abortDirect(id string) {
	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = f.call(cleanup, "direct.abort", request{Lease: id})
}

func (f *File) uploadWindow(ctx context.Context, dp *directPlan, body []byte, off int64) (wireRef, error) {
	next, err := f.assembleWriteWindow(ctx, dp, body, off)
	if err != nil {
		return wireRef{}, err
	}
	size := int64(len(next))
	options, err := f.client.chunkingPolicy()
	if err != nil {
		return wireRef{}, err
	}
	spans := []chunk.Span{{Start: 0, End: len(next)}}
	if options.Mode == chunk.FastCDC {
		spans, err = options.ContentSpans(next)
		if err != nil {
			return wireRef{}, err
		}
	}
	probes := make([]contentProbe, len(spans))
	for i, span := range spans {
		probes[i] = contentProbe{Hash: chunk.Hash(next[span.Start:span.End]), RawSize: int64(span.End - span.Start)}
	}
	existing := make([]directObject, len(spans))
	encoderName := f.client.encoder.Name()
	f.client.connectionMu.RLock()
	rawFirst := f.client.info.RawFirst
	f.client.connectionMu.RUnlock()
	if rawFirst {
		// The foreground lane sends raw bytes even when the server's selected
		// codec is non-raw; retain the single-leaf no-probe fast path.
		encoderName = "raw"
	}
	if probeBeforePrepare(encoderName, len(spans)) {
		existing = existing[:0]
		for start := 0; start < len(probes); start += readGrantObjects {
			page := probes[start:min(start+readGrantObjects, len(probes))]
			r, err := f.call(ctx, "direct.lookup", request{Lease: dp.ID, Contents: page})
			if err != nil {
				return wireRef{}, err
			}
			if len(r.Objects) != len(page) {
				return wireRef{}, errors.New("invalid deduplication results")
			}
			existing = append(existing, r.Objects...)
		}
	}
	canonical := make([]chunk.Ref, 0, len(spans))
	if options.Mode == chunk.FastCDC && len(spans) > 1 && f.publishBatchSupported() {
		canonical, err = f.uploadBatchLeaves(ctx, dp, next, spans, probes, existing)
		if err != nil {
			return wireRef{}, err
		}
	} else {
		for i, span := range spans {
			ref, err := f.writeLeaf(ctx, dp, next[span.Start:span.End], probes[i].Hash, existing[i])
			if err != nil {
				return wireRef{}, err
			}
			canonical = append(canonical, ref)
		}
	}
	ref, err := chunk.ManifestReference(chunk.Hash(next), size, canonical)
	if err != nil {
		return wireRef{}, err
	}
	return toWire(ref), nil
}

// probeBeforePrepare avoids encoding data that is already in the shared
// content directory. For a single fixed raw leaf encoding is a no-op, and
// direct.prepare already performs the authoritative lookup and returns the
// canonical Existing record. Deferring the probe therefore removes one control
// round trip and placement read without changing upload or publish semantics.
// Compressed and multi-leaf requests retain the pre-probe because they can
// avoid substantial local encoding work on a hit.
func probeBeforePrepare(codec string, spans int) bool {
	return spans != 1 || codec != "raw"
}

// writeLeaf checks the shared content directory before doing compression. Raw
// and encoded buffers belong to this call until every replica PUT has exited.
func (f *File) writeLeaf(ctx context.Context, dp *directPlan, raw []byte, hash string, existing directObject) (chunk.Ref, error) {
	obj, receipts, err := f.uploadLeaf(ctx, dp, raw, hash, existing)
	if err != nil {
		return chunk.Ref{}, err
	}
	if !obj.Existing {
		ack, err := f.call(ctx, "direct.publish", request{Lease: dp.ID, ObjectID: obj.ID, Receipts: receipts})
		if err != nil {
			return chunk.Ref{}, err
		}
		if ack.Object == nil {
			return chunk.Ref{}, errors.New("missing canonical object reference")
		}
		obj = *ack.Object
	}
	return checkedCanonical(obj.Ref.ref(), hash, int64(len(raw)))
}

// uploadLeaf does not publish the object or commit the file mapping. Its
// returned receipt slice belongs to the caller; all replica PUTs have joined.
func (f *File) uploadLeaf(ctx context.Context, dp *directPlan, raw []byte, hash string, existing directObject) (directObject, []clusterdata.Receipt, error) {
	if existing.Existing {
		return existing, nil, nil
	}
	var err error
	encoded := raw
	leaf := chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}
	f.client.connectionMu.RLock()
	rawFirst := f.client.info.RawFirst
	f.client.connectionMu.RUnlock()
	if f.client.encoder.Name() != "raw" && !rawFirst {
		memory := backend.NewMemory()
		store := &chunk.Store{Backend: memory, Codec: f.client.encoder}
		leaf, err = store.Put(ctx, raw)
		if err != nil {
			return directObject{}, nil, err
		}
		key, _ := chunk.Key(leaf.Hash)
		reader, err := memory.Get(ctx, key)
		if err != nil {
			return directObject{}, nil, err
		}
		encoded, err = io.ReadAll(reader)
		err = errors.Join(err, reader.Close())
		if err != nil {
			return directObject{}, nil, err
		}
	}
	f.client.connectionMu.RLock()
	namespaceID := f.client.info.NamespaceID
	f.client.connectionMu.RUnlock()
	d, err := newDirectUploadDescriptor(namespaceID, rawFirst, leaf, encoded)
	if err != nil {
		return directObject{}, nil, err
	}
	pr, err := f.call(ctx, "direct.prepare", request{Lease: dp.ID, Descriptor: &d, Reference: toWire(leaf)})
	if err != nil {
		return directObject{}, nil, err
	}
	if pr.Object == nil {
		return directObject{}, nil, errors.New("missing object upload plan")
	}
	obj := *pr.Object
	return f.uploadPreparedObject(ctx, dp, encoded, obj)
}

func newDirectUploadDescriptor(namespaceID string, rawFirst bool, leaf chunk.Ref, encoded []byte) (clusterdata.Descriptor, error) {
	if rawFirst && chunk.IsRawCodec(leaf.Codec) && leaf.StoredSize == leaf.RawSize && int64(len(encoded)) == leaf.RawSize {
		return clusterdata.NewRawDescriptor(namespaceID, leaf.Hash, leaf.RawSize)
	}
	return clusterdata.NewScopedDescriptor(namespaceID, leaf.Hash, leaf.RawSize, leaf.Codec, encoded)
}

// uploadPreparedObject preserves the ordinary renewal and RF3 PUT join for an
// object returned by either prepare RPC. The caller owns encoded until return.
func (f *File) uploadPreparedObject(ctx context.Context, dp *directPlan, encoded []byte, obj directObject) (directObject, []clusterdata.Receipt, error) {
	var err error
	var receipts []clusterdata.Receipt
	if !obj.Existing {
		obj, err = f.renewDirectObjectIfNeeded(ctx, dp, obj)
		if err != nil {
			return directObject{}, nil, err
		}
		upload := newDirectObjectUpload(dp, obj)
		client, err := f.client.dataClientForGrants(obj.Grants, 3)
		if err != nil {
			return directObject{}, nil, err
		}
		defer client.Close()
		receipts = make([]clusterdata.Receipt, len(obj.Grants))
		var wg sync.WaitGroup
		errs := make(chan error, len(obj.Grants))
		for i, g := range obj.Grants {
			wg.Add(1)
			go func(i int, g dataGrant) {
				defer wg.Done()
				receipt, e := f.putDirectObjectGrant(ctx, upload, client, g, encoded)
				if e != nil {
					errs <- e
					return
				}
				receipts[i] = receipt
			}(i, g)
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			if e != nil {
				return directObject{}, nil, e
			}
		}
	}
	return obj, receipts, nil
}

func checkedCanonical(ref chunk.Ref, hash string, size int64) (chunk.Ref, error) {
	if ref.Hash != hash || ref.RawSize != size || ref.StoredSize < 1 || ref.StoredSize > size || ref.Manifest != "" || ref.Codec == chunk.CDCCodec || ref.Codec == chunk.StagedCodec || ref.DataVolumeID == "" {
		return chunk.Ref{}, errors.New("invalid canonical object reference")
	}
	if _, ok := chunk.LookupCodec(ref.Codec); !ok {
		return chunk.Ref{}, chunk.ErrUnknownCodec
	}
	if err := chunk.ValidateLocation(ref); err != nil {
		return chunk.Ref{}, err
	}
	return ref, nil
}
