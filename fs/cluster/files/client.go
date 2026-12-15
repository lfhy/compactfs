package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/core"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type ClientConfig struct {
	NamespaceID                                     string
	Server                                          string
	DataRoute                                       string
	ClusterID, NodeID, AccessKeyID, SecretAccessKey string
	HTTPClient                                      *http.Client
	Consistency                                     option.ConsistencyConfig
	// MetadataCache explicitly permits bounded-stale metadata reads. Nil keeps
	// every metadata query on the authoritative, gated RPC path.
	MetadataCache *MetadataCacheConfig
}

type Client struct {
	connectionMu sync.RWMutex
	reconnectMu  sync.Mutex
	config       ClientConfig
	generation   uint64
	routeMu      sync.Mutex
	writeRoutes  map[string]writeRoute
	route        string
	encoder      codec.Codec
	// chunking is immutable with the volume format. Keeping the normalized
	// policy here avoids repeating string/bounds validation for every direct
	// write window while the fallback preserves manually constructed test
	// clients and older callers that do not go through Dial.
	chunking      chunk.ChunkingOptions
	chunkingReady bool
	rpc           *cluster.RPCClient
	http          *http.Client
	base          string
	session       string
	info          VolumeInfo
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	closeOnce     sync.Once
	closeErr      error
	metadataCache *metadataCache
	coalescer     atomic.Pointer[wholeFileCoalescer]
}

func (c *Client) chunkingPolicy() (chunk.ChunkingOptions, error) {
	if c.chunkingReady {
		return c.chunking, nil
	}
	format := c.info.Format
	return (chunk.ChunkingOptions{Mode: format.Chunking, MinSize: int(format.ChunkMin), AvgSize: int(format.ChunkAvg), MaxSize: int(format.ChunkMax)}).Normalize(int(format.ChunkSize))
}

func Dial(ctx context.Context, cfg ClientConfig) (*Client, error) {
	consistency, err := cfg.Consistency.Normalize()
	if err != nil {
		return nil, err
	}
	cfg.Consistency = consistency
	cache, err := newMetadataCache(cfg.MetadataCache)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(cfg.Server)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("server must be an http(s) or ws(s) URL")
	}
	switch u.Scheme {
	case "http", "ws":
		u.Scheme = "http"
	case "https", "wss":
		u.Scheme = "https"
	default:
		return nil, errors.New("unsupported server scheme")
	}
	base := strings.TrimRight(u.String(), "/")
	ws := *u
	if u.Scheme == "http" {
		ws.Scheme = "ws"
	} else {
		ws.Scheme = "wss"
	}
	ws.Path = strings.TrimRight(u.Path, "/") + "/v1/control"
	session, err := cluster.NewSecret()
	if err != nil {
		return nil, err
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, MaxIdleConns: 128, MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second}, Timeout: 2 * time.Minute}
	}
	rpc, err := cluster.DialRPC(ctx, ws.String(), cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, HTTPClient: httpClient, MaxMessageBytes: controlMessageBytes})
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	c := &Client{rpc: rpc, http: httpClient, base: base, session: session, ctx: life, cancel: cancel, config: cfg, generation: 1, metadataCache: cache}
	r, err := c.call(ctx, "volume", request{})
	if err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	if r.Volume == nil || (r.Volume.Version != Version && r.Volume.Version != NamespaceVersion) || r.Volume.MaxIO < 1 || r.Volume.MaxIO > 64<<20 || r.Volume.NamespaceID != cfg.NamespaceID || (r.Volume.NamespaceID != "" && r.Volume.Version != NamespaceVersion) {
		cancel()
		_ = rpc.Close()
		return nil, errors.New("unsupported remote volume or namespace mismatch")
	}
	if err := validateHomeWriter(r.Volume, cfg.Consistency); err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	if err := r.Volume.Format.Validate(); err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	c.info = *r.Volume
	chunking, err := (chunk.ChunkingOptions{Mode: c.info.Format.Chunking, MinSize: int(c.info.Format.ChunkMin), AvgSize: int(c.info.Format.ChunkAvg), MaxSize: int(c.info.Format.ChunkMax)}).Normalize(int(c.info.Format.ChunkSize))
	if err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	c.chunking, c.chunkingReady = chunking, true
	c.route = cfg.DataRoute
	if c.route == "" {
		c.route = "direct"
	}
	if c.route != "direct" && c.route != "proxy" {
		cancel()
		_ = rpc.Close()
		return nil, errors.New("data route must be direct or proxy")
	}
	name := c.info.Encoder
	if name == "" {
		name = "raw"
	}
	c.encoder, err = chunk.CPUCodec(name)
	if err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	if err = initComputeEncoder(ctx, c); err != nil {
		cancel()
		_ = rpc.Close()
		return nil, err
	}
	if cache != nil {
		if !c.info.MetadataChanges {
			cancel()
			_ = rpc.Close()
			c.wg.Wait()
			return nil, errors.New("remote server does not provide metadata invalidation")
		}
		if err = c.startMetadataChanges(ctx); err != nil {
			cancel()
			_ = rpc.Close()
			c.wg.Wait()
			return nil, err
		}
	}
	c.wg.Add(1)
	go c.heartbeat()
	return c, nil
}

func (c *Client) call(ctx context.Context, method string, q request) (reply, error) {
	r, _, err := c.callGeneration(ctx, method, q)
	return r, err
}
func (c *Client) heartbeat() {
	defer c.wg.Done()
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-tick.C:
			ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			_, _ = c.call(ctx, "heartbeat", request{})
			cancel()
		}
	}
}
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		if co := c.coalescer.Swap(nil); co != nil {
			co.stop()
		}
		c.metadataCache.offline()
		c.cancel()
		c.wg.Wait()
		// An already decoded feed reply may race cancellation. Join its
		// publisher before releasing the final retained cache state.
		c.metadataCache.offline()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		c.reconnectMu.Lock()
		c.connectionMu.RLock()
		rpc, session := c.rpc, c.session
		c.connectionMu.RUnlock()
		_, c.closeErr = call(ctx, rpc, "session.close", request{Session: session})
		c.closeErr = errors.Join(c.closeErr, rpc.Close())
		c.reconnectMu.Unlock()
		if t, ok := c.http.Transport.(*http.Transport); ok {
			t.CloseIdleConnections()
		}
	})
	return c.closeErr
}
func (c *Client) VolumeID() string        { return c.info.VolumeID }
func (c *Client) Format() fsformat.Volume { return c.info.Format }
func (c *Client) IsRemote() bool          { return true }

// StatFS samples the authoritative server capacity. The volume handshake is
// intentionally additive: an old peer omits StatFS and remains an unknown
// capacity rather than being reported as a zero-sized filesystem.
func (c *Client) StatFS(ctx context.Context) (core.FSStats, error) {
	if c == nil {
		return core.FSStats{}, backend.ErrNotSupported
	}
	r, err := c.call(ctx, "volume", request{})
	if err != nil {
		return core.FSStats{}, err
	}
	if r.Volume == nil || r.Volume.StatFS == nil {
		return core.FSStats{}, backend.ErrNotSupported
	}
	stats := *r.Volume.StatFS
	if stats.BlockSize == 0 || stats.AvailableBytes > stats.FreeBytes || stats.FreeBytes > stats.TotalBytes || stats.FreeFiles > stats.Files {
		return core.FSStats{}, errors.New("invalid remote filesystem capacity")
	}
	return stats, nil
}

var _ core.StatFSProvider = (*Client)(nil)

// HasCreateWithLease reports whether this session's server advertises the
// combined fixed/raw create and first-writer-lease capability. It is immutable
// for the session except for reconnect, where a capability withdrawal fails
// recertification instead of silently switching paths.
func (c *Client) HasCreateWithLease() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.CreateWithLease
}

// HasRawFirst reports whether this immutable session uploads raw direct
// representations first and relies on the server-owned asynchronous
// compactor for codec replacement. A false value preserves the synchronous
// encoder path, including for peers which omit the optional wire field.
func (c *Client) HasRawFirst() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.RawFirst
}

// HasFastLocalWrite reports the immutable local-export one-round-trip write
// capability. Distributed direct sessions never advertise this lane.
func (c *Client) HasFastLocalWrite() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.FastLocalWrite
}

// HasDirectReadBatch reports whether this session can request bounded
// multi-window direct read plans. A false value keeps the one-window RPC path
// for legacy peers and for variable-length volume formats.
func (c *Client) HasDirectReadBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.DirectReadBatch
}

// HasCreateWithLeaseBatch reports whether the current connection advertises
// the bounded create-and-first-lease batch method. The value is immutable for
// a session and reconnect rejects any capability withdrawal.
func (c *Client) HasCreateWithLeaseBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.CreateWithLeaseBatch
}

// HasCreateWithLeaseMultiParentBatch reports whether the current connection
// advertises the multi-directory create batch.
func (c *Client) HasCreateWithLeaseMultiParentBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.CreateWithLeaseMultiParentBatch && c.info.CreateWithLeaseBatch
}

// Consistency reports the normalized remote policy used for this session.
func (c *Client) Consistency() option.ConsistencyConfig {
	if c == nil {
		return option.ConsistencyConfig{Mode: option.ConsistencyStrict}
	}
	return c.config.Consistency
}

// HomeWriter reports the authority fence returned by the server volume
// handshake. It is useful to bind a caller's subsequent work to one home
// generation without exposing mutable client state.
func (c *Client) HomeWriter() option.HomeWriter {
	if c == nil {
		return option.HomeWriter{}
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return option.HomeWriter{Epoch: c.info.HomeEpoch, MinSeq: c.info.MinSeq}
}

func validateHomeWriter(info *VolumeInfo, cfg option.ConsistencyConfig) error {
	if info == nil {
		return errors.New("missing remote volume")
	}
	state, err := normalizeMetadataState(MetadataState{Consistency: info.Consistency, HomeEpoch: info.HomeEpoch, MinSeq: info.MinSeq})
	if err != nil {
		return errors.Join(syscall.ESTALE, err)
	}
	if cfg.Mode != option.ConsistencyEventual && state.Consistency != option.ConsistencyStrict {
		return errors.Join(syscall.ESTALE, errors.New("strict client requires strict metadata consistency"))
	}
	if cfg.HomeEpoch != "" && info.HomeEpoch != cfg.HomeEpoch {
		return errors.Join(syscall.ESTALE, fmt.Errorf("home epoch mismatch: want %q, got %q", cfg.HomeEpoch, info.HomeEpoch))
	}
	if info.MinSeq < cfg.MinSeq {
		return errors.Join(syscall.ESTALE, fmt.Errorf("home sequence %d is below required %d", info.MinSeq, cfg.MinSeq))
	}
	return nil
}

// MetadataCacheTTL reports the explicitly configured bounded-stale lease for
// metadata queries. A zero result means no client metadata cache; it does not
// establish that the selected server uses strict rather than eventual
// consistency. Export adapters may use this optional capability to align
// positive FUSE attribute/dentry leases with the configured TTL. A cache hit
// may already be old, so a subsequent full kernel TTL can extend visibility
// beyond that TTL. This does not alter data I/O.
func (c *Client) MetadataCacheTTL() time.Duration {
	if c == nil || c.metadataCache == nil {
		return 0
	}
	return c.metadataCache.cfg.TTL
}

// RemoteMaxIO reports the immutable per-request payload bound negotiated from
// the remote Files volume. Export adapters may use it as a transport hint when
// the caller did not choose an explicit protocol limit; it is not a write
// permission, a chunk geometry override, or a durability guarantee.
func (c *Client) RemoteMaxIO() int {
	if c == nil {
		return 0
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info.MaxIO
}

func (c *Client) ChunkSize() int         { return int(c.info.Format.ChunkSize) }
func (c *Client) DirectoryPageSize() int { return c.info.DirectoryPageSize }
func (c *Client) HasWriteback() bool     { return c.info.HasWriteback }
func (c *Client) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	r, e := c.cachedMetadataCall(ctx, "getattr", request{Inode: inode})
	return r.Entry, e
}
func (c *Client) Lookup(ctx context.Context, parent uint64, name string) (meta.Entry, error) {
	r, e := c.cachedMetadataCall(ctx, "lookup", request{Parent: parent, Name: name})
	return r.Entry, e
}
func (c *Client) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	r, e := c.call(ctx, "create", request{Parent: parent, Name: name, Kind: kind, Mode: mode, UID: uid, GID: gid})
	return r.Entry, e
}
func (c *Client) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	r, e := c.cachedMetadataCall(ctx, "readdir", request{Parent: parent, Cursor: cursor, Limit: limit})
	return r.Entries, e
}
func (c *Client) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	r, generation, e := c.callGeneration(ctx, "open", request{Inode: inode})
	if e != nil {
		return nil, e
	}
	return &File{client: c, id: r.Handle, inode: r.Entry.Inode, generation: generation}, nil
}
func (c *Client) CreateData(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
	r, generation, e := c.callGeneration(ctx, "create_data", request{Parent: parent, Name: name, Size: size})
	if e != nil {
		return nil, e
	}
	return &File{client: c, id: r.Handle, inode: r.Entry.Inode, generation: generation, entry: r.Entry}, nil
}

// CreateDataWithLease optionally creates a new fixed/raw file and a durable
// exclusive writer lease in one weighted Authority range. Its first direct
// write adopts that exact lease instead of issuing a second Acquire. Older or
// non-eligible servers are detected before any new mutation and transparently
// use the original create_data path. Once this request has been sent, an errno,
// cancellation, malformed response or unknown ACK is never replayed as a
// second create.
func (c *Client) CreateDataWithLease(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
	if !c.HasCreateWithLease() {
		return c.CreateData(ctx, parent, name, size)
	}
	r, generation, err := c.callGeneration(ctx, "create_data_with_lease", request{Parent: parent, Name: name, Size: size, Offset: 0, GrantFormat: directGrantFormat})
	if err != nil {
		return nil, err
	}
	if r.CreateLeaseStatus == createLeaseFallback {
		return c.CreateData(ctx, parent, name, size)
	}
	if r.CreateLeaseStatus != "" || r.Direct == nil || r.Direct.ID == "" || r.Direct.Size != size ||
		r.Direct.Index != 0 || r.Direct.Ref.Hash != "" || r.Handle == "" || r.Entry.Inode == 0 ||
		!time.Now().Before(r.Direct.Expires) {
		return nil, errors.New("invalid create-with-lease response")
	}
	plan := *r.Direct
	return &File{client: c, id: r.Handle, inode: r.Entry.Inode, generation: generation, createPlan: &plan, entry: r.Entry}, nil
}

// CreateDataWithLeaseBatch creates one through eight same-parent fixed/raw
// files and their first-write leases. The capability path uses one ordered
// Authority range; a definite pre-mutation fallback uses the ordinary
// single-file method for every item and retains each item's error. Scalar
// fallback stops immediately on an indeterminate, stale, cancellation or
// transport-unknown result, while explicit item errors such as EEXIST do not
// prevent later items from being attempted. A capability request that has been
// sent is never replayed, including after cancellation, an unknown ACK or a
// malformed response.
func (c *Client) CreateDataWithLeaseBatch(ctx context.Context, parent uint64, items []CreateBatchItem) ([]core.DataFile, error) {
	if err := validateCreateBatchItems(items); err != nil {
		return nil, err
	}
	if !c.HasCreateWithLeaseBatch() {
		return c.createDataWithLeaseBatchFallback(ctx, parent, items)
	}
	r, generation, err := c.createWithLeaseBatchCall(ctx, parent, items)
	if err != nil {
		return nil, err
	}
	if r.CreateBatchStatus == createLeaseFallback {
		if !validCreateBatchFallbackReply(r) {
			return nil, errors.New("invalid create-with-lease batch fallback")
		}
		return c.createDataWithLeaseBatchFallback(ctx, parent, items)
	}
	if !validCreateBatchSuccessReply(r, len(items)) {
		return nil, errors.New("invalid create-with-lease batch response")
	}
	return parseCreateBatchWireReply(c, generation, parent, items, r)
}

// CreateDataWithLeaseBatchMultiParent is the multi-directory form of
// CreateDataWithLeaseBatch. Every item must carry a non-zero Parent; the
// server advertises the capability only when its Files implementation can
// prepare one namespace command across those directories.
func (c *Client) CreateDataWithLeaseBatchMultiParent(ctx context.Context, items []CreateBatchItem) ([]core.DataFile, error) {
	if err := validateCreateBatchItemsForParents(items, true); err != nil {
		return nil, err
	}
	if !c.HasCreateWithLeaseMultiParentBatch() {
		return c.createDataWithLeaseMultiParentBatchFallback(ctx, items)
	}
	r, generation, err := c.createWithLeaseMultiParentBatchCall(ctx, items)
	if err != nil {
		return nil, err
	}
	if r.CreateBatchStatus == createLeaseFallback {
		if !validCreateBatchFallbackReply(r) {
			return nil, errors.New("invalid create-with-lease multi-parent batch fallback")
		}
		return c.createDataWithLeaseMultiParentBatchFallback(ctx, items)
	}
	if !validCreateBatchSuccessReply(r, len(items)) {
		return nil, errors.New("invalid create-with-lease multi-parent batch response")
	}
	return parseCreateBatchWireReply(c, generation, 0, items, r)
}

func (c *Client) createDataWithLeaseMultiParentBatchFallback(ctx context.Context, items []CreateBatchItem) ([]core.DataFile, error) {
	return runCreateBatchFallback(items, func(index int, item CreateBatchItem) (core.DataFile, error) {
		return c.CreateDataWithLease(ctx, item.Parent, item.Name, item.Size)
	})
}

func validCreateBatchFallbackReply(r reply) bool {
	return r.CreateLeaseStatus == "" && r.CreateBatchSequence == 0 && len(r.CreateBatch) == 0 &&
		r.Handle == "" && emptyCreateBatchEntry(r.Entry) && r.Direct == nil && r.Errno == 0 &&
		r.Message == "" && !r.Conflict
}

func validCreateBatchSuccessReply(r reply, itemCount int) bool {
	return r.CreateLeaseStatus == "" && r.CreateBatchStatus == "" && r.CreateBatchSequence != 0 &&
		len(r.CreateBatch) == itemCount && r.Handle == "" && emptyCreateBatchEntry(r.Entry) &&
		r.Direct == nil && r.Errno == 0 && r.Message == "" && !r.Conflict
}

func emptyCreateBatchEntry(e meta.Entry) bool {
	return e.Inode == 0 && e.Parent == 0 && e.Name == "" && e.Kind == 0 && e.Rdev == 0 &&
		e.Nlink == 0 && e.Mode == 0 && e.UID == 0 && e.GID == 0 && e.Size == 0 &&
		e.ModTime.IsZero() && e.AccessTime.IsZero() && e.ChangeTime.IsZero() &&
		len(e.Chunks) == 0 && len(e.Xattrs) == 0 && e.SymlinkTarget == ""
}

func createBatchExpectedSequence(base uint64, index int) (uint64, bool) {
	if base == 0 || index < 0 || base > ^uint64(0)-uint64(index)-1 {
		return 0, false
	}
	return base + uint64(index) + 1, true
}

func parseCreateBatchReply(c *Client, generation, parent uint64, items []CreateBatchItem, r reply) ([]core.DataFile, error) {
	return parseCreateBatchReplyChecked(c, generation, parent, items, r, false)
}

// parseCreateBatchWireReply is the production decoder. The unexported
// parseCreateBatchReply compatibility entry above preserves older unit fixtures
// that predate the explicit Kind check; no wire response reaches it.
func parseCreateBatchWireReply(c *Client, generation, parent uint64, items []CreateBatchItem, r reply) ([]core.DataFile, error) {
	return parseCreateBatchReplyChecked(c, generation, parent, items, r, true)
}

func parseCreateBatchReplyChecked(c *Client, generation, parent uint64, items []CreateBatchItem, r reply, requireFileKind bool) ([]core.DataFile, error) {
	if len(r.CreateBatch) != len(items) {
		return nil, errors.New("invalid create-with-lease batch item count")
	}
	files := make([]core.DataFile, len(items))
	// Validate the complete reply against one observation point. Besides
	// avoiding a clock read for every bounded item, this prevents a large
	// response from being accepted or rejected inconsistently as an expiry
	// boundary passes during validation.
	now := time.Now()
	for index, item := range items {
		result := r.CreateBatch[index]
		plan := result.Direct
		expectedSequence, sequenceOK := createBatchExpectedSequence(r.CreateBatchSequence, index)
		expectedParent := parent
		if item.Parent != 0 {
			expectedParent = item.Parent
		}
		if !sequenceOK || result.Sequence != expectedSequence || result.Handle == "" || result.Entry.Inode == 0 ||
			(requireFileKind && result.Entry.Kind != meta.KindFile) || result.Entry.Parent != expectedParent || result.Entry.Name != item.Name ||
			result.Entry.Size != item.Size || len(result.Entry.Chunks) != 0 || plan.ID == "" || plan.Size != item.Size ||
			plan.LeaseEpoch == 0 || plan.LeaseFence == 0 || plan.Version != directPlanEntryVersion(c, result.Entry) ||
			plan.Index != 0 || plan.Ref.ref() != (chunk.Ref{}) || len(plan.Leaves) != 0 ||
			plan.GrantFormat != directGrantFormat || plan.RenewAfter.IsZero() ||
			!plan.RenewAfter.Before(plan.Expires) || !now.Before(plan.Expires) {
			return nil, errors.New("invalid create-with-lease batch item response")
		}
		// The public batch path bounds K to eight. Scan the already-validated
		// prefix instead of allocating three maps for every response; retaining
		// the prefix scan also preserves the parser's behavior for direct tests
		// that provide a larger item slice.
		for previous := 0; previous < index; previous++ {
			prior := r.CreateBatch[previous]
			if prior.Handle == result.Handle {
				return nil, errors.New("duplicate create-with-lease batch handle")
			}
			if prior.Entry.Inode == result.Entry.Inode {
				return nil, errors.New("duplicate create-with-lease batch inode")
			}
			if prior.Direct.ID == plan.ID {
				return nil, errors.New("duplicate create-with-lease batch lease")
			}
		}
		copyPlan := plan
		files[index] = &File{client: c, id: result.Handle, inode: result.Entry.Inode, generation: generation, createPlan: &copyPlan, entry: result.Entry}
	}
	return files, nil
}

func directPlanEntryVersion(c *Client, entry meta.Entry) string {
	if c != nil && c.HasRawFirst() {
		return core.ExternalLogicalVersion(entry)
	}
	return core.ExternalVersion(entry)
}

func validateCreateBatchItems(items []CreateBatchItem) error {
	return validateCreateBatchItemsForParents(items, false)
}

func validateCreateBatchItemsForParents(items []CreateBatchItem, multiParent bool) error {
	if len(items) < 1 || len(items) > maxCreateBatchItems {
		return syscall.EINVAL
	}
	namesByParent := make(map[uint64]map[string]struct{})
	for _, item := range items {
		if item.Name == "" || item.Size < 0 {
			return syscall.EINVAL
		}
		parent := uint64(0)
		if multiParent {
			if item.Parent == 0 {
				return syscall.EINVAL
			}
			parent = item.Parent
		}
		names := namesByParent[parent]
		if names == nil {
			names = make(map[string]struct{})
			namesByParent[parent] = names
		}
		if _, duplicate := names[item.Name]; duplicate {
			return syscall.EEXIST
		}
		names[item.Name] = struct{}{}
	}
	return nil
}

func (c *Client) createDataWithLeaseBatchFallback(ctx context.Context, parent uint64, items []CreateBatchItem) ([]core.DataFile, error) {
	return runCreateBatchFallback(items, func(index int, item CreateBatchItem) (core.DataFile, error) {
		itemParent := parent
		if item.Parent != 0 {
			itemParent = item.Parent
		}
		return c.CreateDataWithLease(ctx, itemParent, item.Name, item.Size)
	})
}

func runCreateBatchFallback(items []CreateBatchItem, create func(int, CreateBatchItem) (core.DataFile, error)) ([]core.DataFile, error) {
	files := make([]core.DataFile, len(items))
	var errs []error
	for index, item := range items {
		file, err := create(index, item)
		if err == nil {
			files[index] = file
			continue
		}
		errs = append(errs, fmt.Errorf("create batch item %d %q: %w", index, item.Name, err))
		if !createBatchFallbackMayContinue(err) {
			break
		}
	}
	return files, errors.Join(errs...)
}

// createBatchFallbackMayContinue only advances after an explicit namespace
// admission refusal. An indeterminate commit, stale session, cancellation,
// transport-level unknown, or any errno also returned after a durable create
// (EACCES, EAGAIN, EBADF, EINVAL) cannot establish that the failed item did not
// create a name, so it must stop the fallback.
func createBatchFallbackMayContinue(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, clustermeta.ErrIndeterminate) || errors.Is(err, syscall.ESTALE) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var rpcErr *cluster.RPCError
	if errors.As(err, &rpcErr) {
		switch rpcErr.Code {
		case cluster.CodeUnavailable, cluster.CodeDeadlineExceeded, cluster.CodeCanceled:
			return false
		}
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.EEXIST, syscall.ENOENT, syscall.ENOTDIR, syscall.EISDIR,
			syscall.ENOTEMPTY, syscall.ENOSPC, syscall.EROFS, syscall.ENAMETOOLONG,
			syscall.EOPNOTSUPP, syscall.ENODATA, syscall.ERANGE, syscall.ELOOP:
			return true
		}
	}
	return false
}
func (c *Client) SetAttr(ctx context.Context, inode uint64, a core.AttrUpdate) (meta.Entry, error) {
	r, e := c.call(ctx, "setattr", request{Inode: inode, Attr: a})
	return r.Entry, e
}
func (c *Client) Remove(ctx context.Context, inode uint64) error {
	_, e := c.call(ctx, "remove", request{Inode: inode})
	return e
}
func (c *Client) Link(ctx context.Context, inode, parent uint64, name string) (meta.Entry, error) {
	r, e := c.call(ctx, "link", request{Inode: inode, Parent: parent, Name: name})
	return r.Entry, e
}
func (c *Client) Unlink(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind) error {
	if err := kind.Validate(); err != nil {
		return core.Errno(err)
	}
	_, e := c.call(ctx, "unlink", request{Parent: parent, Name: name, UnlinkKind: kind})
	return e
}
func (c *Client) RenameEntry(ctx context.Context, parent uint64, name string, newParent uint64, newName string) error {
	return c.RenameEntryFlags(ctx, parent, name, newParent, newName, 0)
}

func (c *Client) RenameEntryFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags) error {
	_, e := c.call(ctx, "rename_entry", request{Parent: parent, Name: name, NewParent: newParent, NewName: newName, RenameFlags: flags})
	return e
}
func (c *Client) Rename(ctx context.Context, inode, parent uint64, name string) error {
	_, e := c.call(ctx, "rename", request{Inode: inode, Parent: parent, Name: name})
	return e
}
func (c *Client) Sync(ctx context.Context) error { _, e := c.call(ctx, "sync", request{}); return e }
func (c *Client) SyncMetadata(ctx context.Context) error {
	_, e := c.call(ctx, "sync_metadata", request{})
	return e
}
func (c *Client) EnsureBlockGeometry(ctx context.Context, inode uint64, size int64, readOnly bool) error {
	_, e := c.call(ctx, "block.geometry", request{Inode: inode, Size: size, ReadOnly: readOnly})
	return e
}

// File is a server-owned handle. The server orders operations with all other
// handles of the same inode. Handle operations always use the server; the
// optional namespace metadata cache never hides a stale handle generation.
type File struct {
	client     *Client
	id         string
	inode      uint64
	mu         sync.RWMutex
	closed     bool
	writeMu    sync.Mutex
	generation uint64
	// entry is the original create response used by the optional whole-file
	// API to return the already committed inode metadata without another read.
	entry meta.Entry
	// createPlan is the exact first-window lease returned by create. The
	// server still owns adoption; this copy is protocol evidence and is never
	// treated as a local lock or a replacement for fresh lease admission.
	createPlan *directPlan
}

func (f *File) Inode() uint64 { return f.inode }

// HasFirstWriteLease reports whether the server returned the optional durable
// create/first-write lease for this handle. A server-side fallback before
// proposal, an old peer and a scalar create all report false. The value is
// session evidence only and never substitutes for fresh lease admission on a
// write.
func (f *File) HasFirstWriteLease() bool { return f != nil && f.createPlan != nil }

// Entry returns the metadata observed when this handle was created or opened.
// It is not a freshness proof; callers requiring current metadata must Stat.
func (f *File) Entry() meta.Entry {
	if f == nil {
		return meta.Entry{}
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.entry
}

func (f *File) call(ctx context.Context, method string, q request) (reply, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return reply{}, syscall.EBADF
	}
	q.Handle = f.id
	return f.client.handleCall(ctx, f.generation, method, q)
}
func (f *File) Stat(ctx context.Context) (meta.Entry, error) {
	r, e := f.call(ctx, "file.stat", request{})
	return r.Entry, e
}
func (f *File) SetAttr(ctx context.Context, a core.AttrUpdate) (meta.Entry, error) {
	r, e := f.call(ctx, "file.setattr", request{Attr: a})
	return r.Entry, e
}
func (f *File) Truncate(ctx context.Context, size int64) error {
	_, e := f.call(ctx, "file.truncate", request{Size: size})
	return e
}
func (f *File) Discard(ctx context.Context, off, size int64) error {
	_, e := f.call(ctx, "file.discard", request{Offset: off, Size: size})
	return e
}
func (f *File) Sync(ctx context.Context, backend bool) error {
	_, e := f.call(ctx, "file.sync", request{Backend: backend})
	return e
}
func (f *File) Flush(ctx context.Context) syscall.Errno {
	_, e := f.call(ctx, "file.flush", request{})
	return core.Errno(e)
}
func (f *File) Fsync(ctx context.Context) syscall.Errno {
	_, e := f.call(ctx, "file.fsync", request{})
	return core.Errno(e)
}
func (f *File) close(ctx context.Context, method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	_, e := f.client.handleCall(ctx, f.generation, method, request{Handle: f.id})
	if e == nil {
		f.closed = true
	}
	return e
}
func (f *File) Close(ctx context.Context) error      { return f.close(ctx, "file.close") }
func (f *File) CloseLocal(ctx context.Context) error { return f.close(ctx, "file.close_local") }
func (f *File) Release(ctx context.Context) syscall.Errno {
	return core.Errno(f.close(ctx, "file.release"))
}
func (f *File) Read(ctx context.Context, p []byte, off int64) (core.ReadResult, syscall.Errno) {
	n, e := f.ReadAt(ctx, p, off)
	if errors.Is(e, io.EOF) {
		e = nil
	}
	return core.BytesReadResult(p[:n]), core.Errno(e)
}

func (f *File) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if f.client.info.Direct {
		return f.directReadAt(ctx, p, off)
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	total := 0
	for len(p) > 0 {
		size := min(len(p), f.client.info.MaxIO)
		r, e := f.call(ctx, "read.plan", request{Offset: off, Size: int64(size)})
		if e != nil {
			return total, e
		}
		if r.Plan == nil {
			return total, errors.New("missing read plan")
		}
		data, e := f.client.transfer(ctx, *r.Plan, nil)
		if e != nil {
			return total, e
		}
		copy(p, data)
		n := len(data)
		total += n
		off += int64(n)
		p = p[n:]
		if n < size {
			return total, io.EOF
		}
	}
	return total, nil
}
func (f *File) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	done := f.client.metadataCache.beginMutation()
	defer done()
	if f.client.info.Direct {
		return f.directWriteAt(ctx, p, off)
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if f.client.HasFastLocalWrite() {
		return f.fastWriteAt(ctx, p, off)
	}
	total := 0
	for len(p) > 0 {
		size := min(len(p), f.client.info.MaxIO)
		body := p[:size]
		r, e := f.call(ctx, "write.plan", request{Offset: off, Size: int64(size), Hash: chunk.Hash(body)})
		if e != nil {
			return total, e
		}
		if r.Plan == nil {
			return total, errors.New("missing write plan")
		}
		data, e := f.client.transfer(ctx, *r.Plan, body)
		if e != nil {
			return total, e
		}
		var ack reply
		if e = json.Unmarshal(data, &ack); e != nil {
			return total, e
		}
		if e = ack.err(); e != nil {
			return total, e
		}
		if ack.N != size {
			return total, io.ErrShortWrite
		}
		total += size
		off += int64(size)
		p = p[size:]
	}
	return total, nil
}

func (f *File) fastWriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	f.client.connectionMu.RLock()
	if f.generation != f.client.generation || f.client.session == "" {
		f.client.connectionMu.RUnlock()
		return 0, syscall.ESTALE
	}
	session := f.client.session
	f.client.connectionMu.RUnlock()
	total := 0
	for len(p) > 0 {
		size := min(len(p), f.client.info.MaxIO)
		n, err := f.client.fastWrite(ctx, f.generation, f.id, session, p[:size], off)
		if err != nil {
			return total, err
		}
		if n != size {
			return total + n, io.ErrShortWrite
		}
		total += n
		off += int64(n)
		p = p[n:]
	}
	return total, nil
}

func (c *Client) fastWrite(ctx context.Context, generation uint64, handle, session string, body []byte, off int64) (int, error) {
	c.connectionMu.RLock()
	if generation != c.generation || !c.info.FastLocalWrite || c.info.NodeID == "" {
		c.connectionMu.RUnlock()
		return 0, syscall.ESTALE
	}
	nodeID := c.info.NodeID
	c.connectionMu.RUnlock()
	requestID, err := cluster.NewSecret()
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/v1/files/write", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	scope := cluster.IdentityWriteScope{TargetNodeID: nodeID, Operation: fastLocalWriteOperation, Session: session, Handle: handle, Offset: off, Object: cluster.ObjectScope{ID: handle, Size: int64(len(body)), Hash: chunk.Hash(body)}, RequestID: requestID}
	if err := cluster.SignIdentityRequest(req, c.config.AccessKeyID, c.config.SecretAccessKey, scope); err != nil {
		return 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusGone {
			return 0, errors.Join(syscall.ESTALE, errors.New("fast file write HTTP 410"))
		}
		return 0, fmt.Errorf("fast file write HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if err != nil {
		return 0, err
	}
	if len(data) == 16<<10 {
		return 0, errors.New("oversized fast write response")
	}
	payload := []byte(handle + "\n" + requestID + "\n" + string(data))
	if err := cluster.VerifyReceipt(c.config.SecretAccessKey, payload, resp.Header.Get("X-Compactfs-Ack")); err != nil {
		return 0, err
	}
	var ack reply
	if err := json.Unmarshal(data, &ack); err != nil {
		return 0, err
	}
	if err := ack.err(); err != nil {
		return 0, err
	}
	if ack.N != len(body) {
		return 0, io.ErrShortWrite
	}
	return ack.N, nil
}
func (c *Client) transfer(ctx context.Context, p plan, body []byte) ([]byte, error) {
	method := http.MethodGet
	var reader io.Reader
	if p.Operation == "file.write" {
		method = http.MethodPut
		reader = bytes.NewReader(body)
	} else if p.Operation != "file.read" {
		return nil, errors.New("unknown transfer operation")
	}
	req, e := http.NewRequestWithContext(ctx, method, c.base+"/v1/files/"+url.PathEscape(p.ID), reader)
	if e != nil {
		return nil, e
	}
	id, e := cluster.NewSecret()
	if e != nil {
		return nil, e
	}
	if e = cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: id}); e != nil {
		return nil, e
	}
	resp, e := c.http.Do(req)
	if e != nil {
		return nil, e
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusGone {
			// A revoked plan is a stale write: the server refused to publish
			// it, so the caller must not treat the body as committed and must
			// revalidate ownership instead of blindly retrying.
			return nil, errors.Join(syscall.ESTALE, errors.New("file transfer HTTP 410"))
		}
		return nil, fmt.Errorf("file transfer HTTP %d", resp.StatusCode)
	}
	limit := int64(16 << 10)
	if method == http.MethodGet {
		limit = p.Object.Size
		if resp.ContentLength != limit || resp.Header.Get("X-Compactfs-Hash") != p.Object.Hash {
			return nil, errors.New("read response descriptor mismatch")
		}
	}
	var data []byte
	if method == http.MethodGet {
		data, e = readExact(resp.Body, limit)
	} else {
		data, e = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	}
	if e != nil {
		return nil, e
	}
	if int64(len(data)) > limit {
		return nil, errors.New("oversized transfer response")
	}
	if method == http.MethodPut {
		payload := []byte(p.ID + "\n" + id + "\n" + string(data))
		if err := cluster.VerifyReceipt(p.Credentials.SecretAccessKey, payload, resp.Header.Get("X-Compactfs-Ack")); err != nil {
			return nil, err
		}
	}
	if method == http.MethodGet && (int64(len(data)) != p.Object.Size || chunk.Hash(data) != p.Object.Hash) {
		return nil, errors.New("read integrity check failed")
	}
	return data, nil
}

var _ core.Access = (*Client)(nil)
var _ core.DataFile = (*File)(nil)

// readExact allocates the authenticated length once, rejects truncation and
// trailing bytes, and leaves checksum validation to the caller. Growing
// io.ReadAll buffers previously copied multi-MiB bodies several times.
func readExact(r io.Reader, size int64) ([]byte, error) {
	if size < 0 || size > 64<<20 {
		return nil, errors.New("invalid transfer size")
	}
	data := make([]byte, int(size))
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	var extra [1]byte
	if n, err := io.ReadFull(r, extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		return nil, errors.New("transfer length mismatch")
	}
	return data, nil
}

func (c *Client) Symlink(ctx context.Context, parent uint64, name, target string, uid, gid uint32) (meta.Entry, error) {
	r, err := c.call(ctx, "symlink", request{Parent: parent, Name: name, Target: []byte(target), UID: uid, GID: gid})
	return r.Entry, err
}

func (c *Client) Readlink(ctx context.Context, inode uint64) (string, error) {
	r, err := c.call(ctx, "readlink", request{Inode: inode})
	return string(r.Target), err
}
