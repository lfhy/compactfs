package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// replayableQuery excludes every mutation, allocated handle, transfer plan and
// lease operation. A transport failure never proves a mutation did not commit.
func replayableQuery(method string) bool {
	switch method {
	case "volume", "getattr", "lookup", "readlink", "getxattr", "listxattr", "readdir", "entry_version", "heartbeat", "compute.members", "metadata.changes":
		return true
	}
	return false
}

func (c *Client) connectionGeneration() uint64 {
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.generation
}

func (c *Client) handleCall(ctx context.Context, generation uint64, method string, q request) (reply, error) {
	if mutation(method) {
		done := c.metadataCache.beginMutation()
		defer done()
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	if generation != c.generation {
		return reply{}, syscall.ESTALE
	}
	q.Session = c.session
	r, err := call(ctx, c.rpc, method, q)
	if err != nil {
		c.metadataCache.controlError(err)
		select {
		case <-c.rpc.Done():
			return r, errors.Join(syscall.ESTALE, err)
		default:
		}
	}
	return r, err
}

// controlCall is also used by the compute scheduler, whose request/reply types
// differ from filesystem messages. Only member discovery may be replayed.
func (c *Client) controlCall(ctx context.Context, method string, args, result any) error {
	c.connectionMu.RLock()
	rpc := c.rpc
	c.connectionMu.RUnlock()
	err := rpc.Call(ctx, method, args, result)
	if err == nil || method != "compute.members" || ctx.Err() != nil || c.ctx.Err() != nil {
		return err
	}
	select {
	case <-rpc.Done():
	default:
		return err
	}
	if reconnectErr := c.reconnect(ctx, rpc); reconnectErr != nil {
		return errors.Join(err, reconnectErr)
	}
	c.connectionMu.RLock()
	rpc = c.rpc
	c.connectionMu.RUnlock()
	return rpc.Call(ctx, method, args, result)
}

func (c *Client) callGeneration(ctx context.Context, method string, q request) (reply, uint64, error) {
	if mutation(method) {
		done := c.metadataCache.beginMutation()
		defer done()
	}
	c.connectionMu.RLock()
	rpc, session, generation := c.rpc, c.session, c.generation
	c.connectionMu.RUnlock()
	q.Session = session
	r, err := call(ctx, rpc, method, q)
	c.metadataCache.controlError(err)
	if err == nil || !replayableQuery(method) || q.Handle != "" || ctx.Err() != nil || c.ctx.Err() != nil {
		return r, generation, err
	}
	var rpcError *cluster.RPCError
	select {
	case <-rpc.Done():
	default:
		if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodeUnavailable {
			return r, generation, err
		}
	}
	if reconnectErr := c.reconnect(ctx, rpc); reconnectErr != nil {
		return reply{}, generation, errors.Join(err, reconnectErr)
	}
	c.connectionMu.RLock()
	rpc, q.Session, generation = c.rpc, c.session, c.generation
	c.connectionMu.RUnlock()
	r, err = call(ctx, rpc, method, q)
	c.metadataCache.controlError(err)
	return r, generation, err
}

// createWithLeaseBatchCall is the strict, non-replay client path for the
// optional batch mutation. It deliberately bypasses generic reply decoding so
// unknown fields and trailing JSON fail closed. It never reconnects or retries:
// a transport failure after send cannot prove whether the ordered range ran.
func (c *Client) createWithLeaseBatchCall(ctx context.Context, parent uint64, items []CreateBatchItem) (reply, uint64, error) {
	return c.createWithLeaseBatchCallMode(ctx, parent, items, false)
}

func (c *Client) createWithLeaseMultiParentBatchCall(ctx context.Context, items []CreateBatchItem) (reply, uint64, error) {
	return c.createWithLeaseBatchCallMode(ctx, 0, items, true)
}

func (c *Client) createWithLeaseBatchCallMode(ctx context.Context, parent uint64, items []CreateBatchItem, multiParent bool) (reply, uint64, error) {
	done := c.metadataCache.beginMutation()
	defer done()
	c.connectionMu.RLock()
	rpc, session, generation := c.rpc, c.session, c.generation
	c.connectionMu.RUnlock()
	wire := createWithLeaseBatchRequest{
		Session:     session,
		Parent:      parent,
		Items:       items,
		GrantFormat: directGrantFormat,
	}
	method := "create_data_with_lease_batch"
	if multiParent {
		method = "create_data_with_lease_multi_parent_batch"
	}
	var raw json.RawMessage
	err := callResult(ctx, rpc, method, wire, &raw)
	if err == nil {
		var r reply
		r, err = decodeCreateWithLeaseBatchReply(raw)
		if err != nil {
			err = fmt.Errorf("%s: %w", method, err)
		} else {
			err = r.err()
			c.metadataCache.controlError(err)
			return r, generation, err
		}
	}
	c.metadataCache.controlError(err)
	return reply{}, generation, err
}

// directBeginPrepareBatchCall is a strict, non-replay transport fusion. A
// response may contain independently prepared plans, so a lost or malformed
// response never retries or falls back to another begin request.
func (c *Client) directBeginPrepareBatchCall(ctx context.Context, items []directBeginPrepareBatchItem, expectedGeneration uint64) (directBeginPrepareBatchReply, error) {
	done := c.metadataCache.beginMutation()
	defer done()
	c.connectionMu.RLock()
	if c.generation != expectedGeneration || c.rpc == nil || c.session == "" {
		c.connectionMu.RUnlock()
		return directBeginPrepareBatchReply{}, syscall.ESTALE
	}
	rpc, session := c.rpc, c.session
	wire := directBeginPrepareBatchRequest{Session: session, Items: items}
	var raw json.RawMessage
	err := callResult(ctx, rpc, "direct.begin_prepare_batch", wire, &raw)
	c.connectionMu.RUnlock()
	if err == nil {
		var reply directBeginPrepareBatchReply
		reply, err = decodeDirectBeginPrepareBatchReply(raw)
		if err == nil && len(reply.Items) != len(items) {
			err = errors.New("direct begin/prepare batch reply has an unexpected item count")
		}
		if err == nil {
			c.metadataCache.controlError(nil)
			return reply, nil
		}
		err = fmt.Errorf("direct.begin_prepare_batch: %w", err)
	}
	c.metadataCache.controlError(err)
	return directBeginPrepareBatchReply{}, err
}

func (c *Client) reconnect(ctx context.Context, previous *cluster.RPCClient) error {
	c.metadataCache.offline()
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	if err := c.ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer func() { stop(); cancel() }()
	c.connectionMu.RLock()
	current := c.rpc
	baseline := c.info
	previousSession := c.session
	c.connectionMu.RUnlock()
	if current != previous {
		return nil
	}
	u, err := url.Parse(c.base)
	if err != nil {
		return err
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/control"
	cfg := c.config
	rpc, err := cluster.DialRPC(ctx, u.String(), cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, HTTPClient: c.http, MaxMessageBytes: controlMessageBytes})
	if err != nil {
		return err
	}
	session, err := cluster.NewSecret()
	if err != nil {
		_ = rpc.Close()
		return err
	}
	r, err := call(ctx, rpc, "volume", request{Session: session})
	if err != nil || r.Volume == nil || r.Volume.Version != baseline.Version || r.Volume.MaxIO != baseline.MaxIO || r.Volume.MaxIO < 1 || r.Volume.MaxIO > 64<<20 || r.Volume.NamespaceID != baseline.NamespaceID || r.Volume.VolumeID != baseline.VolumeID || r.Volume.Format != baseline.Format || r.Volume.Encoder != baseline.Encoder || r.Volume.Direct != baseline.Direct || r.Volume.FastLocalWrite != baseline.FastLocalWrite || r.Volume.DirectReadBatch != baseline.DirectReadBatch || r.Volume.PublishCommit != baseline.PublishCommit || r.Volume.RawFirst != baseline.RawFirst || r.Volume.PublishBatch != baseline.PublishBatch || r.Volume.BeginPrepare != baseline.BeginPrepare || r.Volume.BeginPrepareFullWindow != baseline.BeginPrepareFullWindow || r.Volume.BeginPrepareBatch != baseline.BeginPrepareBatch || r.Volume.CreateWithLease != baseline.CreateWithLease || r.Volume.CreateWithLeaseBatch != baseline.CreateWithLeaseBatch || r.Volume.CreatePrepare != baseline.CreatePrepare || r.Volume.WholeFileClose != baseline.WholeFileClose || r.Volume.AtomicAppend != baseline.AtomicAppend || r.Volume.WriterRenew != baseline.WriterRenew || r.Volume.WriterRenewObjects != baseline.WriterRenewObjects || r.Volume.EntryVersioning != baseline.EntryVersioning || r.Volume.EntryPathVersioning != baseline.EntryPathVersioning || r.Volume.HomeEpoch != baseline.HomeEpoch || r.Volume.MinSeq < baseline.MinSeq || (c.metadataCache != nil && !r.Volume.MetadataChanges) {
		_ = rpc.Close()
		return errors.Join(syscall.ESTALE, err)
	}
	if r.Volume.WholeFileCloseBatch != baseline.WholeFileCloseBatch {
		_ = rpc.Close()
		return errors.Join(syscall.ESTALE, errors.New("whole-file close batch capability changed across reconnect"))
	}
	if r.Volume.CreateWithLeaseMultiParentBatch != baseline.CreateWithLeaseMultiParentBatch {
		_ = rpc.Close()
		return errors.Join(syscall.ESTALE, errors.New("create-with-lease multi-parent batch capability changed across reconnect"))
	}
	if err := validateHomeWriter(r.Volume, c.config.Consistency); err != nil {
		_ = rpc.Close()
		return err
	}
	// The old session is already fenced by the new generation, but its handles
	// and unpublished direct plans still occupy server-side reservations.
	// Closing it through the recertified transport makes the handover
	// immediate instead of waiting for SessionTTL. The close is idempotent and
	// never turns a successful reconnect into a failure: a lost reply leaves
	// the same bounded TTL fallback as a crashed writer.
	if previousSession != "" {
		closeCtx, stopClose := context.WithTimeout(ctx, 5*time.Second)
		_, _ = call(closeCtx, rpc, "session.close", request{Session: previousSession})
		stopClose()
	}
	c.connectionMu.Lock()
	c.rpc, c.session = rpc, session
	c.info.MinSeq, c.info.Consistency = r.Volume.MinSeq, r.Volume.Consistency
	c.info.PublishCommit = r.Volume.PublishCommit
	c.info.FastLocalWrite = r.Volume.FastLocalWrite
	c.info.DirectReadBatch = r.Volume.DirectReadBatch
	c.info.RawFirst = r.Volume.RawFirst
	c.info.PublishBatch = r.Volume.PublishBatch
	c.info.BeginPrepare = r.Volume.BeginPrepare
	c.info.BeginPrepareFullWindow = r.Volume.BeginPrepareFullWindow
	c.info.BeginPrepareBatch = r.Volume.BeginPrepareBatch
	c.info.CreateWithLease = r.Volume.CreateWithLease
	c.info.CreateWithLeaseBatch = r.Volume.CreateWithLeaseBatch
	c.info.CreateWithLeaseMultiParentBatch = r.Volume.CreateWithLeaseMultiParentBatch
	c.info.WholeFileClose = r.Volume.WholeFileClose
	c.info.WholeFileCloseBatch = r.Volume.WholeFileCloseBatch
	c.info.AtomicAppend = r.Volume.AtomicAppend
	c.info.WriterRenew = r.Volume.WriterRenew
	c.info.WriterRenewObjects = r.Volume.WriterRenewObjects
	c.info.EntryVersioning = r.Volume.EntryVersioning
	c.info.EntryPathVersioning = r.Volume.EntryPathVersioning
	c.generation++
	c.connectionMu.Unlock()
	_ = previous.Close()
	return nil
}
