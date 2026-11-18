package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func (c *Client) dataClient(grant dataGrant) (*clusterdata.Client, error) {
	return clusterdata.NewClient(clusterdata.ClientConfig{HTTPClient: c.http, MaxObjectBytes: int64(c.ChunkSize()), MaxConcurrent: 3, Authorize: func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
		id, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, grant.Credentials, cluster.RequestScope{TargetNodeID: t.NodeID, Operation: string(op), Object: clusterdata.TransferObject(t), RequestID: id})
	}, VerifyResponse: func(r *http.Response, op clusterdata.Operation, t clusterdata.Transfer) error {
		return clusterdata.VerifyResponse(grant.Credentials.SecretAccessKey, r, op, t)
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
	leaves, err := chunk.LeafRefs(ref)
	if err != nil {
		return nil, err
	}
	if ref.RawSize < 1 || ref.RawSize > int64(c.ChunkSize()) {
		return nil, errors.New("invalid raw window size")
	}
	raw := make([]byte, 0, int(ref.RawSize))
	for _, leaf := range leaves {
		var data []byte
		var last error
		for _, g := range p.Leaves[leaf.Hash] {
			client, e := c.dataClient(g)
			if e != nil {
				return nil, e
			}
			encoded, e := client.Get(ctx, c.grantNode(g), g.Transfer)
			client.Close()
			if e != nil {
				last = e
				continue
			}
			data, e = chunk.DecodeVerified(ctx, leaf, encoded)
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
			// DecodeVerified already checked this complete window. Transfer its
			// owned bytes directly instead of copying and hashing them again.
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
func (f *File) directReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	total := 0
	cs := int64(f.client.ChunkSize())
	for len(p) > 0 {
		n := min(len(p), f.client.info.MaxIO, int(cs-off%cs))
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
func (f *File) directWriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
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
func (f *File) writeWindow(ctx context.Context, body []byte, off int64) (err error) {
	var r reply
	// Only a confirmed busy reply is retried. An RPC/network error may have
	// allocated a lease and must never replay a mutation speculatively.
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	for {
		r, err = f.call(ctx, "direct.begin", request{Offset: off, Size: int64(len(body)), GrantFormat: directGrantFormat})
		if !errors.Is(err, syscall.EAGAIN) {
			break
		}
		tick := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			tick.Stop()
			return ctx.Err()
		case <-deadline.C:
			tick.Stop()
			return syscall.EAGAIN
		case <-tick.C:
		}
	}
	if err != nil {
		return err
	}
	if r.Direct == nil {
		return errors.New("missing direct write lease")
	}
	dp := *r.Direct
	defer func() {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = f.call(cleanup, "direct.abort", request{Lease: dp.ID})
		}
	}()
	cs := int64(f.client.ChunkSize())
	size := min(cs, max(dp.Size, off+int64(len(body)))-int64(dp.Index)*cs)
	if size < 0 || size > cs {
		return errors.New("invalid write range")
	}
	next := make([]byte, int(size))
	// A complete overwrite has no dependency on the old representation. The
	// lease still binds the current inode version, but no old Data GET is needed.
	if off%cs != 0 || int64(len(body)) < dp.Ref.ref().RawSize {
		raw, readErr := f.client.readWindow(ctx, dp)
		if readErr != nil {
			return readErr
		}
		copy(next, raw)
	}
	copy(next[int(off%cs):], body)
	options := chunk.ChunkingOptions{Mode: f.client.info.Format.Chunking, MinSize: int(f.client.info.Format.ChunkMin), AvgSize: int(f.client.info.Format.ChunkAvg), MaxSize: int(f.client.info.Format.ChunkMax)}
	options, err = options.Normalize(int(cs))
	if err != nil {
		return err
	}
	spans := []chunk.Span{{Start: 0, End: len(next)}}
	if options.Mode == chunk.FastCDC {
		spans, err = options.ContentSpans(next)
		if err != nil {
			return err
		}
	}
	probes := make([]contentProbe, len(spans))
	for i, span := range spans {
		probes[i] = contentProbe{Hash: chunk.Hash(next[span.Start:span.End]), RawSize: int64(span.End - span.Start)}
	}
	existing := make([]directObject, 0, len(probes))
	for start := 0; start < len(probes); start += readGrantObjects {
		page := probes[start:min(start+readGrantObjects, len(probes))]
		r, err := f.call(ctx, "direct.lookup", request{Lease: dp.ID, Contents: page})
		if err != nil {
			return err
		}
		if len(r.Objects) != len(page) {
			return errors.New("invalid deduplication results")
		}
		existing = append(existing, r.Objects...)
	}
	canonical := make([]chunk.Ref, 0, len(spans))
	for i, span := range spans {
		ref, err := f.writeLeaf(ctx, dp.ID, next[span.Start:span.End], probes[i].Hash, existing[i])
		if err != nil {
			return err
		}
		canonical = append(canonical, ref)
	}
	ref, err := chunk.ManifestReference(chunk.Hash(next), size, canonical)
	if err != nil {
		return err
	}
	_, err = f.call(ctx, "direct.commit", request{Lease: dp.ID, Reference: toWire(ref)})
	return err
}

// writeLeaf checks the shared content directory before doing compression. Raw
// and encoded buffers belong to this call until every replica PUT has exited.
func (f *File) writeLeaf(ctx context.Context, lease string, raw []byte, hash string, existing directObject) (chunk.Ref, error) {
	if existing.Existing {
		return checkedCanonical(existing.Ref.ref(), hash, int64(len(raw)))
	}
	var err error
	encoded := raw
	leaf := chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw"}
	if f.client.encoder.Name() != "raw" {
		memory := backend.NewMemory()
		store := &chunk.Store{Backend: memory, Codec: f.client.encoder}
		leaf, err = store.Put(ctx, raw)
		if err != nil {
			return chunk.Ref{}, err
		}
		key, _ := chunk.Key(leaf.Hash)
		reader, err := memory.Get(ctx, key)
		if err != nil {
			return chunk.Ref{}, err
		}
		encoded, err = io.ReadAll(reader)
		err = errors.Join(err, reader.Close())
		if err != nil {
			return chunk.Ref{}, err
		}
	}
	d, err := clusterdata.NewScopedDescriptor(f.client.info.NamespaceID, leaf.Hash, leaf.RawSize, leaf.Codec, encoded)
	if err != nil {
		return chunk.Ref{}, err
	}
	pr, err := f.call(ctx, "direct.prepare", request{Lease: lease, Descriptor: &d, Reference: toWire(leaf)})
	if err != nil {
		return chunk.Ref{}, err
	}
	if pr.Object == nil {
		return chunk.Ref{}, errors.New("missing object upload plan")
	}
	obj := *pr.Object
	if !obj.Existing {
		receipts := make([]clusterdata.Receipt, len(obj.Grants))
		var wg sync.WaitGroup
		errs := make(chan error, len(obj.Grants))
		for i, g := range obj.Grants {
			wg.Add(1)
			go func(i int, g dataGrant) {
				defer wg.Done()
				client, e := f.client.dataClient(g)
				if e != nil {
					errs <- e
					return
				}
				defer client.Close()
				node, e := f.client.writeNode(ctx, client, g)
				if e != nil {
					errs <- e
					return
				}
				receipt, e := client.Put(ctx, node, g.Transfer, bytes.NewReader(encoded))
				if e != nil {
					f.client.forgetWriteRoute(g)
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
				return chunk.Ref{}, e
			}
		}
		ack, err := f.call(ctx, "direct.publish", request{Lease: lease, ObjectID: obj.ID, Receipts: receipts})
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
