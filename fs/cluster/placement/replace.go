package placement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

// ReplaceRepresentation publishes a second immutable representation for one
// content hash and atomically changes the placement index from expected to the
// new representation. The old Data object is deliberately retained: namespace
// references which still carry its DataVolumeID remain readable until their
// own CAS replacement succeeds and normal GC proves that the old object is no
// longer rooted.
//
// The operation has the same RF3 receipt, Authority admission and native Sync
// boundary as Prepare/Publish. expected is a placement CAS, not a hint; a
// concurrent writer or another compactor returns ErrPlacementChanged without
// changing the index.
func (s *Store) ReplaceRepresentation(ctx context.Context, key string, expected Record, descriptor clusterdata.Descriptor, encoded io.Reader) (Record, error) {
	if err := s.beginOperation(ctx); err != nil {
		return Record{}, err
	}
	defer s.endOperation()
	key, err := cleanKey(key)
	if err != nil {
		return Record{}, err
	}
	if expected.Descriptor.NamespaceID != s.namespaceID || expected.Descriptor.RawHash == "" ||
		descriptor.NamespaceID != s.namespaceID || descriptor.RawHash != expected.Descriptor.RawHash ||
		descriptor.RawSize != expected.Descriptor.RawSize || descriptor.Codec == "" ||
		descriptor.Codec == chunk.CDCCodec || descriptor.Codec == chunk.StagedCodec {
		return Record{}, clusterdata.ErrIntegrity
	}
	if descriptor.Validate(s.cfg.MaxObjectBytes) != nil {
		return Record{}, clusterdata.ErrIntegrity
	}
	if descriptor.EncodedSize < 1 || descriptor.EncodedSize > s.cfg.MaxObjectBytes {
		return Record{}, clusterdata.ErrIntegrity
	}
	payload := make([]byte, int(descriptor.EncodedSize))
	if _, err := io.ReadFull(contextReader{ctx: ctx, r: encoded}, payload); err != nil {
		return Record{}, err
	}
	var extra [1]byte
	if n, readErr := io.ReadFull(contextReader{ctx: ctx, r: encoded}, extra[:]); n != 0 || !errors.Is(readErr, io.EOF) {
		return Record{}, errors.New("replacement representation size mismatch")
	}
	if chunk.Hash(payload) != descriptor.EncodedHash {
		return Record{}, clusterdata.ErrIntegrity
	}
	physical, err := s.scopedKey(key)
	if err != nil {
		return Record{}, err
	}
	unlock, err := s.keyLock(ctx, physical)
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	current, err := s.record(ctx, key)
	if err != nil {
		return Record{}, err
	}
	if fingerprint(current) != fingerprint(expected) {
		return Record{}, ErrPlacementChanged
	}
	prepared, err := s.prepareObject(ctx, key, descriptor, true, false)
	if err != nil {
		return Record{}, err
	}
	if prepared.Existing {
		// An identical descriptor is already canonical. The expected check above
		// still proves that this is the representation the caller observed.
		return prepared.Record, nil
	}
	// When the replacement volume keeps the raw object's RF3 group, each Data
	// member already owns the immutable source bytes. Let those members encode
	// locally so the compressed payload does not cross the Meta->Data network a
	// second time. This is an optional capability: old nodes, a moved volume or
	// a codec mismatch return ErrNotSupported and retain the exact PUT path.
	if sameReplicas(expected.Replicas, prepared.Record.Replicas) {
		if err := s.transformPrepared(ctx, prepared); err == nil {
			result, err := s.record(ctx, key)
			if err != nil {
				return Record{}, err
			}
			if result.Descriptor != descriptor {
				return Record{}, errors.New("replacement transform returned an unexpected descriptor")
			}
			return result, nil
		} else if !transformFallback(err) {
			_ = s.abort(context.Background(), prepared)
			return Record{}, err
		}
	}
	if err := s.uploadPrepared(ctx, prepared, payload); err != nil {
		return Record{}, err
	}
	result, err := s.record(ctx, key)
	if err != nil {
		return Record{}, err
	}
	if result.Descriptor != descriptor {
		return Record{}, errors.New("replacement publication returned an unexpected descriptor")
	}
	return result, nil
}

func transformFallback(err error) bool {
	return errors.Is(err, backend.ErrNotSupported) || errors.Is(err, backend.ErrNotFound) || errors.Is(err, clusterdata.ErrIntegrity) || errors.Is(err, clusterdata.ErrConflict)
}

func (s *Store) transformPrepared(ctx context.Context, p Prepared) error {
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	members := s.cfg.Nodes()
	targets := make([]Member, len(p.Record.Replicas))
	for i, replica := range p.Record.Replicas {
		member, ok := findMember(members, replica)
		if !ok {
			return ErrUnavailable
		}
		targets[i] = member
	}
	var wg sync.WaitGroup
	var firstFailure error
	var failOnce sync.Once
	failures := make(chan error, Replicas)
	receipts := make([]clusterdata.Receipt, Replicas)
	for i, member := range targets {
		wg.Add(1)
		go func(i int, m Member) {
			defer wg.Done()
			tr := clusterdata.Transfer{Descriptor: p.Record.Descriptor, NodeID: m.NodeID, StorageIncarnation: m.StorageIncarnation, UploadID: p.UploadID, AttemptID: p.AttemptID}
			receipt, err := s.transformReplica(uploadCtx, m, tr)
			if err != nil {
				failure := fmt.Errorf("replica %s: %w", m.NodeID, err)
				failOnce.Do(func() { firstFailure = failure; cancel() })
				failures <- failure
				return
			}
			receipts[i] = receipt
		}(i, member)
	}
	wg.Wait()
	close(failures)
	if err := ctx.Err(); err != nil {
		return err
	}
	var all []error
	for err := range failures {
		if err != firstFailure && errors.Is(err, context.Canceled) {
			continue
		}
		all = append(all, err)
	}
	if len(all) > 0 {
		return errors.Join(all...)
	}
	_, err := s.publishPrepared(ctx, p, receipts, true)
	return err
}

func (s *Store) transformReplica(ctx context.Context, member Member, tr clusterdata.Transfer) (clusterdata.Receipt, error) {
	node := clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}
	for attempt := 0; ; attempt++ {
		receipt, err := s.cfg.Client.Transform(ctx, node, tr)
		if err == nil || !clusterdata.IsCapacityBusy(err) || attempt+1 >= replicaBusyAttempts {
			return receipt, err
		}
		delay := replicaBusyBase
		for i := 0; i < attempt && delay < replicaBusyMax; i++ {
			delay *= 2
		}
		if delay > replicaBusyMax {
			delay = replicaBusyMax
		}
		half := delay / 2
		delay = half + time.Duration(mathrand.Int64N(int64(half)+1))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return receipt, ctx.Err()
		case <-timer.C:
		}
	}
}

// ReplaceRawWithCodec is a small convenience for workers which already have
// the encoded bytes and only need to construct the authenticated descriptor.
// It intentionally does not encode or choose a codec; the caller owns that
// policy and must pass the exact bytes it intends to replicate.
func (s *Store) ReplaceRawWithCodec(ctx context.Context, key string, expected Record, codecName string, encoded []byte) (Record, error) {
	descriptor, err := clusterdata.NewScopedDescriptor(s.namespaceID, expected.Descriptor.RawHash, expected.Descriptor.RawSize, codecName, encoded)
	if err != nil {
		return Record{}, err
	}
	return s.ReplaceRepresentation(ctx, key, expected, descriptor, bytes.NewReader(encoded))
}
