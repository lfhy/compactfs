package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	bolt "go.etcd.io/bbolt"
)

var errNamespaceSnapshot = errors.New("namespace snapshot participant mismatch")

const namespaceSnapshotFingerprintFormat = "compactfs-namespace-snapshot-state-v1"

// namespaceSnapshotReceipt is deliberately process-local. Restore does not
// write recovery state into the active namespace DB. A later marker may only
// pass the cut when this exact Engine observed the tail apply that advanced it,
// or verified its complete native contents against Authority's scoped startup
// replay of that exact payload and its already durable committed tail.
type namespaceSnapshotReceipt struct {
	applied       uint64
	payloadSize   int64
	payloadSHA256 [sha256.Size]byte
	highWatermark uint64
}

// namespaceSnapshotFingerprint hashes the complete logical bbolt tree, not its
// page layout. InstallFreshNamespace rebuilds bbolt/native/Pebble destinations;
// those engines legitimately produce a different byte stream for the same
// complete namespace state. Length-framed bucket/key/value fields plus SHA-256
// keep the comparison exact without trusting page IDs, freelists or padding.
type namespaceSnapshotFingerprint struct {
	Buckets   int
	Records   int
	DataBytes int64
	SHA256    [sha256.Size]byte
}

// captureSnapshot is the Authority participant callback. Raft serializes it
// with Apply, while Engine.snapshotMu also excludes our native Apply path. The
// marker is checked before and after the complete canonical interchange.
func (e *Engine) captureSnapshot(ctx context.Context, cut clustermeta.SnapshotDomain) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := e.validateSnapshotDomain(cut); err != nil {
		return nil, err
	}
	if len(cut.Payload) != 0 {
		return nil, errors.New("namespace snapshot capture cut carries a payload")
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	before, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return nil, err
	}
	if before != cut.Applied {
		return nil, fmt.Errorf("%w: cut applied %d, engine applied %d", errNamespaceSnapshot, cut.Applied, before)
	}
	var output namespaceSnapshotBuffer
	output.limit = clustermeta.MaxSnapshotBytes
	if err = e.Snapshot(ctx, &output); err != nil {
		return nil, err
	}
	after, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return nil, err
	}
	if after != cut.Applied {
		return nil, fmt.Errorf("%w: engine advanced from %d to %d during capture", errNamespaceSnapshot, cut.Applied, after)
	}
	payload := output.Bytes()
	if len(payload) == 0 {
		return nil, fmt.Errorf("%w: empty canonical image", errNamespaceSnapshot)
	}
	// Reject corrupt, trailing-page or unsupported nested-bucket images before
	// they become opaque Authority payload.
	if _, err = fingerprintSnapshotBytes(ctx, payload); err != nil {
		return nil, fmt.Errorf("validate namespace snapshot capture: %w", err)
	}
	return payload, nil
}

// restoreSnapshot verifies an already opened namespace engine. It never installs,
// rewrites or reopens the database. A marker equal to the cut requires an exact
// complete logical image match. A marker beyond the cut is accepted only after
// this Engine verified the same raw payload at the cut and observed the tail
// Apply that raised the watermark, or reconstructs the complete native state
// from a scoped Authority startup replay proof. The Authority's ordinary
// post-restore watermark validation remains the final check.
func (e *Engine) restoreSnapshot(ctx context.Context, image clustermeta.SnapshotDomain) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.validateSnapshotDomain(image); err != nil {
		return err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes {
		return fmt.Errorf("%w: invalid payload size %d", errNamespaceSnapshot, len(image.Payload))
	}
	payloadDigest := sha256.Sum256(image.Payload)
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	applied, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if applied < image.Applied {
		return fmt.Errorf("%w: engine applied %d is behind snapshot cut %d", errNamespaceSnapshot, applied, image.Applied)
	}
	if applied > image.Applied {
		receipt := e.restoreReceipt
		if receipt == nil || receipt.applied != image.Applied || receipt.payloadSize != int64(len(image.Payload)) || receipt.payloadSHA256 != payloadDigest {
			proof, ok, err := clustermeta.SnapshotStartupReplay(ctx, image)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: engine applied %d is beyond unverified cut %d", errNamespaceSnapshot, applied, image.Applied)
			}
			if err := e.verifyStartupSnapshotReplay(ctx, image, applied, proof); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			e.restoreReceipt = &namespaceSnapshotReceipt{
				applied: image.Applied, payloadSize: int64(len(image.Payload)), payloadSHA256: payloadDigest,
				highWatermark: applied,
			}
			return nil
		}
		if applied > receipt.highWatermark {
			return fmt.Errorf("%w: engine watermark %d exceeds verified apply %d", errNamespaceSnapshot, applied, receipt.highWatermark)
		}
		return nil
	}
	current, err := e.currentSnapshotFingerprint(ctx)
	if err != nil {
		return err
	}
	incoming, err := fingerprintSnapshotBytes(ctx, image.Payload)
	if err != nil {
		return fmt.Errorf("validate namespace snapshot payload: %w", err)
	}
	if incoming != current {
		return fmt.Errorf("%w: payload records=%d bytes=%d sha256=%x; current records=%d bytes=%d sha256=%x", errNamespaceSnapshot,
			incoming.Records, incoming.DataBytes, incoming.SHA256, current.Records, current.DataBytes, current.SHA256)
	}
	// A direct Base write is outside the supported mutation path, but must not
	// let a successful comparison bless a state that changed while it streamed.
	after, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if after != image.Applied {
		return fmt.Errorf("%w: engine advanced from %d to %d during verification", errNamespaceSnapshot, image.Applied, after)
	}
	e.restoreReceipt = &namespaceSnapshotReceipt{
		applied: image.Applied, payloadSize: int64(len(image.Payload)), payloadSHA256: payloadDigest,
		highWatermark: image.Applied,
	}
	return nil
}

// freshSnapshot reports an empty native namespace that has never applied a
// replicated command. It validates the incoming domain and its canonical
// payload before allowing the Authority to classify a runtime InstallSnapshot
// as requiring a controlled startup install. It never changes native state.
func (e *Engine) freshSnapshot(ctx context.Context, image clustermeta.SnapshotDomain) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := e.validateSnapshotDomain(image); err != nil {
		return false, err
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes {
		return false, fmt.Errorf("%w: invalid payload size %d", errNamespaceSnapshot, len(image.Payload))
	}
	if image.Applied == 0 {
		return false, nil
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	applied, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return false, err
	}
	if applied != 0 {
		return false, nil
	}
	if _, err := fingerprintSnapshotBytes(ctx, image.Payload); err != nil {
		return false, fmt.Errorf("validate fresh namespace snapshot payload: %w", err)
	}
	return true, nil
}

func (e *Engine) validateSnapshotDomain(image clustermeta.SnapshotDomain) error {
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != e.domain {
		return fmt.Errorf("%w: version=%d domain=%q, want version=%d domain=%q", errNamespaceSnapshot,
			image.Version, image.Domain, clustermeta.SnapshotDomainVersion, e.domain)
	}
	return nil
}

// advanceSnapshotReceipt runs under Engine.snapshotMu immediately after a
// durable Apply. Only the exact sequence that raised the native marker may
// extend the verified recovery range; an independently advanced DB fails closed.
func (e *Engine) advanceSnapshotReceipt(ctx context.Context, seq uint64) error {
	receipt := e.restoreReceipt
	if receipt == nil {
		return nil
	}
	applied, err := meta.ReadReplicatedSequence(ctx, e.base, e.domain)
	if err != nil {
		return err
	}
	if applied <= receipt.highWatermark {
		return nil
	}
	if applied != seq {
		return fmt.Errorf("%w: apply %d left native watermark %d beyond verified %d", errNamespaceSnapshot, seq, applied, receipt.highWatermark)
	}
	receipt.highWatermark = applied
	return nil
}

func (e *Engine) currentSnapshotFingerprint(ctx context.Context) (_ namespaceSnapshotFingerprint, err error) {
	file, err := os.CreateTemp("", ".compactfs-namespace-verify-*")
	if err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	path := file.Name()
	defer func() { err = errors.Join(err, os.Remove(path)) }()
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, file.Close())
		}
	}()
	snapshotter, ok := e.base.(meta.Snapshotter)
	if !ok {
		return namespaceSnapshotFingerprint{}, errors.New("base metadata engine cannot snapshot")
	}
	writer := &snapshotLimitWriter{writer: file, limit: clustermeta.MaxSnapshotBytes}
	if err := snapshotter.Snapshot(ctx, writer); err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	if err := file.Close(); err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	closed = true
	return fingerprintSnapshotFile(ctx, path)
}

func fingerprintSnapshotBytes(ctx context.Context, payload []byte) (namespaceSnapshotFingerprint, error) {
	file, err := os.CreateTemp("", ".compactfs-namespace-state-*")
	if err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	path := file.Name()
	defer os.Remove(path)
	if _, err = io.Copy(file, contextReader{ctx: ctx, reader: bytes.NewReader(payload)}); err != nil {
		return namespaceSnapshotFingerprint{}, errors.Join(err, file.Close())
	}
	if err = file.Close(); err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	return fingerprintSnapshotFile(ctx, path)
}

func fingerprintSnapshotFile(ctx context.Context, path string) (namespaceSnapshotFingerprint, error) {
	info, err := os.Stat(path)
	if err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	defer db.Close()
	result := namespaceSnapshotFingerprint{}
	err = db.View(func(tx *bolt.Tx) error {
		// A canonical interchange ends at the active high-water mark. Permit no
		// preallocated tail that InstallFreshNamespace would silently drop.
		if info.Size() != tx.Size() {
			return fmt.Errorf("snapshot file size %d differs from bbolt high-water mark %d", info.Size(), tx.Size())
		}
		digest := sha256.New()
		_, _ = io.WriteString(digest, namespaceSnapshotFingerprintFormat)
		err := tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			result.Buckets++
			writeSnapshotField(digest, 'B', name)
			return bucket.ForEach(func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				// The namespace backend identity binds the local placement
				// store path, not user data. A migrated/fresh voter rewrites
				// it to its own path while the Authority snapshot retains the
				// source binding; compare every other record exactly.
				if string(name) == "format" && string(key) == "backend_identity" {
					return nil
				}
				if bucket.Bucket(key) != nil {
					return errors.New("namespace interchange contains an unsupported nested bucket")
				}
				result.Records++
				result.DataBytes += int64(len(key)) + int64(len(value))
				writeSnapshotField(digest, 'K', key)
				writeSnapshotField(digest, 'V', value)
				return nil
			})
		})
		if err != nil {
			return err
		}
		var counts [16]byte
		binary.BigEndian.PutUint64(counts[:8], uint64(result.Buckets))
		binary.BigEndian.PutUint64(counts[8:], uint64(result.Records))
		_, _ = digest.Write(counts[:])
		copy(result.SHA256[:], digest.Sum(nil))
		return nil
	})
	if err != nil {
		return namespaceSnapshotFingerprint{}, err
	}
	return result, nil
}

func writeSnapshotField(digest hash.Hash, kind byte, value []byte) {
	var length [8]byte
	_, _ = digest.Write([]byte{kind})
	binary.BigEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = digest.Write(length[:])
	_, _ = digest.Write(value)
}

type namespaceSnapshotBuffer struct {
	bytes.Buffer
	limit int64
}

func (w *namespaceSnapshotBuffer) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-int64(w.Len()) {
		return 0, errors.New("namespace snapshot exceeds size limit")
	}
	return w.Buffer.Write(p)
}

type snapshotLimitWriter struct {
	writer io.Writer
	limit  int64
	wrote  int64
}

func (w *snapshotLimitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-w.wrote {
		return 0, errors.New("namespace snapshot exceeds size limit")
	}
	n, err := w.writer.Write(p)
	w.wrote += int64(n)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
