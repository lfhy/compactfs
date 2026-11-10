package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

type RestoreOptions struct {
	Authority clustermeta.RestoreOptions
	// VerifyObject must fetch and verify each complete encoded object using the
	// manifest's descriptor/replicas, not the lost online placement index.
	VerifyObject func(context.Context, ObjectRoot) error
	// MaxMutationBytes bounds the offline suffix which drops unreferenced index rows.
	MaxMutationBytes int
}

type Restored struct {
	Version          int                `json:"version"`
	SourceKey        string             `json:"source_key"`
	Source           Header             `json:"source"`
	Header           Header             `json:"restored"`
	Authority        clustermeta.Status `json:"authority"`
	Created          time.Time          `json:"created"`
	ActivationNeeded bool               `json:"activation_needed"`
}

func checkNamespaceFormat(ctx context.Context, filename string, expected fsformat.Volume) error {
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer db.Close()
	return db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		bucket := tx.Bucket([]byte("format"))
		if bucket == nil {
			return errors.New("namespace has no versioned volume format")
		}
		var actual fsformat.Volume
		if err := actual.UnmarshalBinary(bucket.Get([]byte("volume"))); err != nil {
			return err
		}
		if actual != expected {
			return errors.New("namespace format differs from checkpoint header")
		}
		return nil
	})
}

func checkAuthority(ctx context.Context, filename string, h Header) error {
	f, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer f.Close()
	status, err := clustermeta.InspectRecord(contextReader{ctx, f})
	if err != nil {
		return err
	}
	if status.ClusterID != h.ClusterID || status.Incarnation != h.Incarnation || status.Epoch != h.Epoch || status.Last != h.Sequence || status.Committed != h.Sequence || status.Applied != h.Sequence || status.HeadHash != h.HeadHash || status.Pending {
		return errors.New("authority image differs from checkpoint head or has an unfinished decision")
	}
	if len(status.DomainApplied) != len(h.DomainApplied) {
		return errors.New("authority domain watermarks differ from checkpoint")
	}
	for domain, seq := range status.DomainApplied {
		if h.DomainApplied[domain] != seq {
			return errors.New("authority domain watermarks differ from checkpoint")
		}
	}
	return nil
}

type snapshotEngine struct{ db *bolt.DB }
type snapshotTx struct{ tx *bolt.Tx }

func (tx snapshotTx) Get(bucket, key []byte) ([]byte, error) {
	b := tx.tx.Bucket(bucket)
	if b == nil || b.Get(key) == nil {
		return nil, meta.ErrNotFound
	}
	return bytes.Clone(b.Get(key)), nil
}
func (tx snapshotTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	b := tx.tx.Bucket(bucket)
	if b == nil {
		return nil
	}
	c := b.Cursor()
	for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}
func (s snapshotEngine) View(ctx context.Context, fn func(meta.ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error { return fn(snapshotTx{tx}) })
}
func (snapshotEngine) Update(context.Context, func(meta.Tx) error) error {
	return errors.New("checkpoint namespace is read-only")
}
func (snapshotEngine) Close() error { return nil }

func checkNamespaceSequence(ctx context.Context, filename string, expected uint64) error {
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer db.Close()
	seq, err := meta.ReadReplicatedSequence(ctx, snapshotEngine{db}, "namespace")
	if err != nil {
		return err
	}
	if seq != expected {
		return errors.New("namespace image differs from authority domain sequence")
	}
	return nil
}

func readImageNamespaces(ctx context.Context, filename string) (map[string]string, error) {
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return meta.ReadNamespaces(ctx, snapshotEngine{db})
}

func (s Store) download(ctx context.Context, image Image, filename string) error {
	r, err := s.Backend.Get(ctx, image.Key)
	if err != nil {
		return err
	}
	defer r.Close()
	f, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	h := xxh3.New128()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(contextReader{ctx, r}, image.Size+1))
	if err == nil && (n != image.Size || hex.EncodeToString(h.Sum(nil)) != image.XXH3) {
		err = errors.New("checkpoint image integrity check failed")
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// Restore creates a new offline root with namespace.db, placement.db and an
// authority/ directory. Source objects remain unchanged. Activation always
// requires runtime reconciliation and durable acknowledgements from Data.
func (s Store) Restore(ctx context.Context, key, destination string, options RestoreOptions) (Restored, error) {
	s, err := s.normalized()
	if err != nil {
		return Restored{}, err
	}
	if destination == "" || options.VerifyObject == nil {
		return Restored{}, errors.New("fresh destination and complete object verifier required")
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return Restored{}, err
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return Restored{}, fmt.Errorf("restore refuses existing destination: %w", err)
	}
	info, err := s.Load(ctx, key)
	if err != nil {
		return Restored{}, err
	}
	if info.Manifest.Header.Scope != nil {
		return Restored{}, errors.New("single namespace checkpoint requires RestoreNamespace with the current offline cluster state")
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		return Restored{}, err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(destination), ".compactfs-cluster-restore-")
	if err != nil {
		return Restored{}, err
	}
	defer os.RemoveAll(tmp)
	c := Checkpoint{Header: info.Manifest.Header}
	for _, image := range info.Manifest.Images {
		filename := filepath.Join(tmp, image.Kind+".db")
		if err := s.download(ctx, image, filename); err != nil {
			return Restored{}, fmt.Errorf("restore %s: %w", image.Kind, err)
		}
		switch image.Kind {
		case "namespace":
			c.NamespacePath = filename
		case "placement":
			c.PlacementPath = filename
		case "authority":
			c.AuthorityPath = filename
		}
	}
	roots, err := s.validateLocal(ctx, c)
	if err != nil {
		return Restored{}, err
	}
	if err := s.validateObjectRoots(ctx, c, roots, info.Manifest.Objects); err != nil {
		return Restored{}, err
	}
	for _, root := range info.Manifest.Objects {
		if err := ctx.Err(); err != nil {
			return Restored{}, err
		}
		if err := options.VerifyObject(ctx, root); err != nil {
			return Restored{}, fmt.Errorf("verify object %s: %w", root.Key, err)
		}
	}
	if options.MaxMutationBytes == 0 {
		options.MaxMutationBytes = 64 << 20
	}
	if options.MaxMutationBytes < 1024 || options.MaxMutationBytes > 256<<20 {
		return Restored{}, errors.New("restore mutation limit must be 1KiB..256MiB")
	}
	keepKeys := make([]string, 0, len(roots))
	for _, root := range roots {
		keepKeys = append(keepKeys, root.Key)
	}
	prune, err := clusterstore.SnapshotPruneMutations(ctx, c.PlacementPath, keepKeys, clusterstore.SnapshotLimits{MaxBytes: s.MaxImageBytes, MaxRecords: s.MaxObjects}, options.MaxMutationBytes)
	if err != nil {
		return Restored{}, err
	}
	if options.Authority.Incarnation == "" {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return Restored{}, err
		}
		options.Authority.Incarnation = hex.EncodeToString(nonce[:])
	}
	if options.Authority.Epoch == 0 {
		if c.Header.Epoch == math.MaxUint64 {
			return Restored{}, errors.New("authority epoch exhausted")
		}
		options.Authority.Epoch = c.Header.Epoch + 1
	}
	if options.Authority.Incarnation == c.Header.Incarnation || options.Authority.Epoch <= c.Header.Epoch {
		return Restored{}, errors.New("restore requires a new incarnation and greater epoch")
	}
	// Both independently restored roles must append exactly the same suffix.
	// Only an offline leader may append; a requested follower uses the peer's
	// temporary identity, then clones that complete generation back to itself.
	targetAuthority := options.Authority
	targetAuthority.AppendRecords = false
	offlineAuthority := targetAuthority
	offlineAuthority.AppendRecords = len(prune) > 0
	if len(prune) > 0 && targetAuthority.Role == clustermeta.Follower {
		offlineAuthority.NodeID, offlineAuthority.PeerNodeID = targetAuthority.PeerNodeID, targetAuthority.NodeID
		offlineAuthority.Role = clustermeta.Leader
	}
	source, err := os.Open(c.AuthorityPath)
	if err != nil {
		return Restored{}, err
	}
	status, err := clustermeta.RestoreRecord(contextReader{ctx, source}, filepath.Join(tmp, "authority"), offlineAuthority)
	err = errors.Join(err, source.Close())
	if err != nil {
		return Restored{}, err
	}
	if status.Ready || status.Active || status.Incarnation != options.Authority.Incarnation || status.Epoch != options.Authority.Epoch || status.Applied != c.Header.Sequence {
		return Restored{}, errors.New("restored authority did not retain an offline activation gate")
	}
	if len(prune) > 0 {
		mutations := make([]clustermeta.DomainMutation, 0, len(prune))
		for _, payload := range prune {
			mutations = append(mutations, clustermeta.DomainMutation{Domain: "placement", Payload: payload})
		}
		status, err = appendNamespaceRestore(ctx, tmp, c.NamespacePath, c.PlacementPath, c.Header.ClusterID, offlineAuthority, status.Consensus == "weighted-raft", mutations, s.MaxObjects)
		if err != nil {
			return Restored{}, err
		}
		verified := c
		verified.Header.Incarnation, verified.Header.Epoch, verified.Header.Sequence, verified.Header.HeadHash, verified.Header.DomainApplied = status.Incarnation, status.Epoch, status.Applied, status.HeadHash, status.DomainApplied
		verified.AuthorityPath = filepath.Join(tmp, "authority-image.db")
		if _, err = s.validateLocal(ctx, verified); err != nil {
			return Restored{}, err
		}
		if targetAuthority.Role == clustermeta.Follower {
			status, err = cloneRestoredFollower(ctx, tmp, verified.AuthorityPath, targetAuthority)
			if err != nil {
				return Restored{}, err
			}
		}
		if err = os.Remove(verified.AuthorityPath); err != nil {
			return Restored{}, err
		}
	}
	if err := os.Remove(c.AuthorityPath); err != nil {
		return Restored{}, err
	}
	header := c.Header
	header.Incarnation, header.Epoch, header.Sequence, header.HeadHash, header.DomainApplied = status.Incarnation, status.Epoch, status.Applied, status.HeadHash, status.DomainApplied
	result := Restored{Version: manifestVersion(c.Header), SourceKey: key, Source: c.Header, Header: header, Authority: status, Created: time.Now().UTC(), ActivationNeeded: true}
	data, err := json.Marshal(result)
	if err != nil {
		return Restored{}, err
	}
	marker, err := os.OpenFile(filepath.Join(tmp, "restore.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return Restored{}, err
	}
	_, err = io.Copy(marker, bytes.NewReader(data))
	if err == nil {
		err = marker.Sync()
	}
	err = errors.Join(err, marker.Close())
	if err != nil {
		return Restored{}, err
	}
	if err := utils.SyncDir(tmp); err != nil {
		return Restored{}, err
	}
	if err := ctx.Err(); err != nil {
		return Restored{}, err
	}
	if err := publishDirectory(tmp, destination); err != nil {
		return Restored{}, err
	}
	if err := utils.SyncDir(filepath.Dir(destination)); err != nil {
		return result, err
	}
	return result, nil
}

// cloneRestoredFollower replaces only this restore's unpublished authority.
// The exact-generation clone validates the complete sealed leader journal and
// changes role/peer identity without changing the prefix, head or native state.
func cloneRestoredFollower(ctx context.Context, directory, image string, target clustermeta.RestoreOptions) (clustermeta.Status, error) {
	source, err := os.Open(image)
	if err != nil {
		return clustermeta.Status{}, err
	}
	clone := filepath.Join(directory, "authority-follower")
	status, err := clustermeta.ReplicaRestoreExactGeneration(contextReader{ctx, source}, clone, target)
	err = errors.Join(err, source.Close())
	if err != nil {
		return clustermeta.Status{}, err
	}
	if status.Role != clustermeta.Follower || status.Ready || status.Active || status.Pending || status.NodeID != target.NodeID || status.PeerNodeID != target.PeerNodeID || status.Epoch != target.Epoch || status.Incarnation != target.Incarnation {
		return clustermeta.Status{}, errors.New("restored follower acquired an unexpected identity or admission")
	}
	authority := filepath.Join(directory, "authority")
	if err = os.RemoveAll(authority); err != nil {
		return clustermeta.Status{}, err
	}
	if err = os.Rename(clone, authority); err != nil {
		return clustermeta.Status{}, err
	}
	return status, utils.SyncDir(directory)
}
