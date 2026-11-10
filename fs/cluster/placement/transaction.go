package placement

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	bolt "go.etcd.io/bbolt"
)

// CommitFunc serializes this mutation in the same authority log as namespace
// changes. prepare is evaluated under that authority's write gate.
type CommitFunc func(context.Context, func(context.Context, uint64) ([]byte, error)) error

type indexMutation struct {
	Version  int     `json:"version"`
	Identity string  `json:"identity,omitempty"`
	Init     bool    `json:"init,omitempty"`
	Key      string  `json:"key"`
	Record   *Record `json:"record,omitempty"`
	Delete   bool    `json:"delete,omitempty"`
	Expected string  `json:"expected,omitempty"`
}

// SetCommitter must be called before exposing the store or starting core.
func (s *Store) SetCommitter(commit CommitFunc) { s.commit = commit }

// Apply atomically records the authority sequence with the mutation. Replaying
// an already applied prefix cannot restore an older object index.
func (s *Store) Apply(ctx context.Context, sequence uint64, payload []byte) error {
	var m indexMutation
	if len(payload) > 64<<10 || json.Unmarshal(payload, &m) != nil || m.Version != 1 {
		return errors.New("invalid replicated object-index mutation")
	}
	if !m.Init {
		if _, _, err := splitScopedKey(m.Key); err != nil {
			return err
		}
	}
	if !m.Init && !m.Delete {
		if m.Record == nil {
			return errors.New("missing index record")
		}
		if err := s.validateRecord(*m.Record); err != nil {
			return err
		}
		namespace, _, err := splitScopedKey(m.Key)
		if err != nil || namespace != m.Record.Descriptor.NamespaceID {
			return errors.New("placement key and descriptor namespace mismatch")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		f := tx.Bucket(formatBucket)
		last := f.Get([]byte("authority-sequence"))
		var local uint64
		if len(last) == 8 {
			local = binary.BigEndian.Uint64(last)
			if sequence > 0 && sequence <= local {
				return nil
			}
		}
		// Authority sequences are global across domains, so placement mutations
		// can skip numbers consumed by namespace or aborted entries. Authority
		// applies domains in journal order; Recover checks the full replicated
		// prefix and this native watermark before activation.
		b := tx.Bucket(objectsBucket)
		if m.Expected != "" && chunk.Hash(b.Get([]byte(m.Key))) != m.Expected {
			return ErrPlacementChanged
		}
		if m.Identity != "" {
			if err := f.Put([]byte("storage-identity"), []byte(m.Identity)); err != nil {
				return err
			}
		}
		if m.Init {
		} else if m.Delete {
			if err := b.Delete([]byte(m.Key)); err != nil {
				return err
			}
		} else {
			data, err := json.Marshal(m.Record)
			if err != nil {
				return err
			}
			if err = b.Put([]byte(m.Key), data); err != nil {
				return err
			}
		}
		if sequence > 0 {
			var seq [8]byte
			binary.BigEndian.PutUint64(seq[:], sequence)
			return f.Put([]byte("authority-sequence"), seq[:])
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.db.Sync(); err != nil {
		return err
	}
	if m.Identity != "" {
		s.identityMu.Lock()
		s.identity = m.Identity
		s.identityMu.Unlock()
	}
	return nil
}
func (s *Store) mutation(ctx context.Context, m indexMutation) error {
	m.Version = 1
	s.identityMu.RLock()
	m.Identity = s.identity
	s.identityMu.RUnlock()
	if s.commit != nil {
		return s.commit(ctx, func(context.Context, uint64) ([]byte, error) { return json.Marshal(m) })
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return s.Apply(ctx, 0, data)
}

// Lookup returns an immutable placement record. Endpoint changes are resolved
// from Registry without rewriting the persisted replica identities.
func (s *Store) Lookup(ctx context.Context, key string) (Record, error) {
	r, err := s.record(ctx, key)
	if err != nil {
		return r, err
	}
	return s.preferRegion(r, s.cfg.Nodes()), nil
}

func (s *Store) preferRegion(r Record, members []Member) Record {
	if s.cfg.Region == "" {
		return r
	}
	local := map[string]bool{}
	for _, m := range members {
		if m.Region == s.cfg.Region && m.Healthy {
			local[m.NodeID+"\x00"+m.StorageIncarnation] = true
		}
	}
	r.Replicas = append([]Replica(nil), r.Replicas...)
	sort.SliceStable(r.Replicas, func(i, j int) bool {
		return local[r.Replicas[i].NodeID+"\x00"+r.Replicas[i].StorageIncarnation] && !local[r.Replicas[j].NodeID+"\x00"+r.Replicas[j].StorageIncarnation]
	})
	return r
}
func (s *Store) Members() []Member { return s.cfg.Nodes() }

type Prepared struct {
	Key       string    `json:"key"`
	Record    Record    `json:"record"`
	UploadID  string    `json:"upload_id"`
	AttemptID string    `json:"attempt_id"`
	Existing  bool      `json:"existing"`
	Expires   time.Time `json:"expires"`
}

func (s *Store) Prepare(ctx context.Context, key string, d clusterdata.Descriptor) (Prepared, error) {
	key, err := cleanKey(key)
	if err != nil {
		return Prepared{}, err
	}
	if err = d.Validate(s.cfg.MaxObjectBytes); err != nil {
		return Prepared{}, err
	}
	if d.NamespaceID != s.namespaceID {
		return Prepared{}, errors.New("descriptor outside placement namespace")
	}
	if r, e := s.record(ctx, key); e == nil {
		expires, err := s.protectPrepared(r.Descriptor)
		return Prepared{Key: key, Record: r, Existing: true, Expires: expires}, err
	} else if !errors.Is(e, backend.ErrNotFound) {
		return Prepared{}, e
	}
	physical, err := s.scopedKey(key)
	if err != nil {
		return Prepared{}, err
	}
	members, err := placementSize(physical, s.cfg.Nodes(), d.EncodedSize)
	if err != nil {
		return Prepared{}, err
	}
	upload, err := newID()
	if err != nil {
		return Prepared{}, err
	}
	attempt, err := newID()
	if err != nil {
		return Prepared{}, err
	}
	r := Record{Version: 1, Descriptor: d, ModTime: time.Now().UTC()}
	for _, m := range members {
		r.Replicas = append(r.Replicas, Replica{m.NodeID, m.StorageIncarnation})
	}
	expires, err := s.protectPrepared(d)
	return Prepared{Key: key, Record: r, UploadID: upload, AttemptID: attempt, Expires: expires}, err
}

// Publish must receive cryptographically verified durable receipts from the
// authority. It checks exact planned transfers and all three distinct replicas.
func (s *Store) Publish(ctx context.Context, p Prepared, receipts []clusterdata.Receipt) (Record, error) {
	if p.Expires.IsZero() || !time.Now().Before(p.Expires) {
		return Record{}, errors.New("prepared publication lease expired")
	}
	physical, err := s.scopedKey(p.Key)
	if err != nil {
		return Record{}, err
	}
	if p.Record.Descriptor.NamespaceID != s.namespaceID {
		return Record{}, errors.New("prepared record outside placement namespace")
	}
	unlock, err := s.keyLock(ctx, physical)
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	if r, e := s.record(ctx, p.Key); e == nil {
		return r, nil
	} else if !errors.Is(e, backend.ErrNotFound) {
		return Record{}, e
	}
	if p.Existing || len(receipts) != Replicas || len(p.Record.Replicas) != Replicas {
		return Record{}, errors.New("three planned durable receipts required")
	}
	seen := map[string]bool{}
	for _, r := range receipts {
		if seen[r.NodeID] || r.Descriptor != p.Record.Descriptor || r.UploadID != p.UploadID || r.AttemptID != p.AttemptID || r.DurableAt.IsZero() {
			return Record{}, errors.New("receipt outside upload plan")
		}
		matched := false
		for _, replica := range p.Record.Replicas {
			if r.NodeID == replica.NodeID && r.StorageIncarnation == replica.StorageIncarnation {
				matched = true
			}
		}
		if !matched {
			return Record{}, errors.New("unplanned replica")
		}
		seen[r.NodeID] = true
	}
	if err := s.validateRecord(p.Record); err != nil {
		return Record{}, err
	}
	if err := s.mutation(ctx, indexMutation{Key: physical, Record: &p.Record}); err != nil {
		return Record{}, err
	}
	return p.Record, nil
}

// BindAuthorityIdentity publishes the stable backend identity before namespace
// initialization, including on an empty volume replicated to another path.
func (s *Store) BindAuthorityIdentity(ctx context.Context) error {
	return s.mutation(ctx, indexMutation{Init: true})
}

// AppliedSequence is the placement-domain replay marker, not global WAL head.
func (s *Store) AppliedSequence(ctx context.Context) (seq uint64, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	err = s.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(formatBucket).Get([]byte("authority-sequence"))
		if len(v) == 8 {
			seq = binary.BigEndian.Uint64(v)
		}
		return nil
	})
	return
}
