package auth

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/namespace"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const storeVersion uint16 = 2

var (
	metaBucket       = []byte("auth-v2-meta")
	namespaceBucket  = []byte("auth-v2-namespaces")
	credentialBucket = []byte("auth-v2-credentials")
	revocationBucket = []byte("auth-v2-revocations")
	headerKey        = []byte("header")
	appliedKey       = []byte("applied")
	revocationKey    = []byte("revocation-sequence")
)

// NamespacePolicy is the authoritative account catalog. IDs never change when
// display names or resource policy change. Zero resource values mean defaults.
type NamespacePolicy struct {
	Name           string `json:"name"`
	ID             string `json:"id"`
	QuotaBytes     int64  `json:"quota_bytes"`
	CacheBytes     int64  `json:"cache_bytes"`
	ReadCacheBytes int64  `json:"read_cache_bytes"`
	Workers        int    `json:"workers"`
	Weight         int    `json:"weight"`
	MaxInflight    int    `json:"max_inflight"`
	Disabled       bool   `json:"disabled"`
	Revision       uint64 `json:"revision"`
}

// CredentialInfo deliberately excludes every stored secret.
type CredentialInfo struct {
	AccessKeyID string    `json:"access_key_id"`
	Principal   string    `json:"principal"`
	NamespaceID string    `json:"namespace_id"`
	Roles       []string  `json:"roles"`
	Expires     time.Time `json:"expires,omitempty"`
	Disabled    bool      `json:"disabled"`
	// Retired permanently disables a user AK after disaster recovery. Its
	// audit record survives, while the stored SK is erased and never reissued.
	Retired  bool   `json:"retired,omitempty"`
	Revision uint64 `json:"revision"`
}

type CreatedCredential struct {
	CredentialInfo
	SecretAccessKey string `json:"secret_access_key"`
}

type KeyRequest struct {
	NamespaceID string    `json:"namespace_id"`
	Principal   string    `json:"principal"`
	Roles       []string  `json:"roles"`
	Expires     time.Time `json:"expires,omitempty"`
}

type Revocation struct {
	Sequence uint64 `json:"sequence"`
	AK       string `json:"ak"`
	Revision uint64 `json:"revision"`
	Disabled bool   `json:"disabled"`
}

// CommitFunc reserves a global sequence, prepares under that reservation and
// confirms only after Apply persisted the mutation on every required replica.
type CommitFunc func(context.Context, func(context.Context, uint64) ([]byte, error)) error

type storeHeader struct {
	Version                uint16
	Generation             persistedState
	MetaNodeID             string
	MultiUser              bool
	NodeKeys               map[string]cluster.NodeKeys
	RecoverySourceSequence uint64
	RecoveryRetiredUsers   int
}
type namespaceRecord struct {
	Version uint16
	Policy  NamespacePolicy
}
type credentialRecord struct {
	Version uint16
	Info    CredentialInfo
	Secret  string
	Deleted bool
}
type appliedRecord struct {
	Sequence uint64
	Hash     [16]byte
}
type namespaceChange struct {
	Expected uint64
	Record   namespaceRecord
}
type credentialChange struct {
	Expected uint64
	Record   credentialRecord
}
type mutation struct {
	Version     uint16
	Namespaces  []namespaceChange
	Credentials []credentialChange
}

type stateSnapshot struct {
	header      storeHeader
	namespaces  map[string]NamespacePolicy
	credentials map[string]credentialRecord
	policy      cluster.Config
	sequence    uint64
}

func encodeRecord(value any) ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(value)
	return b.Bytes(), err
}
func decodeRecord(data []byte, value any) error {
	if len(data) == 0 || len(data) > 16<<20 {
		return errors.New("invalid Auth record size")
	}
	decoder := gob.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("trailing Auth record data")
	}
	return nil
}
func putRecord(b *bolt.Bucket, key []byte, value any) error {
	data, err := encodeRecord(value)
	if err != nil {
		return err
	}
	return b.Put(key, data)
}
func namespaceKey(id string) []byte { return append([]byte{1}, []byte(id)...) }
func sequenceKey(seq uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seq)
	return b[:]
}

// A cursor includes pending writes in this transaction. Bucket.Stats reports
// persisted pages and can miss the first named namespace before commit.
func hasMultipleNamespaces(tx *bolt.Tx) bool {
	bucket := tx.Bucket(namespaceBucket)
	if bucket == nil {
		return false // readSnapshot still rejects a missing namespace table.
	}
	cursor := bucket.Cursor()
	cursor.First()
	key, _ := cursor.Next()
	return key != nil
}

func openStore(path string, cfg cluster.Config) (*bolt.DB, *stateSnapshot, error) {
	if err := rejectSymlinks(path); err != nil {
		return nil, nil, err
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, nil, fmt.Errorf("open Auth identity store: %w", err)
	}
	var snapshot *stateSnapshot
	err = db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		var header storeHeader
		if meta == nil {
			// Generation-only stores are migrated in the same transaction as the
			// first typed records. Any unrelated existing DB is left untouched.
			legacy := tx.Bucket([]byte("authority"))
			if first, _ := tx.Cursor().First(); first != nil {
				if legacy == nil || legacy.Get([]byte("generation")) == nil {
					return errors.New("refusing an existing database without an Auth authority marker")
				}
				var old persistedState
				if err := json.Unmarshal(legacy.Get([]byte("generation")), &old); err != nil {
					return err
				}
				if err := checkGeneration(old, cfg); err != nil {
					return err
				}
			}
			for _, name := range [][]byte{metaBucket, namespaceBucket, credentialBucket, revocationBucket} {
				if _, err := tx.CreateBucket(name); err != nil {
					return err
				}
			}
			meta = tx.Bucket(metaBucket)
			header = storeHeader{Version: storeVersion, Generation: persistedState{cluster.ProtocolVersion, cfg.ClusterID, cfg.AuthEpoch, cfg.Incarnation}, MetaNodeID: cfg.MetaNodeID, MultiUser: cfg.MultiUser, NodeKeys: cfg.NodeKeys}
			catalog := map[string]string{"": ""}
			for name, id := range cfg.Namespaces {
				name, e := namespace.CanonicalName(name)
				if e != nil {
					return e
				}
				catalog[name] = id
			}
			for name, id := range catalog {
				if err := putRecord(tx.Bucket(namespaceBucket), namespaceKey(id), namespaceRecord{storeVersion, NamespacePolicy{Name: name, ID: id, Revision: 1}}); err != nil {
					return err
				}
			}
			for ak, id := range cfg.Identities {
				rev := id.Revision
				if rev == 0 {
					rev = 1
				}
				record := credentialRecord{Version: storeVersion, Info: CredentialInfo{AccessKeyID: ak, Principal: id.Principal, NamespaceID: id.NamespaceID, Roles: append([]string(nil), id.Roles...), Expires: id.Expires, Revision: rev}, Secret: id.SecretAccessKey}
				if err := putRecord(tx.Bucket(credentialBucket), []byte(ak), record); err != nil {
					return err
				}
			}
			if legacy != nil {
				if err := tx.DeleteBucket([]byte("authority")); err != nil {
					return err
				}
			}
		} else {
			if err := decodeRecord(meta.Get(headerKey), &header); err != nil {
				return err
			}
			if header.Version != storeVersion || header.MetaNodeID != cfg.MetaNodeID {
				return errors.New("unsupported Auth schema or metadata service identity")
			}
			if err := checkGeneration(header.Generation, cfg); err != nil {
				return err
			}
			header.Generation.Epoch, header.Generation.Incarnation = cfg.AuthEpoch, cfg.Incarnation
		}
		// Repair the derived policy bit left by the old write-Tx Stats check.
		// Preserve the exact native applied marker and every catalog record.
		if hasMultipleNamespaces(tx) {
			header.MultiUser = true
		}
		if err := putRecord(meta, headerKey, header); err != nil {
			return err
		}
		var err error
		snapshot, err = readSnapshot(tx)
		return err
	})
	if err == nil {
		err = utils.SyncDir(filepath.Dir(path))
	}
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return db, snapshot, nil
}

func checkGeneration(old persistedState, cfg cluster.Config) error {
	if old.Version != cluster.ProtocolVersion || old.ClusterID != cfg.ClusterID || old.Epoch == 0 || old.Incarnation == "" {
		return errors.New("Auth generation store has an incompatible identity")
	}
	if cfg.AuthEpoch < old.Epoch || cfg.AuthEpoch == old.Epoch && cfg.Incarnation != old.Incarnation {
		return errors.New("Auth configuration would roll back or fork the persisted authority generation")
	}
	return nil
}

func readSnapshot(tx *bolt.Tx) (*stateSnapshot, error) {
	s := &stateSnapshot{namespaces: map[string]NamespacePolicy{}, credentials: map[string]credentialRecord{}}
	meta := tx.Bucket(metaBucket)
	if meta == nil || tx.Bucket(namespaceBucket) == nil || tx.Bucket(credentialBucket) == nil || tx.Bucket(revocationBucket) == nil {
		return nil, errors.New("incomplete Auth identity store")
	}
	if err := decodeRecord(meta.Get(headerKey), &s.header); err != nil {
		return nil, err
	}
	if s.header.Version != storeVersion {
		return nil, errors.New("unsupported Auth identity schema")
	}
	if s.header.Generation.Version != cluster.ProtocolVersion || s.header.Generation.ClusterID == "" || s.header.Generation.Epoch == 0 || s.header.Generation.Incarnation == "" || s.header.MetaNodeID == "" {
		return nil, errors.New("invalid Auth database identity")
	}
	var applied appliedRecord
	if data := meta.Get(appliedKey); data != nil {
		if err := decodeRecord(data, &applied); err != nil {
			return nil, err
		}
	}
	s.sequence = applied.Sequence
	if err := tx.Bucket(namespaceBucket).ForEach(func(key, value []byte) error {
		var record namespaceRecord
		if err := decodeRecord(value, &record); err != nil {
			return err
		}
		if record.Version != storeVersion || !bytes.Equal(key, namespaceKey(record.Policy.ID)) {
			return errors.New("invalid namespace record")
		}
		if record.Policy.Revision == 0 {
			return errors.New("invalid namespace revision")
		}
		if err := validateNamespace(record.Policy); err != nil {
			return err
		}
		s.namespaces[record.Policy.ID] = record.Policy
		return nil
	}); err != nil {
		return nil, err
	}
	if _, ok := s.namespaces[""]; !ok {
		return nil, errors.New("missing default namespace")
	}
	if len(s.namespaces) > 64 {
		return nil, errors.New("Auth namespace catalog exceeds64")
	}
	policy := cluster.Config{MultiUser: s.header.MultiUser, Namespaces: map[string]string{}, Identities: map[string]cluster.Identity{}}
	for id, p := range s.namespaces {
		if _, exists := policy.Namespaces[p.Name]; exists {
			return nil, errors.New("duplicate namespace name")
		}
		policy.Namespaces[p.Name] = id
	}
	if err := tx.Bucket(credentialBucket).ForEach(func(key, value []byte) error {
		var record credentialRecord
		if err := decodeRecord(value, &record); err != nil {
			return err
		}
		if record.Version != storeVersion || string(key) != record.Info.AccessKeyID || record.Info.Revision == 0 {
			return errors.New("invalid credential record")
		}
		if record.Info.Retired && (!record.Info.Disabled || !isUser(record.Info.Roles) || record.Secret != "") {
			return errors.New("invalid retired credential tombstone")
		}
		record.Info.Roles = append([]string(nil), record.Info.Roles...)
		if !record.Deleted {
			if record.Info.Principal == "" || len(record.Info.Principal) > 256 || len(record.Info.AccessKeyID) > 256 || (!record.Info.Retired && len(record.Secret) < 32) || len(record.Info.Roles) == 0 || len(record.Info.Roles) > 16 {
				return errors.New("invalid credential identity")
			}
			if isUser(record.Info.Roles) {
				if _, ok := s.namespaces[record.Info.NamespaceID]; !ok {
					return errors.New("credential has unknown namespace")
				}
			} else if record.Info.NamespaceID != "" {
				return errors.New("service credential cannot carry namespace")
			}
		}
		s.credentials[string(key)] = record
		if credentialActive(s.namespaces, record, time.Now()) {
			policy.Identities[string(key)] = record.identity()
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(s.credentials) > maxCredentials {
		return nil, errors.New("Auth credential catalog exceeds limit")
	}
	s.policy = policy
	return s, nil
}

func (r credentialRecord) identity() cluster.Identity {
	return cluster.Identity{Principal: r.Info.Principal, SecretAccessKey: r.Secret, Roles: append([]string(nil), r.Info.Roles...), Expires: r.Info.Expires, NamespaceID: r.Info.NamespaceID, Revision: r.Info.Revision}
}
func isUser(roles []string) bool {
	for _, r := range roles {
		if r == "client" || r == "reader" {
			return true
		}
	}
	return false
}
func credentialActive(namespaces map[string]NamespacePolicy, r credentialRecord, now time.Time) bool {
	if r.Deleted || r.Info.Disabled || r.Info.Retired || !r.Info.Expires.IsZero() && !now.Before(r.Info.Expires) {
		return false
	}
	if isUser(r.Info.Roles) {
		p, ok := namespaces[r.Info.NamespaceID]
		return ok && !p.Disabled
	}
	return true
}

func (s *Server) SetCommitter(commit CommitFunc) {
	s.commitMu.Lock()
	s.commit = commit
	s.commitMu.Unlock()
}
func (s *Server) AppliedSequence(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	p := s.snapshot.Load()
	if p == nil {
		return 0, errors.New("Auth unavailable")
	}
	return p.sequence, nil
}

// Apply is deterministic and idempotent. It never invokes the committer. The
// published snapshot is constructed within the transaction and stored only
// after bbolt commits, so persistence failure cannot change authentication.
func (s *Server) Apply(ctx context.Context, seq uint64, payload []byte) error {
	if s.closed.Load() {
		return cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if isReplicationSeed(payload) {
		return s.applyReplicationSeed(ctx, seq, payload)
	}
	if seq == 0 || len(payload) > 4<<20 {
		return errors.New("invalid Auth mutation sequence or size")
	}
	var op mutation
	if err := decodeRecord(payload, &op); err != nil {
		return err
	}
	if op.Version != storeVersion {
		return errors.New("unsupported Auth mutation")
	}
	hash := xxh3.Hash128(payload).Bytes()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	var next *stateSnapshot
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		meta := tx.Bucket(metaBucket)
		var marker appliedRecord
		if data := meta.Get(appliedKey); data != nil {
			if err := decodeRecord(data, &marker); err != nil {
				return err
			}
		}
		if seq <= marker.Sequence {
			if seq == marker.Sequence && hash != marker.Hash {
				return errors.New("conflicting Auth mutation at applied sequence")
			}
			return nil
		}
		for _, change := range op.Namespaces {
			var old namespaceRecord
			key := namespaceKey(change.Record.Policy.ID)
			data := tx.Bucket(namespaceBucket).Get(key)
			if data != nil {
				if err := decodeRecord(data, &old); err != nil {
					return err
				}
			}
			if old.Policy.Revision != change.Expected || change.Record.Policy.Revision != change.Expected+1 {
				return errors.New("namespace revision conflict")
			}
			if err := putRecord(tx.Bucket(namespaceBucket), key, change.Record); err != nil {
				return err
			}
		}
		var revSequence uint64
		if data := meta.Get(revocationKey); data != nil {
			if err := decodeRecord(data, &revSequence); err != nil {
				return err
			}
		}
		for _, change := range op.Credentials {
			var old credentialRecord
			key := []byte(change.Record.Info.AccessKeyID)
			data := tx.Bucket(credentialBucket).Get(key)
			if data != nil {
				if err := decodeRecord(data, &old); err != nil {
					return err
				}
			}
			if old.Info.Revision != change.Expected || change.Record.Info.Revision != change.Expected+1 {
				return errors.New("credential revision conflict")
			}
			if old.Info.Retired && (!change.Record.Info.Retired || !change.Record.Info.Disabled || change.Record.Secret != "") {
				return errors.New("retired credential cannot be enabled or reused")
			}
			if err := putRecord(tx.Bucket(credentialBucket), key, change.Record); err != nil {
				return err
			}
			if change.Expected != 0 {
				revSequence++
				disabled := change.Record.Deleted || change.Record.Info.Disabled
				var ns namespaceRecord
				if isUser(change.Record.Info.Roles) {
					if err := decodeRecord(tx.Bucket(namespaceBucket).Get(namespaceKey(change.Record.Info.NamespaceID)), &ns); err != nil {
						return err
					}
					disabled = disabled || ns.Policy.Disabled
				}
				if err := putRecord(tx.Bucket(revocationBucket), sequenceKey(revSequence), Revocation{Sequence: revSequence, AK: change.Record.Info.AccessKeyID, Revision: change.Record.Info.Revision, Disabled: disabled}); err != nil {
					return err
				}
			}
		}
		var header storeHeader
		if err := decodeRecord(meta.Get(headerKey), &header); err != nil {
			return err
		}
		if hasMultipleNamespaces(tx) {
			header.MultiUser = true
		}
		if err := putRecord(meta, headerKey, header); err != nil {
			return err
		}
		if err := putRecord(meta, revocationKey, revSequence); err != nil {
			return err
		}
		if err := putRecord(meta, appliedKey, appliedRecord{seq, hash}); err != nil {
			return err
		}
		var err error
		next, err = readSnapshot(tx)
		return err
	})
	if err == nil && next != nil {
		s.snapshot.Store(next)
	}
	return err
}

func sortedPolicies(snapshot *stateSnapshot) []NamespacePolicy {
	result := make([]NamespacePolicy, 0, len(snapshot.namespaces))
	for _, p := range snapshot.namespaces {
		result = append(result, p)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result
}

// Keep the atomic type local to the package's state ownership boundary.
type snapshotPointer = atomic.Pointer[stateSnapshot]
