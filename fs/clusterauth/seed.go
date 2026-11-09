package clusterauth

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"io"
	"sort"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

var replicationSeedMagic = []byte{'C', 'P', 'F', 'S', 'A', 'S', 'D', 1}

const maxReplicationSeedBytes = 32 << 20

type seedNodeKey struct {
	ID   string
	Keys cluster.NodeKeys
}

// Unlike a native bbolt image this record is canonical across page layouts and
// map insertion order. Every table is typed; the header map is flattened in key
// order before encoding. It contains secrets and must stay on authenticated links.
type replicationSeed struct {
	Version            uint16
	Header             storeHeader
	NodeKeys           []seedNodeKey
	Namespaces         []namespaceRecord
	Credentials        []credentialRecord
	Revocations        []Revocation
	RevocationSequence uint64
	SourceSequence     uint64
}

// ReplicationSeed captures complete account state for the first consensus log
// entry. The coordinator must commit it only to an empty log; existing logs
// retain their original seed, including strict-recovery retirement tombstones.
// SourceSequence is checked on Apply: an existing nonzero native history must be
// migrated explicitly instead of being silently renumbered into a fresh group.
func (s *Server) ReplicationSeed(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, errors.New("Auth closed")
	}
	var seed replicationSeed
	err := s.db.View(func(tx *bolt.Tx) error {
		snapshot, err := readSnapshot(tx)
		if err != nil {
			return err
		}
		seed.Version, seed.Header, seed.SourceSequence = storeVersion, snapshot.header, snapshot.sequence
		seed.Header.NodeKeys = nil
		ids := make([]string, 0, len(snapshot.header.NodeKeys))
		for id := range snapshot.header.NodeKeys {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			seed.NodeKeys = append(seed.NodeKeys, seedNodeKey{ID: id, Keys: snapshot.header.NodeKeys[id]})
		}
		for _, table := range []struct {
			name []byte
			read func([]byte) error
		}{
			{namespaceBucket, func(value []byte) error {
				var record namespaceRecord
				if err := decodeRecord(value, &record); err != nil {
					return err
				}
				seed.Namespaces = append(seed.Namespaces, record)
				return nil
			}},
			{credentialBucket, func(value []byte) error {
				var record credentialRecord
				if err := decodeRecord(value, &record); err != nil {
					return err
				}
				seed.Credentials = append(seed.Credentials, record)
				return nil
			}},
			{revocationBucket, func(value []byte) error {
				var record Revocation
				if err := decodeRecord(value, &record); err != nil {
					return err
				}
				seed.Revocations = append(seed.Revocations, record)
				return nil
			}},
		} {
			if err := tx.Bucket(table.name).ForEach(func(_, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return table.read(value)
			}); err != nil {
				return err
			}
		}
		if data := tx.Bucket(metaBucket).Get(revocationKey); data != nil {
			return decodeRecord(data, &seed.RevocationSequence)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	body, err := encodeRecord(seed)
	if err != nil {
		return nil, err
	}
	if len(body)+len(replicationSeedMagic) > maxReplicationSeedBytes {
		return nil, errors.New("Auth replication seed exceeds32MiB")
	}
	return append(append([]byte(nil), replicationSeedMagic...), body...), nil
}

func (s *Server) applyReplicationSeed(ctx context.Context, seq uint64, payload []byte) error {
	if seq == 0 || len(payload) > maxReplicationSeedBytes {
		return errors.New("invalid Auth replication seed size or sequence")
	}
	var seed replicationSeed
	decoder := gob.NewDecoder(bytes.NewReader(payload[len(replicationSeedMagic):]))
	if err := decoder.Decode(&seed); err != nil {
		return err
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return errors.New("Auth replication seed contains trailing data")
	}
	if seed.Version != storeVersion || seed.Header.Version != storeVersion || seed.SourceSequence != 0 || len(seed.Header.NodeKeys) != 0 || len(seed.NodeKeys) == 0 || len(seed.Namespaces) == 0 || len(seed.Namespaces) > 64 || len(seed.Credentials) > maxCredentials || len(seed.Revocations) > 1<<20 {
		return errors.New("invalid Auth replication seed identity, source sequence or table limits")
	}
	seed.Header.NodeKeys = make(map[string]cluster.NodeKeys, len(seed.NodeKeys))
	for _, node := range seed.NodeKeys {
		if node.ID == "" {
			return errors.New("empty Auth seed node identity")
		}
		if _, exists := seed.Header.NodeKeys[node.ID]; exists {
			return errors.New("duplicate Auth seed node identity")
		}
		seed.Header.NodeKeys[node.ID] = node.Keys
	}
	hash := xxh3.Hash128(payload).Bytes()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	var next *stateSnapshot
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := readSnapshot(tx)
		if err != nil {
			return err
		}
		if current.sequence >= seq {
			var marker appliedRecord
			if err := decodeRecord(tx.Bucket(metaBucket).Get(appliedKey), &marker); err != nil {
				return err
			}
			if current.sequence == seq && marker.Hash != hash {
				return errors.New("conflicting Auth seed at applied sequence")
			}
			return nil
		}
		if current.sequence != 0 || current.header.Generation != seed.Header.Generation || current.header.MetaNodeID != seed.Header.MetaNodeID || !sameSeedNodeKeys(current.header.NodeKeys, seed.Header.NodeKeys) {
			return errors.New("Auth seed would replace an existing history or change signing identity")
		}
		incoming := make(map[string]credentialRecord, len(seed.Credentials))
		for _, record := range seed.Credentials {
			if _, exists := incoming[record.Info.AccessKeyID]; exists {
				return errors.New("duplicate Auth seed credential")
			}
			incoming[record.Info.AccessKeyID] = record
		}
		for ak, record := range current.credentials {
			if record.Info.Retired {
				candidate, exists := incoming[ak]
				if !exists || !candidate.Info.Retired || !candidate.Info.Disabled || candidate.Secret != "" || candidate.Info.Revision < record.Info.Revision {
					return errors.New("Auth consensus seed would revive or erase a retired identity")
				}
			}
		}
		for _, name := range [][]byte{metaBucket, namespaceBucket, credentialBucket, revocationBucket} {
			if err := tx.DeleteBucket(name); err != nil {
				return err
			}
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		meta := tx.Bucket(metaBucket)
		if err := putRecord(meta, headerKey, seed.Header); err != nil {
			return err
		}
		for _, record := range seed.Namespaces {
			key := namespaceKey(record.Policy.ID)
			if tx.Bucket(namespaceBucket).Get(key) != nil {
				return errors.New("duplicate Auth seed namespace")
			}
			if err := putRecord(tx.Bucket(namespaceBucket), key, record); err != nil {
				return err
			}
		}
		for ak, record := range incoming {
			if err := putRecord(tx.Bucket(credentialBucket), []byte(ak), record); err != nil {
				return err
			}
		}
		var last uint64
		for _, record := range seed.Revocations {
			if record.Sequence == 0 || record.Sequence != last+1 || record.AK == "" || record.Revision == 0 {
				return errors.New("invalid Auth seed revocation prefix")
			}
			if err := putRecord(tx.Bucket(revocationBucket), sequenceKey(record.Sequence), record); err != nil {
				return err
			}
			last = record.Sequence
		}
		if last != seed.RevocationSequence {
			return errors.New("Auth seed revocation watermark differs from prefix")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := putRecord(meta, revocationKey, last); err != nil {
			return err
		}
		if err := putRecord(meta, appliedKey, appliedRecord{Sequence: seq, Hash: hash}); err != nil {
			return err
		}
		next, err = readSnapshot(tx)
		return err
	})
	if err == nil && next != nil {
		s.snapshot.Store(next)
	}
	return err
}

func sameSeedNodeKeys(a, b map[string]cluster.NodeKeys) bool {
	if len(a) != len(b) {
		return false
	}
	for id, keys := range a {
		if other, ok := b[id]; !ok || keys != other {
			return false
		}
	}
	return true
}

func isReplicationSeed(payload []byte) bool { return bytes.HasPrefix(payload, replicationSeedMagic) }
