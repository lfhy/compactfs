package clusterauth

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// ReplicationDigest compares logical state rather than bbolt pages or Gob map
// byte order. It includes bootstrap secrets, catalog, generation, revocations
// and native watermarks, so equal empty WALs cannot hide different seeds.
// The digest must only be exchanged over an authenticated physical peer link.
func (s *Server) ReplicationDigest(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.closed.Load() {
		return "", errors.New("Auth closed")
	}
	hash := xxh3.New128()
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
			return bucket.ForEach(func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				var record any
				switch string(name) {
				case string(metaBucket):
					switch string(key) {
					case string(headerKey):
						record = &storeHeader{}
					case string(appliedKey):
						record = &appliedRecord{}
					case string(revocationKey):
						record = new(uint64)
					default:
						record = &value
					}
				case string(namespaceBucket):
					record = &namespaceRecord{}
				case string(credentialBucket):
					record = &credentialRecord{}
				case string(revocationBucket):
					record = &Revocation{}
				default:
					record = &value
				}
				if _, raw := record.(*[]byte); !raw {
					if err := decodeRecord(value, record); err != nil {
						return err
					}
				}
				encoded, err := json.Marshal(record)
				if err != nil {
					return err
				}
				for _, part := range [][]byte{name, key, encoded} {
					var length [8]byte
					binary.BigEndian.PutUint64(length[:], uint64(len(part)))
					hash.Write(length[:])
					hash.Write(part)
				}
				return nil
			})
		})
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
