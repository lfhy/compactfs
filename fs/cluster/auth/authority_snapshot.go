package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

// Authority snapshots preserve the original native records, including the
// applied payload hash. They do not renumber history or retire user identities
// as the separate disaster-recovery Restore API does.
var authoritySnapshotMagic = [8]byte{'C', 'P', 'F', 'S', 'A', 'N', 'S', 1}

const maxAuthoritySnapshotBytes = 32 << 20

var authSnapshotBuckets = [][]byte{metaBucket, namespaceBucket, credentialBucket, revocationBucket}

var errAuthSnapshotRetainAhead = errors.New("retain verified newer Auth native state")

type authSnapshotRecord struct{ key, value []byte }
type authSnapshotTables [4][]authSnapshotRecord

// SnapshotParticipant binds the live native Auth store to Authority's serialized
// FSM capture/restore and read-only verification callbacks. Register it before
// starting consensus; do not expose a target until Authority restore completes.
// Restore owns a single native transaction; it never replaces the open file.
func (s *Server) SnapshotParticipant() authority.SnapshotParticipant {
	return authority.SnapshotParticipant{Capture: s.captureAuthoritySnapshot, Restore: s.restoreAuthoritySnapshot, Verify: s.verifyAuthoritySnapshot, ClassifyInitialization: s.classifyInitialization}
}

func validateAuthSnapshotCut(cut authority.SnapshotDomain) error {
	if cut.Version != authority.SnapshotDomainVersion || cut.Domain != "auth" {
		return errors.New("invalid Auth snapshot domain or version")
	}
	return nil
}

func (s *Server) captureAuthoritySnapshot(ctx context.Context, cut authority.SnapshotDomain) ([]byte, error) {
	if err := validateAuthSnapshotCut(cut); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, errors.New("Auth closed")
	}
	var payload []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		payload, err = encodeAuthSnapshotTx(ctx, tx, cut, maxAuthoritySnapshotBytes)
		return err
	})
	return payload, err
}

func encodeAuthSnapshotTx(ctx context.Context, tx *bolt.Tx, cut authority.SnapshotDomain, limit int) ([]byte, error) {
	var out bytes.Buffer
	out.Write(authoritySnapshotMagic[:])
	err := func() error {
		state, err := validateAuthSnapshotState(ctx, tx)
		if err != nil {
			return err
		}
		if state.sequence != cut.Applied {
			return errors.New("Auth snapshot watermark differs from Authority cut")
		}
		for _, name := range authSnapshotBuckets {
			bucket := tx.Bucket(name)
			if err := binary.Write(&out, binary.BigEndian, uint32(bucket.Stats().KeyN)); err != nil {
				return err
			}
			if err := bucket.ForEach(func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(value) == 0 || out.Len()+8+len(key)+len(value)+sha256.Size > limit {
					return errors.New("Auth snapshot exceeds record or byte limit")
				}
				_ = binary.Write(&out, binary.BigEndian, uint32(len(key)))
				_ = binary.Write(&out, binary.BigEndian, uint32(len(value)))
				out.Write(key)
				out.Write(value)
				return nil
			}); err != nil {
				return err
			}
		}
		if out.Len()+sha256.Size > limit {
			return errors.New("Auth snapshot exceeds final byte limit")
		}
		return ctx.Err()
	}()
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(out.Bytes())
	out.Write(digest[:])
	return out.Bytes(), nil
}

func decodeAuthAuthoritySnapshot(payload []byte) (authSnapshotTables, error) {
	var tables authSnapshotTables
	if len(payload) < len(authoritySnapshotMagic)+4*4+sha256.Size || len(payload) > maxAuthoritySnapshotBytes || !bytes.Equal(payload[:8], authoritySnapshotMagic[:]) {
		return tables, errors.New("invalid Auth Authority snapshot size or version")
	}
	body := payload[:len(payload)-sha256.Size]
	digest := sha256.Sum256(body)
	if !bytes.Equal(digest[:], payload[len(body):]) {
		return tables, errors.New("Auth Authority snapshot checksum mismatch")
	}
	r := bytes.NewReader(body[8:])
	for table := range tables {
		var count uint32
		if err := binary.Read(r, binary.BigEndian, &count); err != nil || uint64(count) > uint64(r.Len()/10) {
			return tables, errors.New("invalid Auth snapshot record count")
		}
		var previous []byte
		for i := uint32(0); i < count; i++ {
			var keySize, valueSize uint32
			if binary.Read(r, binary.BigEndian, &keySize) != nil || binary.Read(r, binary.BigEndian, &valueSize) != nil || keySize == 0 || valueSize == 0 || uint64(keySize)+uint64(valueSize) > uint64(r.Len()) {
				return tables, errors.New("invalid Auth snapshot record length")
			}
			key, value := make([]byte, int(keySize)), make([]byte, int(valueSize))
			_, _ = io.ReadFull(r, key)
			_, _ = io.ReadFull(r, value)
			if previous != nil && bytes.Compare(previous, key) >= 0 {
				return tables, errors.New("Auth snapshot records are not ordered")
			}
			previous = key
			tables[table] = append(tables[table], authSnapshotRecord{key, value})
		}
	}
	if r.Len() != 0 {
		return tables, errors.New("Auth snapshot contains trailing data")
	}
	return tables, nil
}

func (s *Server) restoreAuthoritySnapshot(ctx context.Context, cut authority.SnapshotDomain) error {
	if err := validateAuthSnapshotCut(cut); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tables, err := decodeAuthAuthoritySnapshot(cut.Payload)
	if err != nil {
		return err
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if s.closed.Load() {
		return errors.New("Auth closed")
	}
	proof, scoped, err := authority.SnapshotStartupReplay(ctx, cut)
	if err != nil {
		return err
	}
	if scoped {
		if err := s.verifyAuthorityStartupReplay(ctx, cut, tables, proof); err != nil {
			return err
		}
		return ctx.Err()
	}
	var next *stateSnapshot
	err = s.db.Update(func(tx *bolt.Tx) error {
		current, err := validateAuthSnapshotState(ctx, tx)
		if err != nil {
			return err
		}
		var oldMarker appliedRecord
		if raw := tx.Bucket(metaBucket).Get(appliedKey); raw != nil {
			if err := decodeRecord(raw, &oldMarker); err != nil {
				return err
			}
		}
		oldRevocations := make([]Revocation, 0)
		if err := tx.Bucket(revocationBucket).ForEach(func(_, value []byte) error {
			var record Revocation
			if err := decodeRecord(value, &record); err != nil {
				return err
			}
			oldRevocations = append(oldRevocations, record)
			return nil
		}); err != nil {
			return err
		}
		for table, name := range authSnapshotBuckets {
			if err := tx.DeleteBucket(name); err != nil {
				return err
			}
			bucket, err := tx.CreateBucket(name)
			if err != nil {
				return err
			}
			for _, record := range tables[table] {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := bucket.Put(record.key, record.value); err != nil {
					return err
				}
			}
		}
		next, err = validateAuthSnapshotState(ctx, tx)
		if err != nil {
			return err
		}
		if next.sequence != cut.Applied || next.header.Generation != s.state || current.header.Generation != next.header.Generation || current.header.MetaNodeID != next.header.MetaNodeID || !sameSeedNodeKeys(current.header.NodeKeys, next.header.NodeKeys) {
			return errors.New("Auth snapshot generation, signing identity or watermark mismatch")
		}
		if current.sequence > next.sequence {
			// HashiCorp startup may replay a verified older snapshot before its
			// retained committed tail. Keep newer native state intact; the
			// Authority remains inactive until tail replay reaches its watermark
			// and Auth.Apply verifies the original last-payload hash. Runtime
			// Authority restore independently rejects a backward journal cut.
			if err := validateAuthSnapshotAdvance(next, current); err != nil {
				return err
			}
			if len(tables[3]) > len(oldRevocations) {
				return errors.New("Auth snapshot revocations are not a native prefix")
			}
			for i, row := range tables[3] {
				var candidate Revocation
				if err := decodeRecord(row.value, &candidate); err != nil || candidate != oldRevocations[i] {
					return errors.New("Auth snapshot contradicts the newer native revocation prefix")
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			// Returning this private sentinel rolls the inspection transaction
			// back. Neither durable records nor the published pointer changes.
			return errAuthSnapshotRetainAhead
		}
		if err := validateAuthSnapshotAdvance(current, next); err != nil {
			return err
		}
		for _, old := range oldRevocations {
			var candidate Revocation
			if err := decodeRecord(tx.Bucket(revocationBucket).Get(sequenceKey(old.Sequence)), &candidate); err != nil || old != candidate {
				return errors.New("Auth snapshot contradicts the native revocation prefix")
			}
		}
		if current.sequence == next.sequence {
			var marker appliedRecord
			if raw := tx.Bucket(metaBucket).Get(appliedKey); raw != nil {
				if err := decodeRecord(raw, &marker); err != nil {
					return err
				}
			}
			if marker != oldMarker || len(oldRevocations) != len(tables[3]) || !reflect.DeepEqual(current.header, next.header) || !reflect.DeepEqual(current.namespaces, next.namespaces) || !reflect.DeepEqual(current.credentials, next.credentials) {
				return errors.New("Auth snapshot conflicts with the existing native cut")
			}
		}
		return ctx.Err()
	})
	if errors.Is(err, errAuthSnapshotRetainAhead) {
		return nil
	}
	if err == nil {
		s.snapshot.Store(next)
	}
	return err
}

func validateAuthSnapshotAdvance(older, newer *stateSnapshot) error {
	if older.header.MultiUser && !newer.header.MultiUser {
		return errors.New("Auth snapshot would downgrade multi-user policy")
	}
	for id, old := range older.namespaces {
		candidate, exists := newer.namespaces[id]
		if older.sequence != 0 && (!exists || candidate.Revision < old.Revision || candidate.Revision == old.Revision && !reflect.DeepEqual(old, candidate)) {
			return errors.New("Auth snapshot contradicts namespace history")
		}
	}
	for ak, old := range older.credentials {
		candidate, exists := newer.credentials[ak]
		if older.sequence != 0 && (!exists || candidate.Info.Revision < old.Info.Revision || candidate.Info.Revision == old.Info.Revision && !reflect.DeepEqual(old, candidate)) {
			return errors.New("Auth snapshot contradicts credential history")
		}
		if old.Info.Retired && (!exists || !candidate.Info.Retired || !candidate.Info.Disabled || candidate.Secret != "" || candidate.Info.Revision < old.Info.Revision) {
			return errors.New("Auth snapshot would revive or erase a retired identity")
		}
		if old.Info.Disabled && (!exists || !candidate.Info.Disabled) {
			return errors.New("Auth snapshot would revive or erase a disabled identity")
		}
		if old.Deleted && (!exists || !candidate.Deleted || candidate.Secret != "" || candidate.Info.Revision < old.Info.Revision) {
			return errors.New("Auth snapshot would revive or erase a deleted identity")
		}
	}
	return nil
}

func validateAuthSnapshotState(ctx context.Context, tx *bolt.Tx) (*stateSnapshot, error) {
	state, err := readSnapshot(tx)
	if err != nil {
		return nil, err
	}
	if len(state.namespaces) > 1 && !state.header.MultiUser {
		return nil, errors.New("Auth snapshot named namespaces require multi-user policy")
	}
	if err := tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
		known := false
		for _, expected := range authSnapshotBuckets {
			known = known || bytes.Equal(name, expected)
		}
		if !known {
			return errors.New("unexpected Auth snapshot table")
		}
		return bucket.ForEach(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if value == nil {
				return errors.New("nested Auth snapshot bucket")
			}
			if bytes.Equal(name, metaBucket) && !bytes.Equal(key, headerKey) && !bytes.Equal(key, appliedKey) && !bytes.Equal(key, revocationKey) {
				return errors.New("unexpected Auth snapshot metadata")
			}
			return nil
		})
	}); err != nil {
		return nil, err
	}
	var last uint64
	latest := map[string]Revocation{}
	if err := tx.Bucket(revocationBucket).ForEach(func(key, value []byte) error {
		var record Revocation
		if err := decodeRecord(value, &record); err != nil {
			return err
		}
		if record.Sequence != last+1 || !bytes.Equal(key, sequenceKey(record.Sequence)) || record.AK == "" || record.Revision == 0 {
			return errors.New("invalid Auth snapshot revocation prefix")
		}
		if previous, ok := latest[record.AK]; ok && previous.Revision >= record.Revision {
			return errors.New("Auth snapshot credential revocation revisions are not increasing")
		}
		latest[record.AK] = record
		last = record.Sequence
		return ctx.Err()
	}); err != nil {
		return nil, err
	}
	var watermark uint64
	if raw := tx.Bucket(metaBucket).Get(revocationKey); raw != nil {
		if err := decodeRecord(raw, &watermark); err != nil {
			return nil, err
		}
	}
	if last != watermark {
		return nil, fmt.Errorf("Auth snapshot revocation watermark %d differs from prefix %d", watermark, last)
	}
	for ak, revocation := range latest {
		credential, ok := state.credentials[ak]
		disabled := credential.Deleted || credential.Info.Disabled || credential.Info.Retired
		if isUser(credential.Info.Roles) {
			disabled = disabled || state.namespaces[credential.Info.NamespaceID].Disabled
		}
		if !ok || credential.Info.Revision != revocation.Revision || disabled != revocation.Disabled {
			return nil, errors.New("Auth snapshot credential contradicts its latest revocation")
		}
	}
	return state, nil
}
