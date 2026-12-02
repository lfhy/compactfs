package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/chunk"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"go.etcd.io/bbolt"
)

// MaxApplyBatch is the native range limit shared with Authority grouping. A
// future change to the Authority limit cannot leave committed commands that
// this callback deterministically refuses forever.
const MaxApplyBatch = clustermeta.MaxTransactBatchEntries

// ApplyBatch is the explicit native range edge registered with Authority. Every
// payload is independently validated before the transaction starts. The whole
// range then writes one bbolt transaction and one explicit Sync; volumes and the
// sequence frontier are published to readers only after that barrier. A failed
// Sync confirms no command durable and fails routing closed; it does not claim
// that unflushed pages were never physically written. Recovery rebuilds native
// state and ordinary scalar Apply replays the exact committed prefix.
func (s *Store) ApplyBatch(ctx context.Context, commands []clustermeta.BatchCommand) error {
	if len(commands) < 1 || len(commands) > MaxApplyBatch {
		return errors.New("invalid native placement apply batch width")
	}
	if err := s.beginAuthorityApply(ctx); err != nil {
		return err
	}
	defer s.endOperation()
	return s.applyCommands(ctx, commands)
}

type indexMutationCommand struct {
	sequence uint64
	mutation indexMutation
}

func (s *Store) applyCommands(ctx context.Context, commands []clustermeta.BatchCommand) error {
	parsed := make([]indexMutationCommand, len(commands))
	for i, command := range commands {
		var m indexMutation
		if len(command.Payload) > 64<<10 || json.Unmarshal(command.Payload, &m) != nil || m.Version != 1 {
			return errors.New("invalid replicated object-index mutation")
		}
		objectMutation := m.Record != nil || m.Delete
		if !m.Init && !objectMutation && m.Volume == nil {
			return errors.New("missing index or volume mutation")
		}
		if objectMutation {
			namespace, _, err := splitScopedKey(m.Key)
			if err != nil {
				return err
			}
			if m.Record != nil && (s.validateRecord(*m.Record) != nil || m.Record.Descriptor.NamespaceID != namespace || m.Delete) {
				return clusterdata.ErrIntegrity
			}
		}
		if m.Volume != nil && validateVolume(*m.Volume) != nil {
			return clusterdata.ErrIntegrity
		}
		if command.Sequence == 0 {
			return errors.New("native placement range requires positive sequences")
		}
		if i > 0 && (command.Sequence != parsed[i-1].sequence+1 || command.Previous != parsed[i-1].sequence) {
			return errors.New("native placement range is not contiguous")
		}
		parsed[i] = indexMutationCommand{sequence: command.Sequence, mutation: m}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Serialize Sync and RAM publication with native commits so another Apply
	// cannot publish a newer route and then be overwritten by this older one.
	if err := s.lockApply(ctx); err != nil {
		return err
	}
	defer s.unlockApply()
	if s.routingError() != nil {
		if err := s.syncIndex(); err != nil {
			return s.failRouting(err)
		}
		if err := s.loadVolumes(); err != nil {
			return s.failRouting(err)
		}
	}
	changed := make(map[string]DataVolume)
	appliedCount := 0
	var lastIdentity string
	err := s.db.Update(func(tx *bbolt.Tx) error {
		var marker uint64
		if raw := tx.Bucket(formatBucket).Get([]byte("authority-sequence")); len(raw) == 8 {
			marker = binary.BigEndian.Uint64(raw)
		}
		if parsed[0].sequence > marker && commands[0].Previous != marker {
			return fmt.Errorf("native placement range has a domain gap: first=%d previous=%d marker=%d: %w", parsed[0].sequence, commands[0].Previous, marker, clustermeta.ErrSequence)
		}
		for _, command := range parsed {
			if err := ctx.Err(); err != nil {
				return err
			}
			applied, writeIdentity, identity, err := s.applyMutationTx(tx, command.sequence, command.mutation, changed)
			if err != nil {
				return err
			}
			if applied {
				appliedCount++
			}
			if writeIdentity {
				lastIdentity = identity
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.syncIndex(); err != nil {
		return s.failRouting(err)
	}
	if appliedCount > 0 {
		s.mutationEpoch.Add(1)
		for _, v := range changed {
			s.publishVolume(v)
		}
		if lastIdentity != "" {
			s.identityMu.Lock()
			s.identity = lastIdentity
			s.identityMu.Unlock()
		}
	}
	return nil
}

// applyMutationTx is the transaction-local body of the original scalar Apply.
// It returns whether this exact sequence changed native state and whether the
// durable identity must be published after the caller's single Sync.
func (s *Store) applyMutationTx(tx *bbolt.Tx, sequence uint64, m indexMutation, changed map[string]DataVolume) (bool, bool, string, error) {
	f := tx.Bucket(formatBucket)
	if last := f.Get([]byte("authority-sequence")); len(last) == 8 && sequence > 0 && sequence <= binary.BigEndian.Uint64(last) {
		return false, false, "", nil
	}
	s.identityMu.RLock()
	pinnedIdentity, localIdentity := s.identityPinned, s.identity
	s.identityMu.RUnlock()
	writeIdentity := m.Identity != "" && (!pinnedIdentity || m.Identity == localIdentity)
	b := tx.Bucket(objectsBucket)
	if (m.Record != nil || m.Delete) && m.Expected != "" && chunk.Hash(b.Get([]byte(m.Key))) != m.Expected {
		return false, false, "", ErrPlacementChanged
	}
	if m.Volume != nil {
		v := *m.Volume
		vb := tx.Bucket(volumesBucket)
		old := vb.Get([]byte(v.ID))
		encoded, err := json.Marshal(v)
		if err != nil {
			return false, false, "", err
		}
		if m.VolumeExpected != "" {
			if old == nil || chunk.Hash(old) != m.VolumeExpected {
				return false, false, "", ErrPlacementChanged
			}
			previous, err := volumeInTx(tx, v.ID)
			if err != nil || previous.NamespaceID != v.NamespaceID {
				return false, false, "", clusterdata.ErrIntegrity
			}
		} else if old != nil && !bytes.Equal(old, encoded) {
			return false, false, "", ErrPlacementChanged
		}
		if err := vb.Put([]byte(v.ID), encoded); err != nil {
			return false, false, "", err
		}
		changed[v.ID] = v
	}
	if m.Record != nil || m.Delete {
		oldBytes := b.Get([]byte(m.Key))
		var old Record
		if oldBytes != nil {
			if json.Unmarshal(oldBytes, &old) != nil || s.validateRecord(old) != nil {
				return false, false, "", clusterdata.ErrIntegrity
			}
		}
		unchanged := m.Record != nil && oldBytes != nil && sameStoredRecord(old, *m.Record)
		if !unchanged {
			if oldBytes != nil {
				v, err := accountRecord(tx, old, -1)
				if err != nil {
					return false, false, "", err
				}
				changed[v.ID] = v
			}
			if m.Delete {
				if err := b.Delete([]byte(m.Key)); err != nil {
					return false, false, "", err
				}
			} else {
				v, err := volumeInTx(tx, m.Record.DataVolumeID)
				if err != nil {
					return false, false, "", err
				}
				if m.VolumeEpoch != 0 && (v.Epoch != m.VolumeEpoch || v.Objects >= s.cfg.DataVolumeObjects || m.Record.Descriptor.EncodedSize > s.cfg.DataVolumeBytes-v.EncodedBytes) {
					return false, false, "", ErrPlacementChanged
				}
				v, err = accountRecord(tx, *m.Record, 1)
				if err != nil {
					return false, false, "", err
				}
				changed[v.ID] = v
				data, err := marshalStoredRecord(*m.Record)
				if err != nil {
					return false, false, "", err
				}
				if err := b.Put([]byte(m.Key), data); err != nil {
					return false, false, "", err
				}
			}
		}
	}
	if writeIdentity {
		if err := f.Put([]byte("storage-identity"), []byte(m.Identity)); err != nil {
			return false, false, "", err
		}
	}
	if sequence > 0 {
		var seq [8]byte
		binary.BigEndian.PutUint64(seq[:], sequence)
		if err := f.Put([]byte("authority-sequence"), seq[:]); err != nil {
			return false, false, "", err
		}
	}
	return true, writeIdentity, m.Identity, nil
}
