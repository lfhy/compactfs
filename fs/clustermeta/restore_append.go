package clustermeta

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

var restoreBatchKey = []byte("offline-restore-batch-v1")

// DomainMutation is an already determined state-machine change, never a
// callback which re-evaluates filesystem state during replica replay.
type DomainMutation struct {
	Domain  string
	Payload []byte
}

type restoreBatchState struct {
	Version      int    `json:"version"`
	Epoch        uint64 `json:"epoch"`
	Incarnation  string `json:"incarnation"`
	BaseSequence uint64 `json:"base_sequence"`
	Digest       string `json:"digest,omitempty"`
	Count        int    `json:"count"`
	Complete     bool   `json:"complete"`
}

func checkRestoreComplete(tx *bolt.Tx) error {
	bucket := tx.Bucket(stateBucket)
	if bucket == nil {
		return ErrDiverged
	}
	body := bucket.Get(restoreBatchKey)
	if body == nil {
		return nil
	}
	var batch restoreBatchState
	if err := json.Unmarshal(body, &batch); err != nil {
		return err
	}
	if batch.Version != 1 || !batch.Complete {
		return fmt.Errorf("%w: offline restore batch is not sealed", ErrNotReady)
	}
	return nil
}

func mutationDigest(mutations []DomainMutation) string {
	hash := xxh3.New()
	var size [8]byte
	for _, mutation := range mutations {
		binary.BigEndian.PutUint64(size[:], uint64(len(mutation.Domain)))
		_, _ = hash.Write(size[:])
		_, _ = hash.WriteString(mutation.Domain)
		binary.BigEndian.PutUint64(size[:], uint64(len(mutation.Payload)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(mutation.Payload)
	}
	digest := hash.Sum128().Bytes()
	return hex.EncodeToString(digest[:])
}

// AppendRestoreRecords appends one offline batch to a full retained journal
// copied by RestoreRecord(..., AppendRecords:true). All domains and native
// watermarks must already be registered against copies of the current DBs.
// It deliberately requires no peer: the destination remains unpublished and
// inactive until a fresh consensus group replays the full WAL and activates.
// A crash is resumed using the identical complete batch; committed entries and
// applied markers are never erased. An ordinary inactive leader cannot use it.
func (a *Authority) AppendRestoreRecords(ctx context.Context, mutations []DomainMutation) error {
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	s, raft := a.snapshotState()
	a.mu.RLock()
	peer := a.peer
	for domain := range s.DomainApplied {
		if a.domains[domain] == nil || a.watermarks[domain] == nil {
			a.mu.RUnlock()
			return fmt.Errorf("%w: historical domain %s not fully registered", ErrDiverged, domain)
		}
	}
	for _, mutation := range mutations {
		if mutation.Domain == "" || a.domains[mutation.Domain] == nil || a.watermarks[mutation.Domain] == nil || len(mutation.Payload) > a.cfg.MaxEntryBytes {
			a.mu.RUnlock()
			return errors.New("offline restore requires registered domains, durable watermarks and bounded payloads")
		}
	}
	a.mu.RUnlock()
	if s.Role != Leader || s.Active || s.Ready || peer != nil || raft != nil {
		return ErrNotReady
	}
	var batch restoreBatchState
	if err := a.db.View(func(tx *bolt.Tx) error {
		body := tx.Bucket(stateBucket).Get(restoreBatchKey)
		if body == nil {
			return errors.New("offline append requires RestoreRecord AppendRecords destination")
		}
		return json.Unmarshal(body, &batch)
	}); err != nil {
		return err
	}
	if batch.Version != 1 || batch.Epoch != s.Epoch || batch.Incarnation != s.Incarnation || batch.BaseSequence > s.Last {
		return ErrDiverged
	}
	digest := mutationDigest(mutations)
	if batch.Digest != "" && (batch.Digest != digest || batch.Count != len(mutations)) {
		return fmt.Errorf("%w: offline restore batch differs from durable plan", ErrDiverged)
	}
	if batch.Complete {
		return nil
	}
	if uint64(len(mutations)) > ^uint64(0)-batch.BaseSequence || s.Last > batch.BaseSequence+uint64(len(mutations)) {
		return ErrSequence
	}
	if batch.Digest == "" {
		if s.Pending || s.Last != batch.BaseSequence || s.Applied != s.Committed || s.Committed != s.Last {
			return ErrIndeterminate
		}
		if err := a.validateWatermarks(ctx); err != nil {
			return err
		}
		batch.Digest, batch.Count = digest, len(mutations)
		if err := a.saveRestoreBatch(batch); err != nil {
			return err
		}
	}
	for i, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return err
		}
		sequence := batch.BaseSequence + uint64(i) + 1
		s = a.Status()
		var entry Entry
		if sequence <= s.Last {
			var err error
			entry, err = a.getEntry(sequence)
			if err != nil {
				return err
			}
			if entry.Domain != mutation.Domain || !bytes.Equal(entry.Payload, mutation.Payload) || entry.Epoch != batch.Epoch || entry.Incarnation != batch.Incarnation || entry.Decision == "abort" {
				return ErrDiverged
			}
		} else {
			if s.Pending || s.Last != s.Committed || s.Last != s.Applied {
				return ErrIndeterminate
			}
			entry = Entry{Sequence: sequence, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: mutation.Domain, Payload: append([]byte(nil), mutation.Payload...), Previous: s.HeadHash}
			entry.Hash = entryHash(entry)
			if err := a.storeEntry(entry); err != nil {
				return a.block(err)
			}
		}
		if entry.Decision == "" {
			entry.Decision = "commit"
			if err := a.storeEntry(entry); err != nil {
				return a.block(err)
			}
		} else if entry.Decision != "commit" {
			return ErrDiverged
		}
		// A durable decision must finish under an authority-owned deadline, even
		// if the operator cancels the restore immediately after the WAL fsync.
		if sequence > a.Status().Applied {
			finish, cancel := context.WithTimeout(context.Background(), a.cfg.ReplicationTimeout)
			err := a.applyEntry(finish, entry)
			cancel()
			if err != nil {
				return a.block(err)
			}
		}
	}
	if err := a.validateWatermarks(ctx); err != nil {
		return a.block(err)
	}
	batch.Complete = true
	return a.saveRestoreBatch(batch)
}

func (a *Authority) saveRestoreBatch(batch restoreBatchState) error {
	body, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	return a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(stateBucket).Put(restoreBatchKey, body) })
}
