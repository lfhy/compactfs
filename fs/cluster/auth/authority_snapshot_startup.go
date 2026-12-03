package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	bolt "go.etcd.io/bbolt"
)

// verifyAuthorityStartupReplay runs with the live applyMu held. Restore obtains
// its image-bound startup proof from Authority; the separate online verifier
// validates an explicit replay DTO before reusing this private reconstruction.
// No live Apply, mutationMu, RPC or Authority admission is entered here. The
// active database and published pointer remain untouched, including on failure.
func (s *Server) verifyAuthorityStartupReplay(ctx context.Context, cut authority.SnapshotDomain, tables authSnapshotTables, proof authority.SnapshotStartupReplayProof) (err error) {
	if proof.Version != 1 || proof.Applied < cut.Applied {
		return errors.New("invalid Auth startup replay cut")
	}
	previous := cut.Applied
	for _, entry := range proof.Entries {
		if entry.Domain != "auth" || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > proof.Applied {
			return errors.New("invalid Auth startup replay entry")
		}
		previous = entry.Sequence
	}
	if previous != proof.Applied {
		return errors.New("incomplete Auth startup replay tail")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.MkdirTemp("", ".compactfs-auth-startup-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(root)) }()
	db, err := bolt.Open(filepath.Join(root, "auth.db"), 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	var base *stateSnapshot
	err = db.Update(func(tx *bolt.Tx) error {
		for table, name := range authSnapshotBuckets {
			bucket, err := tx.CreateBucket(name)
			if err != nil {
				return err
			}
			for _, row := range tables[table] {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := bucket.Put(row.key, row.value); err != nil {
					return err
				}
			}
		}
		var err error
		base, err = validateAuthSnapshotState(ctx, tx)
		return err
	})
	if err != nil {
		return fmt.Errorf("validate Auth startup base: %w", err)
	}
	if base.sequence != cut.Applied || base.header.Generation != s.state {
		return errors.New("Auth startup base generation or watermark differs")
	}
	shadow := &Server{db: db, state: s.state}
	shadow.snapshot.Store(base)
	for _, entry := range proof.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The original Apply owns only the private shadow's applyMu and native
		// transaction, retaining its mutation, marker/hash and Sync semantics.
		if err := shadow.Apply(ctx, entry.Sequence, entry.Payload); err != nil {
			return fmt.Errorf("reconstruct Auth startup sequence %d: %w", entry.Sequence, err)
		}
	}
	expected, expectedState, err := captureAuthStartupTables(ctx, db, proof.Applied)
	if err != nil {
		return fmt.Errorf("validate reconstructed Auth startup state: %w", err)
	}
	actual, actualState, err := captureAuthStartupTables(ctx, s.db, proof.Applied)
	if err != nil {
		return fmt.Errorf("validate current Auth startup state: %w", err)
	}
	if !sameAuthStartupTables(expected, actual) {
		return errors.New("Auth startup native contents differ from snapshot and committed tail")
	}
	if !sameAuthStartupState(expectedState, actualState) || !sameAuthStartupState(actualState, s.snapshot.Load()) {
		return errors.New("Auth startup published state differs from complete native contents")
	}
	return ctx.Err()
}

// captureAuthStartupTables validates the whole schema and returns the original
// four tables under the existing 32 MiB native snapshot bound. It includes the
// original applied payload hash, all secrets, retirements and revocation rows.
func captureAuthStartupTables(ctx context.Context, db *bolt.DB, applied uint64) (tables authSnapshotTables, state *stateSnapshot, err error) {
	err = db.View(func(tx *bolt.Tx) error {
		var err error
		state, err = validateAuthSnapshotState(ctx, tx)
		if err != nil {
			return err
		}
		payload, err := encodeAuthSnapshotTx(ctx, tx, authority.SnapshotDomain{Version: authority.SnapshotDomainVersion, Domain: "auth", Applied: applied}, maxAuthoritySnapshotBytes)
		if err != nil {
			return err
		}
		tables, err = decodeAuthAuthoritySnapshot(payload)
		return err
	})
	if err != nil {
		return authSnapshotTables{}, nil, err
	}
	return tables, state, nil
}

func sameAuthStartupTables(expected, actual authSnapshotTables) bool {
	for table, rows := range expected {
		if len(rows) != len(actual[table]) {
			return false
		}
		for index, row := range rows {
			got := actual[table][index]
			if !bytes.Equal(row.key, got.key) {
				return false
			}
			// Gob type IDs depend on process-wide registration order, and
			// header.NodeKeys also has map ordering. Compare the complete fixed
			// schema record, never its physical Gob encoding. Original snapshot
			// and Authority command bytes remain independently hash-bound.
			wantRecord, gotRecord := authStartupRecord(table, row.key), authStartupRecord(table, got.key)
			if wantRecord == nil || gotRecord == nil || decodeRecord(row.value, wantRecord) != nil || decodeRecord(got.value, gotRecord) != nil || !reflect.DeepEqual(wantRecord, gotRecord) {
				return false
			}
		}
	}
	return true
}

// This list covers every v2 native record, using its full storage struct so
// marker hashes, secrets, keys, recovery audit, retirements and revocations are
// all compared. Schema/key/version validation happens before this comparison.
func authStartupRecord(table int, key []byte) any {
	switch table {
	case 0:
		switch {
		case bytes.Equal(key, headerKey):
			return &storeHeader{}
		case bytes.Equal(key, appliedKey):
			return &appliedRecord{}
		case bytes.Equal(key, revocationKey):
			return new(uint64)
		}
	case 1:
		return &namespaceRecord{}
	case 2:
		return &credentialRecord{}
	case 3:
		return &Revocation{}
	}
	return nil
}

func sameAuthStartupState(a, b *stateSnapshot) bool {
	// policy contains an expiry-dependent derived index. Persisted credential
	// fields, including expiry, are compared in full and lookup rechecks them.
	return a != nil && b != nil && a.sequence == b.sequence && reflect.DeepEqual(a.header, b.header) && reflect.DeepEqual(a.namespaces, b.namespaces) && reflect.DeepEqual(a.credentials, b.credentials)
}
