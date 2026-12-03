package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// InitializationReplicationEntry is an owned, committed namespace command.
// It carries no Authority admission or serving permission by itself.
type InitializationReplicationEntry struct {
	Sequence uint64
	Payload  []byte
}

// ClassifyInitializationReplication recognizes the deliberately narrow v1
// namespace initialization effects profile. It fully validates an independently
// staged source image, then accepts only canonical empty v6 batches and one
// missing backend-identity insertion per already materialized source namespace.
// Every command is checked separately: a business write followed by its inverse
// is rejected. The live engine is never opened or changed. The caller must also
// independently verify the complete source+tail against its current native cut.
func ClassifyInitializationReplication(ctx context.Context, image []byte, expected NamespaceExpectation, limits NamespaceLimits, entries []InitializationReplicationEntry) (backendSHA256 string, err error) {
	defer func() {
		if err != nil {
			backendSHA256 = ""
		}
	}()
	if err = ctx.Err(); err != nil {
		return "", err
	}
	if err = validateNamespaceExpectation(expected); err != nil {
		return "", err
	}
	limits, err = namespaceLimits(limits)
	if err != nil {
		return "", err
	}
	if len(image) == 0 || int64(len(image)) > limits.MaxBytes || expected.Bytes != int64(len(image)) || expected.SHA256 == "" || expected.AppliedSequence == 0 {
		return "", errors.New("initialization namespace source requires bounded bytes, SHA256 and a materialized applied marker")
	}
	digest := sha256.Sum256(image)
	if !strings.EqualFold(hex.EncodeToString(digest[:]), expected.SHA256) {
		return "", errors.New("initialization namespace source SHA256 mismatch")
	}
	if len(entries) > limits.MaxRecords {
		return "", errors.New("initialization namespace command count exceeds limit")
	}
	// A legal command contains at most one bounded identity insertion. Check
	// this before JSON decoding, independently of the enclosing observation cap.
	var payloadBytes int64
	for _, entry := range entries {
		if len(entry.Payload) == 0 || len(entry.Payload) > 16<<10 {
			return "", errors.New("initialization namespace command exceeds narrow profile bound")
		}
		payloadBytes += int64(len(entry.Payload))
		if payloadBytes > limits.MaxBytes {
			return "", errors.New("initialization namespace commands exceed byte limit")
		}
	}
	staged, err := os.CreateTemp("", ".compactfs-namespace-initialization-*")
	if err != nil {
		return "", err
	}
	path := staged.Name()
	defer func() { err = errors.Join(err, os.Remove(path)) }()
	if _, err = io.Copy(staged, contextReader{ctx, bytes.NewReader(image)}); err != nil {
		return "", errors.Join(err, staged.Close())
	}
	if err = staged.Close(); err != nil {
		return "", err
	}
	source, base, names, _, _, err := inspectValidatedImage(ctx, path, expected, limits)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	// ReadReplicatedSequence treats a missing marker as zero for legacy engines;
	// this profile instead requires the exact source marker to physically exist.
	if err = base.View(ctx, func(tx ReadTx) error {
		value, readErr := tx.Get(replicatedMarkerBucket, []byte(expected.Domain))
		if readErr != nil {
			return readErr
		}
		if len(value) != 8 || binary.BigEndian.Uint64(value) != expected.AppliedSequence {
			return errors.New("initialization source marker mismatch")
		}
		return nil
	}); err != nil {
		return "", err
	}
	type identityState struct {
		value         []byte
		found, chunks bool
	}
	roots := make(map[string]*identityState, len(names))
	for _, id := range namespaceIDs(names) {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		scoped, scopeErr := Scope(base, id)
		if scopeErr != nil {
			return "", scopeErr
		}
		identity := &identityState{}
		if err = scoped.View(ctx, func(tx ReadTx) error {
			value, readErr := tx.Get([]byte(formatBucket), []byte(backendIdentityKey))
			if readErr == nil {
				identity.value, identity.found = bytes.Clone(value), true
			} else if !errors.Is(readErr, ErrNotFound) {
				return readErr
			}
			return tx.ForEach([]byte(chunksBucket), nil, func(_, _ []byte) error { identity.chunks = true; return ctx.Err() })
		}); err != nil {
			return "", err
		}
		roots[string(append(namespaceScopePrefix(id), []byte(formatBucket)...))] = identity
	}
	previous := expected.AppliedSequence
	for _, entry := range entries {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		if entry.Sequence <= previous {
			return "", errors.New("initialization namespace sequence does not advance")
		}
		previous = entry.Sequence
		var batch replicatedBatch
		if err = json.Unmarshal(entry.Payload, &batch); err != nil {
			return "", err
		}
		canonical, marshalErr := json.Marshal(batch)
		if marshalErr != nil {
			return "", marshalErr
		}
		if !bytes.Equal(canonical, entry.Payload) || batch.Version != replicatedBatchVersion {
			return "", errors.New("initialization namespace command is not canonical v6")
		}
		if batch.Operations == nil {
			continue
		}
		if len(batch.Operations) != 1 {
			return "", errors.New("initialization namespace command is not an empty batch or one identity insertion")
		}
		operation := batch.Operations[0]
		identity, known := roots[string(operation.Bucket)]
		if !known || !bytes.Equal(operation.Key, []byte(backendIdentityKey)) || operation.Delete || len(operation.Value) == 0 || len(operation.Value) > 1024 {
			return "", fmt.Errorf("initialization namespace sequence %d changes a non-initialization record", entry.Sequence)
		}
		if identity.found || identity.chunks {
			return "", errors.New("initialization namespace identity insertion requires a missing identity and no source chunks")
		}
		identity.value, identity.found = bytes.Clone(operation.Value), true
	}
	var identity []byte
	for _, state := range roots {
		if !state.found || len(state.value) == 0 || len(state.value) > 1024 {
			return "", errors.New("initialization namespace lacks a nonempty backend identity")
		}
		if identity == nil {
			identity = state.value
		} else if !bytes.Equal(identity, state.value) {
			return "", errors.New("initialization namespace backend identities disagree")
		}
	}
	if len(identity) == 0 {
		return "", errors.New("initialization namespace source has no namespace roots")
	}
	if err = ctx.Err(); err != nil {
		return "", err
	}
	identityDigest := sha256.Sum256(identity)
	return hex.EncodeToString(identityDigest[:]), nil
}
