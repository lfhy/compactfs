package clusterruntime

import (
	"context"
	"fmt"
	"strings"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpTargetStateInventoryReader is a caller-owned, read-only adapter
// from a complete target state-directory map to the aggregate inventory
// digest consumed by strict target-stop completions. The map is copied at
// construction; every Read call re-inspects all files so state drift, symlink
// replacement, identity changes and missing stores fail closed.
type HashiCorpTargetStateInventoryReader struct {
	target      cm.HashiCorpTargetManifest
	directories map[string]string
	now         func() time.Time
}

// NewHashiCorpTargetStateInventoryReader validates the target/member binding
// without reading state directories. Inspection is intentionally deferred to
// Read so a caller can construct supervisors before the stop-all boundary and
// collect inventory only after every target-owned stopped marker is present.
func NewHashiCorpTargetStateInventoryReader(target cm.HashiCorpTargetManifest, directories map[string]string, now func() time.Time) (HashiCorpTargetStateInventoryReader, error) {
	var reader HashiCorpTargetStateInventoryReader
	if err := cm.ValidateHashiCorpTargetManifest(target); err != nil {
		return reader, fmt.Errorf("%w: validate target manifest for inventory reader: %v", ErrMigrationRolloutProof, err)
	}
	if len(directories) != len(target.Members) {
		return reader, fmt.Errorf("%w: inventory reader directory map has %d members, want %d", ErrMigrationRolloutProof, len(directories), len(target.Members))
	}
	known := make(map[string]struct{}, len(target.Members))
	for _, member := range target.Members {
		known[member.NodeID] = struct{}{}
		if strings.TrimSpace(directories[member.NodeID]) == "" {
			return reader, fmt.Errorf("%w: inventory reader directory for member %q is empty", ErrMigrationRolloutProof, member.NodeID)
		}
	}
	for memberID := range directories {
		if _, ok := known[memberID]; !ok {
			return reader, fmt.Errorf("%w: inventory reader has unknown member %q", ErrMigrationRolloutProof, memberID)
		}
	}
	target.Members = append([]cm.HashiCorpTargetMember(nil), target.Members...)
	reader.target = target
	reader.directories = make(map[string]string, len(directories))
	for memberID, directory := range directories {
		reader.directories[memberID] = directory
	}
	reader.now = now
	if reader.now == nil {
		reader.now = func() time.Time { return time.Now().UTC() }
	}
	return reader, nil
}

// Read performs one complete local inventory pass and returns both the full
// aggregate SHA-256 digest and the stable target-state projection. The full
// digest is the byte-reproduction baseline for control copies; the stable
// projection excludes volatile Raft bytes so a later stop can be bound to the
// prepare-time inventory. Both exclude the inventory timestamp, so a retry can
// compare equivalent state without coordinating wall-clock values.
func (r HashiCorpTargetStateInventoryReader) Read(ctx context.Context) (cm.HashiCorpTargetStateDigests, error) {
	var zero cm.HashiCorpTargetStateDigests
	if ctx == nil {
		return zero, fmt.Errorf("%w: target inventory reader context is nil", ErrMigrationRolloutState)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	inventory, err := cm.InspectHashiCorpTargetState(r.target, r.directories, r.now())
	if err != nil {
		return zero, fmt.Errorf("%w: inspect stopped target state: %v", ErrMigrationRolloutProof, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	digest, err := cm.HashiCorpTargetStateInventorySHA256(r.target, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: hash stopped target state inventory: %v", ErrMigrationRolloutProof, err)
	}
	stableDigest, err := cm.HashiCorpTargetStateStableSHA256(r.target, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: hash stopped target stable projection: %v", ErrMigrationRolloutProof, err)
	}
	return cm.HashiCorpTargetStateDigests{InventorySHA256: digest, StableSHA256: stableDigest}, nil
}
