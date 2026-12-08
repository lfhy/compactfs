package clusterruntime

// Started-rollback control roots are byte-identical copies of the stopped
// target Authority roots. They exist because opening a target root through
// --authority-control-only starts HashiCorp Raft and rewrites its state; the
// stopped originals must stay untouched until quarantine has verified the
// post-stop inventory. The copy must include the Authority journal and
// target manifest beside `hashicorp/`, because control-only startup reopens
// the durable fence/operation from that journal before it serves anything.
// This file only copies and records exactly that state. It never starts Raft,
// opens a store, or releases an operation.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const (
	startedRollbackControlFormat        = "compactfs-migration-started-rollback-control"
	startedRollbackControlVersion       = uint32(2)
	startedRollbackControlManifestLimit = 1 << 20
)

// MigrationStartedRollbackControlMember binds one target member to the stopped
// source root and the retained control copy. Paths are absolute and portable
// as provenance, not as cross-host transfer evidence.
type MigrationStartedRollbackControlMember struct {
	MemberID    string `json:"member_id"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	// ControlRoot is the copied Authority root opened by the control-only
	// process. Destination must equal ControlRoot/hashicorp, the exact
	// byte-copy of the proved target state that also lives under Source's
	// Authority root.
	ControlRoot string `json:"control_root"`
}

// MigrationStartedRollbackControlManifest is the canonical record published
// after the control copies have been verified against the proof's aggregate
// post-stop inventory digest. CreatedAt is excluded from the manifest digest so
// a retry can reproduce the same identity.
type MigrationStartedRollbackControlManifest struct {
	Format               string                                  `json:"format"`
	FormatVersion        uint32                                  `json:"format_version"`
	MigrationID          string                                  `json:"migration_id"`
	AuthorityMigrationID string                                  `json:"authority_migration_id"`
	NativeMigrationID    string                                  `json:"native_migration_id"`
	TargetDigest         string                                  `json:"target_digest"`
	TargetProofSHA256    string                                  `json:"target_proof_sha256"`
	InventorySHA256      string                                  `json:"inventory_sha256"`
	Members              []MigrationStartedRollbackControlMember `json:"members"`
	CreatedAt            string                                  `json:"created_at"`
}

func validateStartedRollbackControlManifest(manifest MigrationStartedRollbackControlManifest) error {
	if manifest.Format != startedRollbackControlFormat || manifest.FormatVersion != startedRollbackControlVersion {
		return fmt.Errorf("%w: unsupported started rollback control manifest format", ErrMigrationRolloutState)
	}
	for name, value := range map[string]string{
		"migration id": manifest.MigrationID, "authority migration id": manifest.AuthorityMigrationID,
		"native migration id": manifest.NativeMigrationID,
	} {
		if len(value) != 32 || strings.ToLower(value) != value {
			return fmt.Errorf("%w: invalid started rollback control %s", ErrMigrationRolloutState, name)
		}
		if _, err := hex.DecodeString(value); err != nil {
			return fmt.Errorf("%w: invalid started rollback control %s", ErrMigrationRolloutState, name)
		}
	}
	for name, value := range map[string]string{
		"target digest": manifest.TargetDigest, "target proof": manifest.TargetProofSHA256,
		"inventory": manifest.InventorySHA256,
	} {
		if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
			return fmt.Errorf("%w: invalid started rollback control %s", ErrMigrationRolloutState, name)
		}
		if _, err := hex.DecodeString(value); err != nil {
			return fmt.Errorf("%w: invalid started rollback control %s", ErrMigrationRolloutState, name)
		}
	}
	created, err := time.Parse(time.RFC3339, manifest.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != manifest.CreatedAt {
		return fmt.Errorf("%w: invalid started rollback control timestamp", ErrMigrationRolloutState)
	}
	if len(manifest.Members) == 0 {
		return fmt.Errorf("%w: started rollback control manifest has no members", ErrMigrationRolloutState)
	}
	previous := ""
	for _, member := range manifest.Members {
		if member.MemberID == "" || member.MemberID <= previous || !filepath.IsAbs(member.Source) || !filepath.IsAbs(member.Destination) || !filepath.IsAbs(member.ControlRoot) {
			return fmt.Errorf("%w: started rollback control members are not sorted absolute entries", ErrMigrationRolloutState)
		}
		if member.Destination != filepath.Join(member.ControlRoot, "hashicorp") {
			return fmt.Errorf("%w: started rollback control member %q destination is not the copied Authority hashicorp state", ErrMigrationRolloutState, member.MemberID)
		}
		previous = member.MemberID
	}
	return nil
}

// validateStartedRollbackControlRoots binds each target member to its stopped
// Authority root and to the new control Authority root that will hold an exact
// copy. Roots must be absolute, symlink-free and disjoint across members so a
// copy can never land inside another member's stopped bytes. Control roots may
// already exist for a retry; an existing different tree is rejected by the copy
// step itself.
func validateStartedRollbackControlRoots(target cm.HashiCorpTargetManifest, sourceRoots, controlRoots map[string]string) (map[string]string, map[string]string, error) {
	if len(sourceRoots) != len(target.Members) || len(controlRoots) != len(target.Members) {
		return nil, nil, fmt.Errorf("%w: control copy root maps do not match target members", ErrMigrationRolloutState)
	}
	sources := make(map[string]string, len(target.Members))
	controls := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		source, ok := sourceRoots[member.NodeID]
		if !ok || strings.TrimSpace(source) == "" {
			return nil, nil, fmt.Errorf("%w: control copy is missing the stopped Authority root for %q", ErrMigrationRolloutState, member.NodeID)
		}
		control, ok := controlRoots[member.NodeID]
		if !ok || strings.TrimSpace(control) == "" {
			return nil, nil, fmt.Errorf("%w: control copy is missing the control Authority root for %q", ErrMigrationRolloutState, member.NodeID)
		}
		for name, path := range map[string]string{"source": source, "control": control} {
			absolute, err := filepath.Abs(path)
			if err != nil || absolute != filepath.Clean(path) {
				return nil, nil, fmt.Errorf("%w: control copy %s root for %q is not an absolute clean path", ErrMigrationRolloutState, name, member.NodeID)
			}
			if err := validateMigrationRolloutPath("control copy "+name+" root", absolute); err != nil {
				return nil, nil, err
			}
		}
		if info, err := os.Lstat(source); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, nil, fmt.Errorf("%w: stopped Authority root for %q is not a regular directory", ErrMigrationRolloutState, member.NodeID)
		}
		if info, err := os.Lstat(control); err == nil {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return nil, nil, fmt.Errorf("%w: control Authority root for %q is not a regular directory", ErrMigrationRolloutState, member.NodeID)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
		sources[member.NodeID] = source
		controls[member.NodeID] = control
	}
	for memberID, source := range sources {
		for otherID, control := range controls {
			if pathsOverlapEither(source, control) {
				return nil, nil, fmt.Errorf("%w: control copy root for %q overlaps stopped Authority root %q", ErrMigrationRolloutState, otherID, memberID)
			}
		}
	}
	for memberID, source := range sources {
		for otherID, other := range sources {
			if memberID != otherID && pathsOverlapEither(source, other) {
				return nil, nil, fmt.Errorf("%w: stopped Authority roots %q and %q overlap", ErrMigrationRolloutState, memberID, otherID)
			}
		}
	}
	for memberID, control := range controls {
		for otherID, other := range controls {
			if memberID != otherID && pathsOverlapEither(control, other) {
				return nil, nil, fmt.Errorf("%w: control Authority roots %q and %q overlap", ErrMigrationRolloutState, memberID, otherID)
			}
		}
	}
	return sources, controls, nil
}

// EncodeMigrationStartedRollbackControlManifest returns canonical JSON.
func EncodeMigrationStartedRollbackControlManifest(manifest MigrationStartedRollbackControlManifest) ([]byte, error) {
	if err := validateStartedRollbackControlManifest(manifest); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("%w: encode started rollback control manifest: %v", ErrMigrationRolloutState, err)
	}
	return raw, nil
}

// DecodeMigrationStartedRollbackControlManifest accepts one bounded canonical
// object and rejects duplicate keys, unknown fields, trailing bytes and
// non-canonical encoding.
func DecodeMigrationStartedRollbackControlManifest(raw []byte) (MigrationStartedRollbackControlManifest, error) {
	var manifest MigrationStartedRollbackControlManifest
	if len(raw) == 0 || len(raw) > startedRollbackControlManifestLimit {
		return manifest, fmt.Errorf("%w: started rollback control manifest size is outside 1..%d", ErrMigrationRolloutState, startedRollbackControlManifestLimit)
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return manifest, fmt.Errorf("%w: started rollback control manifest JSON: %v", ErrMigrationRolloutState, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("%w: decode started rollback control manifest: %v", ErrMigrationRolloutState, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return manifest, fmt.Errorf("%w: started rollback control manifest has trailing data", ErrMigrationRolloutState)
	}
	canonical, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(raw, canonical) {
		return manifest, fmt.Errorf("%w: started rollback control manifest is not canonical JSON", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackControlManifest(manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}

// LoadMigrationStartedRollbackControlManifest reads one bounded regular file.
func LoadMigrationStartedRollbackControlManifest(path string) (MigrationStartedRollbackControlManifest, error) {
	var manifest MigrationStartedRollbackControlManifest
	if err := validateMigrationRolloutPath("started rollback control manifest", path); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
	}
	raw, err := readMigrationEvidenceFile(path)
	if err != nil {
		return manifest, fmt.Errorf("%w: read started rollback control manifest: %v", ErrMigrationRolloutState, err)
	}
	return DecodeMigrationStartedRollbackControlManifest(raw)
}

// MigrationStartedRollbackControlManifestSHA256 hashes the canonical bytes
// without CreatedAt, so a retry that copies identical roots reproduces it.
func MigrationStartedRollbackControlManifestSHA256(manifest MigrationStartedRollbackControlManifest) (string, error) {
	if err := validateStartedRollbackControlManifest(manifest); err != nil {
		return "", err
	}
	payload := struct {
		Format               string                                  `json:"format"`
		FormatVersion        uint32                                  `json:"format_version"`
		MigrationID          string                                  `json:"migration_id"`
		AuthorityMigrationID string                                  `json:"authority_migration_id"`
		NativeMigrationID    string                                  `json:"native_migration_id"`
		TargetDigest         string                                  `json:"target_digest"`
		TargetProofSHA256    string                                  `json:"target_proof_sha256"`
		InventorySHA256      string                                  `json:"inventory_sha256"`
		Members              []MigrationStartedRollbackControlMember `json:"members"`
	}{manifest.Format, manifest.FormatVersion, manifest.MigrationID, manifest.AuthorityMigrationID,
		manifest.NativeMigrationID, manifest.TargetDigest, manifest.TargetProofSHA256, manifest.InventorySHA256, manifest.Members}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: encode started rollback control identity: %v", ErrMigrationRolloutState, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// StartedRollbackControlCopyConfig describes one copy attempt. The caller has
// already validated the target proof and passes its exact source-migration
// identity, proof digest and aggregate post-stop inventory digest.
type StartedRollbackControlCopyConfig struct {
	Target                  cm.HashiCorpTargetManifest
	MigrationID             string
	AuthorityMigrationID    string
	NativeMigrationID       string
	TargetProofSHA256       string
	SourceDirectories       map[string]string
	SourceRoots             map[string]string
	ControlRoots            map[string]string
	ExpectedInventorySHA256 string
	ManifestPath            string
	Now                     func() time.Time
}

// PrepareStartedRollbackControlCopies verifies that the stopped sources still
// match the aggregate post-stop digest, copies each member root into its
// retained control destination, verifies the copies produce the same digest,
// and publishes a canonical no-replace manifest.
//
// It is deliberately offline: it does not contact Authority, stop a target,
// start Raft or release an operation. A destination that already exists is
// accepted only when its tree is byte-identical to the source.
func PrepareStartedRollbackControlCopies(ctx context.Context, cfg StartedRollbackControlCopyConfig) (MigrationStartedRollbackControlManifest, error) {
	var manifest MigrationStartedRollbackControlManifest
	if ctx == nil {
		return manifest, fmt.Errorf("%w: control copy context is nil", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpTargetManifest(cfg.Target); err != nil {
		return manifest, fmt.Errorf("%w: control copy target: %v", ErrMigrationRolloutState, err)
	}
	for name, value := range map[string]string{
		"target proof": cfg.TargetProofSHA256, "inventory": cfg.ExpectedInventorySHA256,
	} {
		if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
			return manifest, fmt.Errorf("%w: invalid control copy %s digest", ErrMigrationRolloutState, name)
		}
		if _, err := hex.DecodeString(value); err != nil {
			return manifest, fmt.Errorf("%w: invalid control copy %s digest", ErrMigrationRolloutState, name)
		}
	}
	for name, value := range map[string]string{
		"migration id": cfg.MigrationID, "authority migration id": cfg.AuthorityMigrationID,
		"native migration id": cfg.NativeMigrationID,
	} {
		if len(value) != 32 || strings.ToLower(value) != value {
			return manifest, fmt.Errorf("%w: invalid control copy %s", ErrMigrationRolloutState, name)
		}
		if _, err := hex.DecodeString(value); err != nil {
			return manifest, fmt.Errorf("%w: invalid control copy %s", ErrMigrationRolloutState, name)
		}
	}
	sources, err := cm.ValidateHashiCorpStateDirectories(cfg.Target, cfg.SourceDirectories, true)
	if err != nil {
		return manifest, fmt.Errorf("%w: control copy sources: %v", ErrMigrationRolloutState, err)
	}
	sourceRoots, controlRoots, err := validateStartedRollbackControlRoots(cfg.Target, cfg.SourceRoots, cfg.ControlRoots)
	if err != nil {
		return manifest, err
	}
	for _, member := range cfg.Target.Members {
		if sources[member.NodeID] != filepath.Join(sourceRoots[member.NodeID], "hashicorp") {
			return manifest, fmt.Errorf("%w: control copy source %q is not the Authority hashicorp state", ErrMigrationRolloutState, member.NodeID)
		}
	}
	controls := make(map[string]string, len(controlRoots))
	for memberID, root := range controlRoots {
		controls[memberID] = filepath.Join(root, "hashicorp")
	}
	if err := validateMigrationRolloutPath("control copy manifest", cfg.ManifestPath); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
	}
	now := time.Now
	if cfg.Now != nil {
		now = cfg.Now
	}

	sourceInventory, err := cm.InspectHashiCorpTargetState(cfg.Target, sources, now().UTC())
	if err != nil {
		return manifest, fmt.Errorf("%w: inspect stopped control copy sources: %v", ErrMigrationRolloutState, err)
	}
	sourceDigest, err := cm.HashiCorpTargetStateInventorySHA256(cfg.Target, sourceInventory)
	if err != nil {
		return manifest, err
	}
	if sourceDigest != cfg.ExpectedInventorySHA256 {
		return manifest, fmt.Errorf("%w: stopped source inventory %s differs from proved post-stop digest %s", ErrMigrationRolloutState, sourceDigest, cfg.ExpectedInventorySHA256)
	}

	members := make([]MigrationStartedRollbackControlMember, 0, len(cfg.Target.Members))
	for _, member := range cfg.Target.Members {
		if err := ctx.Err(); err != nil {
			return manifest, err
		}
		source, destination := sources[member.NodeID], controls[member.NodeID]
		if err := copyStartedRollbackControlRoot(ctx, sourceRoots[member.NodeID], controlRoots[member.NodeID]); err != nil {
			return manifest, fmt.Errorf("%w: copy control root for %q: %v", ErrMigrationRolloutState, member.NodeID, err)
		}
		members = append(members, MigrationStartedRollbackControlMember{
			MemberID: member.NodeID, Source: source, Destination: destination, ControlRoot: controlRoots[member.NodeID],
		})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].MemberID < members[j].MemberID })

	controlInventory, err := cm.InspectHashiCorpTargetState(cfg.Target, controls, now().UTC())
	if err != nil {
		return manifest, fmt.Errorf("%w: inspect control copies: %v", ErrMigrationRolloutState, err)
	}
	controlDigest, err := cm.HashiCorpTargetStateInventorySHA256(cfg.Target, controlInventory)
	if err != nil {
		return manifest, err
	}
	if controlDigest != cfg.ExpectedInventorySHA256 {
		return manifest, fmt.Errorf("%w: control copy inventory %s differs from proved post-stop digest %s", ErrMigrationRolloutState, controlDigest, cfg.ExpectedInventorySHA256)
	}

	manifest = MigrationStartedRollbackControlManifest{
		Format: startedRollbackControlFormat, FormatVersion: startedRollbackControlVersion,
		MigrationID: cfg.MigrationID, AuthorityMigrationID: cfg.AuthorityMigrationID,
		NativeMigrationID: cfg.NativeMigrationID, TargetDigest: cfg.Target.TargetDigest,
		TargetProofSHA256: cfg.TargetProofSHA256, InventorySHA256: controlDigest,
		Members: members, CreatedAt: now().UTC().Format(time.RFC3339),
	}
	if err := publishStartedRollbackControlManifest(cfg.ManifestPath, manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}

// publishStartedRollbackControlManifest is idempotent only for the exact same
// canonical identity. An existing different record is never overwritten.
func publishStartedRollbackControlManifest(path string, manifest MigrationStartedRollbackControlManifest) error {
	raw, err := EncodeMigrationStartedRollbackControlManifest(manifest)
	if err != nil {
		return err
	}
	want, err := MigrationStartedRollbackControlManifestSHA256(manifest)
	if err != nil {
		return err
	}
	if existingRaw, err := readMigrationEvidenceFile(path); err == nil {
		existing, decodeErr := DecodeMigrationStartedRollbackControlManifest(existingRaw)
		if decodeErr != nil {
			return fmt.Errorf("%w: retained control manifest is invalid: %v", ErrMigrationRolloutState, decodeErr)
		}
		got, digestErr := MigrationStartedRollbackControlManifestSHA256(existing)
		if digestErr != nil {
			return digestErr
		}
		if got != want {
			return fmt.Errorf("%w: retained control manifest differs from this copy", ErrMigrationRolloutState)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-started-rollback-control-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	_, writeErr := tmp.Write(raw)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

// copyStartedRollbackControlRoot publishes an exact copy through a sibling
// temporary directory and an atomic rename. A pre-existing destination is
// accepted only when the whole tree is byte-identical to the source.
func copyStartedRollbackControlRoot(ctx context.Context, source, destination string) error {
	sourceDigest, err := startedRollbackControlTreeDigest(ctx, source)
	if err != nil {
		return fmt.Errorf("digest stopped source: %w", err)
	}
	if info, err := os.Lstat(destination); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: control destination %s is not a regular directory", ErrMigrationRolloutState, destination)
		}
		existing, err := startedRollbackControlTreeDigest(ctx, destination)
		if err != nil {
			return fmt.Errorf("digest existing control copy: %w", err)
		}
		if existing != sourceDigest {
			return fmt.Errorf("%w: control destination %s exists with different bytes", ErrMigrationRolloutState, destination)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(destination)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".compactfs-control-copy-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := copyStartedRollbackControlTree(ctx, source, tmp); err != nil {
		return err
	}
	if err := syncStartedRollbackControlTree(ctx, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, destination); err != nil {
		return err
	}
	return utils.SyncDir(parent)
}

// syncStartedRollbackControlTree fsyncs every directory deepest-first after
// its files were synced during the copy, so the published tree is durable
// before the rename.
func syncStartedRollbackControlTree(ctx context.Context, root string) error {
	var directories []string
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			directories = append(directories, path)
		}
		return nil
	}); err != nil {
		return err
	}
	for i := len(directories) - 1; i >= 0; i-- {
		if err := utils.SyncDir(directories[i]); err != nil {
			return err
		}
	}
	return nil
}

func copyStartedRollbackControlTree(ctx context.Context, source, destination string) error {
	return filepath.WalkDir(source, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if err := os.MkdirAll(target, info.Mode().Perm()); err != nil {
				return err
			}
			return os.Chmod(target, info.Mode().Perm())
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: stopped root contains non-regular entry %s", ErrMigrationRolloutState, path)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			_ = in.Close()
			return err
		}
		if err := out.Chmod(info.Mode().Perm()); err != nil {
			_ = in.Close()
			_ = out.Close()
			return err
		}
		_, copyErr := io.Copy(out, in)
		syncErr := out.Sync()
		closeOutErr := out.Close()
		closeInErr := in.Close()
		return errors.Join(copyErr, syncErr, closeOutErr, closeInErr)
	})
}

// startedRollbackControlTreeDigest is a same-host exact-copy guard over
// relative paths, permission bits and file contents. It is not the semantic
// HashiCorp inventory digest; the aggregate inventory check above remains the
// authority for stopped-state equivalence.
func startedRollbackControlTreeDigest(ctx context.Context, root string) (string, error) {
	hasher := sha256.New()
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(hasher, "%s\x00%o\x00", filepath.ToSlash(relative), info.Mode().Perm()); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: stopped root contains non-regular entry %s", ErrMigrationRolloutState, path)
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(hasher, file)
		closeErr := file.Close()
		return errors.Join(copyErr, closeErr)
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// ValidateStartedRollbackControlManifestForEnd binds a retained control-copy
// manifest to the exact started-rollback target proof, held operation and
// HashiCorp target manifest that an End step is allowed to terminate. The
// control cluster is derived from copies, so its recorded identity must
// reproduce the proof and the aggregate post-stop inventory digest before any
// Raft transport is contacted. This is an offline check: it opens no store.
func ValidateStartedRollbackControlManifestForEnd(manifest MigrationStartedRollbackControlManifest, proof MigrationStartedRollbackProof, operation cm.MigrationOperation, target cm.HashiCorpTargetManifest) error {
	if err := validateStartedRollbackControlManifest(manifest); err != nil {
		return err
	}
	if err := cm.ValidateHashiCorpTargetManifest(target); err != nil {
		return fmt.Errorf("%w: started rollback control target manifest: %v", ErrMigrationRolloutState, err)
	}
	if proof.Kind != "target_stop" || proof.Target == nil {
		return fmt.Errorf("%w: started rollback control manifest requires a target_stop proof", ErrMigrationRolloutProof)
	}
	proofDigest, err := MigrationStartedRollbackProofSHA256(proof)
	if err != nil {
		return fmt.Errorf("%w: started rollback control target proof: %v", ErrMigrationRolloutProof, err)
	}
	// The rollout migration ID identifies the operator rollback, not the
	// HashiCorp conversion target: those are different identity spaces, so the
	// control manifest can never equal the target manifest's MigrationID. The
	// target is instead bound through TargetDigest (included in the inventory
	// digest) and the exact member set below.
	if manifest.MigrationID != proof.MigrationID || manifest.MigrationID != operation.MigrationID {
		return fmt.Errorf("%w: started rollback control migration identity differs across manifest, proof and operation", ErrMigrationRolloutProof)
	}
	if manifest.AuthorityMigrationID != proof.AuthorityMigrationID || manifest.NativeMigrationID != proof.NativeMigrationID {
		return fmt.Errorf("%w: started rollback control migration identities differ from the target proof", ErrMigrationRolloutProof)
	}
	if operation.Token != proof.OperationToken || operation.FenceSHA256 != proof.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback control operation differs from the target proof", ErrMigrationRolloutProof)
	}
	if manifest.TargetDigest != target.TargetDigest {
		return fmt.Errorf("%w: started rollback control target digest differs from the target manifest", ErrMigrationRolloutProof)
	}
	if manifest.TargetProofSHA256 != proofDigest {
		return fmt.Errorf("%w: started rollback control manifest binds target proof %s, recomputed %s", ErrMigrationRolloutProof, manifest.TargetProofSHA256, proofDigest)
	}
	if manifest.InventorySHA256 != proof.Target.PostStopInventorySHA256 {
		return fmt.Errorf("%w: started rollback control inventory %s differs from proved post-stop inventory %s", ErrMigrationRolloutProof, manifest.InventorySHA256, proof.Target.PostStopInventorySHA256)
	}
	manifestMembers := make([]string, 0, len(manifest.Members))
	destinations := make(map[string]string, len(manifest.Members))
	for _, member := range manifest.Members {
		manifestMembers = append(manifestMembers, member.MemberID)
		if previous, duplicate := destinations[member.Destination]; duplicate {
			return fmt.Errorf("%w: control members %q and %q share destination %s", ErrMigrationRolloutState, previous, member.MemberID, member.Destination)
		}
		destinations[member.Destination] = member.MemberID
	}
	targetMembers := make([]string, 0, len(target.Members))
	for _, member := range target.Members {
		targetMembers = append(targetMembers, member.NodeID)
	}
	manifestSet, err := MigrationStartedRollbackMemberSetSHA256(manifestMembers)
	if err != nil {
		return err
	}
	targetSet, err := MigrationStartedRollbackMemberSetSHA256(targetMembers)
	if err != nil {
		return err
	}
	if manifestSet != targetSet {
		return fmt.Errorf("%w: started rollback control member set %s differs from target member set %s", ErrMigrationRolloutProof, manifestSet, targetSet)
	}
	if proof.Target.MemberSetSHA256 != targetSet {
		return fmt.Errorf("%w: started rollback target proof member set %s differs from target member set %s", ErrMigrationRolloutProof, proof.Target.MemberSetSHA256, targetSet)
	}
	return nil
}
