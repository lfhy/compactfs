package authority

// This file adds the operator boundary for a bounded set of independent
// offline Authority migration destinations. Each member keeps its own source
// cut, manifest and no-replace destination. The set itself is not a
// cross-directory transaction: a destination is the durable receipt for an
// already completed member, so a process killed between members resumes by
// adopting exact prepared destinations and publishing only the missing ones.

import (
	"bytes"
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
)

const (
	authorityMigrationSetFormat        = "compactfs-authority-migration-set"
	authorityMigrationSetFormatVersion = 1
	authorityMigrationSetMaxBytes      = 4 << 20
	authorityMigrationSetMaxMembers    = 1024
)

// AuthorityMigrationSetMember binds one stopped source Authority directory to
// its fresh destination and the quarantine path that the offline rollback
// action will use. Paths are made absolute when the set is loaded.
type AuthorityMigrationSetMember struct {
	ID          string `json:"id"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Quarantine  string `json:"quarantine"`
}

// AuthorityMigrationSet is the canonical operator input for preparing or
// rolling back a bounded group of offline Authority migrations. Every member
// must still carry its own published migration manifest; this set never plans
// or rewrites one.
type AuthorityMigrationSet struct {
	Format        string                        `json:"format"`
	FormatVersion uint32                        `json:"format_version"`
	Destination   MigrationEngine               `json:"destination"`
	Members       []AuthorityMigrationSetMember `json:"members"`
}

// AuthorityMigrationSetMemberResult is one member's observable outcome and
// the exact canonical migration manifest with which it was validated.
type AuthorityMigrationSetMemberResult struct {
	ID             string                     `json:"id"`
	Action         string                     `json:"action"`
	Source         string                     `json:"source"`
	Destination    string                     `json:"destination"`
	Quarantine     string                     `json:"quarantine"`
	Manifest       AuthorityMigrationManifest `json:"manifest"`
	ManifestSHA256 string                     `json:"manifest_sha256"`
}

// AuthorityMigrationSetResult is the audit record returned by prepare and
// rollback. SetDigest binds the normalized input set, including every member
// path; it is not a consensus receipt across the member directories.
type AuthorityMigrationSetResult struct {
	Format        string                              `json:"format"`
	FormatVersion uint32                              `json:"format_version"`
	Mode          string                              `json:"mode"`
	SetDigest     string                              `json:"set_digest"`
	Destination   MigrationEngine                     `json:"destination"`
	Members       []AuthorityMigrationSetMemberResult `json:"members"`
}

// LoadAuthorityMigrationSet reads one bounded, strict JSON set file. Relative
// member paths are resolved against the set file's directory. The file itself
// must be a regular non-symlink file; the member paths are checked by the same
// strict validator used by prepare and rollback.
func LoadAuthorityMigrationSet(path string) (AuthorityMigrationSet, error) {
	var empty AuthorityMigrationSet
	path, err := filepath.Abs(path)
	if err != nil {
		return empty, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return empty, fmt.Errorf("inspect migration set: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return empty, fmt.Errorf("%w: migration set is not a regular file", ErrMigrationMismatch)
	}
	if info.Size() > authorityMigrationSetMaxBytes {
		return empty, fmt.Errorf("%w: migration set exceeds %d bytes", ErrMigrationMismatch, authorityMigrationSetMaxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return empty, fmt.Errorf("open migration set: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, authorityMigrationSetMaxBytes+1))
	if err != nil {
		return empty, fmt.Errorf("read migration set: %w", err)
	}
	if len(raw) > authorityMigrationSetMaxBytes {
		return empty, fmt.Errorf("%w: migration set exceeds %d bytes", ErrMigrationMismatch, authorityMigrationSetMaxBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var set AuthorityMigrationSet
	if err := decoder.Decode(&set); err != nil {
		return empty, fmt.Errorf("%w: decode migration set: %v", ErrMigrationMismatch, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return empty, fmt.Errorf("%w: migration set has trailing JSON value", ErrMigrationMismatch)
		}
		return empty, fmt.Errorf("%w: decode migration set trailing bytes: %v", ErrMigrationMismatch, err)
	}
	base := filepath.Dir(path)
	for index := range set.Members {
		for _, field := range []*string{&set.Members[index].Source, &set.Members[index].Destination, &set.Members[index].Quarantine} {
			if strings.TrimSpace(*field) == "" || filepath.IsAbs(*field) {
				continue
			}
			*field = filepath.Join(base, *field)
		}
	}
	normalized, err := normalizeAuthorityMigrationSet(set)
	if err != nil {
		return empty, err
	}
	return normalized, nil
}

// PrepareAuthorityMigrationSet publishes every absent destination and adopts
// every destination that already validates against its stopped source. A
// member with both a destination and deterministic staging residue fails
// closed; the operator must first run recover-staging for that member. After
// all members are prepared, the set verifies one shared stable source cut while
// keeping NodeIDs distinct.
func PrepareAuthorityMigrationSet(set AuthorityMigrationSet) (AuthorityMigrationSetResult, error) {
	normalized, err := normalizeAuthorityMigrationSet(set)
	if err != nil {
		return AuthorityMigrationSetResult{}, err
	}
	digest, err := authorityMigrationSetDigest(normalized)
	if err != nil {
		return AuthorityMigrationSetResult{}, err
	}
	result := AuthorityMigrationSetResult{
		Format: authorityMigrationSetFormat, FormatVersion: authorityMigrationSetFormatVersion,
		Mode: "prepare", SetDigest: digest, Destination: normalized.Destination,
		Members: make([]AuthorityMigrationSetMemberResult, 0, len(normalized.Members)),
	}
	for _, member := range normalized.Members {
		var manifest AuthorityMigrationManifest
		action := "prepared"
		_, statErr := os.Lstat(member.Destination)
		switch {
		case statErr == nil:
			manifest, err = ValidatePreparedAuthorityMigration(member.Source, member.Destination, normalized.Destination.Engine)
			action = "adopted"
		case errors.Is(statErr, os.ErrNotExist):
			var executed AuthorityMigrationManifest
			executed, err = ExecuteAuthorityMigration(member.Source, member.Destination, normalized.Destination.Engine)
			if err == nil {
				var validated AuthorityMigrationManifest
				validated, err = ValidatePreparedAuthorityMigration(member.Source, member.Destination, normalized.Destination.Engine)
				if err == nil && !sameMigrationIdentity(executed, validated) {
					err = fmt.Errorf("%w: member %q prepared manifest changed during validation", ErrMigrationMismatch, member.ID)
				}
				manifest = validated
			}
		default:
			err = fmt.Errorf("inspect destination: %v", statErr)
		}
		if err != nil {
			return result, fmt.Errorf("migration set member %q: %w", member.ID, err)
		}
		if manifest.Destination.Engine != normalized.Destination.Engine || manifest.Destination.Version != normalized.Destination.Version {
			return result, fmt.Errorf("%w: member %q destination engine differs from the set", ErrMigrationMismatch, member.ID)
		}
		memberResult, err := authorityMigrationSetMemberResult(member, action, manifest)
		if err != nil {
			return result, err
		}
		result.Members = append(result.Members, memberResult)
	}
	if err := validateAuthorityMigrationSetCuts(result.Members); err != nil {
		return result, err
	}
	return result, nil
}

// RollbackAuthorityMigrationSet moves every prepared destination into its
// explicit quarantine exactly once. A member whose destination is already
// absent but whose quarantine validates is adopted as already rolled back, so
// an interrupted multi-member rollback can be resumed without moving bytes a
// second time. A member with both paths present, neither path present, or an
// invalid quarantine fails closed.
func RollbackAuthorityMigrationSet(set AuthorityMigrationSet) (AuthorityMigrationSetResult, error) {
	normalized, err := normalizeAuthorityMigrationSet(set)
	if err != nil {
		return AuthorityMigrationSetResult{}, err
	}
	digest, err := authorityMigrationSetDigest(normalized)
	if err != nil {
		return AuthorityMigrationSetResult{}, err
	}
	result := AuthorityMigrationSetResult{
		Format: authorityMigrationSetFormat, FormatVersion: authorityMigrationSetFormatVersion,
		Mode: "rollback", SetDigest: digest, Destination: normalized.Destination,
		Members: make([]AuthorityMigrationSetMemberResult, 0, len(normalized.Members)),
	}
	for _, member := range normalized.Members {
		destinationInfo, destinationErr := os.Lstat(member.Destination)
		quarantineInfo, quarantineErr := os.Lstat(member.Quarantine)
		if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) {
			return result, fmt.Errorf("migration set member %q: inspect destination: %v", member.ID, destinationErr)
		}
		if quarantineErr != nil && !errors.Is(quarantineErr, os.ErrNotExist) {
			return result, fmt.Errorf("migration set member %q: inspect quarantine: %v", member.ID, quarantineErr)
		}
		destinationExists := destinationErr == nil
		quarantineExists := quarantineErr == nil
		if destinationExists && quarantineExists {
			return result, fmt.Errorf("%w: member %q has both destination and quarantine", ErrMigrationMismatch, member.ID)
		}
		var manifest AuthorityMigrationManifest
		action := ""
		switch {
		case quarantineExists:
			if !quarantineInfo.IsDir() || quarantineInfo.Mode()&os.ModeSymlink != 0 {
				return result, fmt.Errorf("%w: member %q quarantine is not a regular directory", ErrMigrationMismatch, member.ID)
			}
			manifest, err = ValidateQuarantinedAuthorityMigration(member.Quarantine)
			action = "already-quarantined"
		case destinationExists:
			if !destinationInfo.IsDir() || destinationInfo.Mode()&os.ModeSymlink != 0 {
				return result, fmt.Errorf("%w: member %q destination is not a regular directory", ErrMigrationMismatch, member.ID)
			}
			manifest, err = RollbackAuthorityMigration(member.Destination, member.Quarantine)
			if err == nil {
				var validated AuthorityMigrationManifest
				validated, err = ValidateQuarantinedAuthorityMigration(member.Quarantine)
				if err == nil && !sameMigrationIdentity(manifest, validated) {
					err = fmt.Errorf("%w: member %q quarantined manifest changed during validation", ErrMigrationMismatch, member.ID)
				}
				manifest = validated
			}
			action = "rolled-back"
		default:
			err = fmt.Errorf("%w: member %q has neither destination nor quarantine", ErrMigrationMismatch, member.ID)
		}
		if err != nil {
			return result, fmt.Errorf("migration set member %q: %w", member.ID, err)
		}
		if manifest.Destination.Engine != normalized.Destination.Engine || manifest.Destination.Version != normalized.Destination.Version {
			return result, fmt.Errorf("%w: member %q destination engine differs from the set", ErrMigrationMismatch, member.ID)
		}
		memberResult, err := authorityMigrationSetMemberResult(member, action, manifest)
		if err != nil {
			return result, err
		}
		result.Members = append(result.Members, memberResult)
	}
	if err := validateAuthorityMigrationSetCuts(result.Members); err != nil {
		return result, err
	}
	return result, nil
}

// ValidateAuthorityMigrationSet applies the same canonical schema, path and
// overlap checks used by both actions without touching any directory.
func ValidateAuthorityMigrationSet(set AuthorityMigrationSet) error {
	_, err := normalizeAuthorityMigrationSet(set)
	return err
}

func normalizeAuthorityMigrationSet(set AuthorityMigrationSet) (AuthorityMigrationSet, error) {
	var empty AuthorityMigrationSet
	if set.Format != authorityMigrationSetFormat || set.FormatVersion != authorityMigrationSetFormatVersion {
		return empty, fmt.Errorf("%w: unsupported migration set format %q v%d", ErrMigrationMismatch, set.Format, set.FormatVersion)
	}
	if err := validatePlayableEngine(consensusEngine{ID: set.Destination.Engine, Version: set.Destination.Version}); err != nil {
		return empty, err
	}
	if set.Destination.Version != EngineVersionV1 {
		return empty, fmt.Errorf("%w: migration set supports only destination engine version %d", ErrMigrationMismatch, EngineVersionV1)
	}
	if len(set.Members) == 0 || len(set.Members) > authorityMigrationSetMaxMembers {
		return empty, fmt.Errorf("%w: migration set member count %d is outside 1..%d", ErrMigrationMismatch, len(set.Members), authorityMigrationSetMaxMembers)
	}
	normalized := set
	normalized.Members = append([]AuthorityMigrationSetMember(nil), set.Members...)
	seenIDs := make(map[string]struct{}, len(normalized.Members))
	type checkedPath struct {
		member string
		label  string
		value  string
	}
	paths := make([]checkedPath, 0, len(normalized.Members)*3)
	for index := range normalized.Members {
		member := &normalized.Members[index]
		if member.ID == "" || strings.TrimSpace(member.ID) != member.ID || len(member.ID) > 128 {
			return empty, fmt.Errorf("%w: migration set member id is empty, untrimmed or too long", ErrMigrationMismatch)
		}
		if _, exists := seenIDs[member.ID]; exists {
			return empty, fmt.Errorf("%w: duplicate migration set member %q", ErrMigrationMismatch, member.ID)
		}
		seenIDs[member.ID] = struct{}{}
		for _, field := range []struct {
			label string
			value *string
		}{{"source", &member.Source}, {"destination", &member.Destination}, {"quarantine", &member.Quarantine}} {
			if strings.TrimSpace(*field.value) == "" {
				return empty, fmt.Errorf("%w: migration set member %q has no %s", ErrMigrationMismatch, member.ID, field.label)
			}
			path, err := filepath.Abs(*field.value)
			if err != nil {
				return empty, fmt.Errorf("%w: member %q %s path: %v", ErrMigrationMismatch, member.ID, field.label, err)
			}
			path = filepath.Clean(path)
			if path == string(filepath.Separator) {
				return empty, fmt.Errorf("%w: member %q %s must not be the filesystem root", ErrMigrationMismatch, member.ID, field.label)
			}
			*field.value = path
			if err := rejectAuthorityMigrationPathSymlinks(path); err != nil {
				return empty, fmt.Errorf("%w: member %q %s path: %v", ErrMigrationMismatch, member.ID, field.label, err)
			}
			paths = append(paths, checkedPath{member: member.ID, label: field.label, value: path})
		}
	}
	for left := 0; left < len(paths); left++ {
		for right := left + 1; right < len(paths); right++ {
			if pathsOverlapEither(paths[left].value, paths[right].value) {
				return empty, fmt.Errorf("%w: member %q %s overlaps member %q %s", ErrMigrationMismatch,
					paths[left].member, paths[left].label, paths[right].member, paths[right].label)
			}
		}
	}
	return normalized, nil
}

func authorityMigrationSetDigest(set AuthorityMigrationSet) (string, error) {
	normalized := set
	normalized.Members = append([]AuthorityMigrationSetMember(nil), set.Members...)
	sort.Slice(normalized.Members, func(i, j int) bool { return normalized.Members[i].ID < normalized.Members[j].ID })
	raw, err := json.Marshal(normalized)
	if err != nil {
		return "", fmt.Errorf("encode migration set: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func authorityMigrationSetMemberResult(member AuthorityMigrationSetMember, action string, manifest AuthorityMigrationManifest) (AuthorityMigrationSetMemberResult, error) {
	raw, err := json.Marshal(manifest)
	if err != nil {
		return AuthorityMigrationSetMemberResult{}, fmt.Errorf("encode member %q manifest: %w", member.ID, err)
	}
	digest := sha256.Sum256(raw)
	return AuthorityMigrationSetMemberResult{
		ID: member.ID, Action: action, Source: member.Source, Destination: member.Destination, Quarantine: member.Quarantine,
		Manifest: manifest, ManifestSHA256: hex.EncodeToString(digest[:]),
	}, nil
}

// validateAuthorityMigrationSetCuts proves that every member's accepted
// manifest describes the same stable application cut and destination engine.
// NodeID is the one identity field that must differ: a real multi-member set
// cannot contain two copies of one Authority identity.
func validateAuthorityMigrationSetCuts(members []AuthorityMigrationSetMemberResult) error {
	if len(members) == 0 {
		return fmt.Errorf("%w: migration set has no validated members", ErrMigrationMismatch)
	}
	base := members[0].Manifest.Source
	sourceEngine := members[0].Manifest.Source.Engine
	sourceVersion := members[0].Manifest.Source.EngineVersion
	destination := members[0].Manifest.Destination
	nodeIDs := make(map[string]string, len(members))
	for _, member := range members {
		cut := member.Manifest.Source
		if member.Manifest.Destination != destination {
			return fmt.Errorf("%w: member %q destination manifest differs from member %q", ErrMigrationMismatch, member.ID, members[0].ID)
		}
		if cut.Engine != sourceEngine || cut.EngineVersion != sourceVersion {
			return fmt.Errorf("%w: member %q source engine differs from member %q", ErrMigrationMismatch, member.ID, members[0].ID)
		}
		if cut.ClusterID != base.ClusterID || cut.Incarnation != base.Incarnation || cut.Epoch != base.Epoch ||
			cut.Last != base.Last || cut.Committed != base.Committed || cut.Applied != base.Applied || cut.HeadHash != base.HeadHash {
			return fmt.Errorf("%w: member %q source cut differs from member %q", ErrMigrationMismatch, member.ID, members[0].ID)
		}
		if previous, exists := nodeIDs[cut.NodeID]; exists {
			return fmt.Errorf("%w: members %q and %q share Authority NodeID %q", ErrMigrationMismatch, previous, member.ID, cut.NodeID)
		}
		nodeIDs[cut.NodeID] = member.ID
	}
	return nil
}
