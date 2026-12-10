package authority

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
	"time"

	"github.com/lfhy/compactfs/utils"
)

const (
	hashicorpTargetManifestFormat  = "compactfs-hashicorp-target"
	hashicorpTargetManifestVersion = uint32(1)
	// hashicorpRollbackTargetManifestVersion derives an effective rollback
	// member set without mutating the immutable original target manifest. The
	// original file remains version 1 and keeps only the migrated members;
	// version 2 records that source digest plus the live plan's effective
	// members and the original static identity configuration.
	hashicorpRollbackTargetManifestVersion = uint32(2)
	hashicorpTargetManifestFile            = "hashicorp-target.json"
	maxHashicorpTargetManifestBytes        = int64(128 << 10)
)

// HashiCorpTargetMember records one physical target identity. The certificate
// fingerprint is the lowercase SHA-256 digest of the member's leaf DER
// certificate, matching hashicorpraft.SecureTransport pins.
type HashiCorpTargetMember struct {
	NodeID                 string `json:"node_id"`
	Address                string `json:"address"`
	PeerNodeID             string `json:"peer_node_id"`
	Incarnation            string `json:"incarnation"`
	Epoch                  uint64 `json:"epoch"`
	CertificateFingerprint string `json:"certificate_fingerprint"`
}

// HashiCorpTargetManifest is a versioned, canonical description of the target
// static group for one Authority migration. It is configuration evidence only:
// it does not contain Raft WAL, bootstrap markers, or application history and
// therefore cannot by itself authorize a non-empty multi-member startup.
type HashiCorpTargetManifest struct {
	Format        string                  `json:"format"`
	FormatVersion uint32                  `json:"format_version"`
	MigrationID   string                  `json:"migration_id"`
	ClusterID     string                  `json:"cluster_id"`
	GroupID       string                  `json:"group_id"`
	Generation    uint64                  `json:"generation"`
	Epoch         uint64                  `json:"epoch"`
	Members       []HashiCorpTargetMember `json:"members"`
	// StaticMembers is present only in the derived rollback target (version
	// 2). It is exactly the immutable source target's member list and keeps
	// every engine identity bound to the original static configuration digest
	// even when the live plan has added voters. Nothing in the original
	// version-1 target manifest changes.
	StaticMembers          []HashiCorpTargetMember `json:"static_members,omitempty"`
	SourceTargetDigest     string                  `json:"source_target_digest,omitempty"`
	MembershipPlanRevision uint64                  `json:"membership_plan_revision,omitempty"`
	MembershipPlanDigest   string                  `json:"membership_plan_digest,omitempty"`
	TargetDigest           string                  `json:"target_digest"`
	CreatedAt              string                  `json:"created_at"`
}

// HashiCorpTargetManifestPath returns the reserved target-manifest location
// under an Authority directory.
func HashiCorpTargetManifestPath(directory string) string {
	return filepath.Join(directory, hashicorpTargetManifestFile)
}

// ValidateHashiCorpTargetManifest validates the closed schema, member
// uniqueness/order and target digest. It deliberately does not inspect or
// create any Raft state.
func ValidateHashiCorpTargetManifest(manifest HashiCorpTargetManifest) error {
	if manifest.Format != hashicorpTargetManifestFormat || (manifest.FormatVersion != hashicorpTargetManifestVersion && manifest.FormatVersion != hashicorpRollbackTargetManifestVersion) {
		return fmt.Errorf("%w: unsupported HashiCorp target manifest", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(manifest.MigrationID) {
		return fmt.Errorf("%w: invalid target migration id %q", ErrMigrationMismatch, manifest.MigrationID)
	}
	if manifest.ClusterID == "" || manifest.GroupID == "" || manifest.Generation == 0 || manifest.Epoch == 0 {
		return fmt.Errorf("%w: incomplete HashiCorp target identity", ErrMigrationMismatch)
	}
	if len(manifest.Members) == 0 {
		return fmt.Errorf("%w: HashiCorp target has no static members", ErrMigrationMismatch)
	}
	if manifest.FormatVersion == hashicorpTargetManifestVersion {
		if len(manifest.StaticMembers) != 0 || manifest.SourceTargetDigest != "" || manifest.MembershipPlanRevision != 0 || manifest.MembershipPlanDigest != "" {
			return fmt.Errorf("%w: version 1 HashiCorp target cannot carry rollback membership fields", ErrMigrationMismatch)
		}
	} else {
		if len(manifest.StaticMembers) == 0 || !isLowerHex(manifest.SourceTargetDigest, 64) ||
			manifest.MembershipPlanRevision == 0 || !isLowerHex(manifest.MembershipPlanDigest, 64) {
			return fmt.Errorf("%w: derived rollback target lacks source target or membership plan binding", ErrMigrationMismatch)
		}
		staticVerify := manifest
		staticVerify.Members = manifest.StaticMembers
		staticDigest, err := hashicorpTargetDigestV1(staticVerify)
		if err != nil || staticDigest != manifest.SourceTargetDigest {
			return fmt.Errorf("%w: derived rollback target source digest does not cover the static members", ErrMigrationMismatch)
		}
		static := make(map[string]HashiCorpTargetMember, len(manifest.StaticMembers))
		previousStatic := ""
		for _, member := range manifest.StaticMembers {
			if member.NodeID == "" || previousStatic != "" && member.NodeID <= previousStatic {
				return fmt.Errorf("%w: rollback static members are not sorted", ErrMigrationMismatch)
			}
			if _, duplicate := static[member.NodeID]; duplicate {
				return fmt.Errorf("%w: duplicate rollback static member", ErrMigrationMismatch)
			}
			static[member.NodeID] = member
			previousStatic = member.NodeID
		}
		for _, member := range manifest.Members {
			original, present := static[member.NodeID]
			if present && original != member {
				return fmt.Errorf("%w: effective member %q differs from its static target identity", ErrMigrationMismatch, member.NodeID)
			}
		}
	}
	previous := ""
	seenNode, seenAddress, seenPeer := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, member := range manifest.Members {
		if member.NodeID == "" || member.Address == "" || member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch != manifest.Epoch || !isLowerHex(member.CertificateFingerprint, 64) {
			return fmt.Errorf("%w: invalid HashiCorp target member %q", ErrMigrationMismatch, member.NodeID)
		}
		if previous != "" && member.NodeID <= previous {
			return fmt.Errorf("%w: target members must be sorted by node_id", ErrMigrationMismatch)
		}
		// Incarnation is the Authority application generation. All static
		// voters in one group normally share it, so it is intentionally not a
		// per-member uniqueness key.
		if seenNode[member.NodeID] || seenAddress[member.Address] || seenPeer[member.PeerNodeID] {
			return fmt.Errorf("%w: duplicate HashiCorp target member identity", ErrMigrationMismatch)
		}
		seenNode[member.NodeID], seenAddress[member.Address] = true, true
		seenPeer[member.PeerNodeID] = true
		previous = member.NodeID
	}
	if !isLowerHex(manifest.TargetDigest, 64) {
		return fmt.Errorf("%w: invalid HashiCorp target digest", ErrMigrationMismatch)
	}
	digest, err := hashicorpTargetDigest(manifest)
	if err != nil {
		return err
	}
	if manifest.TargetDigest != digest {
		return fmt.Errorf("%w: HashiCorp target digest does not cover members", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, manifest.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != manifest.CreatedAt {
		return fmt.Errorf("%w: invalid target created_at", ErrMigrationMismatch)
	}
	return nil
}

// ValidateHashiCorpTargetManifestForAuthority binds target identities to the
// published Authority migration cut. It still does not prove that target Raft
// WAL or per-node bootstrap state exists.
func ValidateHashiCorpTargetManifestForAuthority(target HashiCorpTargetManifest, authority AuthorityMigrationManifest) error {
	if err := authority.validate(); err != nil {
		return err
	}
	if authority.destinationEngine() != hashicorpConsensusEngine {
		return fmt.Errorf("%w: target manifest requires HashiCorp destination", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	if target.MigrationID != authority.MigrationID || target.ClusterID != authority.Source.ClusterID || target.Epoch != authority.Source.Epoch {
		return fmt.Errorf("%w: HashiCorp target identity is not bound to Authority migration", ErrMigrationMismatch)
	}
	return nil
}

// validateHashiCorpTargetManifestForRuntime binds an already validated target
// manifest to the local runtime configuration that will open it. The immutable
// target manifest describes the original migrated group; a live membership
// plan may add or remove voters and is authoritative for the effective set.
// Every target member still present in the plan must match exactly, and any
// plan-added member must carry a complete identity binding. The offline
// manifest is intentionally kept independent from Config so it can be
// published before a process is configured, but a process must fail before
// opening Raft when its local identity differs.
func validateHashiCorpTargetManifestForRuntime(target HashiCorpTargetManifest, cfg Config) error {
	h := cfg.Hashicorp
	if h == nil || cfg.Engine != EngineHashiCorpRaft {
		return nil
	}
	if target.ClusterID != cfg.ClusterID {
		return fmt.Errorf("%w: target cluster %q differs from runtime cluster %q", ErrMigrationMismatch, target.ClusterID, cfg.ClusterID)
	}
	if target.GroupID != h.GroupID || target.Generation != h.Generation {
		return fmt.Errorf("%w: target HashiCorp group %q/v%d differs from runtime %q/v%d", ErrMigrationMismatch, target.GroupID, target.Generation, h.GroupID, h.Generation)
	}
	if target.Epoch != cfg.Epoch {
		return fmt.Errorf("%w: target epoch %d differs from runtime epoch %d", ErrMigrationMismatch, target.Epoch, cfg.Epoch)
	}
	targetMembers := make(map[string]HashiCorpTargetMember, len(target.Members))
	for _, member := range target.Members {
		targetMembers[member.NodeID] = member
	}
	if h.Membership != nil {
		overlap := 0
		for _, member := range h.Membership.Members {
			original, ok := targetMembers[member.ID]
			if !ok {
				if member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch == 0 {
					return fmt.Errorf("%w: plan-added member %q has no complete identity binding", ErrMigrationMismatch, member.ID)
				}
				continue
			}
			overlap++
			if member.Address != original.Address {
				return fmt.Errorf("%w: planned member %q address differs from target manifest", ErrMigrationMismatch, member.ID)
			}
			if member.PeerNodeID != "" && (member.PeerNodeID != original.PeerNodeID || member.Incarnation != original.Incarnation || member.Epoch != original.Epoch) {
				return fmt.Errorf("%w: planned member %q identity differs from target manifest", ErrMigrationMismatch, member.ID)
			}
			if h.Transport != nil || h.Membership.HasCertificatePins() {
				set := h.Membership.PeerCertificateSet(member.ID)
				if len(set) > 0 {
					fingerprint := strings.ToLower(strings.TrimSpace(original.CertificateFingerprint))
					matched := false
					for _, candidate := range set {
						if candidate == fingerprint {
							matched = true
							break
						}
					}
					if fingerprint != "" && !matched {
						return fmt.Errorf("%w: target certificate pin for member %q differs from runtime", ErrMigrationMismatch, member.ID)
					}
				} else if h.Transport != nil {
					pinned := strings.ToLower(strings.TrimSpace(h.Transport.PeerCertificates[member.ID]))
					if pinned != "" && pinned != original.CertificateFingerprint {
						return fmt.Errorf("%w: target certificate pin for member %q differs from runtime", ErrMigrationMismatch, member.ID)
					}
				}
			}
		}
		if overlap == 0 {
			return fmt.Errorf("%w: membership plan does not overlap the target manifest", ErrMigrationMismatch)
		}
		local, ok := h.Membership.EffectiveMember(cfg.NodeID)
		if !ok || local.Address != h.Advertise {
			return fmt.Errorf("%w: target manifest has no active planned local member %q", ErrMigrationMismatch, cfg.NodeID)
		}
		if local.PeerNodeID != "" {
			if local.Incarnation != cfg.Incarnation || local.Epoch != cfg.Epoch {
				return fmt.Errorf("%w: planned local identity for %q differs from runtime", ErrMigrationMismatch, cfg.NodeID)
			}
			return nil
		}
		original, ok := targetMembers[cfg.NodeID]
		if !ok {
			return fmt.Errorf("%w: plan-added local member %q has no identity binding", ErrMigrationMismatch, cfg.NodeID)
		}
		if original.Address != h.Advertise || original.PeerNodeID != cfg.PeerNodeID ||
			original.Incarnation != cfg.Incarnation || original.Epoch != cfg.Epoch {
			return fmt.Errorf("%w: target local identity for %q differs from runtime", ErrMigrationMismatch, cfg.NodeID)
		}
		return nil
	}
	runtimeMembers := make(map[string]string, len(h.Members))
	for _, member := range h.Members {
		runtimeMembers[member.ID] = member.Address
	}
	if len(runtimeMembers) != len(target.Members) {
		return fmt.Errorf("%w: target has %d members but runtime has %d", ErrMigrationMismatch, len(target.Members), len(runtimeMembers))
	}
	local := false
	for _, member := range target.Members {
		address, ok := runtimeMembers[member.NodeID]
		if !ok || address != member.Address {
			return fmt.Errorf("%w: target member %q/%q differs from runtime static membership", ErrMigrationMismatch, member.NodeID, member.Address)
		}
		if h.Transport != nil {
			pinned := strings.ToLower(strings.TrimSpace(h.Transport.PeerCertificates[member.NodeID]))
			if pinned != member.CertificateFingerprint {
				return fmt.Errorf("%w: target certificate pin for member %q differs from runtime", ErrMigrationMismatch, member.NodeID)
			}
		}
		if member.NodeID != cfg.NodeID {
			continue
		}
		local = true
		if member.Address != h.Advertise || member.PeerNodeID != cfg.PeerNodeID ||
			member.Incarnation != cfg.Incarnation || member.Epoch != cfg.Epoch {
			return fmt.Errorf("%w: target local identity for %q differs from runtime", ErrMigrationMismatch, cfg.NodeID)
		}
	}
	if !local {
		return fmt.Errorf("%w: target manifest has no local member %q", ErrMigrationMismatch, cfg.NodeID)
	}
	return nil
}

// ValidateHashiCorpTargetManifestForRuntime is the read-only operator form of
// the runtime identity check. Unlike an unconditional Open path, a preflight
// must reject a missing or weighted runtime rather than treating it as "not
// applicable": the caller explicitly selected this target as HashiCorp.
func ValidateHashiCorpTargetManifestForRuntime(target HashiCorpTargetManifest, cfg Config) error {
	if cfg.Engine != EngineHashiCorpRaft || cfg.Hashicorp == nil {
		return fmt.Errorf("%w: HashiCorp target requires a HashiCorp runtime config", ErrMigrationMismatch)
	}
	return validateHashiCorpTargetManifestForRuntime(target, cfg)
}

func hashicorpTargetDigest(manifest HashiCorpTargetManifest) (string, error) {
	if manifest.FormatVersion == hashicorpRollbackTargetManifestVersion {
		type identityV2 struct {
			ClusterID              string                  `json:"cluster_id"`
			GroupID                string                  `json:"group_id"`
			Generation             uint64                  `json:"generation"`
			Epoch                  uint64                  `json:"epoch"`
			Members                []HashiCorpTargetMember `json:"members"`
			StaticMembers          []HashiCorpTargetMember `json:"static_members"`
			SourceTargetDigest     string                  `json:"source_target_digest"`
			MembershipPlanRevision uint64                  `json:"membership_plan_revision"`
			MembershipPlanDigest   string                  `json:"membership_plan_digest"`
		}
		raw, err := json.Marshal(identityV2{manifest.ClusterID, manifest.GroupID, manifest.Generation, manifest.Epoch,
			manifest.Members, manifest.StaticMembers, manifest.SourceTargetDigest,
			manifest.MembershipPlanRevision, manifest.MembershipPlanDigest})
		if err != nil {
			return "", fmt.Errorf("%w: encode rollback target identity: %v", ErrMigrationMismatch, err)
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:]), nil
	}
	return hashicorpTargetDigestV1(manifest)
}

// HashiCorpTargetMatchesDurableIdentity binds an effective target manifest to
// the immutable target identity recorded in durable rollout state. The exact
// version-1 manifest must equal the recorded digest. A version-2 rollback
// target is accepted only when its SourceTargetDigest is that same immutable
// digest, so plan-added voters can be rolled back without rewriting the
// original target or pretending that its digest covers them.
func HashiCorpTargetMatchesDurableIdentity(target HashiCorpTargetManifest, migrationID, targetDigest string) bool {
	if target.MigrationID != migrationID {
		return false
	}
	if target.FormatVersion == hashicorpTargetManifestVersion {
		return target.TargetDigest == targetDigest
	}
	return target.FormatVersion == hashicorpRollbackTargetManifestVersion && target.SourceTargetDigest == targetDigest
}

// HashiCorpTargetStaticMembers returns the immutable migrated member set. For
// a version-2 rollback target this is StaticMembers; a version-1 target is
// entirely static.
func HashiCorpTargetStaticMembers(target HashiCorpTargetManifest) []HashiCorpTargetMember {
	if target.FormatVersion == hashicorpRollbackTargetManifestVersion {
		return append([]HashiCorpTargetMember(nil), target.StaticMembers...)
	}
	return append([]HashiCorpTargetMember(nil), target.Members...)
}

func hashicorpTargetDigestV1(manifest HashiCorpTargetManifest) (string, error) {
	type identity struct {
		ClusterID  string                  `json:"cluster_id"`
		GroupID    string                  `json:"group_id"`
		Generation uint64                  `json:"generation"`
		Epoch      uint64                  `json:"epoch"`
		Members    []HashiCorpTargetMember `json:"members"`
	}
	raw, err := json.Marshal(identity{manifest.ClusterID, manifest.GroupID, manifest.Generation, manifest.Epoch, manifest.Members})
	if err != nil {
		return "", fmt.Errorf("%w: encode target identity: %v", ErrMigrationMismatch, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// NewHashiCorpTargetManifest builds a canonical target manifest from the
// operator-provided node identities. It does not write files or materialize
// consensus state.
func NewHashiCorpTargetManifest(authority AuthorityMigrationManifest, clusterID, groupID string, generation, epoch uint64, members []HashiCorpTargetMember, now time.Time) (HashiCorpTargetManifest, error) {
	manifest := HashiCorpTargetManifest{
		Format: hashicorpTargetManifestFormat, FormatVersion: hashicorpTargetManifestVersion,
		MigrationID: authority.MigrationID, ClusterID: clusterID, GroupID: groupID,
		Generation: generation, Epoch: epoch, Members: append([]HashiCorpTargetMember(nil), members...),
		CreatedAt: now.UTC().Format(time.RFC3339),
	}
	sort.Slice(manifest.Members, func(i, j int) bool { return manifest.Members[i].NodeID < manifest.Members[j].NodeID })
	digest, err := hashicorpTargetDigest(manifest)
	if err != nil {
		return HashiCorpTargetManifest{}, err
	}
	manifest.TargetDigest = digest
	if err := ValidateHashiCorpTargetManifestForAuthority(manifest, authority); err != nil {
		return HashiCorpTargetManifest{}, err
	}
	return manifest, nil
}

// PublishHashiCorpTargetManifest atomically publishes a target manifest with
// file and directory fsync. Re-publishing the same identity is idempotent;
// replacing it with another target is rejected.
func PublishHashiCorpTargetManifest(path string, manifest HashiCorpTargetManifest) error {
	if err := ValidateHashiCorpTargetManifest(manifest); err != nil {
		return err
	}
	path, err := filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid target manifest path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return fmt.Errorf("%w: target manifest path: %v", ErrMigrationMismatch, err)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: target manifest is not a regular file", ErrMigrationMismatch)
		}
		got, err := LoadHashiCorpTargetManifest(path)
		if err != nil || got.TargetDigest != manifest.TargetDigest || got.MigrationID != manifest.MigrationID {
			return fmt.Errorf("%w: target manifest already has another identity", ErrMigrationMismatch)
		}
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".hashicorp-target-manifest-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(raw)
	}
	if err == nil {
		err = tmp.Sync()
	}
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		return fmt.Errorf("%w: publish HashiCorp target manifest: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

// LoadHashiCorpTargetManifest reads and strictly validates a canonical target
// manifest. Symlinks, duplicate fields, unknown fields and trailing values are
// rejected.
func LoadHashiCorpTargetManifest(path string) (HashiCorpTargetManifest, error) {
	var manifest HashiCorpTargetManifest
	raw, err := readHashiCorpRegularFile(path, maxHashicorpTargetManifestBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return manifest, err
		}
		return manifest, fmt.Errorf("%w: read HashiCorp target manifest: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("%w: decode HashiCorp target manifest: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return manifest, fmt.Errorf("%w: trailing HashiCorp target manifest data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(raw, canonical) {
		return manifest, fmt.Errorf("%w: HashiCorp target manifest is not canonical JSON", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpTargetManifest(manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}
