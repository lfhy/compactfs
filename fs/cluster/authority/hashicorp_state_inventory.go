package authority

// This file provides a read-only inventory check for already materialized
// HashiCorp state. It deliberately does not create, repair, bootstrap, or
// convert a Raft store. A successful inventory is evidence that the expected
// files and static identity are present; Node.Start remains the authoritative
// semantic WAL/bootstrap validator.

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
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	hashicorpStateInventoryFormat     = "compactfs-hashicorp-state-inventory"
	hashicorpStateInventoryVersion    = uint32(1)
	maxStateInventoryDocumentBytes    = int64(64 << 20)
	maxStateInventoryFiles            = 1 << 20
	maxStateInventoryBytes            = uint64(16 << 30)
	maxStateInventorySmallFile        = int64(64 << 10)
	maxHashiCorpStateInventoryWorkers = 4
)

// LoadHashiCorpTargetStateInventory reads a canonical, operator-published
// inventory and binds it to the supplied target manifest. The file is only an
// offline digest record; loading it never imports, repairs, bootstraps, or
// starts a Raft node.
func LoadHashiCorpTargetStateInventory(path string, target HashiCorpTargetManifest) (HashiCorpTargetStateInventory, error) {
	var inventory HashiCorpTargetStateInventory
	var err error
	path, err = normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return inventory, err
	}
	raw, err := readHashiCorpRegularFile(path, maxStateInventoryDocumentBytes)
	if err != nil {
		return inventory, fmt.Errorf("%w: read HashiCorp state inventory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return inventory, fmt.Errorf("%w: HashiCorp state inventory: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&inventory); err != nil {
		return inventory, fmt.Errorf("%w: decode HashiCorp state inventory: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return inventory, fmt.Errorf("%w: HashiCorp state inventory has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(inventory)
	if err != nil || !bytes.Equal(raw, canonical) {
		return inventory, fmt.Errorf("%w: HashiCorp state inventory is not canonical JSON", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return inventory, err
	}
	return inventory, nil
}

func normalizeHashiCorpInventoryPath(path string) (string, error) {
	if len(path) == 0 {
		return "", fmt.Errorf("%w: HashiCorp state inventory path is empty", ErrMigrationMismatch)
	}
	absolute, err := filepath.Abs(path)
	if err != nil || absolute == "." {
		return "", fmt.Errorf("%w: invalid HashiCorp state inventory path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(absolute); err != nil {
		return "", err
	}
	return absolute, nil
}

// HashiCorpTargetStateRecord is a portable digest record for one already
// materialized target member. Directory paths are intentionally excluded so a
// record can be collected on one host and reviewed on another.
type HashiCorpTargetStateRecord struct {
	NodeID          string `json:"node_id"`
	IdentitySHA256  string `json:"identity_sha256"`
	RaftStoreSHA256 string `json:"raft_store_sha256"`
	BootstrapSHA256 string `json:"bootstrap_sha256"`
	// BootstrapState distinguishes an original migrated member's completed
	// bootstrap marker from a plan-added joiner whose durable state was
	// installed through the raft snapshot path. Version-1 inventories leave
	// this field empty, so their canonical digests are unchanged.
	BootstrapState  string `json:"bootstrap_state,omitempty"`
	SnapshotsSHA256 string `json:"snapshots_sha256"`
	SnapshotFiles   uint64 `json:"snapshot_files"`
	SnapshotBytes   uint64 `json:"snapshot_bytes"`
	StateSHA256     string `json:"state_sha256"`
}

// HashiCorpTargetStateInventory is an offline, read-only inventory of
// per-member HashiCorp state. It never authorizes a fresh group bootstrap.
type HashiCorpTargetStateInventory struct {
	Format        string                       `json:"format"`
	FormatVersion uint32                       `json:"format_version"`
	MigrationID   string                       `json:"migration_id"`
	TargetDigest  string                       `json:"target_digest"`
	Members       []HashiCorpTargetStateRecord `json:"members"`
	CreatedAt     string                       `json:"created_at"`
}

// HashiCorpTargetStateDigests carries the two complementary inventory
// digests produced by one inspection pass: the full byte digest used to
// reproduce a stopped target state, and the stable projection used to bind it
// to the prepare-time intent across volatile Raft rewrites.
type HashiCorpTargetStateDigests struct {
	InventorySHA256 string `json:"inventory_sha256"`
	StableSHA256    string `json:"stable_sha256"`
}

// HashiCorpTargetStateInventorySHA256 returns the stable digest that a
// rollback proof binds to the currently observed target member state. It
// covers the target identity and ordered member records, while deliberately
// excluding CreatedAt so the operator and coordinator can observe the same
// state without coordinating a timestamp.
func HashiCorpTargetStateInventorySHA256(target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory) (string, error) {
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return "", err
	}
	payload := struct {
		TargetDigest string                       `json:"target_digest"`
		Members      []HashiCorpTargetStateRecord `json:"members"`
	}{TargetDigest: target.TargetDigest, Members: inventory.Members}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: encode HashiCorp target state digest: %v", ErrMigrationMismatch, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HashiCorpTargetStateStableSHA256 returns a projection of the inventory that
// excludes bytes a serving process and a graceful Raft stop may legitimately
// rewrite: raft.db (term/vote/log state) and the snapshot tree. The projection
// covers the manifest target digest plus each member's immutable identity and
// completed bootstrap marker, so it can bind a prepare-time inventory to a
// post-stop inventory without pretending that stopped Raft bytes equal the
// pre-start bytes. The full inventory digest remains the byte-reproduction
// baseline for control copies and quarantine.
func HashiCorpTargetStateStableSHA256(target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory) (string, error) {
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return "", err
	}
	type stableMember struct {
		NodeID          string `json:"node_id"`
		IdentitySHA256  string `json:"identity_sha256"`
		BootstrapSHA256 string `json:"bootstrap_sha256"`
	}
	payload := struct {
		TargetDigest string         `json:"target_digest"`
		Members      []stableMember `json:"members"`
	}{TargetDigest: target.TargetDigest, Members: make([]stableMember, 0, len(inventory.Members))}
	for _, record := range inventory.Members {
		payload.Members = append(payload.Members, stableMember{
			NodeID: record.NodeID, IdentitySHA256: record.IdentitySHA256, BootstrapSHA256: record.BootstrapSHA256,
		})
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: encode HashiCorp target stable-state digest: %v", ErrMigrationMismatch, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// InspectHashiCorpTargetState performs a strictly read-only inspection of
// each configured member directory and returns a canonical inventory. It
// requires the identity marker, completed bootstrap marker, non-empty raft.db,
// and a non-symlink snapshots directory. It does not parse or mutate the
// upstream WAL; Node.Start must still open each state before serving.
func InspectHashiCorpTargetState(target HashiCorpTargetManifest, directories map[string]string, now time.Time) (HashiCorpTargetStateInventory, error) {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return HashiCorpTargetStateInventory{}, err
	}
	normalized, err := normalizeHashiCorpStateDirectories(target, directories, true)
	if err != nil {
		return HashiCorpTargetStateInventory{}, err
	}
	inventory := HashiCorpTargetStateInventory{
		Format: hashicorpStateInventoryFormat, FormatVersion: hashicorpStateInventoryVersion,
		MigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		CreatedAt: now.UTC().Format(time.RFC3339),
		Members:   make([]HashiCorpTargetStateRecord, 0, len(target.Members)),
	}
	records := make([]HashiCorpTargetStateRecord, len(target.Members))
	errs := make([]error, len(target.Members))
	configurationDigest, err := hashicorpTargetStateConfigurationDigest(target)
	if err != nil {
		return HashiCorpTargetStateInventory{}, err
	}
	jobs := make(chan int)
	workerCount := len(target.Members)
	if workerCount > maxHashiCorpStateInventoryWorkers {
		workerCount = maxHashiCorpStateInventoryWorkers
	}
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer workers.Done()
			for index := range jobs {
				member := target.Members[index]
				records[index], errs[index] = inspectHashiCorpTargetStateMemberWithBootstrapAndConfigurationDigest(target, member, normalized[member.NodeID], false, configurationDigest)
			}
		}()
	}
	for index := range target.Members {
		jobs <- index
	}
	close(jobs)
	workers.Wait()
	for index, err := range errs {
		if err != nil {
			return HashiCorpTargetStateInventory{}, err
		}
		inventory.Members = append(inventory.Members, records[index])
	}
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return HashiCorpTargetStateInventory{}, err
	}
	return inventory, nil
}

// ValidateHashiCorpTargetStateInventory validates the portable inventory
// shape and binds every record to the target member set. It does not claim
// that the digests prove cross-host transfer or that a Raft node can start.
func ValidateHashiCorpTargetStateInventory(target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory) error {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return err
	}
	if inventory.Format != hashicorpStateInventoryFormat || inventory.FormatVersion != hashicorpStateInventoryVersion ||
		inventory.MigrationID != target.MigrationID || inventory.TargetDigest != target.TargetDigest || len(inventory.Members) != len(target.Members) {
		return fmt.Errorf("%w: HashiCorp state inventory identity or version mismatch", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, inventory.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != inventory.CreatedAt {
		return fmt.Errorf("%w: invalid HashiCorp state inventory timestamp", ErrMigrationMismatch)
	}
	want := make(map[string]HashiCorpTargetMember, len(target.Members))
	for _, member := range target.Members {
		want[member.NodeID] = member
	}
	previous := ""
	seen := make(map[string]bool, len(inventory.Members))
	for _, record := range inventory.Members {
		if previous != "" && record.NodeID <= previous {
			return fmt.Errorf("%w: state inventory members must be sorted by node_id", ErrMigrationMismatch)
		}
		if seen[record.NodeID] || want[record.NodeID].NodeID == "" {
			return fmt.Errorf("%w: state inventory member %q is not unique in target", ErrMigrationMismatch, record.NodeID)
		}
		seen[record.NodeID] = true
		for name, digest := range map[string]string{
			"identity_sha256": record.IdentitySHA256, "raft_store_sha256": record.RaftStoreSHA256,
			"bootstrap_sha256": record.BootstrapSHA256, "snapshots_sha256": record.SnapshotsSHA256,
			"state_sha256": record.StateSHA256,
		} {
			if !isLowerHex(digest, sha256.Size*2) {
				return fmt.Errorf("%w: invalid %s for %q", ErrMigrationMismatch, name, record.NodeID)
			}
		}
		if record.StateSHA256 != combinedStateDigest(record.IdentitySHA256, record.RaftStoreSHA256, record.BootstrapSHA256, record.SnapshotsSHA256) {
			return fmt.Errorf("%w: state digest does not cover component digests for %q", ErrMigrationMismatch, record.NodeID)
		}
		switch record.BootstrapState {
		case "":
			// Version-1 inventories predate the explicit bootstrap-state field
			// and remain canonical without it.
		case "complete":
			if !hashiCorpTargetMemberIsStatic(target, record.NodeID) {
				return fmt.Errorf("%w: plan-added member %q records a completed bootstrap marker", ErrMigrationMismatch, record.NodeID)
			}
		case "absent":
			if hashiCorpTargetMemberIsStatic(target, record.NodeID) {
				return fmt.Errorf("%w: static member %q records an absent bootstrap marker", ErrMigrationMismatch, record.NodeID)
			}
		default:
			return fmt.Errorf("%w: invalid bootstrap state %q for %q", ErrMigrationMismatch, record.BootstrapState, record.NodeID)
		}
		previous = record.NodeID
	}
	return nil
}

// ValidateHashiCorpTargetState re-inspects the supplied directories and
// compares every portable digest with inventory. It is the consistency check
// an offline executor can run before publishing a target bundle; it performs
// no writes and does not import or start any Raft process.
func ValidateHashiCorpTargetState(target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory, directories map[string]string) error {
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return err
	}
	created, err := time.Parse(time.RFC3339, inventory.CreatedAt)
	if err != nil {
		return fmt.Errorf("%w: invalid inventory timestamp: %v", ErrMigrationMismatch, err)
	}
	got, err := InspectHashiCorpTargetState(target, directories, created)
	if err != nil {
		return err
	}
	wantRaw, _ := json.Marshal(inventory.Members)
	gotRaw, _ := json.Marshal(got.Members)
	if !bytes.Equal(wantRaw, gotRaw) {
		return fmt.Errorf("%w: materialized state differs from inventory", ErrMigrationMismatch)
	}
	return nil
}

func inspectHashiCorpTargetStateMember(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string) (HashiCorpTargetStateRecord, error) {
	return inspectHashiCorpTargetStateMemberWithBootstrap(target, member, directory, false)
}

func hashicorpTargetStateConfigurationDigest(target HashiCorpTargetManifest) (string, error) {
	members := target.Members
	if target.FormatVersion == hashicorpRollbackTargetManifestVersion {
		members = target.StaticMembers
	}
	staticMembers := make([]hashicorpraft.Member, 0, len(members))
	for _, targetMember := range members {
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: targetMember.NodeID, Address: targetMember.Address})
	}
	configurationDigest, err := hashicorpraft.StaticConfigurationSHA256(staticMembers)
	if err != nil {
		return "", fmt.Errorf("%w: target static configuration: %v", ErrMigrationMismatch, err)
	}
	return configurationDigest, nil
}

// validateHashiCorpTargetStateMemberIdentity checks static member identity and
// bootstrap completion without scanning a live Raft store or snapshot tree.
// Inventory collection adds the bounded file digests separately.
func validateHashiCorpTargetStateMemberIdentity(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string, allowInitializing bool) error {
	configurationDigest, err := hashicorpTargetStateConfigurationDigest(target)
	if err != nil {
		return err
	}
	return validateHashiCorpTargetStateMemberIdentityWithConfigurationDigestAndBootstrap(target, member, directory, allowInitializing, hashiCorpTargetMemberIsStatic(target, member.NodeID), configurationDigest)
}

func validateHashiCorpTargetStateMemberIdentityWithConfigurationDigest(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string, allowInitializing bool, configurationDigest string) error {
	return validateHashiCorpTargetStateMemberIdentityWithConfigurationDigestAndBootstrap(target, member, directory, allowInitializing, hashiCorpTargetMemberIsStatic(target, member.NodeID), configurationDigest)
}

// hashiCorpTargetMemberIsStatic reports whether the member belongs to the
// immutable migrated target configuration. A version-2 rollback target keeps
// the original member list in StaticMembers and may additionally list members
// added by the live plan. Static members retain the bootstrap marker written
// by the real first-start restore; plan-added members have no such marker
// because their first durable state arrives through InstallSnapshot.
func hashiCorpTargetMemberIsStatic(target HashiCorpTargetManifest, nodeID string) bool {
	if target.FormatVersion != hashicorpRollbackTargetManifestVersion {
		return true
	}
	for _, member := range target.StaticMembers {
		if member.NodeID == nodeID {
			return true
		}
	}
	return false
}

func validateHashiCorpTargetStateMemberIdentityWithConfigurationDigestAndBootstrap(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string, allowInitializing, requireBootstrap bool, configurationDigest string) error {
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: state directory for %q is not a regular directory: %v", ErrMigrationMismatch, member.NodeID, err)
	}
	identityPath := filepath.Join(directory, "engine-identity.json")
	storePath := filepath.Join(directory, "raft.db")
	bootstrapPath := filepath.Join(directory, "bootstrap-state.json")
	snapshotsPath := filepath.Join(directory, "snapshots")
	required := []string{identityPath, storePath}
	if requireBootstrap {
		required = append(required, bootstrapPath)
	}
	for _, path := range required {
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() == 0 {
			return fmt.Errorf("%w: required state file %s is missing, empty, or non-regular", ErrMigrationMismatch, path)
		}
	}
	if !requireBootstrap {
		if _, statErr := os.Lstat(bootstrapPath); statErr == nil {
			return fmt.Errorf("%w: plan-added member %q unexpectedly has a bootstrap marker", ErrMigrationMismatch, member.NodeID)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect bootstrap marker for %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		}
	}
	snapshotInfo, err := os.Lstat(snapshotsPath)
	if err != nil || !snapshotInfo.IsDir() || snapshotInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: snapshots directory for %q is invalid", ErrMigrationMismatch, member.NodeID)
	}
	identity, err := hashicorpraft.LoadIdentity(directory)
	if err != nil {
		return fmt.Errorf("%w: load identity for %q: %v", ErrMigrationMismatch, member.NodeID, err)
	}
	if identity.Engine != hashicorpraft.EngineName || identity.FormatVersion != hashicorpraft.FormatVersion ||
		identity.ClusterID != target.ClusterID || identity.NodeID != member.NodeID || identity.PeerNodeID != member.PeerNodeID ||
		identity.Incarnation != member.Incarnation || identity.Epoch != target.Epoch || identity.GroupID != target.GroupID || identity.Generation != target.Generation {
		return fmt.Errorf("%w: identity for %q does not match target", ErrMigrationMismatch, member.NodeID)
	}
	if identity.ConfigurationSHA256 != configurationDigest {
		return fmt.Errorf("%w: identity for %q has a different static configuration", ErrMigrationMismatch, member.NodeID)
	}
	if requireBootstrap {
		expectation := bootstrapMarkerCompleted
		if allowInitializing {
			expectation = bootstrapMarkerInitializing
		}
		if err := validateBootstrapMarker(bootstrapPath, identity, expectation); err != nil {
			return err
		}
	}
	return nil
}

func inspectHashiCorpTargetStateMemberWithBootstrap(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string, allowInitializing bool) (HashiCorpTargetStateRecord, error) {
	configurationDigest, err := hashicorpTargetStateConfigurationDigest(target)
	if err != nil {
		return HashiCorpTargetStateRecord{}, err
	}
	return inspectHashiCorpTargetStateMemberWithBootstrapAndConfigurationDigest(target, member, directory, allowInitializing, configurationDigest)
}

func inspectHashiCorpTargetStateMemberWithBootstrapAndConfigurationDigest(target HashiCorpTargetManifest, member HashiCorpTargetMember, directory string, allowInitializing bool, configurationDigest string) (HashiCorpTargetStateRecord, error) {
	requireBootstrap := hashiCorpTargetMemberIsStatic(target, member.NodeID)
	if err := validateHashiCorpTargetStateMemberIdentityWithConfigurationDigestAndBootstrap(target, member, directory, allowInitializing, requireBootstrap, configurationDigest); err != nil {
		return HashiCorpTargetStateRecord{}, err
	}
	identityPath := filepath.Join(directory, "engine-identity.json")
	storePath := filepath.Join(directory, "raft.db")
	bootstrapPath := filepath.Join(directory, "bootstrap-state.json")
	snapshotsPath := filepath.Join(directory, "snapshots")
	identityDigest, err := hashFileSHA256(identityPath, maxStateInventorySmallFile)
	if err != nil {
		return HashiCorpTargetStateRecord{}, err
	}
	storeDigest, err := hashFileSHA256(storePath, int64(maxStateInventoryBytes))
	if err != nil {
		return HashiCorpTargetStateRecord{}, err
	}
	bootstrapDigest, bootstrapState := "", ""
	if requireBootstrap {
		bootstrapDigest, err = hashFileSHA256(bootstrapPath, maxStateInventorySmallFile)
		if err != nil {
			return HashiCorpTargetStateRecord{}, err
		}
		bootstrapState = "complete"
	} else if _, statErr := os.Lstat(bootstrapPath); errors.Is(statErr, os.ErrNotExist) {
		// A plan-added joiner receives its first state through the validated
		// raft snapshot; product's join path does not write a static bootstrap
		// marker. Bind that absence explicitly so a later appearing marker is
		// a digest change rather than silent drift.
		sum := sha256.Sum256([]byte("absent"))
		bootstrapDigest = hex.EncodeToString(sum[:])
		bootstrapState = "absent"
	} else if statErr != nil {
		return HashiCorpTargetStateRecord{}, statErr
	} else {
		return HashiCorpTargetStateRecord{}, fmt.Errorf("%w: plan-added member %q unexpectedly has a bootstrap marker", ErrMigrationMismatch, member.NodeID)
	}
	snapshotDigest, snapshotFiles, snapshotBytes, err := hashSnapshotTree(snapshotsPath)
	if err != nil {
		return HashiCorpTargetStateRecord{}, err
	}
	return HashiCorpTargetStateRecord{
		NodeID: member.NodeID, IdentitySHA256: identityDigest, RaftStoreSHA256: storeDigest,
		BootstrapSHA256: bootstrapDigest, BootstrapState: bootstrapState, SnapshotsSHA256: snapshotDigest,
		SnapshotFiles: snapshotFiles, SnapshotBytes: snapshotBytes,
		StateSHA256: combinedStateDigest(identityDigest, storeDigest, bootstrapDigest, snapshotDigest),
	}, nil
}

func combinedStateDigest(identity, store, bootstrap, snapshots string) string {
	hash := sha256.New()
	for _, digest := range []string{identity, store, bootstrap, snapshots} {
		_, _ = io.WriteString(hash, digest)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func validateCompletedBootstrapMarker(path string, identity hashicorpraft.Identity) error {
	return validateBootstrapMarker(path, identity, bootstrapMarkerCompleted)
}

type bootstrapMarkerExpectation uint8

const (
	bootstrapMarkerCompleted bootstrapMarkerExpectation = iota + 1
	bootstrapMarkerInitializing
)

func validateBootstrapMarker(path string, identity hashicorpraft.Identity, expectation bootstrapMarkerExpectation) error {
	raw, err := readHashiCorpRegularFile(path, maxStateInventorySmallFile)
	if err != nil {
		return fmt.Errorf("%w: read bootstrap marker: %v", ErrMigrationMismatch, err)
	}
	var marker struct {
		Engine              string `json:"engine"`
		FormatVersion       uint32 `json:"format_version"`
		ClusterID           string `json:"cluster_id"`
		NodeID              string `json:"node_id"`
		PeerNodeID          string `json:"peer_node_id,omitempty"`
		Incarnation         string `json:"incarnation,omitempty"`
		Epoch               uint64 `json:"epoch,omitempty"`
		GroupID             string `json:"group_id,omitempty"`
		Generation          uint64 `json:"generation,omitempty"`
		ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
		State               string `json:"state"`
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return fmt.Errorf("%w: bootstrap marker: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return fmt.Errorf("%w: decode bootstrap marker: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: bootstrap marker has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return fmt.Errorf("%w: bootstrap marker is not canonical JSON", ErrMigrationMismatch)
	}
	stateMatches := marker.State == "complete"
	if expectation == bootstrapMarkerInitializing {
		stateMatches = marker.State == "initializing"
	}
	if marker.Engine != identity.Engine || marker.FormatVersion != identity.FormatVersion || marker.ClusterID != identity.ClusterID ||
		marker.NodeID != identity.NodeID || marker.PeerNodeID != identity.PeerNodeID || marker.Incarnation != identity.Incarnation ||
		marker.Epoch != identity.Epoch || marker.GroupID != identity.GroupID || marker.Generation != identity.Generation ||
		marker.ConfigurationSHA256 != identity.ConfigurationSHA256 || !stateMatches {
		return fmt.Errorf("%w: bootstrap marker does not match expected state", ErrMigrationMismatch)
	}
	return nil
}

func hashFileSHA256(path string, maxBytes int64) (string, error) {
	digest, err := hashHashiCorpRegularFile(path, maxBytes)
	if err != nil {
		return "", fmt.Errorf("%w: hash state file %s: %v", ErrMigrationMismatch, path, err)
	}
	return digest, nil
}

func hashSnapshotTree(root string) (string, uint64, uint64, error) {
	hash := sha256.New()
	var files, total uint64
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if entry.Type()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: snapshot symlink directory %s", ErrMigrationMismatch, path)
			}
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 || !entry.Type().IsRegular() {
			return fmt.Errorf("%w: snapshot entry %s is not a regular file", ErrMigrationMismatch, path)
		}
		files++
		if files > maxStateInventoryFiles {
			return fmt.Errorf("%w: snapshot file count exceeds limit", ErrMigrationMismatch)
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		_, _ = io.WriteString(hash, rel+"\x00")
		n, err := copyHashiCorpRegularFile(hash, path, int64(maxStateInventoryBytes))
		if err != nil {
			return err
		}
		if n < 0 || uint64(n) > maxStateInventoryBytes || total > maxStateInventoryBytes-uint64(n) {
			return fmt.Errorf("%w: snapshot bytes exceed bounded inventory size", ErrMigrationMismatch)
		}
		total += uint64(n)
		return nil
	})
	if err != nil {
		return "", 0, 0, fmt.Errorf("%w: hash snapshot tree: %v", ErrMigrationMismatch, err)
	}
	return hex.EncodeToString(hash.Sum(nil)), files, total, nil
}
