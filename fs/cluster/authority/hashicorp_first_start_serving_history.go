package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// HashiCorpFirstStartServingHistoryProtocolVersion is an explicit opt-in in
// the original v2 activation anchor. Existing builders retain protocol 1.
const HashiCorpFirstStartServingHistoryProtocolVersion = uint32(2)

const (
	firstStartServingHistoryVersion      = uint32(1)
	firstStartServingHistoryOriginFormat = "compactfs-hashicorp-first-start-serving-history-origin"
	firstStartServingHistoryIntentFormat = "compactfs-hashicorp-first-start-serving-history-intent"
	firstStartServingHistoryOriginFile   = "hashicorp-first-start-serving-history-origin.json"
	firstStartServingHistoryIntentFile   = "hashicorp-first-start-serving-history-intent.json"
)

// HashiCorpFirstStartServingHistory observes this protocol's immutable origin
// and supported-publisher authorization intent. AuthorizationAttempted remains
// true when the grant is missing. It is not proof against privileged deletion,
// an external proof verifier, a quorum, or historical product availability.
// BootstrapSHA256 is the original initializing marker's hash, never refreshed
// to the subsequent completed marker. Version is this observation schema's v1.
type HashiCorpFirstStartServingHistory struct {
	Version                uint32 `json:"version"`
	NodeID                 string `json:"node_id"`
	AuthorityService       string `json:"authority_service"`
	OriginSHA256           string `json:"origin_sha256"`
	ActivationHoldSHA256   string `json:"activation_hold_sha256"`
	ServingHoldSHA256      string `json:"serving_hold_sha256"`
	SeedInventorySHA256    string `json:"seed_inventory_sha256"`
	BootstrapSHA256        string `json:"bootstrap_sha256"`
	AuthorizationAttempted bool   `json:"authorization_attempted"`
	AuthorizationSHA256    string `json:"authorization_sha256,omitempty"`
	Granted                bool   `json:"granted"`
}

// validateFirstStartServingHistoryObservation checks sanitized observations;
// it does not authenticate an external producer or re-read its filesystem.
// Empty node/service arguments are only for the binding-only validator.
func validateFirstStartServingHistoryObservation(history *HashiCorpFirstStartServingHistory, nodeID, service, holdSHA, leafSHA, seedSHA string) error {
	if history == nil {
		return nil
	}
	h := *history
	if h.Version != firstStartServingHistoryVersion || !validFirstStartServingHistoryMember(h.NodeID, h.AuthorityService) ||
		(nodeID != "" && h.NodeID != nodeID) || (service != "" && h.AuthorityService != service) ||
		h.ActivationHoldSHA256 != holdSHA || h.ServingHoldSHA256 != leafSHA || h.SeedInventorySHA256 != seedSHA ||
		h.AuthorizationAttempted != (h.AuthorizationSHA256 != "") || (h.Granted && !h.AuthorizationAttempted) {
		return ErrMigrationMismatch
	}
	for _, digest := range []string{h.OriginSHA256, h.ActivationHoldSHA256, h.ServingHoldSHA256, h.SeedInventorySHA256, h.BootstrapSHA256} {
		if !isLowerHex(digest, 64) {
			return ErrMigrationMismatch
		}
	}
	if h.AuthorizationAttempted && !isLowerHex(h.AuthorizationSHA256, 64) {
		return ErrMigrationMismatch
	}
	return nil
}

// Each capture window reads origin, engine identity and bootstrap, followed by
// the intent and grant only when present. Legacy captures read none of these.
func firstStartServingHistoryObservationRecords(history *HashiCorpFirstStartServingHistory) uint64 {
	if history == nil {
		return 0
	}
	records := uint64(3)
	if history.AuthorizationAttempted {
		records++
	}
	if history.Granted {
		records++
	}
	return records
}

func cloneFirstStartServingHistory(history *HashiCorpFirstStartServingHistory) *HashiCorpFirstStartServingHistory {
	if history == nil {
		return nil
	}
	copied := *history
	return &copied
}

type firstStartServingHistoryOrigin struct {
	Format               string `json:"format"`
	FormatVersion        uint32 `json:"format_version"`
	NodeID               string `json:"node_id"`
	AuthorityService     string `json:"authority_service"`
	ActivationHoldSHA256 string `json:"activation_hold_sha256"`
	ServingHoldSHA256    string `json:"serving_hold_sha256"`
	SeedInventorySHA256  string `json:"seed_inventory_sha256"`
	BootstrapSHA256      string `json:"bootstrap_sha256"`
}

type firstStartServingHistoryIntent struct {
	Format              string `json:"format"`
	FormatVersion       uint32 `json:"format_version"`
	NodeID              string `json:"node_id"`
	AuthorityService    string `json:"authority_service"`
	OriginSHA256        string `json:"origin_sha256"`
	AuthorizationSHA256 string `json:"authorization_sha256"`
}

// The field order matches the upstream canonical bootstrap record. Only the
// State field is normalized when checking its historical initial digest.
type firstStartServingHistoryBootstrap struct {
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

type firstStartServingHistoryReader func(string, int64, any) error

func HashiCorpFirstStartServingHistoryOriginPath(directory string) string {
	return filepath.Join(directory, firstStartServingHistoryOriginFile)
}
func HashiCorpFirstStartServingHistoryIntentPath(directory string) string {
	return filepath.Join(directory, firstStartServingHistoryIntentFile)
}

// ReadHashiCorpFirstStartServingHistory is bounded, read-only and zero on every
// error. Protocol 1 cannot provide this history and fails rather than inventing
// a never-attempted observation. Kernel file I/O is not context-interruptible.
func ReadHashiCorpFirstStartServingHistory(ctx context.Context, directory, nodeID, service string) (HashiCorpFirstStartServingHistory, error) {
	var zero HashiCorpFirstStartServingHistory
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	binding, err := loadFirstStartServingBindingBase(directory, nodeID, service)
	if err != nil {
		return zero, err
	}
	return readFirstStartServingHistory(ctx, binding, nil)
}

func firstStartServingHistoryRecord(path string, max int64, out any) error {
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	raw, err := readHashiCorpRegularFile(path, max)
	if err != nil {
		return err
	}
	if err := decodeHashiCorpObservedJSON(raw, out); err != nil {
		return fmt.Errorf("%w: noncanonical serving history %q: %v", ErrMigrationMismatch, filepath.Base(path), err)
	}
	return nil
}

func rejectFirstStartServingHistoryFiles(directory string) error {
	for _, path := range []string{HashiCorpFirstStartServingHistoryOriginPath(directory), HashiCorpFirstStartServingHistoryIntentPath(directory)} {
		if _, err := os.Lstat(path); err == nil {
			return fmt.Errorf("%w: serving history mixed with legacy protocol", ErrMigrationMismatch)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func validFirstStartServingHistoryMember(nodeID, service string) bool {
	return strings.TrimSpace(nodeID) != "" && utf8.ValidString(nodeID) && validFirstStartAuthorityService(service)
}

func validateFirstStartServingHistoryOrigin(origin firstStartServingHistoryOrigin, binding firstStartServingBinding) error {
	if origin.Format != firstStartServingHistoryOriginFormat || origin.FormatVersion != firstStartServingHistoryVersion ||
		!validFirstStartServingHistoryMember(origin.NodeID, origin.AuthorityService) || origin.NodeID != binding.leaf.NodeID || origin.AuthorityService != binding.leaf.AuthorityService ||
		origin.ActivationHoldSHA256 != binding.holdSHA || origin.ServingHoldSHA256 != binding.leafSHA || origin.SeedInventorySHA256 != binding.hold.SeedInventorySHA256 || !isLowerHex(origin.BootstrapSHA256, 64) {
		return fmt.Errorf("%w: serving history origin differs from anchor", ErrMigrationMismatch)
	}
	return nil
}

func firstStartServingHistoryInitialBootstrap(ctx context.Context, binding firstStartServingBinding, read firstStartServingHistoryReader) ([]byte, string, error) {
	if err := servingReleaseContext(ctx); err != nil {
		return nil, "", err
	}
	state := filepath.Join(binding.directory, hashicorpStateDirName)
	var identity hashicorpraft.Identity
	if err := read(filepath.Join(state, "engine-identity.json"), maxHashicorpFirstStartActivationBytes, &identity); err != nil {
		return nil, "", err
	}
	var member HashiCorpTargetMember
	for _, candidate := range binding.target.Members {
		if candidate.NodeID == binding.leaf.NodeID {
			member = candidate
			break
		}
	}
	peers := make([]hashicorpraft.Member, 0, len(binding.target.Members))
	for _, candidate := range binding.target.Members {
		peers = append(peers, hashicorpraft.Member{ID: candidate.NodeID, Address: candidate.Address})
	}
	configSHA, err := hashicorpraft.StaticConfigurationSHA256(peers)
	if err != nil {
		return nil, "", err
	}
	if member.NodeID == "" || identity.Engine != hashicorpraft.EngineName || identity.FormatVersion != hashicorpraft.FormatVersion || identity.ClusterID != binding.target.ClusterID || identity.NodeID != member.NodeID || identity.PeerNodeID != member.PeerNodeID || identity.Incarnation != member.Incarnation || identity.Epoch != binding.target.Epoch || identity.GroupID != binding.target.GroupID || identity.Generation != binding.target.Generation || identity.ConfigurationSHA256 != configSHA {
		return nil, "", fmt.Errorf("%w: serving history bootstrap identity differs", ErrMigrationMismatch)
	}
	var bootstrap firstStartServingHistoryBootstrap
	if err := read(filepath.Join(state, "bootstrap-state.json"), maxHashicorpFirstStartActivationBytes, &bootstrap); err != nil {
		return nil, "", err
	}
	if bootstrap.Engine != identity.Engine || bootstrap.FormatVersion != identity.FormatVersion || bootstrap.ClusterID != identity.ClusterID || bootstrap.NodeID != identity.NodeID || bootstrap.PeerNodeID != identity.PeerNodeID || bootstrap.Incarnation != identity.Incarnation || bootstrap.Epoch != identity.Epoch || bootstrap.GroupID != identity.GroupID || bootstrap.Generation != identity.Generation || bootstrap.ConfigurationSHA256 != identity.ConfigurationSHA256 || (bootstrap.State != "initializing" && bootstrap.State != "complete") {
		return nil, "", fmt.Errorf("%w: serving history bootstrap marker differs", ErrMigrationMismatch)
	}
	current := bootstrap.State
	bootstrap.State = "initializing"
	initial, err := json.Marshal(bootstrap)
	if err != nil {
		return nil, "", err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return nil, "", err
	}
	return initial, current, nil
}

func readFirstStartServingHistory(ctx context.Context, binding firstStartServingBinding, read firstStartServingHistoryReader) (HashiCorpFirstStartServingHistory, error) {
	var zero HashiCorpFirstStartServingHistory
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	if binding.hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion {
		if err := rejectFirstStartServingHistoryFiles(binding.directory); err != nil {
			return zero, err
		}
		return zero, fmt.Errorf("%w: serving history requires protocol 2", ErrMigrationMismatch)
	}
	if read == nil {
		read = firstStartServingHistoryRecord
	}
	var origin firstStartServingHistoryOrigin
	if err := read(HashiCorpFirstStartServingHistoryOriginPath(binding.directory), maxHashicorpFirstStartActivationBytes, &origin); err != nil {
		return zero, err
	}
	if err := validateFirstStartServingHistoryOrigin(origin, binding); err != nil {
		return zero, err
	}
	initial, _, err := firstStartServingHistoryInitialBootstrap(ctx, binding, read)
	if err != nil {
		return zero, err
	}
	if origin.BootstrapSHA256 != firstStartServingSHA(initial) {
		return zero, fmt.Errorf("%w: historical bootstrap differs", ErrMigrationMismatch)
	}
	raw, err := json.Marshal(origin)
	if err != nil {
		return zero, err
	}
	out := HashiCorpFirstStartServingHistory{Version: firstStartServingHistoryVersion, NodeID: origin.NodeID, AuthorityService: origin.AuthorityService, OriginSHA256: firstStartServingSHA(raw), ActivationHoldSHA256: origin.ActivationHoldSHA256, ServingHoldSHA256: origin.ServingHoldSHA256, SeedInventorySHA256: origin.SeedInventorySHA256, BootstrapSHA256: origin.BootstrapSHA256}
	var intent firstStartServingHistoryIntent
	if err := read(HashiCorpFirstStartServingHistoryIntentPath(binding.directory), maxHashicorpFirstStartActivationBytes, &intent); err == nil {
		if intent.Format != firstStartServingHistoryIntentFormat || intent.FormatVersion != firstStartServingHistoryVersion || intent.NodeID != out.NodeID || intent.AuthorityService != out.AuthorityService || intent.OriginSHA256 != out.OriginSHA256 || !isLowerHex(intent.AuthorizationSHA256, 64) {
			return zero, fmt.Errorf("%w: serving history intent differs", ErrMigrationMismatch)
		}
		out.AuthorizationAttempted, out.AuthorizationSHA256 = true, intent.AuthorizationSHA256
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}
	var grant HashiCorpFirstStartServingAuthorization
	if err := read(HashiCorpFirstStartServingAuthorizationPath(binding.directory), maxHashicorpFirstStartActivationBytes, &grant); err == nil {
		if err := validateFirstStartServingAuthorization(grant); err != nil {
			return zero, err
		}
		grantRaw, err := json.Marshal(grant)
		if err != nil {
			return zero, err
		}
		if !out.AuthorizationAttempted || firstStartServingSHA(grantRaw) != out.AuthorizationSHA256 {
			return zero, fmt.Errorf("%w: grant lacks its exact prior serving intent", ErrMigrationMismatch)
		}
		var release HashiCorpFirstStartActivationRelease
		releaseSHA := binding.releaseSHA
		if binding.release != nil {
			release = *binding.release
		} else {
			var err error
			release, releaseSHA, err = firstStartServingActivationRelease(binding)
			if err != nil {
				return zero, err
			}
		}
		if err := validateFirstStartServingAuthorizationBinding(grant, binding, release, releaseSHA); err != nil {
			return zero, err
		}
		out.Granted = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}
	if err := servingReleaseContext(ctx); err != nil {
		return zero, err
	}
	return out, nil
}

func publishFirstStartServingHistoryOrigin(ctx context.Context, binding firstStartServingBinding, ops firstStartServingReleaseIO) error {
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	path := HashiCorpFirstStartServingHistoryOriginPath(binding.directory)
	if _, err := os.Lstat(path); err == nil {
		if _, err := readFirstStartServingHistory(ctx, binding, nil); err != nil {
			return err
		}
		raw, err := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
		if err != nil {
			return err
		}
		return ensureFirstStartServingReleaseDurable(ctx, path, raw, maxHashicorpFirstStartActivationBytes, ops)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	initial, state, err := firstStartServingHistoryInitialBootstrap(ctx, binding, firstStartServingHistoryRecord)
	if err != nil {
		return err
	}
	if state != "initializing" {
		return fmt.Errorf("%w: cannot create serving origin after bootstrap", ErrMigrationMismatch)
	}
	for _, forbidden := range []string{HashiCorpFirstStartActivationAttemptPath(binding.directory), HashiCorpFirstStartActivationCompletePath(binding.directory), HashiCorpFirstStartServingAuthorizationPath(binding.directory), HashiCorpFirstStartServingHistoryIntentPath(binding.directory)} {
		if _, err := os.Lstat(forbidden); err == nil {
			return fmt.Errorf("%w: cannot invent serving origin after activation/authorization", ErrMigrationMismatch)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	origin := firstStartServingHistoryOrigin{firstStartServingHistoryOriginFormat, firstStartServingHistoryVersion, binding.leaf.NodeID, binding.leaf.AuthorityService, binding.holdSHA, binding.leafSHA, binding.hold.SeedInventorySHA256, firstStartServingSHA(initial)}
	raw, err := json.Marshal(origin)
	if err != nil {
		return err
	}
	if err := publishFirstStartServingReleaseFile(path, raw, maxHashicorpFirstStartActivationBytes, ops); err != nil {
		return err
	}
	return ensureFirstStartServingReleaseDurable(ctx, path, raw, maxHashicorpFirstStartActivationBytes, ops)
}

// This is a read-only all-member preflight. A known conflicting intent must
// reject a plan before an earlier member receives any new intent or grant.
func validateFirstStartServingHistoryAuthorization(ctx context.Context, binding firstStartServingBinding, authorizationRaw []byte) error {
	if binding.hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion {
		return nil
	}
	history, err := readFirstStartServingHistory(ctx, binding, nil)
	if err != nil {
		return err
	}
	if history.AuthorizationAttempted && history.AuthorizationSHA256 != firstStartServingSHA(authorizationRaw) {
		return ErrMigrationFork
	}
	return servingReleaseContext(ctx)
}

func ensureFirstStartServingHistoryIntent(ctx context.Context, binding firstStartServingBinding, authorizationRaw []byte, ops firstStartServingReleaseIO) error {
	if err := servingReleaseContext(ctx); err != nil {
		return err
	}
	if binding.hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion {
		return nil
	}
	history, err := readFirstStartServingHistory(ctx, binding, nil)
	if err != nil {
		return err
	}
	if err := validateFirstStartServingHistoryAuthorization(ctx, binding, authorizationRaw); err != nil {
		return err
	}
	originPath := HashiCorpFirstStartServingHistoryOriginPath(binding.directory)
	originRaw, err := readHashiCorpRegularFile(originPath, maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return err
	}
	if firstStartServingSHA(originRaw) != history.OriginSHA256 {
		return ErrMigrationMismatch
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, originPath, originRaw, maxHashicorpFirstStartActivationBytes, ops); err != nil {
		return err
	}
	if !history.AuthorizationAttempted {
		if _, err := os.Lstat(HashiCorpFirstStartServingAuthorizationPath(binding.directory)); err == nil {
			return fmt.Errorf("%w: cannot invent intent for an existing grant", ErrMigrationMismatch)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	intent := firstStartServingHistoryIntent{firstStartServingHistoryIntentFormat, firstStartServingHistoryVersion, binding.leaf.NodeID, binding.leaf.AuthorityService, history.OriginSHA256, firstStartServingSHA(authorizationRaw)}
	raw, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	path := HashiCorpFirstStartServingHistoryIntentPath(binding.directory)
	if err := publishFirstStartServingReleaseFile(path, raw, maxHashicorpFirstStartActivationBytes, ops); err != nil {
		return err
	}
	if err := ensureFirstStartServingReleaseDurable(ctx, path, raw, maxHashicorpFirstStartActivationBytes, ops); err != nil {
		return err
	}
	return servingReleaseContext(ctx)
}
