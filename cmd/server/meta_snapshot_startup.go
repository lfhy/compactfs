package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

const metaSnapshotMaxRecords = 1000000

type metaServerPaths struct {
	Metadata  string
	Index     string
	Authority string
}

func normalizeMetaServerPaths(c *Command) (metaServerPaths, error) {
	if c == nil || c.storage == nil {
		return metaServerPaths{}, errors.New("Meta storage configuration required")
	}
	return normalizeMetaServerPathValues(c.storage.MetadataPath(), c.indexPath(), c.authorityPath())
}

func normalizeMetaServerPathValues(metadataPath, indexPath, authorityPath string) (metaServerPaths, error) {
	metadata, err := normalizeMetaStatePath("metadata", metadataPath)
	if err != nil {
		return metaServerPaths{}, err
	}
	index, err := normalizeMetaStatePath("cluster-index", indexPath)
	if err != nil {
		return metaServerPaths{}, err
	}
	authority, err := normalizeMetaStatePath("authority", authorityPath)
	if err != nil {
		return metaServerPaths{}, err
	}
	if metadata == index {
		return metaServerPaths{}, errors.New("cluster-index and metadata must be different paths")
	}
	for _, state := range []struct {
		label string
		path  string
	}{{"metadata", metadata}, {"cluster-index", index}} {
		if metaStatePathsNest(authority, state.path) || metaStatePathsNest(state.path, authority) {
			return metaServerPaths{}, fmt.Errorf("Meta authority and %s paths must not be equal or nested: %q and %q",
				state.label, authority, state.path)
		}
	}
	return metaServerPaths{Metadata: metadata, Index: index, Authority: authority}, nil
}

func metaStatePathsNest(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	if err != nil {
		// Both inputs are already absolute. Treat an unclassifiable relationship
		// as unsafe rather than allowing an authority directory to be renamed.
		return true
	}
	return relative == "." || relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func normalizeMetaStatePath(label, path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("Meta %s path must not be empty", label)
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	absolute = filepath.Clean(absolute)
	if absolute == filepath.Dir(absolute) {
		return "", fmt.Errorf("Meta %s path must not be a filesystem root", label)
	}
	return absolute, nil
}

func metaNamespaceSnapshotLimits() meta.NamespaceLimits {
	return meta.NamespaceLimits{
		MaxBytes: clustermeta.MaxSnapshotBytes, MaxNamespaces: 64,
		MaxRecords: metaSnapshotMaxRecords, MaxManifestSlots: 1000000,
	}
}

func metaPlacementSnapshotLimits() clusterstore.SnapshotLimits {
	return clusterstore.SnapshotLimits{
		MaxBytes: clustermeta.MaxSnapshotBytes, MaxRecords: metaSnapshotMaxRecords,
		MaxObjectBytes: clusterdata.DefaultMaxObjectBytes,
	}
}

type preparedMetaSnapshotInstall struct {
	Namespace                clustermeta.SnapshotDomain
	Placement                clustermeta.SnapshotDomain
	PlacementSourceIdentity  string
	PlacementStorageIdentity string
	MetadataOptions          meta.Options
	IndexPath                string
	NamespaceLimits          meta.NamespaceLimits
	PlacementLimits          clusterstore.SnapshotLimits
}

type preparedMetaSnapshotStartup struct {
	Snapshot              raft.Snapshot
	Info                  clustermeta.LocalSnapshotInfo
	InstallAuthorityBase  bool
	PreparedNativeInstall *preparedMetaSnapshotInstall
}

// prepareMetaSnapshotStartup validates the durable pending Raft payload twice:
// first without relying on this node's retained Authority journal, then against
// that journal when it is available. The independent result is what permits a
// lost/behind Authority bbolt to be rebuilt before native domains are opened.
func prepareMetaSnapshotStartup(ctx context.Context, authority *clustermeta.Authority, authorityCfg clustermeta.Config, raftCfg raft.Config, metadataOptions meta.Options, indexPath string) (*preparedMetaSnapshotStartup, error) {
	if authority == nil {
		return nil, errors.New("Meta snapshot startup requires authority")
	}
	pending, err := authority.PendingWeightedSnapshot(ctx, raftCfg)
	if err != nil {
		return nil, err
	}
	if pending == nil {
		return nil, nil
	}
	info, err := clustermeta.InspectSnapshotForConfig(ctx, authorityCfg, *pending)
	if err != nil {
		return nil, fmt.Errorf("validate pending Authority snapshot identity and journal: %w", err)
	}
	installBase := false
	if _, localErr := authority.InspectLocalSnapshot(ctx, *pending); localErr != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The pending payload has already passed the Raft durable-anchor check
		// and the source-independent CPFSAUS1 journal/hash-chain validation above.
		// A remote source NodeID is safe to rebuild locally only through
		// InstallSnapshotBase, which writes this destination's Authority identity.
		installBase = true
	}
	prepared, err := prepareMetaSnapshotInstallFromInfo(ctx, info, metadataOptions, indexPath)
	if err != nil {
		return nil, err
	}
	return &preparedMetaSnapshotStartup{
		Snapshot: *pending, Info: info, InstallAuthorityBase: installBase,
		PreparedNativeInstall: prepared,
	}, nil
}

func verifyMetaAuthorityBaseCut(status clustermeta.Status, info clustermeta.LocalSnapshotInfo, destinationNodeID string) error {
	expected := info.Authority
	if status.Version != expected.Version || status.ClusterID != expected.ClusterID || status.PeerNodeID != expected.PeerNodeID ||
		status.Incarnation != expected.Incarnation || status.Epoch != expected.Epoch || status.Role != expected.Role ||
		status.Consensus != expected.Consensus || status.Last != expected.Last || status.Committed != expected.Committed ||
		status.Applied != expected.Applied || status.HeadHash != expected.HeadHash || destinationNodeID == "" ||
		status.NodeID != destinationNodeID || status.NodeID == status.PeerNodeID || status.Ready || status.Active || status.Pending || status.Term != 0 ||
		status.LeaderID != "" || status.Activation != 0 || status.VotingReady || status.FenceID != "" ||
		len(status.DomainApplied) != len(expected.DomainApplied) {
		return errors.New("installed Authority base status differs from the pending snapshot cut")
	}
	for domain, sequence := range expected.DomainApplied {
		if status.DomainApplied[domain] != sequence {
			return errors.New("installed Authority base domain watermarks differ from the pending snapshot cut")
		}
	}
	return nil
}

// prepareMetaSnapshotInstall decodes one pending Authority cut and fully
// validates every native image before either final path is changed. Native
// images are installed only after this function succeeds; writerlease state is
// carried entirely in the Authority payload and restored by its fresh manager
// before Raft tail replay.
func prepareMetaSnapshotInstall(ctx context.Context, authority *clustermeta.Authority, raftCfg raft.Config, metadataOptions meta.Options, indexPath string) (*preparedMetaSnapshotInstall, error) {
	if authority == nil {
		return nil, errors.New("Meta snapshot preparation requires authority")
	}
	pending, err := authority.PendingWeightedSnapshot(ctx, raftCfg)
	if err != nil {
		return nil, err
	}
	if pending == nil {
		return nil, nil
	}
	info, err := authority.InspectLocalSnapshot(ctx, *pending)
	if err != nil {
		return nil, err
	}
	return prepareMetaSnapshotInstallFromInfo(ctx, info, metadataOptions, indexPath)
}

func prepareMetaSnapshotInstallFromInfo(ctx context.Context, info clustermeta.LocalSnapshotInfo, metadataOptions meta.Options, indexPath string) (*preparedMetaSnapshotInstall, error) {
	if strings.TrimSpace(metadataOptions.Path) == "" || strings.TrimSpace(indexPath) == "" {
		return nil, errors.New("Meta snapshot preparation requires metadata and cluster-index paths")
	}
	metadataPath, err := normalizeMetaStatePath("metadata", metadataOptions.Path)
	if err != nil {
		return nil, err
	}
	indexPath, err = normalizeMetaStatePath("cluster-index", indexPath)
	if err != nil {
		return nil, err
	}
	if metadataPath == indexPath {
		return nil, errors.New("cluster-index and metadata must be different paths")
	}
	metadataOptions.Path = metadataPath
	result := &preparedMetaSnapshotInstall{
		MetadataOptions: metadataOptions,
		IndexPath:       indexPath,
		NamespaceLimits: metaNamespaceSnapshotLimits(),
		PlacementLimits: metaPlacementSnapshotLimits(),
	}
	var namespaceFound, placementFound, leaseFound bool
	for _, domain := range info.Domains {
		if domain.Version != clustermeta.SnapshotDomainVersion || domain.Domain == "" {
			return nil, fmt.Errorf("pending Authority snapshot has an invalid domain envelope: %+v", domain)
		}
		switch domain.Domain {
		case "namespace":
			if namespaceFound {
				return nil, errors.New("pending Authority snapshot repeats the namespace domain")
			}
			namespaceFound = true
			result.Namespace = domain
			digest := sha256.Sum256(domain.Payload)
			if _, err = meta.CheckNamespaceSnapshot(ctx, bytes.NewReader(domain.Payload), meta.NamespaceExpectation{
				Domain: domain.Domain, AppliedSequence: domain.Applied,
				Bytes: int64(len(domain.Payload)), SHA256: hex.EncodeToString(digest[:]),
			}, result.NamespaceLimits); err != nil {
				return nil, fmt.Errorf("validate pending namespace snapshot: %w", err)
			}
		case clusterstore.SnapshotDomain:
			if placementFound {
				return nil, errors.New("pending Authority snapshot repeats the placement domain")
			}
			placementFound = true
			result.Placement = domain
			localIdentity, identityErr := metaPlacementStorageIdentity(ctx, result.IndexPath, result.PlacementLimits)
			if identityErr != nil {
				return nil, identityErr
			}
			sourceInfo, payloadErr := checkPlacementSnapshotPayload(ctx, domain, result.PlacementLimits)
			if payloadErr != nil {
				return nil, fmt.Errorf("validate pending placement snapshot: %w", payloadErr)
			}
			result.PlacementSourceIdentity = sourceInfo.StorageIdentity
			result.PlacementStorageIdentity = localIdentity
		case writerlease.Domain:
			if leaseFound {
				return nil, errors.New("pending Authority snapshot repeats the writerlease domain")
			}
			leaseFound = true
			if len(domain.Payload) == 0 || len(domain.Payload) > int(clustermeta.MaxSnapshotBytes) {
				return nil, errors.New("pending writerlease snapshot has an invalid payload size")
			}
			if err = validatePendingWriterleaseSnapshot(ctx, domain); err != nil {
				return nil, fmt.Errorf("validate pending writerlease snapshot: %w", err)
			}
		default:
			return nil, fmt.Errorf("pending Authority snapshot has unsupported native domain %q", domain.Domain)
		}
	}
	if !namespaceFound || !placementFound || !leaseFound {
		return nil, errors.New("pending Authority snapshot must include namespace, placement and writerlease domains")
	}
	return result, nil
}

// validatePendingWriterleaseSnapshot deliberately exercises the production
// writerlease decoder and state-machine validator on a fresh real Authority.
// This keeps snapshot preflight tied to the same fence/epoch/lease invariants
// used by RestoreLocalSnapshot without duplicating that validation here.
func validatePendingWriterleaseSnapshot(ctx context.Context, image clustermeta.SnapshotDomain) (result error) {
	directory, err := os.MkdirTemp("", ".compactfs-writerlease-snapshot-validate-*")
	if err != nil {
		return err
	}
	defer func() {
		if removeErr := os.RemoveAll(directory); removeErr != nil {
			result = errors.Join(result, fmt.Errorf("remove writerlease validation directory: %w", removeErr))
		}
	}()
	authority, err := clustermeta.Open(clustermeta.Config{
		Directory: directory, ClusterID: "writerlease-snapshot-validation",
		NodeID: "validator", PeerNodeID: "raft:writerlease-snapshot-validation",
		Incarnation: "validation", Epoch: 1, Role: clustermeta.Follower,
		Engine: clustermeta.EnginePairedAuthority, EngineVersion: clustermeta.EngineVersionV1,
	})
	if err != nil {
		return err
	}
	manager, err := writerlease.New(authority, writerlease.DefaultMax)
	if err == nil {
		err = manager.RestoreSnapshot(ctx, image)
	}
	return errors.Join(err, authority.Close())
}

// metaPlacementStorageIdentity obtains the local durable expectation without
// opening or modifying the final Store. An existing bbolt index is inspected
// read-only. A missing index receives exactly the identity Open would initialize
// from the already normalized final path; the candidate's self-reported identity
// is never used.
func metaPlacementStorageIdentity(ctx context.Context, target string, limits clusterstore.SnapshotLimits) (string, error) {
	target = filepath.Clean(target)
	exists, err := validateSnapshotTargetEntry(target, snapshotTargetFile)
	if err != nil {
		return "", err
	}
	if !exists {
		return "clusterstore/v1:" + target, nil
	}
	info, err := clusterstore.CheckSnapshot(ctx, target, limits)
	if err != nil {
		return "", fmt.Errorf("inspect existing placement storage identity: %w", err)
	}
	if info.StorageIdentity == "" {
		return "", errors.New("existing placement index has an empty storage identity")
	}
	return info.StorageIdentity, nil
}

func checkPlacementSnapshotPayload(ctx context.Context, image clustermeta.SnapshotDomain, limits clusterstore.SnapshotLimits) (clusterstore.SnapshotInfo, error) {
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != clusterstore.SnapshotDomain {
		return clusterstore.SnapshotInfo{}, fmt.Errorf("placement snapshot domain/version mismatch: version=%d domain=%q", image.Version, image.Domain)
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > limits.MaxBytes {
		return clusterstore.SnapshotInfo{}, fmt.Errorf("placement snapshot payload size %d is invalid", len(image.Payload))
	}
	file, err := os.CreateTemp("", ".compactfs-placement-payload-verify-*")
	if err != nil {
		return clusterstore.SnapshotInfo{}, err
	}
	path := file.Name()
	defer os.Remove(path)
	_, writeErr := file.Write(image.Payload)
	closeErr := file.Close()
	if err = errors.Join(writeErr, closeErr); err != nil {
		return clusterstore.SnapshotInfo{}, err
	}
	info, err := clusterstore.CheckSnapshot(ctx, path, limits)
	if err != nil {
		return clusterstore.SnapshotInfo{}, err
	}
	if info.Bytes != int64(len(image.Payload)) || info.AppliedSequence != image.Applied || info.StorageIdentity == "" {
		return clusterstore.SnapshotInfo{}, fmt.Errorf("placement payload size/applied/source-identity mismatch: info=%+v expected=%d/%d",
			info, len(image.Payload), image.Applied)
	}
	return info, nil
}

func verifyPlacementSnapshotTarget(ctx context.Context, path string, image clustermeta.SnapshotDomain, sourceIdentity, localStorageIdentity string, limits clusterstore.SnapshotLimits) (snapshotCandidateMetadata, error) {
	exists, err := validateSnapshotTargetEntry(path, snapshotTargetFile)
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	if !exists {
		return snapshotCandidateMetadata{}, errors.New("placement snapshot target disappeared")
	}
	digest := sha256.Sum256(image.Payload)
	info, err := clusterstore.VerifySnapshotRebase(ctx, image.Payload, path, clusterstore.SnapshotExpectation{
		AppliedSequence:       image.Applied,
		StorageIdentity:       localStorageIdentity,
		SourceStorageIdentity: sourceIdentity,
		Bytes:                 int64(len(image.Payload)),
		SHA256:                hex.EncodeToString(digest[:]),
	}, limits)
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	if info.SourceStorageIdentity != sourceIdentity || info.StorageIdentity != localStorageIdentity ||
		info.AppliedSequence != image.Applied || info.Bytes <= 0 || info.SHA256 == "" {
		return snapshotCandidateMetadata{}, fmt.Errorf("placement target metadata mismatch: info=%+v source=%q local=%q applied=%d",
			info, sourceIdentity, localStorageIdentity, image.Applied)
	}
	return snapshotCandidateMetadata{Bytes: info.Bytes, SHA256: info.SHA256}, nil
}

// installPreparedMetaSnapshot runs the two independent retained-backup swaps.
// Each swap is retryable from its private journal and never deletes an old
// target. The final Store/metadata handles stay closed until both paths are at
// the exact pending cut. A cross-domain failure can leave the first completed
// swap in place until the next startup retries the other journal; it cannot
// expose a partially restored state because no native handle has been opened.
func installPreparedMetaSnapshot(ctx context.Context, prepared *preparedMetaSnapshotInstall) error {
	if prepared == nil {
		return nil
	}
	if _, err := installNamespaceSnapshotTarget(ctx, prepared.Namespace, prepared.MetadataOptions); err != nil {
		return fmt.Errorf("install pending namespace snapshot: %w", err)
	}
	if _, err := installPlacementSnapshotTarget(ctx, prepared, snapshotTargetOps{}); err != nil {
		return fmt.Errorf("install pending placement snapshot: %w", err)
	}
	return nil
}

func installPlacementSnapshotTarget(ctx context.Context, prepared *preparedMetaSnapshotInstall, ops snapshotTargetOps) (snapshotTargetInstallResult, error) {
	if prepared == nil {
		return snapshotTargetInstallResult{}, errors.New("placement snapshot preparation required")
	}
	digest := sha256.Sum256(prepared.Placement.Payload)
	digestText := hex.EncodeToString(digest[:])
	expected := clusterstore.SnapshotExpectation{
		AppliedSequence:       prepared.Placement.Applied,
		StorageIdentity:       prepared.PlacementStorageIdentity,
		SourceStorageIdentity: prepared.PlacementSourceIdentity,
		Bytes:                 int64(len(prepared.Placement.Payload)),
		SHA256:                digestText,
	}
	plan := snapshotTargetPlan{
		Domain: prepared.Placement.Domain, Applied: prepared.Placement.Applied,
		SourceBytes: int64(len(prepared.Placement.Payload)), SourceSHA256: digestText,
		SourceStorageIdentity: prepared.PlacementSourceIdentity, StorageIdentity: prepared.PlacementStorageIdentity,
		Target: prepared.IndexPath, Engine: meta.EngineBolt, TargetKind: snapshotTargetFile,
		InstallCandidate: func(ctx context.Context, candidate string) (snapshotCandidatePublication, error) {
			info, err := clusterstore.InstallSnapshot(ctx, bytes.NewReader(prepared.Placement.Payload), candidate, expected, prepared.PlacementLimits)
			return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, err
		},
		VerifyCandidate: func(ctx context.Context, path string) (snapshotCandidateMetadata, error) {
			return verifyPlacementSnapshotTarget(ctx, path, prepared.Placement,
				prepared.PlacementSourceIdentity, prepared.PlacementStorageIdentity, prepared.PlacementLimits)
		},
		Ops: ops,
	}
	return replaceSnapshotTarget(ctx, plan)
}
