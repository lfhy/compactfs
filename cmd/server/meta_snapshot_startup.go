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
	// PlacementSourceIdentity is the independently validated stream identity
	// needed by the placement participant even when this startup does not
	// reinstall native state. It never substitutes for the local identity.
	PlacementSourceIdentity string
}

// prepareMetaSnapshotStartup validates the durable pending Raft payload twice:
// first without relying on this node's retained Authority journal, then against
// that journal when it is available. The independent result is what permits a
// lost/behind Authority bbolt to be rebuilt before native domains are opened.
func prepareMetaSnapshotStartup(ctx context.Context, authority *clustermeta.Authority, authorityCfg clustermeta.Config, raftCfg raft.Config, metadataOptions meta.Options, indexPath string) (*preparedMetaSnapshotStartup, error) {
	if authority == nil {
		return nil, errors.New("Meta snapshot startup requires authority")
	}
	if authorityCfg.Hashicorp != nil {
		return prepareHashiCorpMetaSnapshotStartup(ctx, authority, authorityCfg, metadataOptions, indexPath)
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
		PreparedNativeInstall: prepared, PlacementSourceIdentity: prepared.PlacementSourceIdentity,
	}, nil
}

// prepareHashiCorpMetaSnapshotStartup validates the durable adapter snapshot
// that upstream will restore on the next Start. A brand-new voter has an empty
// Authority and receives a snapshot after joining; only that exact empty state
// may install native bases before Raft opens. Existing members keep their
// native paths and let the authoritative FSM Restore verify them against the
// same durable payload and retained tail.
func prepareHashiCorpMetaSnapshotStartup(ctx context.Context, authority *clustermeta.Authority, cfg clustermeta.Config, metadataOptions meta.Options, indexPath string) (*preparedMetaSnapshotStartup, error) {
	pending, err := authority.PendingHashiCorpSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if pending == nil {
		return nil, nil
	}
	info, err := clustermeta.InspectHashiCorpSnapshotForConfig(ctx, cfg, *pending)
	if err != nil {
		return nil, fmt.Errorf("validate pending HashiCorp snapshot identity and cut: %w", err)
	}
	prepared, err := prepareMetaSnapshotInstallFromInfo(ctx, info, metadataOptions, indexPath)
	if err != nil {
		return nil, err
	}
	result := &preparedMetaSnapshotStartup{Info: info, PlacementSourceIdentity: prepared.PlacementSourceIdentity}
	status := authority.Status()
	if status.Last != 0 || status.Committed != 0 || status.Applied != 0 || status.HeadHash != "" {
		return result, nil
	}
	install, err := validateFreshMetaSnapshotTargets(ctx, prepared)
	if err != nil {
		return nil, err
	}
	if install {
		namespaceIdentity, identityFound, identityErr := namespaceSnapshotBackendIdentity(ctx, prepared.Namespace.Payload)
		if identityErr != nil {
			return nil, fmt.Errorf("read fresh HashiCorp namespace backend identity: %w", identityErr)
		}
		// A migrated target's native placement copies retain the source
		// storage identity, and the namespace backend binding is a replicated
		// cluster record written by whichever member first serves. A fresh
		// voter must adopt that exact target identity; rebasing only its local
		// placement file to a path-derived identity would diverge from every
		// existing member and fail the first leader service open closed. An
		// imported legacy image may predate the binding entirely; a present
		// value must still match the placement source exactly.
		if err := validateFreshHashiCorpBackendIdentity(namespaceIdentity, identityFound, prepared.PlacementSourceIdentity); err != nil {
			return nil, err
		}
		prepared.PlacementStorageIdentity = prepared.PlacementSourceIdentity
		result.PreparedNativeInstall = prepared
	}
	return result, nil
}

// validateFreshHashiCorpBackendIdentity pins a new voter to the placement
// stream identity already retained by the migrated target. An imported legacy
// namespace image may have no binding, but a present binding must match exactly.
func validateFreshHashiCorpBackendIdentity(namespaceIdentity string, found bool, placementSource string) error {
	if placementSource == "" {
		return errors.New("fresh HashiCorp placement source identity is empty")
	}
	if found && namespaceIdentity != placementSource {
		return fmt.Errorf("fresh HashiCorp namespace backend identity %q differs from placement source identity %q",
			namespaceIdentity, placementSource)
	}
	return nil
}

// namespaceSnapshotBackendIdentity reads the exact local storage binding stored
// inside one already validated namespace snapshot image. The image is a
// canonical bbolt interchange. A malformed image or read error fails closed;
// found=false is retained only for a legacy image that predates the binding.
func namespaceSnapshotBackendIdentity(ctx context.Context, payload []byte) (_ string, found bool, err error) {
	if len(payload) == 0 {
		return "", false, errors.New("namespace snapshot payload is empty")
	}
	file, err := os.CreateTemp("", ".compactfs-namespace-identity-*")
	if err != nil {
		return "", false, err
	}
	path := file.Name()
	defer func() { err = errors.Join(err, os.Remove(path)) }()
	if _, err = file.Write(payload); err != nil {
		return "", false, errors.Join(err, file.Close())
	}
	if err = file.Close(); err != nil {
		return "", false, err
	}
	engine, err := meta.OpenReadOnly(meta.Options{Path: path, Engine: meta.EngineBolt})
	if err != nil {
		return "", false, err
	}
	identity, found, readErr := meta.ReadBackendIdentity(ctx, engine)
	closeErr := engine.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return "", false, err
	}
	return identity, found, nil
}

// validateFreshMetaSnapshotTargets permits the first native install only when
// each final path is absent, exact idempotent retry state, an unfinished
// install journal, or a provably empty database. Any other pre-existing native
// state fails closed instead of being replaced from an older snapshot.
func validateFreshMetaSnapshotTargets(ctx context.Context, prepared *preparedMetaSnapshotInstall) (bool, error) {
	if prepared == nil {
		return false, nil
	}
	engine, err := prepared.MetadataOptions.Kind()
	if err != nil {
		return false, err
	}
	kind, err := snapshotKindForEngine(engine)
	if err != nil {
		return false, err
	}
	namespaceInstall, err := inspectFreshNamespaceSnapshotTarget(ctx, prepared.MetadataOptions.Path, engine, kind, prepared.Namespace)
	if err != nil {
		return false, err
	}
	placementInstall, err := inspectFreshPlacementSnapshotTarget(ctx, prepared)
	if err != nil {
		return false, err
	}
	return namespaceInstall || placementInstall, nil
}

func inspectFreshNamespaceSnapshotTarget(ctx context.Context, path, engine string, kind snapshotTargetKind, image clustermeta.SnapshotDomain) (install bool, err error) {
	if _, found, err := readSnapshotInstallJournal(path); err != nil {
		return false, err
	} else if found {
		return true, nil
	}
	exists, err := validateSnapshotTargetEntry(path, kind)
	if err != nil {
		return false, err
	}
	if !exists {
		return true, nil
	}
	engineHandle, err := meta.OpenReadOnly(meta.Options{Path: path, Engine: engine})
	if err != nil {
		return false, fmt.Errorf("inspect existing namespace target: %w", err)
	}
	sequence, readErr := meta.ReadReplicatedSequence(ctx, engineHandle, image.Domain)
	closeErr := engineHandle.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return false, fmt.Errorf("read existing namespace target watermark: %w", err)
	}
	if sequence >= image.Applied {
		// The authoritative startup FSM Restore validates the complete native
		// fingerprint against this exact payload (and retained tail when the
		// native cut is ahead). Existing migration-seeded state is not
		// replaced merely because its on-disk framing is not canonical.
		return false, nil
	}
	if sequence != 0 {
		return false, fmt.Errorf("fresh HashiCorp bootstrap refuses namespace target applied %d below snapshot cut %d", sequence, image.Applied)
	}
	if engine != meta.EngineBolt {
		return false, fmt.Errorf("fresh HashiCorp bootstrap cannot prove %s namespace target empty", engine)
	}
	inspection, err := meta.InspectBoltFile(ctx, path)
	if errors.Is(err, meta.ErrLegacyVolume) {
		// meta.Open creates a valid zero-bucket bbolt file before the first
		// activation reaches EnsureFormat. A process that stopped on a
		// controlled snapshot restart leaves exactly that file. Accept only a
		// structurally valid, zero-bucket image; any legacy data still fails.
		empty, emptyErr := meta.InspectBoltFileEmpty(ctx, path)
		if emptyErr != nil {
			return false, fmt.Errorf("inspect unformatted namespace target: %w", emptyErr)
		}
		if !empty {
			return false, errors.New("fresh HashiCorp bootstrap refuses unformatted non-empty namespace target")
		}
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect existing namespace target: %w", err)
	}
	if inspection.Entries != 0 || inspection.HistoryEntries != 0 || inspection.StagedChunks != 0 {
		return false, fmt.Errorf("fresh HashiCorp bootstrap refuses non-empty namespace target: entries=%d history=%d staged=%d",
			inspection.Entries, inspection.HistoryEntries, inspection.StagedChunks)
	}
	return true, nil
}

func inspectFreshPlacementSnapshotTarget(ctx context.Context, prepared *preparedMetaSnapshotInstall) (install bool, err error) {
	path := prepared.IndexPath
	if _, found, err := readSnapshotInstallJournal(path); err != nil {
		return false, err
	} else if found {
		return true, nil
	}
	exists, err := validateSnapshotTargetEntry(path, snapshotTargetFile)
	if err != nil {
		return false, err
	}
	if !exists {
		return true, nil
	}
	info, err := clusterstore.CheckSnapshot(ctx, path, prepared.PlacementLimits)
	if err != nil {
		return false, fmt.Errorf("inspect existing placement target: %w", err)
	}
	if info.AppliedSequence >= prepared.Placement.Applied {
		// Exact logical comparison belongs to the authoritative startup FSM
		// Restore callback. This preflight only distinguishes an empty target
		// that must be installed from existing state at or beyond the cut.
		return false, nil
	}
	if info.Records != 0 || info.AppliedSequence != 0 {
		return false, fmt.Errorf("fresh HashiCorp bootstrap refuses placement target applied %d below snapshot cut %d: records=%d",
			info.AppliedSequence, prepared.Placement.Applied, info.Records)
	}
	return true, nil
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
	namespaceInstall := func() (snapshotTargetInstallResult, error) {
		if prepared.PlacementSourceIdentity != "" && prepared.PlacementSourceIdentity != prepared.PlacementStorageIdentity {
			return installNamespaceSnapshotTargetWithIdentityOps(ctx, prepared.Namespace, prepared.MetadataOptions,
				prepared.PlacementSourceIdentity, prepared.PlacementStorageIdentity, snapshotTargetOps{})
		}
		return installNamespaceSnapshotTarget(ctx, prepared.Namespace, prepared.MetadataOptions)
	}
	if _, err := namespaceInstall(); err != nil {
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
