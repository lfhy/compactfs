package server

// This file replays a validated HashiCorp-to-weighted reverse genesis into
// fresh native metadata/placement databases. It is deliberately offline: the
// weighted Authority is opened inactive, never starts Raft, never registers a
// transport and never serves. Native stores are created empty and must be
// absent beforehand, so a blind retry after a partial replay fails closed
// instead of double-applying the journal.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

// reverseNativeReplayDomains is the exact registration and replay order used by
// Meta serving. Namespace is an ordinary native domain, placement is a native
// batch domain and writerlease is the final WAL-only domain.
var reverseNativeReplayDomains = []string{"namespace", clusterstore.SnapshotDomain, writerlease.Domain}

type reverseNativeReplayOptions struct {
	AuthoritySource    string
	AuthorityDirectory string
	MetadataPath       string
	IndexPath          string
	MetadataEngine     string
	Expected           map[string]uint64
	DataVolumeBytes    int64
	DataVolumeObjects  int
	DataVolumeSlots    int
	Timeout            time.Duration
}

type reverseNativeReplayResult struct {
	AuthoritySource     string            `json:"authority_source"`
	AuthorityDirectory  string            `json:"authority_directory"`
	MetadataPath        string            `json:"metadata"`
	IndexPath           string            `json:"index"`
	ManifestSHA256      string            `json:"manifest_sha256"`
	Cut                 uint64            `json:"cut"`
	HeadHash            string            `json:"head_hash"`
	Expected            map[string]uint64 `json:"expected"`
	Native              map[string]uint64 `json:"native"`
	PersistedNamespace  uint64            `json:"persisted_namespace"`
	PersistedPlacement  uint64            `json:"persisted_placement"`
	ServingStarted      bool              `json:"serving_started"`
	DataReadbackChecked bool              `json:"data_readback_checked"`
}

func (c *migrationAuthorityReverseCommand) runReplayNative(output io.Writer) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	manifest, err := authority.ValidatePreparedHashiCorpReverseGenesis(c.destination)
	if err != nil {
		return err
	}
	metadataPath := strings.TrimSpace(c.metadata)
	indexPath := strings.TrimSpace(c.index)
	if indexPath == "" {
		indexPath = metadataPath + ".cluster-objects.db"
	}
	result, err := replayReverseNativeDomains(ctx, reverseNativeReplayOptions{
		AuthoritySource:    c.destination,
		AuthorityDirectory: c.authority,
		MetadataPath:       metadataPath,
		IndexPath:          indexPath,
		MetadataEngine:     c.metadataEngine,
		Expected:           manifest.Cut.DomainApplied,
		DataVolumeBytes:    c.dataVolumeBytes,
		DataVolumeObjects:  c.dataVolumeObjects,
		DataVolumeSlots:    c.dataVolumeSlots,
	})
	if err != nil {
		return err
	}
	result.ManifestSHA256 = manifest.Digest
	result.Cut = manifest.Cut.Last
	result.HeadHash = manifest.Cut.HeadHash
	// The source artifact is copied, never opened, so it stays re-validatable
	// evidence. Re-hash it now to detect a concurrent swap.
	recheck, err := authority.ValidatePreparedHashiCorpReverseGenesis(c.destination)
	if err != nil {
		return fmt.Errorf("re-validate reverse destination after native replay: %w", err)
	}
	if recheck.Digest != manifest.Digest || recheck.Cut.JournalSHA256 != manifest.Cut.JournalSHA256 {
		return errors.New("reverse destination changed during native replay")
	}
	return json.NewEncoder(output).Encode(struct {
		Action string `json:"action"`
		Mode   string `json:"mode"`
		reverseNativeReplayResult
	}{Action: "replay-native", Mode: "hashicorp-to-weighted-native-replay", reverseNativeReplayResult: *result})
}

func replayReverseNativeDomains(ctx context.Context, opts reverseNativeReplayOptions) (*reverseNativeReplayResult, error) {
	if strings.TrimSpace(opts.AuthoritySource) == "" || strings.TrimSpace(opts.AuthorityDirectory) == "" || strings.TrimSpace(opts.MetadataPath) == "" || strings.TrimSpace(opts.IndexPath) == "" {
		return nil, errors.New("native replay requires source, serving authority, metadata and index paths")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Minute
	}
	sourceDir, err := filepath.Abs(opts.AuthoritySource)
	if err != nil {
		return nil, err
	}
	authorityDir, err := filepath.Abs(opts.AuthorityDirectory)
	if err != nil {
		return nil, err
	}
	if sourceDir == authorityDir {
		return nil, errors.New("native replay requires a distinct copied authority directory")
	}
	metadataPath, err := filepath.Abs(opts.MetadataPath)
	if err != nil {
		return nil, err
	}
	indexPath, err := filepath.Abs(opts.IndexPath)
	if err != nil {
		return nil, err
	}
	if metadataPath == indexPath {
		return nil, errors.New("native replay requires distinct metadata and index paths")
	}
	for label, path := range map[string]string{"metadata": metadataPath, "index": indexPath} {
		if metaStatePathsNest(authorityDir, path) || metaStatePathsNest(path, authorityDir) {
			return nil, fmt.Errorf("native replay %s path must not be equal or nested with the authority directory", label)
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("native replay %s path must be absent: %v", label, err)
		}
	}
	if _, err := os.Lstat(authorityDir); !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("native replay serving authority path must be absent: %v", err)
	}
	if len(opts.Expected) == 0 {
		return nil, errors.New("native replay requires expected domain watermarks")
	}
	for _, domain := range reverseNativeReplayDomains {
		if _, ok := opts.Expected[domain]; !ok {
			return nil, fmt.Errorf("native replay expected watermarks omit %q", domain)
		}
	}
	manifest, err := authority.ValidatePreparedHashiCorpReverseGenesis(sourceDir)
	if err != nil {
		return nil, err
	}
	if err := copyReverseAuthorityTree(sourceDir, authorityDir); err != nil {
		return nil, err
	}
	copied, err := authority.ValidatePreparedHashiCorpReverseGenesis(authorityDir)
	if err != nil {
		return nil, fmt.Errorf("validate copied serving authority: %w", err)
	}
	if copied.Digest != manifest.Digest || copied.Cut.JournalSHA256 != manifest.Cut.JournalSHA256 {
		return nil, errors.New("copied serving authority differs from the validated source")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	authorityCfg := authority.Config{
		Directory:          authorityDir,
		ClusterID:          manifest.Destination.ClusterID,
		NodeID:             manifest.Destination.NodeID,
		PeerNodeID:         manifest.Destination.PeerNodeID,
		Incarnation:        manifest.Destination.Incarnation,
		Epoch:              manifest.Destination.Epoch,
		Role:               authority.Follower,
		Engine:             authority.EngineWeightedRaft,
		EngineVersion:      authority.EngineVersionV1,
		Weighted:           true,
		ReplicationTimeout: 5 * time.Second,
	}
	a, err := authority.Open(authorityCfg)
	if err != nil {
		return nil, err
	}
	defer a.Close()
	base, err := meta.Open(meta.Options{Path: metadataPath, Engine: opts.MetadataEngine, SyncPolicy: meta.SyncAlways})
	if err != nil {
		return nil, err
	}
	namespace, err := replica.NewEngine(base, a, "namespace")
	if err != nil {
		_ = base.Close()
		return nil, err
	}
	defer namespace.Close()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		return nil, err
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{
		Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil },
		DataVolumeBytes: opts.DataVolumeBytes, DataVolumeObjects: opts.DataVolumeObjects, DataVolumeSlots: opts.DataVolumeSlots,
	})
	if err != nil {
		return nil, err
	}
	defer store.Close()
	if err := registerPlacement(a, store); err != nil {
		return nil, err
	}
	leases, err := writerlease.New(a, 4096)
	if err != nil {
		return nil, err
	}
	for _, domain := range reverseNativeReplayDomains {
		if err := a.ReplayDomain(ctx, domain); err != nil {
			return nil, fmt.Errorf("replay native domain %q: %w", domain, err)
		}
	}
	native := map[string]uint64{}
	if seq, err := meta.ReadReplicatedSequence(ctx, base, "namespace"); err != nil {
		return nil, err
	} else {
		native["namespace"] = seq
	}
	if seq, err := store.AppliedSequence(ctx); err != nil {
		return nil, err
	} else {
		native[clusterstore.SnapshotDomain] = seq
	}
	if seq, err := leases.AppliedSequence(ctx); err != nil {
		return nil, err
	} else {
		native[writerlease.Domain] = seq
	}
	for _, domain := range reverseNativeReplayDomains {
		if native[domain] != opts.Expected[domain] {
			return nil, fmt.Errorf("native replay domain %q ended at %d, expected %d", domain, native[domain], opts.Expected[domain])
		}
	}
	if status := a.Status(); status.Last != manifest.Cut.Last || status.Applied != manifest.Cut.Applied {
		return nil, fmt.Errorf("native replay authority cut is %d/%d, expected %d", status.Last, status.Applied, manifest.Cut.Last)
	}
	if err := namespace.Close(); err != nil {
		return nil, err
	}
	if err := store.Close(); err != nil {
		return nil, err
	}
	// Reopen the two durable natives without the authority. The cuts must
	// survive independently of the in-memory replay.
	persistedNamespace, err := readPersistedNamespaceCut(metadataPath, opts.MetadataEngine)
	if err != nil {
		return nil, err
	}
	persistedPlacement, err := readPersistedPlacementCut(indexPath)
	if err != nil {
		return nil, err
	}
	if persistedNamespace != native["namespace"] || persistedPlacement != native[clusterstore.SnapshotDomain] {
		return nil, fmt.Errorf("persisted native cuts %d/%d differ from replay %d/%d",
			persistedNamespace, persistedPlacement, native["namespace"], native[clusterstore.SnapshotDomain])
	}
	result := &reverseNativeReplayResult{
		AuthoritySource: sourceDir, AuthorityDirectory: authorityDir, MetadataPath: metadataPath, IndexPath: indexPath,
		Expected: opts.Expected, Native: native,
		PersistedNamespace: persistedNamespace, PersistedPlacement: persistedPlacement,
		ManifestSHA256: manifest.Digest, Cut: manifest.Cut.Last, HeadHash: manifest.Cut.HeadHash,
	}
	return result, nil
}

func readPersistedNamespaceCut(metadataPath, engine string) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	base, err := meta.Open(meta.Options{Path: metadataPath, Engine: engine, SyncPolicy: meta.SyncAlways})
	if err != nil {
		return 0, err
	}
	defer base.Close()
	return meta.ReadReplicatedSequence(ctx, base, "namespace")
}

func readPersistedPlacementCut(indexPath string) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		return 0, err
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: indexPath, Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		return 0, err
	}
	defer store.Close()
	return store.AppliedSequence(ctx)
}

// copyReverseAuthorityTree copies one validated reverse genesis into a fresh
// serving directory. Only regular files and directories are accepted; the
// source stays untouched and re-validatable. The copy is fsynced file by file
// and parent directory by parent directory before it is opened.
func copyReverseAuthorityTree(source, destination string) (result error) {
	const maxCopyBytes = int64(4 << 30)
	var total int64
	err := filepath.WalkDir(source, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(source, path)
		if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return fmt.Errorf("authority copy path escapes source: %q", path)
		}
		target := filepath.Join(destination, relative)
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("authority copy refuses symlink %q", relative)
		}
		if entry.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("authority copy refuses non-regular file %q", relative)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Size() > maxCopyBytes || total+info.Size() > maxCopyBytes {
			return fmt.Errorf("authority copy exceeds %d bytes", maxCopyBytes)
		}
		sourceFile, err := os.Open(path)
		if err != nil {
			return err
		}
		mode := info.Mode().Perm()
		if mode&0111 != 0 {
			mode = 0600
		}
		targetFile, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if err != nil {
			return err
		}
		copied, copyErr := io.Copy(targetFile, io.LimitReader(sourceFile, info.Size()+1))
		sourceCloseErr := sourceFile.Close()
		syncErr := targetFile.Sync()
		closeErr := targetFile.Close()
		if copyErr != nil {
			return copyErr
		}
		if sourceCloseErr != nil {
			return sourceCloseErr
		}
		if syncErr != nil {
			return syncErr
		}
		if closeErr != nil {
			return closeErr
		}
		if copied != info.Size() {
			return fmt.Errorf("authority copy %q wrote %d bytes, expected %d", relative, copied, info.Size())
		}
		total += copied
		return nil
	})
	if err != nil {
		_ = os.RemoveAll(destination)
		return err
	}
	directories := []string{}
	if err := filepath.WalkDir(destination, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			directories = append(directories, path)
		}
		return nil
	}); err != nil {
		_ = os.RemoveAll(destination)
		return err
	}
	for _, directory := range directories {
		handle, err := os.Open(directory)
		if err != nil {
			return err
		}
		err = handle.Sync()
		closeErr := handle.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
