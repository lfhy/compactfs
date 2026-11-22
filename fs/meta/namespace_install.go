package meta

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	fsformat "github.com/lfhy/compactfs/fs/format"
)

// NamespaceLimits bounds a snapshot stream before bbolt or an engine sees it.
// Zero fields select 1 GiB, the 64-namespace catalog ceiling, 1,000,000
// entries/history versions and 1,000,000 sparse manifest slots across all
// namespaces. MaxManifestSlots also bounds one inode's highest chunk index, so
// EngineStore.Load cannot materialize an attacker-selected huge slice.
type NamespaceLimits struct {
	MaxBytes         int64
	MaxNamespaces    int
	MaxRecords       int
	MaxManifestSlots int
}

// NamespaceExpectation binds a fresh namespace image to the Authority cut it
// restores. Domain is required. Bytes and SHA256 are optional together; when
// supplied they must describe the exact interchange stream. Volumes and
// Formats are optional exact maps keyed by namespace ID; a non-nil map must
// cover every namespace in the image.
type NamespaceExpectation struct {
	Domain          string
	AppliedSequence uint64
	Bytes           int64
	SHA256          string
	Volumes         map[string]string
	Formats         map[string]fsformat.Volume
}

// NamespaceInstallInfo describes the validated image. Published means the
// destination path is visible. Durable additionally means the source and
// destination parent directories were synced after publication. An error with
// Published=true leaves the visible destination in place for restart
// reconciliation; this function never overwrites or removes it.
type NamespaceInstallInfo struct {
	Bytes      int64             `json:"bytes"`
	SHA256     string            `json:"sha256"`
	Namespaces int               `json:"namespaces"`
	Records    int               `json:"records"`
	VolumeIDs  map[string]string `json:"volume_ids"`
	Published  bool              `json:"published"`
	Durable    bool              `json:"durable"`
}

func namespaceLimits(l NamespaceLimits) (NamespaceLimits, error) {
	if l.MaxBytes == 0 {
		l.MaxBytes = 1 << 30
	}
	if l.MaxNamespaces == 0 {
		l.MaxNamespaces = 64
	}
	if l.MaxRecords == 0 {
		l.MaxRecords = 1000000
	}
	if l.MaxManifestSlots == 0 {
		l.MaxManifestSlots = 1000000
	}
	if l.MaxBytes < 1 || l.MaxBytes > 1<<40 || l.MaxNamespaces < 1 || l.MaxNamespaces > 64 ||
		l.MaxRecords < 1 || l.MaxRecords > 1<<24 || l.MaxManifestSlots < 1 || l.MaxManifestSlots > 1<<24 {
		return l, errors.New("invalid namespace snapshot limits")
	}
	return l, nil
}

func validateNamespaceExpectation(e NamespaceExpectation) error {
	if e.Domain == "" || len(e.Domain) > 128 {
		return errors.New("namespace snapshot expectation requires a bounded Domain")
	}
	if e.Bytes < 0 || e.Bytes > 1<<40 || (e.Bytes == 0) != (e.SHA256 == "") {
		return errors.New("namespace snapshot Bytes and SHA256 must be supplied together and bounded")
	}
	if e.SHA256 != "" {
		digest, err := hex.DecodeString(e.SHA256)
		if err != nil || len(digest) != sha256.Size {
			return errors.New("namespace snapshot expectation requires a SHA256 digest")
		}
	}
	if e.Volumes != nil && len(e.Volumes) == 0 || e.Formats != nil && len(e.Formats) == 0 {
		return errors.New("namespace volume/format expectation must be nil or nonempty")
	}
	return nil
}

func namespaceIDs(names map[string]string) []string {
	ids := make([]string, 0, len(names))
	for _, id := range names {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func checkNamespaceExpectation(ctx context.Context, base Engine, expected NamespaceExpectation, names map[string]string, inspections map[string]BoltInspection, limits NamespaceLimits) (int, error) {
	if len(names) > limits.MaxNamespaces {
		return 0, errors.New("namespace snapshot catalog exceeds limit")
	}
	sequence, err := ReadReplicatedSequence(ctx, base, expected.Domain)
	if err != nil {
		return 0, err
	}
	if sequence != expected.AppliedSequence {
		return 0, fmt.Errorf("namespace snapshot applied sequence %d does not match expected %d", sequence, expected.AppliedSequence)
	}
	if expected.Volumes != nil {
		if len(expected.Volumes) != len(names) {
			return 0, errors.New("namespace volume expectation does not cover the complete catalog")
		}
	}
	if expected.Formats != nil {
		if len(expected.Formats) != len(names) {
			return 0, errors.New("namespace format expectation does not cover the complete catalog")
		}
	}
	total := 0
	for _, id := range namespaceIDs(names) {
		inspection, ok := inspections[id]
		if !ok {
			return 0, errors.New("namespace image lacks a validated namespace")
		}
		if inspection.StagedChunks != 0 {
			return 0, errors.New("namespace image depends on a local raw cache")
		}
		if want, ok := expected.Volumes[id]; ok {
			if inspection.VolumeID != want {
				return 0, fmt.Errorf("namespace %q volume ID does not match expectation", id)
			}
		} else if expected.Volumes != nil {
			return 0, fmt.Errorf("namespace volume expectation omits %q", id)
		}
		if want, ok := expected.Formats[id]; ok {
			if inspection.Format != want {
				return 0, fmt.Errorf("namespace %q format does not match expectation", id)
			}
		} else if expected.Formats != nil {
			return 0, fmt.Errorf("namespace format expectation omits %q", id)
		}
		total += inspection.Entries + inspection.HistoryEntries
		if total > limits.MaxRecords {
			return 0, errors.New("namespace snapshot record count exceeds limit")
		}
	}
	return total, nil
}

func inspectValidatedImage(ctx context.Context, filename string, expected NamespaceExpectation, limits NamespaceLimits) (db interface{ Close() error }, base Engine, names map[string]string, inspections map[string]BoltInspection, records int, err error) {
	opened, image, catalog, err := inspectBoltImage(ctx, filename, true)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	inspections = make(map[string]BoltInspection, len(catalog))
	var manifestSlots uint64
	for _, id := range namespaceIDs(catalog) {
		if inspectErr := preflightNamespaceAllocations(ctx, image, id, &manifestSlots, uint64(limits.MaxManifestSlots)); inspectErr != nil {
			_ = opened.Close()
			return nil, nil, nil, nil, 0, inspectErr
		}
		inspection, inspectErr := inspectNamespaceEngine(ctx, image, id)
		if inspectErr != nil {
			_ = opened.Close()
			return nil, nil, nil, nil, 0, inspectErr
		}
		inspections[id] = inspection
	}
	records, err = checkNamespaceExpectation(ctx, image, expected, catalog, inspections, limits)
	if err != nil {
		_ = opened.Close()
		return nil, nil, nil, nil, 0, err
	}
	return opened, image, catalog, inspections, records, nil
}

// CheckNamespaceSnapshot consumes and validates one complete canonical
// namespace interchange image without installing or modifying a destination.
// The input is borrowed and is never closed. Supplying Bytes and SHA256 binds
// the complete stream to the caller's Authority domain envelope; structural
// checks still validate the catalog, every namespace, formats, markers,
// records and references. Published and Durable are always false.
func CheckNamespaceSnapshot(ctx context.Context, r io.Reader, expected NamespaceExpectation, limits NamespaceLimits) (info NamespaceInstallInfo, err error) {
	if err = validateNamespaceExpectation(expected); err != nil {
		return info, err
	}
	limits, err = namespaceLimits(limits)
	if err != nil {
		return info, err
	}
	if r == nil {
		return info, errors.New("namespace snapshot reader is required")
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	image, err := os.CreateTemp("", ".compactfs-namespace-check-*")
	if err != nil {
		return info, err
	}
	imagePath := image.Name()
	defer func() {
		err = errors.Join(err, os.Remove(imagePath))
	}()
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(image, hash), contextReader{ctx, io.LimitReader(r, limits.MaxBytes+1)})
	if err != nil {
		return info, errors.Join(err, image.Close())
	}
	if size == 0 {
		return info, errors.Join(errors.New("namespace snapshot is empty"), image.Close())
	}
	if size > limits.MaxBytes {
		return info, errors.Join(errors.New("namespace snapshot exceeds size limit"), image.Close())
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if expected.Bytes != 0 && size != expected.Bytes {
		return info, errors.Join(fmt.Errorf("namespace snapshot size %d does not match expected %d", size, expected.Bytes), image.Close())
	}
	if expected.SHA256 != "" && !strings.EqualFold(digest, expected.SHA256) {
		return info, errors.Join(errors.New("namespace snapshot SHA256 does not match expectation"), image.Close())
	}
	if err = image.Close(); err != nil {
		return info, err
	}
	source, _, names, inspections, records, err := inspectValidatedImage(ctx, imagePath, expected, limits)
	if err != nil {
		return info, err
	}
	if err = source.Close(); err != nil {
		return info, err
	}
	info = NamespaceInstallInfo{Bytes: size, SHA256: digest, Namespaces: len(names), Records: records, VolumeIDs: make(map[string]string, len(inspections))}
	for id, inspection := range inspections {
		info.VolumeIDs[id] = inspection.VolumeID
	}
	return info, nil
}

// InstallFreshNamespace consumes one complete namespace bbolt interchange
// image, validates every namespace and replication marker, builds a private
// native/bbolt/pebble destination, and publishes it without replacing any
// existing path. The reader is borrowed and is never closed. A successful
// return means the final path and its parent directory were synced.
//
// The stream has no embedded envelope. Supplying Bytes and SHA256 binds it to
// the Authority domain length/checksum before publication; without them the
// caller accepts a structurally valid image of unknown provenance. A borrowed
// reader must honor ctx and should return after cancellation, because a blocked
// Read and bbolt's internal tx.Check scan are not force-interrupted. The caller
// must hold the metadata destination's ownership lock, keep its parent private
// from replacement, and reconcile any Published=true error on restart.
func InstallFreshNamespace(ctx context.Context, r io.Reader, destination Options, expected NamespaceExpectation, limits NamespaceLimits) (info NamespaceInstallInfo, err error) {
	if err = validateNamespaceExpectation(expected); err != nil {
		return info, err
	}
	limits, err = namespaceLimits(limits)
	if err != nil {
		return info, err
	}
	if r == nil || destination.Path == "" {
		return info, errors.New("namespace snapshot reader and destination are required")
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	destination.Path = filepath.Clean(destination.Path)
	parent := filepath.Dir(destination.Path)
	parentInfo, err := os.Lstat(parent)
	if err != nil {
		return info, err
	}
	if !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 {
		return info, errors.New("namespace snapshot parent must be an existing non-symlink directory")
	}
	if _, err = os.Lstat(destination.Path); err == nil {
		return info, os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return info, err
	}
	kind, err := destination.Kind()
	if err != nil {
		return info, err
	}

	image, err := os.CreateTemp(parent, ".compactfs-namespace-install-*")
	if err != nil {
		return info, err
	}
	imagePath := image.Name()
	defer func() {
		if imagePath != "" {
			err = errors.Join(err, os.Remove(imagePath))
		}
	}()
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(image, hash), contextReader{ctx, io.LimitReader(r, limits.MaxBytes+1)})
	if err != nil {
		return info, errors.Join(err, image.Close())
	}
	if size == 0 {
		return info, errors.Join(errors.New("namespace snapshot is empty"), image.Close())
	}
	if size > limits.MaxBytes {
		return info, errors.Join(errors.New("namespace snapshot exceeds size limit"), image.Close())
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if expected.Bytes != 0 && size != expected.Bytes {
		return info, errors.Join(fmt.Errorf("namespace snapshot size %d does not match expected %d", size, expected.Bytes), image.Close())
	}
	if expected.SHA256 != "" && !strings.EqualFold(digest, expected.SHA256) {
		return info, errors.Join(errors.New("namespace snapshot SHA256 does not match expectation"), image.Close())
	}
	if err = image.Sync(); err != nil {
		return info, errors.Join(err, image.Close())
	}
	if err = image.Close(); err != nil {
		return info, err
	}

	source, base, names, inspections, records, err := inspectValidatedImage(ctx, imagePath, expected, limits)
	if err != nil {
		return info, err
	}
	defer func() {
		if source != nil {
			err = errors.Join(err, source.Close())
		}
	}()
	stage, err := os.MkdirTemp(parent, ".compactfs-namespace-stage-*")
	if err != nil {
		return info, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	options := destination
	options.Path = filepath.Join(stage, "database")
	options.Engine = kind
	options.SyncPolicy = SyncNever
	target, err := Open(options)
	if err != nil {
		return info, err
	}
	closed := false
	closeTarget := func() error {
		if closed {
			return nil
		}
		closed = true
		return target.Close()
	}
	defer func() { err = errors.Join(err, closeTarget()) }()
	if err = copyRecords(ctx, base, target); err != nil {
		return info, err
	}
	if syncer, ok := target.(Syncer); ok {
		if err = syncer.Sync(ctx); err != nil {
			return info, err
		}
	}
	if err = closeTarget(); err != nil {
		return info, err
	}
	if err = source.Close(); err != nil {
		return info, err
	}
	source = nil

	target, err = Open(options)
	if err != nil {
		return info, err
	}
	closed = false
	if err = validateFreshTarget(ctx, target, expected, limits); err != nil {
		return info, err
	}
	if err = closeTarget(); err != nil {
		return info, err
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	info = NamespaceInstallInfo{Bytes: size, SHA256: digest, Namespaces: len(names), Records: records, VolumeIDs: make(map[string]string, len(inspections))}
	for id, inspection := range inspections {
		info.VolumeIDs[id] = inspection.VolumeID
	}
	_, published, publishErr := installMetadata(options.Path, destination.Path, false)
	info.Published = published
	info.Durable = published && publishErr == nil
	if publishErr != nil {
		if published {
			return info, fmt.Errorf("namespace snapshot published but not durably synced: %w", publishErr)
		}
		return info, publishErr
	}
	// Reopen the published path so a filesystem/link fault cannot be mistaken
	// for a validated generation. An error here leaves the published image for
	// inspection; this function never deletes a user-visible destination.
	reopened := destination
	reopened.Path = destination.Path
	reopened.Engine = kind
	reopened.SyncPolicy = SyncNever
	publishedEngine, err := Open(reopened)
	if err != nil {
		return info, err
	}
	if err = validateFreshTarget(ctx, publishedEngine, expected, limits); err != nil {
		return info, errors.Join(err, publishedEngine.Close())
	}
	return info, publishedEngine.Close()
}

func validateFreshTarget(ctx context.Context, engine Engine, expected NamespaceExpectation, limits NamespaceLimits) error {
	names, err := ReadNamespaces(ctx, engine)
	if err != nil {
		return err
	}
	inspections := make(map[string]BoltInspection, len(names))
	var manifestSlots uint64
	for _, id := range namespaceIDs(names) {
		if err := preflightNamespaceAllocations(ctx, engine, id, &manifestSlots, uint64(limits.MaxManifestSlots)); err != nil {
			return err
		}
		inspection, err := inspectNamespaceEngine(ctx, engine, id)
		if err != nil {
			return err
		}
		inspections[id] = inspection
	}
	_, err = checkNamespaceExpectation(ctx, engine, expected, names, inspections, limits)
	return err
}
