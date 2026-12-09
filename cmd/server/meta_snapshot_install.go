package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

const (
	snapshotInstallJournalVersion  = 2
	snapshotInstallJournalLimit    = 64 << 10
	snapshotInstallPhasePrepared   = "prepared"
	snapshotInstallPhaseRollback   = "rolling_back"
	snapshotInstallPhaseRolledBack = "rolled_back"
)

// snapshotTargetKind is the filesystem shape of a native domain database.
// Placement uses the regular-file form; namespace may use a file or directory.
type snapshotTargetKind string

const (
	snapshotTargetFile      snapshotTargetKind = "file"
	snapshotTargetDirectory snapshotTargetKind = "directory"
)

// snapshotInstallJournal survives the interval between publishing a validated
// candidate and either completing its retained-backup swap or durably starting
// a rollback. Phase, RollbackTarget and the private sibling paths make every
// filesystem mutation replayable without inferring an unverified candidate.
type snapshotInstallJournal struct {
	Version               int                `json:"version"`
	Domain                string             `json:"domain"`
	Applied               uint64             `json:"applied"`
	SourceBytes           int64              `json:"source_bytes"`
	SourceSHA256          string             `json:"source_sha256"`
	SourceStorageIdentity string             `json:"source_storage_identity,omitempty"`
	StorageIdentity       string             `json:"storage_identity,omitempty"`
	CandidateBytes        int64              `json:"candidate_bytes"`
	CandidateSHA256       string             `json:"candidate_sha256"`
	Target                string             `json:"target"`
	Candidate             string             `json:"candidate"`
	Backup                string             `json:"backup,omitempty"`
	Engine                string             `json:"engine"`
	TargetKind            snapshotTargetKind `json:"target_kind"`
	HadTarget             bool               `json:"had_target"`
	Phase                 string             `json:"phase,omitempty"`
	Failed                string             `json:"failed,omitempty"`
	RollbackTarget        bool               `json:"rollback_target,omitempty"`
}

type snapshotTargetInstallResult struct {
	Target          string
	Backup          string
	Applied         uint64
	SourceBytes     int64
	SourceSHA256    string
	CandidateBytes  int64
	CandidateSHA256 string
}

type snapshotCandidateMetadata struct {
	Bytes  int64
	SHA256 string
}

type snapshotCandidatePublication struct {
	Published bool
	Durable   bool
}

type snapshotTargetOps struct {
	SyncDir func(string) error
	Remove  func(string) error
}

func (o snapshotTargetOps) syncDir(path string) error {
	if o.SyncDir != nil {
		return o.SyncDir(path)
	}
	return utils.SyncDir(path)
}

func (o snapshotTargetOps) remove(path string) error {
	if o.Remove != nil {
		return o.Remove(path)
	}
	return os.Remove(path)
}

func (j *snapshotInstallJournal) phase() string {
	if j.Phase == "" {
		return snapshotInstallPhasePrepared
	}
	return j.Phase
}

// snapshotTargetPlan deliberately contains no authority or placement types.
// Namespace and placement owners supply different validated candidate
// installers while sharing the same two-rename, retained-backup transaction.
type snapshotTargetPlan struct {
	Domain                string
	Applied               uint64
	SourceBytes           int64
	SourceSHA256          string
	SourceStorageIdentity string
	StorageIdentity       string
	Target                string
	Engine                string
	TargetKind            snapshotTargetKind
	InstallCandidate      func(context.Context, string) (snapshotCandidatePublication, error)
	VerifyCandidate       func(context.Context, string) (snapshotCandidateMetadata, error)
	Ops                   snapshotTargetOps
}

// installNamespaceSnapshotTarget validates one complete Authority namespace
// image and replaces the final native path through a fresh sibling candidate.
// MetaServer.Run invokes it before opening the namespace engine. Placement
// supplies its own candidate installer to the same replacement transaction.
func installNamespaceSnapshotTarget(ctx context.Context, image clustermeta.SnapshotDomain, options meta.Options) (snapshotTargetInstallResult, error) {
	return installNamespaceSnapshotTargetWithOps(ctx, image, options, snapshotTargetOps{})
}

func installNamespaceSnapshotTargetWithOps(ctx context.Context, image clustermeta.SnapshotDomain, options meta.Options, ops snapshotTargetOps) (snapshotTargetInstallResult, error) {
	return installNamespaceSnapshotTargetWithIdentityOps(ctx, image, options, "", "", ops)
}

// installNamespaceSnapshotTargetWithIdentityOps is the fresh-migration variant.
// The namespace image was captured with the source placement store's backend
// identity. A destination installs placement under its own path-bound identity,
// so the namespace copy must carry that local identity too; otherwise the first
// service open fails with "backend array identity differs from volume". The
// source value must match exactly and every other record is still compared to
// the payload.
func installNamespaceSnapshotTargetWithIdentityOps(ctx context.Context, image clustermeta.SnapshotDomain,
	options meta.Options, sourceIdentity, localIdentity string, ops snapshotTargetOps) (snapshotTargetInstallResult, error) {
	if (sourceIdentity == "") != (localIdentity == "") {
		return snapshotTargetInstallResult{}, errors.New("namespace snapshot rebase requires both source and local backend identities")
	}
	if sourceIdentity != "" && sourceIdentity == localIdentity {
		return snapshotTargetInstallResult{}, errors.New("namespace snapshot rebase requires distinct source and local backend identities")
	}
	if err := ctx.Err(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != "namespace" {
		return snapshotTargetInstallResult{}, fmt.Errorf("namespace snapshot domain/version mismatch: version=%d domain=%q", image.Version, image.Domain)
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes {
		return snapshotTargetInstallResult{}, fmt.Errorf("namespace snapshot payload size %d is invalid", len(image.Payload))
	}
	target, err := normalizeSnapshotTargetPath(options.Path)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if err = requireSnapshotTargetSwapSupport(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if err = validateSnapshotTargetParent(filepath.Dir(target)); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	options.Path = target
	digest := sha256.Sum256(image.Payload)
	digestText := hex.EncodeToString(digest[:])

	journal, found, err := readSnapshotInstallJournal(target)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	var engine string
	var kind snapshotTargetKind
	if found {
		configured, normalizeErr := meta.NormalizeEngine(options.Engine)
		if normalizeErr != nil {
			return snapshotTargetInstallResult{}, normalizeErr
		}
		if configured != meta.EngineAuto && configured != journal.Engine {
			return snapshotTargetInstallResult{}, fmt.Errorf("snapshot install journal engine %q conflicts with configured %q", journal.Engine, configured)
		}
		engine, kind = journal.Engine, journal.TargetKind
	} else {
		engine, err = options.Kind()
		if err != nil {
			return snapshotTargetInstallResult{}, err
		}
		kind, err = snapshotKindForEngine(engine)
		if err != nil {
			return snapshotTargetInstallResult{}, err
		}
	}

	expected := meta.NamespaceExpectation{
		Domain:          image.Domain,
		AppliedSequence: image.Applied,
		Bytes:           int64(len(image.Payload)),
		SHA256:          digestText,
	}
	checked, err := meta.CheckNamespaceSnapshot(ctx, bytes.NewReader(image.Payload), expected, meta.NamespaceLimits{})
	if err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("validate namespace snapshot payload: %w", err)
	}
	if checked.Bytes != expected.Bytes || !strings.EqualFold(checked.SHA256, digestText) {
		return snapshotTargetInstallResult{}, errors.New("namespace snapshot validator returned a different complete stream")
	}

	plan := snapshotTargetPlan{
		Domain:       image.Domain,
		Applied:      image.Applied,
		SourceBytes:  int64(len(image.Payload)),
		SourceSHA256: digestText,
		Target:       target,
		Engine:       engine,
		TargetKind:   kind,
		InstallCandidate: func(ctx context.Context, candidate string) (snapshotCandidatePublication, error) {
			candidateOptions := options
			candidateOptions.Path = candidate
			candidateOptions.Engine = engine
			info, installErr := meta.InstallFreshNamespace(ctx, bytes.NewReader(image.Payload), candidateOptions, expected, meta.NamespaceLimits{})
			if installErr != nil {
				return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, installErr
			}
			if sourceIdentity != "" {
				if err := rebaseNamespaceCandidateIdentity(ctx, candidate, engine, sourceIdentity, localIdentity); err != nil {
					return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, err
				}
			}
			return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, nil
		},
		VerifyCandidate: func(ctx context.Context, candidate string) (snapshotCandidateMetadata, error) {
			if localIdentity != "" {
				return verifyNamespaceSnapshotTargetWithIdentity(ctx, candidate, engine, image, localIdentity)
			}
			return verifyNamespaceSnapshotTarget(ctx, candidate, engine, image)
		},
		Ops: ops,
	}
	return replaceSnapshotTarget(ctx, plan)
}

func rebaseNamespaceCandidateIdentity(ctx context.Context, candidate, engine, sourceIdentity, localIdentity string) (err error) {
	options := meta.Options{Path: candidate, Engine: engine, SyncPolicy: meta.SyncNever}
	handle, err := meta.Open(options)
	if err != nil {
		return fmt.Errorf("open namespace candidate for identity rebase: %w", err)
	}
	defer func() { err = errors.Join(err, handle.Close()) }()
	if err := meta.RebaseBackendIdentity(ctx, handle, sourceIdentity, localIdentity); err != nil {
		return fmt.Errorf("rebase namespace backend identity: %w", err)
	}
	identity, found, readErr := meta.ReadBackendIdentity(ctx, handle)
	if readErr != nil || !found || identity != localIdentity {
		return fmt.Errorf("read back rebased namespace identity=%q found=%v err=%v", identity, found, readErr)
	}
	return nil
}

// verifyNamespaceSnapshotTarget proves that an installed target is both the
// exact Authority cut and the same complete logical namespace tree as the
// payload. The current engine is opened read-only from the owner's perspective,
// snapshotted to a canonical bbolt interchange, checked independently, and
// closed before the caller may rename the path. Physical bbolt page layout is
// deliberately not trusted: InstallFreshNamespace may rebuild a native or
// Pebble database into a different but equivalent canonical bbolt file.
func verifyNamespaceSnapshotTarget(ctx context.Context, path, engine string, image clustermeta.SnapshotDomain) (snapshotCandidateMetadata, error) {
	return verifyNamespaceSnapshotTargetWithLocalIdentity(ctx, path, engine, image, "")
}

func verifyNamespaceSnapshotTargetWithIdentity(ctx context.Context, path, engine string, image clustermeta.SnapshotDomain, localIdentity string) (snapshotCandidateMetadata, error) {
	if localIdentity == "" {
		return snapshotCandidateMetadata{}, errors.New("namespace target identity verification requires a local identity")
	}
	return verifyNamespaceSnapshotTargetWithLocalIdentity(ctx, path, engine, image, localIdentity)
}

func verifyNamespaceSnapshotTargetWithLocalIdentity(ctx context.Context, path, engine string, image clustermeta.SnapshotDomain, localIdentity string) (snapshotCandidateMetadata, error) {
	if err := ctx.Err(); err != nil {
		return snapshotCandidateMetadata{}, err
	}
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != "namespace" || len(image.Payload) == 0 {
		return snapshotCandidateMetadata{}, errors.New("verify namespace snapshot target received an invalid cut")
	}
	target, err := meta.Open(meta.Options{Path: path, Engine: engine, SyncPolicy: meta.SyncNever})
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	if localIdentity != "" {
		identity, found, identityErr := meta.ReadBackendIdentity(ctx, target)
		if identityErr != nil {
			_ = target.Close()
			return snapshotCandidateMetadata{}, fmt.Errorf("read namespace target backend identity: %w", identityErr)
		}
		if !found || identity != localIdentity {
			_ = target.Close()
			return snapshotCandidateMetadata{}, fmt.Errorf("namespace target backend identity %q found=%v, want %q", identity, found, localIdentity)
		}
	}
	closeTarget := func() error {
		if target == nil {
			return nil
		}
		closed := target
		target = nil
		return closed.Close()
	}
	defer closeTarget()
	if applied, readErr := meta.ReadReplicatedSequence(ctx, target, image.Domain); readErr != nil {
		return snapshotCandidateMetadata{}, readErr
	} else if applied != image.Applied {
		return snapshotCandidateMetadata{}, fmt.Errorf("namespace target applied %d does not match snapshot cut %d", applied, image.Applied)
	}
	snapshotter, ok := target.(meta.Snapshotter)
	if !ok {
		return snapshotCandidateMetadata{}, errors.New("namespace target cannot produce a canonical snapshot")
	}
	file, err := os.CreateTemp("", ".compactfs-namespace-target-verify-*")
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	pathCurrent := file.Name()
	defer os.Remove(pathCurrent)
	writer := &snapshotByteLimitWriter{writer: file, limit: clustermeta.MaxSnapshotBytes}
	snapshotErr := snapshotter.Snapshot(ctx, writer)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err = errors.Join(snapshotErr, syncErr, closeErr, closeTarget()); err != nil {
		return snapshotCandidateMetadata{}, err
	}
	size, digest, err := hashSnapshotFile(ctx, pathCurrent)
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	current, err := os.Open(pathCurrent)
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	_, checkErr := meta.CheckNamespaceSnapshot(ctx, current, meta.NamespaceExpectation{
		Domain: image.Domain, AppliedSequence: image.Applied, Bytes: size, SHA256: digest,
	}, meta.NamespaceLimits{})
	closeErr = current.Close()
	if err = errors.Join(checkErr, closeErr); err != nil {
		return snapshotCandidateMetadata{}, fmt.Errorf("validate current namespace canonical image: %w", err)
	}
	got, err := namespaceCanonicalFingerprintFiltered(ctx, pathCurrent, localIdentity != "")
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	expected, err := namespacePayloadFingerprintFiltered(ctx, image.Payload, localIdentity != "")
	if err != nil {
		return snapshotCandidateMetadata{}, err
	}
	if got != expected {
		return snapshotCandidateMetadata{}, fmt.Errorf("namespace target records=%d bytes=%d sha256=%x, payload records=%d bytes=%d sha256=%x",
			got.records, got.dataBytes, got.sha256, expected.records, expected.dataBytes, expected.sha256)
	}
	return snapshotCandidateMetadata{Bytes: size, SHA256: digest}, nil
}

type namespaceCanonicalState struct {
	buckets   int
	records   int
	dataBytes int64
	sha256    [sha256.Size]byte
}

func namespacePayloadFingerprint(ctx context.Context, payload []byte) (namespaceCanonicalState, error) {
	return namespacePayloadFingerprintFiltered(ctx, payload, false)
}

func namespacePayloadFingerprintFiltered(ctx context.Context, payload []byte, skipBackendIdentity bool) (namespaceCanonicalState, error) {
	file, err := os.CreateTemp("", ".compactfs-namespace-payload-verify-*")
	if err != nil {
		return namespaceCanonicalState{}, err
	}
	path := file.Name()
	defer os.Remove(path)
	writeErr := error(nil)
	for offset := 0; offset < len(payload); {
		if err := ctx.Err(); err != nil {
			writeErr = err
			break
		}
		n, err := file.Write(payload[offset:])
		offset += n
		if err != nil {
			writeErr = err
			break
		}
		if n == 0 {
			writeErr = io.ErrShortWrite
			break
		}
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return namespaceCanonicalState{}, err
	}
	return namespaceCanonicalFingerprintFiltered(ctx, path, skipBackendIdentity)
}

func hashSnapshotFile(ctx context.Context, path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	digest := sha256.New()
	size, err := io.Copy(digest, contextSnapshotReader{ctx: ctx, reader: file})
	err = errors.Join(err, file.Close())
	if err != nil {
		return 0, "", err
	}
	return size, hex.EncodeToString(digest.Sum(nil)), nil
}

func namespaceCanonicalFingerprint(ctx context.Context, path string) (namespaceCanonicalState, error) {
	return namespaceCanonicalFingerprintFiltered(ctx, path, false)
}

func namespaceCanonicalFingerprintFiltered(ctx context.Context, path string, skipBackendIdentity bool) (namespaceCanonicalState, error) {
	info, err := os.Stat(path)
	if err != nil {
		return namespaceCanonicalState{}, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > clustermeta.MaxSnapshotBytes {
		return namespaceCanonicalState{}, errors.New("namespace canonical image has an invalid type or size")
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return namespaceCanonicalState{}, err
	}
	defer db.Close()
	result := namespaceCanonicalState{}
	err = db.View(func(tx *bolt.Tx) error {
		if info.Size() != tx.Size() {
			return fmt.Errorf("namespace canonical image size %d differs from bbolt high-water mark %d", info.Size(), tx.Size())
		}
		digest := sha256.New()
		_, _ = io.WriteString(digest, "compactfs-namespace-target-verify-v1")
		err := tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			result.buckets++
			writeNamespaceSnapshotField(digest, 'B', name)
			return bucket.ForEach(func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if skipBackendIdentity && string(name) == "format" && string(key) == "backend_identity" {
					return nil
				}
				if bucket.Bucket(key) != nil {
					return errors.New("namespace canonical image contains a nested bucket")
				}
				result.records++
				result.dataBytes += int64(len(key)) + int64(len(value))
				writeNamespaceSnapshotField(digest, 'K', key)
				writeNamespaceSnapshotField(digest, 'V', value)
				return nil
			})
		})
		if err != nil {
			return err
		}
		var counts [16]byte
		binary.BigEndian.PutUint64(counts[:8], uint64(result.buckets))
		binary.BigEndian.PutUint64(counts[8:], uint64(result.records))
		_, _ = digest.Write(counts[:])
		copy(result.sha256[:], digest.Sum(nil))
		return nil
	})
	return result, err
}

func writeNamespaceSnapshotField(digest hash.Hash, kind byte, value []byte) {
	var length [8]byte
	_, _ = digest.Write([]byte{kind})
	binary.BigEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = digest.Write(length[:])
	_, _ = digest.Write(value)
}

type snapshotByteLimitWriter struct {
	writer io.Writer
	limit  int64
	wrote  int64
}

func (w *snapshotByteLimitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-w.wrote {
		return 0, errors.New("namespace canonical image exceeds size limit")
	}
	n, err := w.writer.Write(p)
	w.wrote += int64(n)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

type contextSnapshotReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextSnapshotReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

// replaceSnapshotTarget publishes an already validated candidate installer,
// preserves every old target as a unique sibling backup, and journals only the
// interval where a crash could otherwise strand the final path. Once the journal
// exists, retries trust the installer's completed candidate and never open or
// rewrite the old target.
func replaceSnapshotTarget(ctx context.Context, plan snapshotTargetPlan) (snapshotTargetInstallResult, error) {
	if err := ctx.Err(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if err := validateSnapshotTargetPlan(plan); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	target, err := normalizeSnapshotTargetPath(plan.Target)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	plan.Target = target
	if err = requireSnapshotTargetSwapSupport(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if err = validateSnapshotTargetParent(filepath.Dir(plan.Target)); err != nil {
		return snapshotTargetInstallResult{}, err
	}

	journal, found, err := readSnapshotInstallJournal(plan.Target)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if found {
		if err := validateSnapshotInstallJournal(plan, journal); err != nil {
			return snapshotTargetInstallResult{}, err
		}
		if journal.Phase == "" && journal.Failed == "" {
			legacy, legacyErr := snapshotJournalShowsLegacyCompletedRollback(journal)
			if legacyErr != nil {
				return snapshotTargetInstallResult{}, legacyErr
			}
			if legacy {
				// Version 1 journals written before explicit rollback phases can
				// remain after the old target was restored. That shape is never
				// treated as a successful install: delete only the proven residue
				// and install a fresh candidate through the normal transaction.
				if err := removeSnapshotInstallJournal(journal, plan.Ops); err != nil {
					return snapshotTargetInstallResult{}, fmt.Errorf("remove legacy completed snapshot rollback journal: %w", err)
				}
				return replaceSnapshotTarget(ctx, plan)
			}
		}
		switch journal.phase() {
		case snapshotInstallPhasePrepared:
			return advanceSnapshotTargetReplacement(ctx, journal, plan.Ops, plan.VerifyCandidate)
		case snapshotInstallPhaseRollback, snapshotInstallPhaseRolledBack:
			if err := completeSnapshotTargetRollback(journal, plan.Ops); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("complete pending snapshot target rollback: %w", err)
			}
			// Rollback restored the pre-install namespace and removed its journal.
			// Re-enter the normal path so this startup installs a fresh candidate;
			// a merely restored target is never reported as a successful install.
			return replaceSnapshotTarget(ctx, plan)
		default:
			return snapshotTargetInstallResult{}, fmt.Errorf("snapshot install journal has unknown phase %q", journal.Phase)
		}
	}

	hadTarget, err := validateSnapshotTargetEntry(plan.Target, plan.TargetKind)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if hadTarget {
		// A prior successful swap can have completed while deletion of its journal
		// or the parent sync after deletion failed. Exact revalidation makes a retry
		// idempotent without allocating another backup around the same cut.
		if candidate, verifyErr := plan.VerifyCandidate(ctx, plan.Target); verifyErr == nil {
			return snapshotTargetInstallResult{
				Target: plan.Target, Applied: plan.Applied,
				SourceBytes: plan.SourceBytes, SourceSHA256: plan.SourceSHA256,
				CandidateBytes: candidate.Bytes, CandidateSHA256: candidate.SHA256,
			}, nil
		} else if ctx.Err() != nil {
			return snapshotTargetInstallResult{}, ctx.Err()
		}
	}
	candidate, err := newSnapshotSiblingPath(plan.Target, "candidate")
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	backup := ""
	if hadTarget {
		backup, err = newSnapshotSiblingPath(plan.Target, "backup")
		if err != nil {
			return snapshotTargetInstallResult{}, err
		}
	}
	publication, err := plan.InstallCandidate(ctx, candidate)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if !publication.Published || !publication.Durable {
		return snapshotTargetInstallResult{}, fmt.Errorf("snapshot candidate is not fully published: published=%t durable=%t", publication.Published, publication.Durable)
	}
	exists, err := validateSnapshotTargetEntry(candidate, plan.TargetKind)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if !exists {
		return snapshotTargetInstallResult{}, errors.New("snapshot candidate disappeared after successful installation")
	}
	candidateMetadata, err := verifySnapshotCandidate(ctx, plan.VerifyCandidate, candidate, nil, "installed snapshot candidate")
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	journal = &snapshotInstallJournal{
		Version:               snapshotInstallJournalVersion,
		Domain:                plan.Domain,
		Applied:               plan.Applied,
		SourceBytes:           plan.SourceBytes,
		SourceSHA256:          plan.SourceSHA256,
		SourceStorageIdentity: plan.SourceStorageIdentity,
		StorageIdentity:       plan.StorageIdentity,
		CandidateBytes:        candidateMetadata.Bytes,
		CandidateSHA256:       candidateMetadata.SHA256,
		Target:                plan.Target,
		Candidate:             candidate,
		Backup:                backup,
		Engine:                plan.Engine,
		TargetKind:            plan.TargetKind,
		HadTarget:             hadTarget,
		Phase:                 snapshotInstallPhasePrepared,
	}
	if err = writeSnapshotInstallJournal(journal, plan.Ops); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	return advanceSnapshotTargetReplacement(ctx, journal, plan.Ops, plan.VerifyCandidate)
}

func snapshotJournalShowsLegacyCompletedRollback(journal *snapshotInstallJournal) (bool, error) {
	targetExists, err := validateSnapshotTargetEntry(journal.Target, journal.TargetKind)
	if err != nil {
		return false, err
	}
	candidateExists, err := validateSnapshotTargetEntry(journal.Candidate, journal.TargetKind)
	if err != nil {
		return false, err
	}
	backupExists := false
	if journal.Backup != "" {
		backupExists, err = validateSnapshotTargetEntry(journal.Backup, journal.TargetKind)
		if err != nil {
			return false, err
		}
	}
	if journal.HadTarget {
		return targetExists && !backupExists && !candidateExists, nil
	}
	return !targetExists && !backupExists && !candidateExists, nil
}

func advanceSnapshotTargetReplacement(ctx context.Context, journal *snapshotInstallJournal, ops snapshotTargetOps, verify func(context.Context, string) (snapshotCandidateMetadata, error)) (snapshotTargetInstallResult, error) {
	if err := ctx.Err(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if journal.phase() != snapshotInstallPhasePrepared {
		return snapshotTargetInstallResult{}, fmt.Errorf("snapshot install journal phase %q is not a prepared replacement", journal.Phase)
	}
	parent := filepath.Dir(journal.Target)
	targetExists, err := validateSnapshotTargetEntry(journal.Target, journal.TargetKind)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	candidateExists, err := validateSnapshotTargetEntry(journal.Candidate, journal.TargetKind)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	backupExists := false
	if journal.Backup != "" {
		backupExists, err = validateSnapshotTargetEntry(journal.Backup, journal.TargetKind)
		if err != nil {
			return snapshotTargetInstallResult{}, err
		}
	}
	var targetIdentity os.FileInfo
	if targetExists {
		targetIdentity, err = os.Lstat(journal.Target)
		if err != nil {
			return snapshotTargetInstallResult{}, err
		}
	}
	var candidateIdentity os.FileInfo

	if journal.HadTarget {
		if candidateExists {
			if _, err = verifySnapshotCandidate(ctx, verify, journal.Candidate, &snapshotCandidateMetadata{
				Bytes: journal.CandidateBytes, SHA256: journal.CandidateSHA256,
			}, "snapshot candidate before replacement"); err != nil {
				verifyErr := err
				if !targetExists && backupExists {
					return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops, verifyErr)
				}
				return snapshotTargetInstallResult{}, verifyErr
			}
			if candidateIdentity, err = os.Lstat(journal.Candidate); err != nil {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					fmt.Errorf("inspect verified snapshot candidate: %w", err))
			}
		}
		// First interruption point: target is still present and the validated
		// candidate has not yet replaced it.
		if targetExists && !backupExists && candidateExists {
			if err = renameSnapshotNoReplace(journal.Target, journal.Backup); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("move snapshot target to backup: %w", err)
			}
			movedIdentity, inspectErr := os.Lstat(journal.Backup)
			if inspectErr != nil || targetIdentity == nil || !os.SameFile(targetIdentity, movedIdentity) {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					snapshotIdentityRace("snapshot target identity changed after candidate verification before backup rename", inspectErr))
			}
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					fmt.Errorf("sync backup rename: %w", err))
			}
			targetExists, backupExists = false, true
		}
		// Second interruption point: the old target is durable under its unique
		// backup and the validated candidate is ready to become the final path.
		if !targetExists && backupExists {
			if !candidateExists {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					errors.New("snapshot candidate disappeared after the old target was moved to backup"))
			}
			// Reassert the first rename's parent durability before publishing the
			// candidate. This also recovers a prior process that failed the sync.
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					fmt.Errorf("sync backup boundary: %w", err))
			}
			if err = renameSnapshotNoReplace(journal.Candidate, journal.Target); err != nil {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					fmt.Errorf("publish snapshot candidate: %w", err))
			}
			publishedIdentity, inspectErr := os.Lstat(journal.Target)
			if inspectErr != nil || candidateIdentity == nil || !os.SameFile(candidateIdentity, publishedIdentity) {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					snapshotIdentityRace("snapshot candidate identity changed between verification and publication", inspectErr))
			}
			candidateExists, targetExists = false, true
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops,
					fmt.Errorf("sync candidate publication: %w", err))
			}
		}
		if !targetExists || !backupExists || candidateExists {
			return snapshotTargetInstallResult{}, fmt.Errorf("snapshot install journal and filesystem state disagree: target=%t backup=%t candidate=%t", targetExists, backupExists, candidateExists)
		}
	} else {
		if candidateExists {
			if _, err = verifySnapshotCandidate(ctx, verify, journal.Candidate, &snapshotCandidateMetadata{
				Bytes: journal.CandidateBytes, SHA256: journal.CandidateSHA256,
			}, "absent-target snapshot candidate before replacement"); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("verify absent-target candidate before replacement: %w", err)
			}
			if candidateIdentity, err = os.Lstat(journal.Candidate); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("inspect verified absent-target candidate: %w", err)
			}
		}
		if !targetExists && !backupExists && candidateExists {
			if err = renameSnapshotNoReplace(journal.Candidate, journal.Target); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("publish absent snapshot target: %w", err)
			}
			publishedIdentity, inspectErr := os.Lstat(journal.Target)
			if inspectErr != nil || candidateIdentity == nil || !os.SameFile(candidateIdentity, publishedIdentity) {
				return snapshotTargetInstallResult{}, rollbackAbsentSnapshotTarget(journal, ops,
					snapshotIdentityRace("absent snapshot candidate identity changed between verification and publication", inspectErr))
			}
			candidateExists, targetExists = false, true
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("sync absent target publication: %w", err)
			}
		}
		if !targetExists || backupExists || candidateExists {
			return snapshotTargetInstallResult{}, errors.New("snapshot install journal and absent-target state disagree")
		}
	}
	if _, err = verifySnapshotCandidate(ctx, verify, journal.Target, &snapshotCandidateMetadata{
		Bytes: journal.CandidateBytes, SHA256: journal.CandidateSHA256,
	}, "final snapshot target"); err != nil {
		verifyErr := fmt.Errorf("verify final snapshot target: %w", err)
		if journal.HadTarget {
			return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops, verifyErr)
		}
		return snapshotTargetInstallResult{}, rollbackAbsentSnapshotTarget(journal, ops, verifyErr)
	}

	if err = ops.syncDir(parent); err != nil {
		syncErr := fmt.Errorf("sync installed snapshot target: %w", err)
		if journal.HadTarget {
			return snapshotTargetInstallResult{}, rollbackSnapshotTargetPublication(journal, ops, syncErr)
		}
		return snapshotTargetInstallResult{}, syncErr
	}
	journalPath := snapshotInstallJournalPath(journal.Target)
	if err = ops.remove(journalPath); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("remove completed snapshot install journal: %w", err)
	}
	if err = ops.syncDir(parent); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("sync snapshot install journal removal: %w", err)
	}
	return snapshotTargetInstallResult{
		Target: journal.Target, Backup: journal.Backup, Applied: journal.Applied,
		SourceBytes: journal.SourceBytes, SourceSHA256: journal.SourceSHA256,
		CandidateBytes: journal.CandidateBytes, CandidateSHA256: journal.CandidateSHA256,
	}, nil
}

// rollbackSnapshotTargetPublication starts a durable rollback. The journal is
// changed to rolling_back before any target path moves, so a crash after the
// backup is restored is replayable even though backup and candidate are gone.
func rollbackSnapshotTargetPublication(journal *snapshotInstallJournal, ops snapshotTargetOps, cause error) error {
	if err := beginSnapshotTargetRollback(journal, ops); err != nil {
		return errors.Join(cause, fmt.Errorf("start snapshot target rollback; journal %q preserved: %w",
			snapshotInstallJournalPath(journal.Target), err))
	}
	if err := finishSnapshotTargetRollback(journal, ops); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func rollbackAbsentSnapshotTarget(journal *snapshotInstallJournal, ops snapshotTargetOps, cause error) error {
	return rollbackSnapshotTargetPublication(journal, ops, cause)
}

func beginSnapshotTargetRollback(journal *snapshotInstallJournal, ops snapshotTargetOps) error {
	if journal.phase() != snapshotInstallPhasePrepared {
		return fmt.Errorf("rollback requires a prepared journal, got %q", journal.Phase)
	}
	failedPath, err := newSnapshotSiblingPath(journal.Target, "failed")
	if err != nil {
		return fmt.Errorf("allocate failed sibling: %w", err)
	}
	targetExists, err := validateSnapshotTargetEntry(journal.Target, journal.TargetKind)
	if err != nil {
		return fmt.Errorf("inspect target before persisting rollback: %w", err)
	}
	journal.Phase = snapshotInstallPhaseRollback
	journal.Failed = failedPath
	journal.RollbackTarget = targetExists
	if err = updateSnapshotInstallJournal(journal, ops); err != nil {
		return fmt.Errorf("persist rollback intent: %w", err)
	}
	return nil
}

func completeSnapshotTargetRollback(journal *snapshotInstallJournal, ops snapshotTargetOps) error {
	if journal.phase() == snapshotInstallPhaseRollback {
		if err := finishSnapshotTargetRollback(journal, ops); err != nil {
			return err
		}
		return nil
	}
	if journal.phase() != snapshotInstallPhaseRolledBack {
		return fmt.Errorf("complete rollback requires rolling_back or rolled_back journal, got %q", journal.Phase)
	}
	if err := validateCompletedSnapshotRollback(journal); err != nil {
		return err
	}
	return removeSnapshotInstallJournal(journal, ops)
}

// finishSnapshotTargetRollback is deliberately state driven. A rejected final
// target is retained under journal.Failed, the old target is restored from the
// unique backup with NOREPLACE, and only then is rolled_back published. Every
// prefix of these operations can therefore be replayed after process death.
func finishSnapshotTargetRollback(journal *snapshotInstallJournal, ops snapshotTargetOps) error {
	if journal.phase() != snapshotInstallPhaseRollback {
		return fmt.Errorf("finish rollback requires rolling_back journal, got %q", journal.Phase)
	}
	if journal.Failed == "" {
		return errors.New("rolling_back journal has no failed sibling")
	}
	parent := filepath.Dir(journal.Target)
	targetExists, err := validateSnapshotTargetEntry(journal.Target, journal.TargetKind)
	if err != nil {
		return fmt.Errorf("inspect rollback target; journal %q preserved: %w", snapshotInstallJournalPath(journal.Target), err)
	}
	backupExists := false
	if journal.Backup != "" {
		backupExists, err = validateSnapshotTargetEntry(journal.Backup, journal.TargetKind)
		if err != nil {
			return fmt.Errorf("inspect rollback backup %q; journal %q preserved: %w",
				journal.Backup, snapshotInstallJournalPath(journal.Target), err)
		}
	}
	failedExists, err := validateSnapshotTargetEntry(journal.Failed, journal.TargetKind)
	if err != nil {
		return fmt.Errorf("inspect rollback quarantine %q; journal %q preserved: %w",
			journal.Failed, snapshotInstallJournalPath(journal.Target), err)
	}

	if journal.RollbackTarget && targetExists && !failedExists {
		// RollbackTarget records whether the final path existed when rollback was
		// durably requested. When it was absent, a target appearing here is the
		// restored backup, never a second rejected target to quarantine.
		if err = renameSnapshotNoReplace(journal.Target, journal.Failed); err != nil {
			return fmt.Errorf("quarantine rejected target as %q; journal %q preserved: %w",
				journal.Failed, snapshotInstallJournalPath(journal.Target), err)
		}
		if err = ops.syncDir(parent); err != nil {
			return fmt.Errorf("sync rollback quarantine %q; journal %q preserved: %w",
				journal.Failed, snapshotInstallJournalPath(journal.Target), err)
		}
		targetExists, failedExists = false, true
	}
	if !targetExists && backupExists {
		if err = renameSnapshotNoReplace(journal.Backup, journal.Target); err != nil {
			return fmt.Errorf("restore backup %q as target; journal %q preserved: %w",
				journal.Backup, snapshotInstallJournalPath(journal.Target), err)
		}
		if err = ops.syncDir(parent); err != nil {
			return fmt.Errorf("sync restored target; journal %q preserved: %w",
				snapshotInstallJournalPath(journal.Target), err)
		}
		backupExists, targetExists = false, true
	}
	journal.Phase = snapshotInstallPhaseRolledBack
	if err = validateCompletedSnapshotRollback(journal); err != nil {
		// Keep the old Phase only if rolled_back was not yet persisted. A crash
		// after the backup restore is replayed from the rolling_back state above.
		journal.Phase = snapshotInstallPhaseRollback
		return fmt.Errorf("rollback filesystem state is incomplete; journal %q preserved: %w",
			snapshotInstallJournalPath(journal.Target), err)
	}
	if err = updateSnapshotInstallJournal(journal, ops); err != nil {
		journal.Phase = snapshotInstallPhaseRollback
		return fmt.Errorf("persist completed rollback; journal %q preserved: %w",
			snapshotInstallJournalPath(journal.Target), err)
	}
	return removeSnapshotInstallJournal(journal, ops)
}

func validateCompletedSnapshotRollback(journal *snapshotInstallJournal) error {
	targetExists, err := validateSnapshotTargetEntry(journal.Target, journal.TargetKind)
	if err != nil {
		return err
	}
	candidateExists, err := validateSnapshotTargetEntry(journal.Candidate, journal.TargetKind)
	if err != nil {
		return err
	}
	_ = candidateExists // an unverified candidate is retained, never promoted.
	backupExists := false
	if journal.Backup != "" {
		backupExists, err = validateSnapshotTargetEntry(journal.Backup, journal.TargetKind)
		if err != nil {
			return err
		}
	}
	failedExists, err := validateSnapshotTargetEntry(journal.Failed, journal.TargetKind)
	if err != nil {
		return err
	}
	if journal.HadTarget {
		if !targetExists || backupExists {
			return fmt.Errorf("had-target rollback expected restored target without backup: target=%t backup=%t", targetExists, backupExists)
		}
		return nil
	}
	if targetExists || backupExists || !failedExists {
		return fmt.Errorf("absent-target rollback expected absent target with failed evidence: target=%t backup=%t failed=%t",
			targetExists, backupExists, failedExists)
	}
	return nil
}

func removeSnapshotInstallJournal(journal *snapshotInstallJournal, ops snapshotTargetOps) error {
	path := snapshotInstallJournalPath(journal.Target)
	if err := ops.remove(path); err != nil {
		return fmt.Errorf("remove rollback-complete snapshot install journal %q: %w", path, err)
	}
	if err := ops.syncDir(filepath.Dir(journal.Target)); err != nil {
		return fmt.Errorf("sync snapshot install journal removal %q: %w", path, err)
	}
	return nil
}

func validateSnapshotCandidateMetadata(metadata snapshotCandidateMetadata) error {
	if metadata.Bytes <= 0 || metadata.Bytes > clustermeta.MaxSnapshotBytes {
		return errors.New("snapshot candidate requires bounded Bytes")
	}
	digest, err := hex.DecodeString(metadata.SHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.New("snapshot candidate requires a SHA256 digest")
	}
	return nil
}

func verifySnapshotCandidate(ctx context.Context, verify func(context.Context, string) (snapshotCandidateMetadata, error), path string, expected *snapshotCandidateMetadata, label string) (snapshotCandidateMetadata, error) {
	metadata, err := verify(ctx, path)
	if err != nil {
		return metadata, fmt.Errorf("verify %s: %w", label, err)
	}
	if err = validateSnapshotCandidateMetadata(metadata); err != nil {
		return metadata, fmt.Errorf("verify %s: %w", label, err)
	}
	if expected != nil && (metadata.Bytes != expected.Bytes || !strings.EqualFold(metadata.SHA256, expected.SHA256)) {
		return metadata, fmt.Errorf("verify %s: Bytes/SHA256 %d/%s differ from journal %d/%s",
			label, metadata.Bytes, metadata.SHA256, expected.Bytes, expected.SHA256)
	}
	return metadata, nil
}

func validateSnapshotTargetPlan(plan snapshotTargetPlan) error {
	if plan.Domain == "" || len(plan.Domain) > 128 || plan.SourceBytes <= 0 || plan.SourceBytes > clustermeta.MaxSnapshotBytes {
		return errors.New("snapshot target plan requires a bounded domain and source image")
	}
	digest, err := hex.DecodeString(plan.SourceSHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.New("snapshot target plan requires a SHA256 source digest")
	}
	if err = validateSnapshotTargetIdentities(plan.Domain, plan.SourceStorageIdentity, plan.StorageIdentity); err != nil {
		return err
	}
	if plan.Target == "" || plan.Engine == "" || plan.InstallCandidate == nil || plan.VerifyCandidate == nil {
		return errors.New("snapshot target plan requires target, engine, candidate installer and verifier")
	}
	engine, err := meta.NormalizeEngine(plan.Engine)
	if err != nil || engine == meta.EngineAuto {
		return errors.New("snapshot target plan requires a concrete engine")
	}
	kind, err := snapshotKindForEngine(engine)
	if err != nil || kind != plan.TargetKind {
		return errors.New("snapshot target plan kind does not match engine")
	}
	return nil
}

func validateSnapshotTargetIdentities(domain, source, local string) error {
	if domain != "namespace" && domain != "placement" {
		return fmt.Errorf("snapshot target has unsupported domain %q", domain)
	}
	if domain == "namespace" {
		if source != "" || local != "" {
			return errors.New("namespace snapshot target must not carry placement storage identities")
		}
		return nil
	}
	for label, identity := range map[string]string{"source": source, "local": local} {
		if identity == "" || len(identity) > 64<<10 {
			return fmt.Errorf("placement snapshot %s storage identity must be non-empty and at most 64 KiB", label)
		}
	}
	return nil
}

func snapshotKindForEngine(engine string) (snapshotTargetKind, error) {
	switch engine {
	case meta.EngineBolt:
		return snapshotTargetFile, nil
	case meta.EngineNative, meta.EnginePebble:
		return snapshotTargetDirectory, nil
	default:
		return "", fmt.Errorf("unsupported snapshot target engine %q", engine)
	}
}

func normalizeSnapshotTargetPath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("snapshot target path must not be empty")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	absolute = filepath.Clean(absolute)
	if absolute == filepath.Dir(absolute) {
		return "", errors.New("snapshot target must not be a filesystem root")
	}
	return absolute, nil
}

func snapshotIdentityRace(message string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", message, err)
	}
	return errors.New(message)
}

func validateSnapshotTargetParent(parent string) error {
	for current := filepath.Clean(parent); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil {
			return fmt.Errorf("inspect snapshot target parent %q: %w", current, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("snapshot target parent %q must be a non-symlink directory", current)
		}
		if filepath.Dir(current) == current {
			return nil
		}
	}
}

func validateSnapshotTargetEntry(path string, kind snapshotTargetKind) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("snapshot target %q is a symlink", path)
	}
	switch kind {
	case snapshotTargetFile:
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("snapshot target %q is not a regular file", path)
		}
	case snapshotTargetDirectory:
		if !info.IsDir() {
			return false, fmt.Errorf("snapshot target %q is not a directory", path)
		}
	default:
		return false, fmt.Errorf("unknown snapshot target kind %q", kind)
	}
	return true, nil
}

func newSnapshotSiblingPath(target, label string) (string, error) {
	parent, base := filepath.Dir(target), filepath.Base(target)
	for attempts := 0; attempts < 8; attempts++ {
		var random [12]byte
		if _, err := rand.Read(random[:]); err != nil {
			return "", err
		}
		path := filepath.Join(parent, fmt.Sprintf(".%s.compactfs-%s-%x", base, label, random[:]))
		_, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			return path, nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", errors.New("could not allocate a unique snapshot staging path")
}

func snapshotInstallJournalPath(target string) string {
	digest := sha256.Sum256([]byte(filepath.Clean(target)))
	return filepath.Join(filepath.Dir(target), ".compactfs-snapshot-install-"+hex.EncodeToString(digest[:8])+".json")
}

func readSnapshotInstallJournal(target string) (*snapshotInstallJournal, bool, error) {
	path := snapshotInstallJournalPath(target)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > snapshotInstallJournalLimit {
		return nil, false, fmt.Errorf("snapshot install journal %q has an invalid type or size", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	opened, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, false, err
	}
	if !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, false, errors.New("snapshot install journal changed while opening")
	}
	body, err := io.ReadAll(io.LimitReader(file, snapshotInstallJournalLimit+1))
	err = errors.Join(err, file.Close())
	if err != nil {
		return nil, false, err
	}
	if len(body) == 0 || len(body) > snapshotInstallJournalLimit {
		return nil, false, errors.New("invalid snapshot install journal size")
	}
	var journal snapshotInstallJournal
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&journal); err != nil {
		return nil, false, fmt.Errorf("decode snapshot install journal: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, false, errors.New("snapshot install journal has trailing data")
	}
	if err = validateSnapshotInstallJournalShape(journal, target); err != nil {
		return nil, false, err
	}
	return &journal, true, nil
}

func writeSnapshotInstallJournal(journal *snapshotInstallJournal, ops snapshotTargetOps) (result error) {
	if journal == nil {
		return errors.New("snapshot install journal required")
	}
	if err := validateSnapshotInstallJournalShape(*journal, journal.Target); err != nil {
		return err
	}
	body, err := json.Marshal(journal)
	if err != nil {
		return err
	}
	if len(body) == 0 || len(body) > snapshotInstallJournalLimit {
		return errors.New("snapshot install journal exceeds limit")
	}
	path := snapshotInstallJournalPath(journal.Target)
	parent := filepath.Dir(path)
	temp, err := os.CreateTemp(parent, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create snapshot install journal temporary file: %w", err)
	}
	tempPath := temp.Name()
	renamed := false
	defer func() {
		if temp != nil {
			closeErr := temp.Close()
			result = errors.Join(result, closeErr)
		}
		if !renamed {
			removeErr := os.Remove(tempPath)
			if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				result = errors.Join(result, fmt.Errorf("remove snapshot install journal temporary file: %w", removeErr))
			}
		}
	}()
	written, err := temp.Write(body)
	if err != nil || written != len(body) {
		if err == nil {
			err = io.ErrShortWrite
		}
		return fmt.Errorf("write snapshot install journal temporary file: %w", err)
	}
	if err = temp.Sync(); err != nil {
		return fmt.Errorf("sync snapshot install journal temporary file: %w", err)
	}
	if err = temp.Close(); err != nil {
		return fmt.Errorf("close snapshot install journal temporary file: %w", err)
	}
	temp = nil
	if err = renameSnapshotNoReplace(tempPath, path); err != nil {
		return fmt.Errorf("publish snapshot install journal: %w", err)
	}
	renamed = true
	if err = ops.syncDir(parent); err != nil {
		return fmt.Errorf("sync snapshot install journal: %w", err)
	}
	return nil
}

// updateSnapshotInstallJournal atomically replaces an already published private
// journal. The initial publication above stays NOREPLACE; state transitions can
// safely replace only this target-derived journal path.
func updateSnapshotInstallJournal(journal *snapshotInstallJournal, ops snapshotTargetOps) (result error) {
	if journal == nil {
		return errors.New("snapshot install journal required")
	}
	if err := validateSnapshotInstallJournalShape(*journal, journal.Target); err != nil {
		return err
	}
	path := snapshotInstallJournalPath(journal.Target)
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect snapshot install journal before update: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("snapshot install journal %q is not a regular file", path)
	}
	body, err := json.Marshal(journal)
	if err != nil {
		return err
	}
	if len(body) == 0 || len(body) > snapshotInstallJournalLimit {
		return errors.New("snapshot install journal exceeds limit")
	}
	parent := filepath.Dir(path)
	temp, err := os.CreateTemp(parent, filepath.Base(path)+".update-*")
	if err != nil {
		return fmt.Errorf("create snapshot install journal update: %w", err)
	}
	tempPath := temp.Name()
	renamed := false
	defer func() {
		if temp != nil {
			result = errors.Join(result, temp.Close())
		}
		if !renamed {
			removeErr := os.Remove(tempPath)
			if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				result = errors.Join(result, fmt.Errorf("remove snapshot install journal update: %w", removeErr))
			}
		}
	}()
	written, err := temp.Write(body)
	if err != nil || written != len(body) {
		if err == nil {
			err = io.ErrShortWrite
		}
		return fmt.Errorf("write snapshot install journal update: %w", err)
	}
	if err = temp.Sync(); err != nil {
		return fmt.Errorf("sync snapshot install journal update: %w", err)
	}
	if err = temp.Close(); err != nil {
		return fmt.Errorf("close snapshot install journal update: %w", err)
	}
	temp = nil
	if err = os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("publish snapshot install journal update: %w", err)
	}
	renamed = true
	if err = ops.syncDir(parent); err != nil {
		return fmt.Errorf("sync snapshot install journal update: %w", err)
	}
	return nil
}

func validateSnapshotInstallJournalShape(journal snapshotInstallJournal, target string) error {
	if journal.Version != snapshotInstallJournalVersion {
		return fmt.Errorf("unsupported snapshot install journal version %d", journal.Version)
	}
	if journal.Domain == "" || len(journal.Domain) > 128 ||
		journal.SourceBytes <= 0 || journal.SourceBytes > clustermeta.MaxSnapshotBytes {
		return errors.New("invalid snapshot install journal header")
	}
	digest, err := hex.DecodeString(journal.SourceSHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.New("invalid snapshot install journal source digest")
	}
	if err = validateSnapshotTargetIdentities(journal.Domain, journal.SourceStorageIdentity, journal.StorageIdentity); err != nil {
		return err
	}
	if err = validateSnapshotCandidateMetadata(snapshotCandidateMetadata{Bytes: journal.CandidateBytes, SHA256: journal.CandidateSHA256}); err != nil {
		return fmt.Errorf("invalid snapshot install journal candidate metadata: %w", err)
	}
	if !filepath.IsAbs(journal.Target) || filepath.Clean(journal.Target) != filepath.Clean(target) ||
		filepath.Clean(journal.Target) == filepath.Dir(filepath.Clean(journal.Target)) {
		return errors.New("snapshot install journal target path is invalid")
	}
	if err = validateSnapshotSiblingShape(journal.Target, journal.Candidate, "candidate"); err != nil {
		return err
	}
	if journal.HadTarget {
		if err = validateSnapshotSiblingShape(journal.Target, journal.Backup, "backup"); err != nil {
			return err
		}
		if journal.Backup == journal.Candidate {
			return errors.New("snapshot install journal backup and candidate paths collide")
		}
	} else if journal.Backup != "" {
		return errors.New("absent snapshot target journal must not carry a backup")
	}
	switch journal.phase() {
	case snapshotInstallPhasePrepared:
		if journal.Failed != "" || journal.RollbackTarget {
			return errors.New("prepared snapshot install journal must not carry rollback evidence")
		}
	case snapshotInstallPhaseRollback, snapshotInstallPhaseRolledBack:
		if journal.Failed == "" {
			return errors.New("rollback snapshot install journal requires a failed sibling")
		}
		if err = validateSnapshotSiblingShape(journal.Target, journal.Failed, "failed"); err != nil {
			return err
		}
		if journal.Failed == journal.Candidate || journal.Failed == journal.Backup {
			return errors.New("snapshot install journal rollback paths collide")
		}
	default:
		return fmt.Errorf("snapshot install journal has unknown phase %q", journal.Phase)
	}
	engine, err := meta.NormalizeEngine(journal.Engine)
	if err != nil || engine == meta.EngineAuto {
		return errors.New("snapshot install journal has an invalid engine")
	}
	kind, err := snapshotKindForEngine(engine)
	if err != nil || kind != journal.TargetKind {
		return errors.New("snapshot install journal kind does not match engine")
	}
	return nil
}

func validateSnapshotSiblingShape(target, sibling, label string) error {
	if !filepath.IsAbs(sibling) || filepath.Clean(sibling) != sibling || filepath.Dir(sibling) != filepath.Dir(target) {
		return fmt.Errorf("snapshot install journal %s path is not a clean target sibling", label)
	}
	prefix := "." + filepath.Base(target) + ".compactfs-" + label + "-"
	base := filepath.Base(sibling)
	if !strings.HasPrefix(base, prefix) || len(base) != len(prefix)+24 {
		return fmt.Errorf("snapshot install journal %s path has an invalid retained-name shape", label)
	}
	for _, c := range base[len(prefix):] {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("snapshot install journal %s path has a non-lowercase-hex suffix", label)
		}
	}
	return nil
}

func validateSnapshotInstallJournal(plan snapshotTargetPlan, journal *snapshotInstallJournal) error {
	if journal.Domain != plan.Domain || journal.Applied != plan.Applied || journal.SourceBytes != plan.SourceBytes ||
		!strings.EqualFold(journal.SourceSHA256, plan.SourceSHA256) ||
		journal.SourceStorageIdentity != plan.SourceStorageIdentity || journal.StorageIdentity != plan.StorageIdentity ||
		filepath.Clean(journal.Target) != filepath.Clean(plan.Target) ||
		journal.Engine != plan.Engine || journal.TargetKind != plan.TargetKind {
		return errors.New("pending snapshot install journal belongs to a different cut, source/local identity, engine or target")
	}
	return nil
}
