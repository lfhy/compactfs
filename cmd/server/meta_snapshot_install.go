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
	snapshotInstallJournalVersion = 1
	snapshotInstallJournalLimit   = 64 << 10
)

// snapshotTargetKind is the filesystem shape of a native domain database.
// Placement uses the regular-file form; namespace may use a file or directory.
type snapshotTargetKind string

const (
	snapshotTargetFile      snapshotTargetKind = "file"
	snapshotTargetDirectory snapshotTargetKind = "directory"
)

// snapshotInstallJournal survives the interval between publishing a validated
// candidate and moving the old target aside. The filesystem state plus HadTarget
// is sufficient to resume either rename; no unverified candidate is inferred.
type snapshotInstallJournal struct {
	Version       int                `json:"version"`
	Domain        string             `json:"domain"`
	Applied       uint64             `json:"applied"`
	PayloadBytes  int64              `json:"payload_bytes"`
	PayloadSHA256 string             `json:"payload_sha256"`
	Target        string             `json:"target"`
	Candidate     string             `json:"candidate"`
	Backup        string             `json:"backup,omitempty"`
	Engine        string             `json:"engine"`
	TargetKind    snapshotTargetKind `json:"target_kind"`
	HadTarget     bool               `json:"had_target"`
}

type snapshotTargetInstallResult struct {
	Target  string
	Backup  string
	Applied uint64
	Bytes   int64
	SHA256  string
}

type snapshotCandidatePublication struct {
	Published bool
	Durable   bool
}

type snapshotTargetOps struct {
	SyncDir func(string) error
}

func (o snapshotTargetOps) syncDir(path string) error {
	if o.SyncDir != nil {
		return o.SyncDir(path)
	}
	return utils.SyncDir(path)
}

// snapshotTargetPlan deliberately contains no authority or placement types. A
// placement owner can supply the same two-rename transaction with a different
// validated candidate installer.
type snapshotTargetPlan struct {
	Domain           string
	Applied          uint64
	PayloadBytes     int64
	PayloadSHA256    string
	Target           string
	Engine           string
	TargetKind       snapshotTargetKind
	InstallCandidate func(context.Context, string) (snapshotCandidatePublication, error)
	VerifyCandidate  func(context.Context, string) error
	Ops              snapshotTargetOps
}

// installNamespaceSnapshotTarget validates one complete Authority namespace
// image and replaces the final native path through a fresh sibling candidate.
// It is intentionally not connected to MetaServer.Run yet: placement's
// participant and install API must land before the production owner can switch
// the startup order without opening a partially restored state machine.
func installNamespaceSnapshotTarget(ctx context.Context, image clustermeta.SnapshotDomain, options meta.Options) (snapshotTargetInstallResult, error) {
	return installNamespaceSnapshotTargetWithOps(ctx, image, options, snapshotTargetOps{})
}

func installNamespaceSnapshotTargetWithOps(ctx context.Context, image clustermeta.SnapshotDomain, options meta.Options, ops snapshotTargetOps) (snapshotTargetInstallResult, error) {
	if err := ctx.Err(); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != "namespace" {
		return snapshotTargetInstallResult{}, fmt.Errorf("namespace snapshot domain/version mismatch: version=%d domain=%q", image.Version, image.Domain)
	}
	if len(image.Payload) == 0 || int64(len(image.Payload)) > clustermeta.MaxSnapshotBytes {
		return snapshotTargetInstallResult{}, fmt.Errorf("namespace snapshot payload size %d is invalid", len(image.Payload))
	}
	target, err := filepath.Abs(options.Path)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	target = filepath.Clean(target)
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
		Domain:        image.Domain,
		Applied:       image.Applied,
		PayloadBytes:  int64(len(image.Payload)),
		PayloadSHA256: digestText,
		Target:        target,
		Engine:        engine,
		TargetKind:    kind,
		InstallCandidate: func(ctx context.Context, candidate string) (snapshotCandidatePublication, error) {
			candidateOptions := options
			candidateOptions.Path = candidate
			candidateOptions.Engine = engine
			info, installErr := meta.InstallFreshNamespace(ctx, bytes.NewReader(image.Payload), candidateOptions, expected, meta.NamespaceLimits{})
			return snapshotCandidatePublication{Published: info.Published, Durable: info.Durable}, installErr
		},
		VerifyCandidate: func(ctx context.Context, candidate string) error {
			return verifyNamespaceSnapshotTarget(ctx, candidate, engine, image)
		},
		Ops: ops,
	}
	return replaceSnapshotTarget(ctx, plan)
}

// verifyNamespaceSnapshotTarget proves that an installed target is both the
// exact Authority cut and the same complete logical namespace tree as the
// payload. The current engine is opened read-only from the owner's perspective,
// snapshotted to a canonical bbolt interchange, checked independently, and
// closed before the caller may rename the path. Physical bbolt page layout is
// deliberately not trusted: InstallFreshNamespace may rebuild a native or
// Pebble database into a different but equivalent canonical bbolt file.
func verifyNamespaceSnapshotTarget(ctx context.Context, path, engine string, image clustermeta.SnapshotDomain) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if image.Version != clustermeta.SnapshotDomainVersion || image.Domain != "namespace" || len(image.Payload) == 0 {
		return errors.New("verify namespace snapshot target received an invalid cut")
	}
	target, err := meta.Open(meta.Options{Path: path, Engine: engine, SyncPolicy: meta.SyncNever})
	if err != nil {
		return err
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
		return readErr
	} else if applied != image.Applied {
		return fmt.Errorf("namespace target applied %d does not match snapshot cut %d", applied, image.Applied)
	}
	snapshotter, ok := target.(meta.Snapshotter)
	if !ok {
		return errors.New("namespace target cannot produce a canonical snapshot")
	}
	file, err := os.CreateTemp("", ".compactfs-namespace-target-verify-*")
	if err != nil {
		return err
	}
	pathCurrent := file.Name()
	defer os.Remove(pathCurrent)
	writer := &snapshotByteLimitWriter{writer: file, limit: clustermeta.MaxSnapshotBytes}
	snapshotErr := snapshotter.Snapshot(ctx, writer)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err = errors.Join(snapshotErr, syncErr, closeErr, closeTarget()); err != nil {
		return err
	}
	size, digest, err := hashSnapshotFile(ctx, pathCurrent)
	if err != nil {
		return err
	}
	current, err := os.Open(pathCurrent)
	if err != nil {
		return err
	}
	_, checkErr := meta.CheckNamespaceSnapshot(ctx, current, meta.NamespaceExpectation{
		Domain: image.Domain, AppliedSequence: image.Applied, Bytes: size, SHA256: digest,
	}, meta.NamespaceLimits{})
	closeErr = current.Close()
	if err = errors.Join(checkErr, closeErr); err != nil {
		return fmt.Errorf("validate current namespace canonical image: %w", err)
	}
	got, err := namespaceCanonicalFingerprint(ctx, pathCurrent)
	if err != nil {
		return err
	}
	expected, err := namespacePayloadFingerprint(ctx, image.Payload)
	if err != nil {
		return err
	}
	if got != expected {
		return fmt.Errorf("namespace target records=%d bytes=%d sha256=%x, payload records=%d bytes=%d sha256=%x",
			got.records, got.dataBytes, got.sha256, expected.records, expected.dataBytes, expected.sha256)
	}
	return nil
}

type namespaceCanonicalState struct {
	buckets   int
	records   int
	dataBytes int64
	sha256    [sha256.Size]byte
}

func namespacePayloadFingerprint(ctx context.Context, payload []byte) (namespaceCanonicalState, error) {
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
	return namespaceCanonicalFingerprint(ctx, path)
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
	target, err := filepath.Abs(plan.Target)
	if err != nil {
		return snapshotTargetInstallResult{}, err
	}
	plan.Target = filepath.Clean(target)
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
		return advanceSnapshotTargetReplacement(ctx, journal, plan.Ops, plan.VerifyCandidate)
	}

	hadTarget, err := validateSnapshotTargetEntry(plan.Target, plan.TargetKind)
	if err != nil {
		return snapshotTargetInstallResult{}, err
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
	if err = plan.VerifyCandidate(ctx, candidate); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("verify installed snapshot candidate: %w", err)
	}
	journal = &snapshotInstallJournal{
		Version:       snapshotInstallJournalVersion,
		Domain:        plan.Domain,
		Applied:       plan.Applied,
		PayloadBytes:  plan.PayloadBytes,
		PayloadSHA256: plan.PayloadSHA256,
		Target:        plan.Target,
		Candidate:     candidate,
		Backup:        backup,
		Engine:        plan.Engine,
		TargetKind:    plan.TargetKind,
		HadTarget:     hadTarget,
	}
	if err = writeSnapshotInstallJournal(journal, plan.Ops); err != nil {
		return snapshotTargetInstallResult{}, err
	}
	return advanceSnapshotTargetReplacement(ctx, journal, plan.Ops, plan.VerifyCandidate)
}

func advanceSnapshotTargetReplacement(ctx context.Context, journal *snapshotInstallJournal, ops snapshotTargetOps, verify func(context.Context, string) error) (snapshotTargetInstallResult, error) {
	if err := ctx.Err(); err != nil {
		return snapshotTargetInstallResult{}, err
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

	if journal.HadTarget {
		if candidateExists {
			if err = verify(ctx, journal.Candidate); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("verify snapshot candidate before replacement: %w", err)
			}
		}
		// First interruption point: target is still present and the validated
		// candidate has not yet replaced it.
		if targetExists && !backupExists && candidateExists {
			if err = renameSnapshotNoReplace(journal.Target, journal.Backup); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("move snapshot target to backup: %w", err)
			}
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("sync backup rename: %w", err)
			}
			targetExists, backupExists = false, true
		}
		// Second interruption point: the old target is durable under its unique
		// backup and the validated candidate is ready to become the final path.
		if !targetExists && backupExists && candidateExists {
			// Reassert the first rename's parent durability before publishing the
			// candidate. This also recovers a prior process that failed the sync.
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("sync backup boundary: %w", err)
			}
			if err = renameSnapshotNoReplace(journal.Candidate, journal.Target); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("publish snapshot candidate: %w", err)
			}
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("sync candidate publication: %w", err)
			}
			candidateExists, targetExists = false, true
		}
		if !targetExists || !backupExists || candidateExists {
			return snapshotTargetInstallResult{}, errors.New("snapshot install journal and filesystem state disagree")
		}
	} else {
		if candidateExists {
			if err = verify(ctx, journal.Candidate); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("verify absent-target candidate before replacement: %w", err)
			}
		}
		if !targetExists && !backupExists && candidateExists {
			if err = renameSnapshotNoReplace(journal.Candidate, journal.Target); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("publish absent snapshot target: %w", err)
			}
			if err = ops.syncDir(parent); err != nil {
				return snapshotTargetInstallResult{}, fmt.Errorf("sync absent target publication: %w", err)
			}
			candidateExists, targetExists = false, true
		}
		if !targetExists || backupExists || candidateExists {
			return snapshotTargetInstallResult{}, errors.New("snapshot install journal and absent-target state disagree")
		}
	}
	if err = verify(ctx, journal.Target); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("verify final snapshot target: %w", err)
	}

	if err = ops.syncDir(parent); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("sync installed snapshot target: %w", err)
	}
	journalPath := snapshotInstallJournalPath(journal.Target)
	if err = os.Remove(journalPath); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("remove completed snapshot install journal: %w", err)
	}
	if err = ops.syncDir(parent); err != nil {
		return snapshotTargetInstallResult{}, fmt.Errorf("sync snapshot install journal removal: %w", err)
	}
	return snapshotTargetInstallResult{
		Target: journal.Target, Backup: journal.Backup, Applied: journal.Applied,
		Bytes: journal.PayloadBytes, SHA256: journal.PayloadSHA256,
	}, nil
}

func validateSnapshotTargetPlan(plan snapshotTargetPlan) error {
	if plan.Domain == "" || len(plan.Domain) > 128 || plan.PayloadBytes <= 0 || plan.PayloadBytes > clustermeta.MaxSnapshotBytes {
		return errors.New("snapshot target plan requires a bounded domain and payload")
	}
	digest, err := hex.DecodeString(plan.PayloadSHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.New("snapshot target plan requires a SHA256 payload digest")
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

func writeSnapshotInstallJournal(journal *snapshotInstallJournal, ops snapshotTargetOps) error {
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
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create snapshot install journal: %w", err)
	}
	_, writeErr := file.Write(body)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err = errors.Join(writeErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("write snapshot install journal: %w", err)
	}
	if err = ops.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync snapshot install journal: %w", err)
	}
	return nil
}

func validateSnapshotInstallJournalShape(journal snapshotInstallJournal, target string) error {
	if journal.Version != snapshotInstallJournalVersion || journal.Domain == "" || len(journal.Domain) > 128 ||
		journal.PayloadBytes <= 0 || journal.PayloadBytes > clustermeta.MaxSnapshotBytes {
		return errors.New("invalid snapshot install journal header")
	}
	digest, err := hex.DecodeString(journal.PayloadSHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.New("invalid snapshot install journal payload digest")
	}
	if !filepath.IsAbs(journal.Target) || filepath.Clean(journal.Target) != filepath.Clean(target) ||
		!filepath.IsAbs(journal.Candidate) || filepath.Dir(journal.Candidate) != filepath.Dir(journal.Target) {
		return errors.New("snapshot install journal target paths are invalid")
	}
	if journal.Candidate == journal.Target || journal.Candidate == filepath.Dir(journal.Target) {
		return errors.New("snapshot install journal candidate path is invalid")
	}
	if journal.HadTarget {
		if !filepath.IsAbs(journal.Backup) || filepath.Dir(journal.Backup) != filepath.Dir(journal.Target) ||
			journal.Backup == journal.Target || journal.Backup == journal.Candidate {
			return errors.New("snapshot install journal backup path is invalid")
		}
	} else if journal.Backup != "" {
		return errors.New("absent snapshot target journal must not carry a backup")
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

func validateSnapshotInstallJournal(plan snapshotTargetPlan, journal *snapshotInstallJournal) error {
	if journal.Domain != plan.Domain || journal.Applied != plan.Applied || journal.PayloadBytes != plan.PayloadBytes ||
		!strings.EqualFold(journal.PayloadSHA256, plan.PayloadSHA256) || filepath.Clean(journal.Target) != filepath.Clean(plan.Target) ||
		journal.Engine != plan.Engine || journal.TargetKind != plan.TargetKind {
		return errors.New("pending snapshot install journal belongs to a different cut, engine or target")
	}
	return nil
}
