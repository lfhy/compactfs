package meta

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

const DefaultBackupPrefix = "metadata/backups"

// Snapshotter writes a consistent metadata image. Remote recovery images must
// contain backend references only; local-only raw references are rejected.
type Snapshotter interface {
	Snapshot(context.Context, io.Writer) error
}

type BackupInfo struct {
	Key      string    `json:"key"`
	VolumeID string    `json:"volume_id"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
	SHA256   string    `json:"sha256"`
}

// BackupStore stores independent binary bbolt snapshots. Each object name
// includes a volume ID and SHA-256; failed uploads never replace a good image.
// A backend prefix belongs to one active writer per volume.
type BackupStore struct {
	Backend   backend.Backend
	VolumeID  string // required to create/prune; empty lists every volume
	Prefix    string
	Retention int // zero selects seven completed snapshots
	TempDir   string
}

func validVolumeID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, c := range value {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

func (b BackupStore) prefix() (string, error) {
	if b.Backend == nil {
		return "", errors.New("metadata backup backend is required")
	}
	prefix := b.Prefix
	if prefix == "" {
		prefix = DefaultBackupPrefix
	}
	if prefix == "." || prefix == ".." || path.Clean(prefix) != prefix || strings.HasPrefix(prefix, "/") || strings.HasPrefix(prefix, "../") || strings.ContainsAny(prefix, "\\\x00") {
		return "", errors.New("metadata backup prefix must be a relative clean path")
	}
	if b.VolumeID != "" {
		if !validVolumeID(b.VolumeID) {
			return "", errors.New("invalid metadata backup volume ID")
		}
		prefix += "/" + b.VolumeID
	}
	return prefix + "/", nil
}

// Create generates a local consistent image before uploading, so slow backend
// transfers do not hold an old bbolt read transaction or prevent page reuse.
func (b BackupStore) Create(ctx context.Context, source Snapshotter) (BackupInfo, error) {
	prefix, err := b.prefix()
	if err != nil {
		return BackupInfo{}, err
	}
	if b.VolumeID == "" || source == nil || b.Retention < 0 {
		return BackupInfo{}, errors.New("backup needs a volume ID, snapshot source and non-negative retention")
	}
	file, err := os.CreateTemp(b.TempDir, ".compactfs-backup-*.db")
	if err != nil {
		return BackupInfo{}, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := source.Snapshot(ctx, file); err != nil {
		return BackupInfo{}, fmt.Errorf("snapshot metadata: %w", err)
	}
	if err := file.Sync(); err != nil {
		return BackupInfo{}, err
	}
	if err := file.Close(); err != nil {
		return BackupInfo{}, err
	}
	inspection, err := InspectBoltFile(ctx, file.Name())
	if err != nil {
		return BackupInfo{}, fmt.Errorf("validate metadata snapshot: %w", err)
	}
	if inspection.VolumeID != b.VolumeID || inspection.StagedChunks != 0 {
		return BackupInfo{}, errors.New("backup image has a different volume ID or still depends on local raw cache")
	}
	upload, err := os.Open(file.Name())
	if err != nil {
		return BackupInfo{}, err
	}
	defer upload.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, contextReader{ctx, upload})
	if err != nil {
		return BackupInfo{}, err
	}
	if _, err := upload.Seek(0, io.SeekStart); err != nil {
		return BackupInfo{}, err
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return BackupInfo{}, err
	}
	now := time.Now().UTC()
	digest := hex.EncodeToString(hash.Sum(nil))
	key := prefix + now.Format("20060102T150405.000000000Z") + "-" + hex.EncodeToString(nonce[:]) + "-" + digest + ".db"
	if err := b.Backend.Put(ctx, key, upload, size); err != nil {
		return BackupInfo{}, fmt.Errorf("upload metadata snapshot: %w", err)
	}
	result := BackupInfo{Key: key, VolumeID: b.VolumeID, Size: size, Modified: now, SHA256: digest}
	return result, b.Prune(ctx)
}

func (b BackupStore) List(ctx context.Context) ([]BackupInfo, error) {
	prefix, err := b.prefix()
	if err != nil {
		return nil, err
	}
	objects, err := b.Backend.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	result := make([]BackupInfo, 0, len(objects))
	for _, obj := range objects {
		parts := strings.Split(obj.Key, "/")
		if len(parts) < 2 {
			continue
		}
		id, base := parts[len(parts)-2], parts[len(parts)-1]
		name := strings.Split(strings.TrimSuffix(base, ".db"), "-")
		if !validVolumeID(id) || len(name) != 3 || !strings.HasSuffix(base, ".db") || len(name[1]) != 16 || len(name[2]) != 64 {
			continue
		}
		if _, err := time.Parse("20060102T150405.000000000Z", name[0]); err != nil {
			continue
		}
		if _, err := hex.DecodeString(name[2]); err != nil {
			continue
		}
		result = append(result, BackupInfo{Key: obj.Key, VolumeID: id, Size: obj.Size, Modified: obj.ModTime, SHA256: name[2]})
	}
	sort.Slice(result, func(i, j int) bool { return path.Base(result[i].Key) > path.Base(result[j].Key) })
	return result, nil
}

func (b BackupStore) Prune(ctx context.Context) error {
	if !validVolumeID(b.VolumeID) {
		return errors.New("pruning requires a volume ID")
	}
	keep := b.Retention
	if keep == 0 {
		keep = 7
	}
	if keep < 1 {
		return errors.New("backup retention must be positive")
	}
	backups, err := b.List(ctx)
	if err != nil {
		return err
	}
	if len(backups) <= keep {
		return nil
	}
	for _, backup := range backups[keep:] {
		if err := b.Backend.Delete(ctx, backup.Key); err != nil && !errors.Is(err, backend.ErrNotFound) {
			return fmt.Errorf("prune metadata backup: %w", err)
		}
	}
	return nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

type BackupStats struct {
	VolumeID    string    `json:"volume_id"`
	Running     bool      `json:"running"`
	Completed   uint64    `json:"completed"`
	Errors      uint64    `json:"errors"`
	LastKey     string    `json:"last_key,omitempty"`
	LastSuccess time.Time `json:"last_success,omitempty"`
	LastError   string    `json:"last_error,omitempty"`
}

type BackupOptions struct {
	Interval time.Duration
	Timeout  time.Duration
	OnResult func(BackupInfo, error)
}

// BackupService runs one backup at a time, initially, periodically, and on
// orderly shutdown. Failures are retried on the next interval and observable.
type BackupService struct {
	store    BackupStore
	source   Snapshotter
	opts     BackupOptions
	cancel   context.CancelFunc
	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	stats    BackupStats
	closeErr error
}

func StartBackup(store BackupStore, source Snapshotter, opts BackupOptions) (*BackupService, error) {
	if _, err := store.prefix(); err != nil {
		return nil, err
	}
	if source == nil || !validVolumeID(store.VolumeID) || store.Retention < 0 {
		return nil, errors.New("invalid metadata backup configuration")
	}
	if opts.Interval == 0 {
		opts.Interval = 5 * time.Minute
	}
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Minute
	}
	if opts.Interval < 0 || opts.Timeout < 0 {
		return nil, errors.New("backup interval and timeout must be positive")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &BackupService{store: store, source: source, opts: opts, cancel: cancel, done: make(chan struct{}), stats: BackupStats{VolumeID: store.VolumeID}}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(opts.Interval)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			_ = s.run(ctx)
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return
			}
		}
	}()
	return s, nil
}

func (s *BackupService) run(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, s.opts.Timeout)
	defer cancel()
	s.mu.Lock()
	s.stats.Running = true
	s.mu.Unlock()
	info, err := s.store.Create(ctx, s.source)
	s.mu.Lock()
	s.stats.Running = false
	if err != nil {
		s.stats.Errors++
		s.stats.LastError = err.Error()
	} else {
		s.stats.Completed++
		s.stats.LastKey = info.Key
		s.stats.LastSuccess = time.Now().UTC()
		s.stats.LastError = ""
	}
	s.mu.Unlock()
	if s.opts.OnResult != nil {
		s.opts.OnResult(info, err)
	}
	return err
}

func (s *BackupService) Stats() BackupStats { s.mu.Lock(); defer s.mu.Unlock(); return s.stats }

// Stop ends periodic work without taking the final shutdown snapshot yet.
func (s *BackupService) Stop() { s.cancel(); <-s.done }
func (s *BackupService) Close() error {
	s.once.Do(func() { s.Stop(); s.closeErr = s.run(context.Background()) })
	return s.closeErr
}
