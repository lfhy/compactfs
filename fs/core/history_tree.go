package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

// HistoryRestoreOptions selects independently saved images, not a namespace
// snapshot. For each saved path, the greatest Time <= At wins (then greatest
// ID). Newer-only paths and paths without retained images are left untouched.
// Stop all exports and handles before calling RestoreHistory, even for DryRun.
type HistoryRestoreOptions struct {
	Path      string
	At        time.Time
	To        string // defaults to Path
	Recursive bool
	Replace   bool
	Parents   bool // allow creating ancestors outside the selected tree
	DryRun    bool
	PlanBytes int64  // estimated summary budget; zero selects 64 MiB
	TempDir   string // selected images are spooled here before any replacement
}

type HistoryRestoreItem struct {
	Version uint64    `json:"version"`
	Time    time.Time `json:"time"`
	Path    string    `json:"path"`
	To      string    `json:"to"`
	Kind    meta.Kind `json:"kind"`
	Size    int64     `json:"size"`
	Inode   uint64    `json:"inode,omitempty"` // filled only after successful apply
}

type HistoryRestoreResult struct {
	Path      string               `json:"path"`
	To        string               `json:"to"`
	At        time.Time            `json:"at"`
	DryRun    bool                 `json:"dry_run"`
	Completed int                  `json:"completed"`
	Items     []HistoryRestoreItem `json:"items"`
}

type historyImageLocation struct {
	offset int64
	length int
}

func cleanHistoryPath(p string) bool {
	return strings.HasPrefix(p, "/") && p == path.Clean(p)
}

// RestoreHistory restores a file or recursively restores saved descendants at
// a cutoff. Each file is atomically published; the tree is NOT one transaction.
// It never deletes unselected paths. Completed/Items report progress on error.
// Existing directories are updated in place to preserve their children.
// Selection and namespace/quota checks finish before the first mutation. Full
// selected images are spooled to a private temporary file so retention triggered
// by protecting replaced targets cannot prune a later source out of the plan.
func (f *FileSystem) RestoreHistory(ctx context.Context, o HistoryRestoreOptions) (result HistoryRestoreResult, err error) {
	if f.history == nil {
		return result, ErrHistoryDisabled
	}
	if !cleanHistoryPath(o.Path) || o.At.IsZero() {
		return result, errors.New("history restore requires a clean absolute Path and nonzero At")
	}
	if o.To == "" {
		o.To = o.Path
	}
	if !cleanHistoryPath(o.To) {
		return result, errors.New("history destination must be a clean absolute path")
	}
	if o.PlanBytes == 0 {
		o.PlanBytes = 64 << 20
	}
	if o.PlanBytes < 1024 || o.PlanBytes > 1<<30 {
		return result, errors.New("history plan budget must be 1 KiB..1 GiB")
	}
	result = HistoryRestoreResult{Path: o.Path, To: o.To, At: o.At.UTC(), DryRun: o.DryRun}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return result, err
	}
	result.Items, err = f.selectHistoryTime(ctx, o)
	if err != nil {
		return result, err
	}
	if len(result.Items) == 0 {
		return result, fmt.Errorf("no retained history for %s at or before %s: %w", o.Path, o.At.Format(time.RFC3339Nano), meta.ErrNotFound)
	}
	if err := f.preflightHistoryTree(ctx, result.Items, o); err != nil {
		return result, err
	}
	if o.DryRun {
		return result, nil
	}
	spool, err := os.CreateTemp(o.TempDir, "compactfs-history-restore-*") // 0600
	if err != nil {
		return result, err
	}
	defer func() {
		err = errors.Join(err, spool.Close(), os.Remove(spool.Name()))
	}()
	locations := make([]historyImageLocation, len(result.Items))
	var offset int64
	for i, item := range result.Items {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		v, err := f.namespace.Store().HistoryVersion(ctx, item.Version)
		if err != nil {
			return result, err
		}
		if err := f.checkHistoryObjects(ctx, v); err != nil {
			return result, fmt.Errorf("preflight %s: %w", item.Path, err)
		}
		data, err := v.MarshalBinary()
		if err != nil {
			return result, err
		}
		if _, err := spool.Write(data); err != nil {
			return result, err
		}
		locations[i] = historyImageLocation{offset, len(data)}
		offset += int64(len(data))
	}
	var buffer []byte // at most one complete version, <= MaxHistoryRecordBytes
	for i := range result.Items {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		item, location := &result.Items[i], locations[i]
		if cap(buffer) < location.length {
			buffer = make([]byte, location.length)
		}
		data := buffer[:location.length]
		if _, err := spool.ReadAt(data, location.offset); err != nil {
			return result, err
		}
		var v meta.HistoryVersion
		if err := v.UnmarshalBinary(data); err != nil {
			return result, err
		}
		parent, name, err := f.historyTreeParent(ctx, item.To, o)
		if err != nil {
			return result, err
		}
		restored, err := f.restoreHistoryImageLocked(ctx, v, parent, name, o.Replace)
		if err != nil {
			return result, fmt.Errorf("restore %s after %d completed paths: %w", item.To, result.Completed, err)
		}
		item.Inode = restored.Inode
		result.Completed++
	}
	return result, nil
}

func (f *FileSystem) selectHistoryTime(ctx context.Context, o HistoryRestoreOptions) ([]HistoryRestoreItem, error) {
	selected := make(map[string]HistoryRestoreItem)
	var budget int64
	query := meta.HistoryQuery{Path: o.Path, Recursive: o.Recursive, Limit: 256}
	for {
		page, err := f.namespace.Store().ListHistory(ctx, query)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		for _, v := range page {
			query.After = v.ID
			if v.Time.After(o.At) {
				continue
			}
			old, ok := selected[v.Path]
			if ok && (old.Time.After(v.Time) || old.Time.Equal(v.Time) && old.Version > v.ID) {
				continue
			}
			to := path.Join(o.To, strings.TrimPrefix(strings.TrimPrefix(v.Path, o.Path), "/"))
			if !ok {
				// Charge summary, map/slice/location overhead and both paths. No
				// manifests are retained in this map, and budget is operation-local.
				budget += 384 + int64(len(v.Path)+len(to))
				if budget > o.PlanBytes {
					return nil, errors.New("history restore plan exceeds PlanBytes; raise --plan-bytes or select a smaller directory")
				}
			}
			selected[v.Path] = HistoryRestoreItem{Version: v.ID, Time: v.Time, Path: v.Path, To: to, Kind: v.Entry.Kind, Size: v.Entry.Size}
		}
	}
	items := make([]HistoryRestoreItem, 0, len(selected))
	for _, item := range selected {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].To < items[j].To })
	return items, nil
}

func (f *FileSystem) historyTreeLookup(p string) (meta.Entry, error) {
	e, err := f.namespace.Get(1)
	for _, name := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
		if err != nil || name == "" {
			continue
		}
		e, err = f.namespace.LookupAttr(e.Inode, name)
	}
	return e, err
}

func (f *FileSystem) preflightHistoryTree(ctx context.Context, items []HistoryRestoreItem, o HistoryRestoreOptions) error {
	planned := make(map[string]meta.Kind, len(items))
	for _, item := range items {
		planned[item.To] = item.Kind
	}
	used := f.quota.UsageBytes()
	remaining := make(map[uint64]uint32)
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if item.To == "/" {
			return errors.New("cannot restore an image as the filesystem root")
		}
		for p := path.Dir(item.To); p != "/"; p = path.Dir(p) {
			if kind, ok := planned[p]; ok {
				if kind != meta.KindDirectory {
					return fmt.Errorf("history selects a file as parent directory: %s", p)
				}
				continue
			}
			e, err := f.historyTreeLookup(p)
			if errors.Is(err, meta.ErrNotFound) && (o.Parents || withinHistoryTree(p, o.To)) {
				continue
			}
			if err != nil {
				return fmt.Errorf("parent %s: %w", p, err)
			}
			if e.Kind != meta.KindDirectory {
				return fmt.Errorf("parent %s: %w", p, meta.ErrNotDirectory)
			}
		}
		target, err := f.historyTreeLookup(item.To)
		if err != nil && !errors.Is(err, meta.ErrNotFound) {
			return err
		}
		if err == nil {
			if target.Kind != item.Kind {
				return fmt.Errorf("destination kind differs: %s", item.To)
			}
			if !o.Replace {
				return fmt.Errorf("%s exists; use --replace: %w", item.To, meta.ErrExists)
			}
			if target.Kind == meta.KindFile {
				links, seen := remaining[target.Inode]
				if !seen {
					links = target.Nlink
				}
				if links > 0 {
					links--
				}
				remaining[target.Inode] = links
				if links == 0 {
					used -= target.Size
				}
			}
		}
		if item.Kind == meta.KindFile {
			if item.Size > math.MaxInt64-used {
				return quota.ErrExceeded
			}
			used += item.Size
			if limit := f.quota.LimitBytes(); limit > 0 && used > limit {
				return quota.ErrExceeded
			}
		}
	}
	return nil
}

func withinHistoryTree(p, root string) bool {
	return root == "/" || p == root || strings.HasPrefix(p, root+"/")
}

func (f *FileSystem) historyTreeParent(ctx context.Context, destination string, o HistoryRestoreOptions) (uint64, string, error) {
	parent := uint64(1)
	current := "/"
	for _, name := range strings.Split(strings.TrimPrefix(path.Dir(destination), "/"), "/") {
		if name == "" {
			continue
		}
		current = path.Join(current, name)
		e, err := f.namespace.LookupAttr(parent, name)
		if errors.Is(err, meta.ErrNotFound) && (o.Parents || withinHistoryTree(current, o.To)) {
			e, err = f.namespace.Create(ctx, parent, name, meta.KindDirectory, 0755, 0, 0)
		}
		if err != nil {
			return 0, "", err
		}
		if e.Kind != meta.KindDirectory {
			return 0, "", meta.ErrNotDirectory
		}
		parent = e.Inode
	}
	return parent, path.Base(destination), nil
}

// CheckpointTree visits the current subtree in bounded directory pages. The
// caller must quiesce all exports; each image is durable before visit is called.
// There is no single tree version ID or atomic tree checkpoint.
func (f *FileSystem) CheckpointTree(ctx context.Context, inode uint64, label string, visit func(meta.HistoryVersion) error) error {
	if f.history == nil {
		return ErrHistoryDisabled
	}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return err
	}
	var walk func(uint64, uint64, string) error
	walk = func(id, parent uint64, name string) error {
		entry, _, err := f.namespace.GetChunk(id, -1)
		if err != nil {
			return err
		}
		if id != 1 {
			v, err := f.historyImageAt(ctx, parent, name, "checkpoint")
			v.Label = label
			var saved []meta.HistoryVersion
			if err == nil {
				saved, err = f.namespace.Store().RecordHistory(ctx, []meta.HistoryVersion{v}, f.history.retention)
			}
			if err != nil {
				return err
			}
			v = saved[0]
			if visit != nil {
				if err := visit(v); err != nil {
					return err
				}
			}
		}
		if entry.Kind != meta.KindDirectory {
			return nil
		}
		for cursor := ""; ; {
			page, err := f.namespace.ReadDirPage(ctx, id, cursor, f.directoryPageSize)
			if err != nil {
				return err
			}
			for _, child := range page {
				if err := walk(child.Inode, child.Parent, child.Name); err != nil {
					return err
				}
			}
			if len(page) == 0 {
				return nil
			}
			cursor = page[len(page)-1].Name
		}
	}
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return err
	}
	return walk(inode, entry.Parent, entry.Name)
}
