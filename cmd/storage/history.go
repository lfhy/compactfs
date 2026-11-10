package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"time"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/utils"
)

func storageHistory(o *Profile) (option.HistoryConfig, error) {
	size, err := cmdconfig.ParseBytes(o.historyBytesText)
	if err != nil {
		return option.HistoryConfig{}, fmt.Errorf("history-max-bytes: %w", err)
	}
	journalBytes, err := cmdconfig.ParseBytes(o.historyJournalBytes)
	if err != nil {
		return option.HistoryConfig{}, fmt.Errorf("history-journal-bytes: %w", err)
	}
	if o.historyMode != "backend" && o.historyMode != "journal" {
		return option.HistoryConfig{}, errors.New("history-mode 必须 backend 或 journal")
	}
	if journalBytes < 1024 || journalBytes > 1<<30 {
		return option.HistoryConfig{}, errors.New("history-journal-bytes 必须 1KiB..1GiB")
	}
	if o.historyJournalCodec != "raw" && o.historyJournalCodec != "minlz" {
		return option.HistoryConfig{}, errors.New("history-journal-codec 必须 minlz 或 raw")
	}
	h := option.HistoryConfig{MaxVersions: o.historyVersions, MaxAge: o.historyAge, MaxBytes: size, Mode: o.historyMode, JournalBytes: journalBytes, JournalCodec: o.historyJournalCodec}
	if _, err := h.Normalize(); err != nil {
		return option.HistoryConfig{}, err
	}
	return h, nil
}

type historyCommand struct {
	action                        string
	storage                       *Profile
	block, json, replace, parents bool
	recursive                     bool
	dryRun                        bool
	path, to, label               string
	atText, planBytes, tempDir    string
	at                            time.Time
	inode, version, after         uint64
	limit                         int
	timeout                       time.Duration
}

func (*historyCommand) Name() string { return "history" }
func (*historyCommand) Help() string {
	return "文件历史：list、show、rollback（restore）、checkpoint、prune、status；默认 ~/.compactfs/config.toml，先卸载"
}

func (c *historyCommand) Init(args ...string) error {
	c.action = "list"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") && !strings.HasPrefix(args[0], "/") {
		c.action, args = args[0], args[1:]
	}
	switch c.action {
	case "list", "versions", "show", "checkpoint", "restore", "rollback", "prune", "status":
	default:
		return errors.New("history 子命令为 list、show、rollback、restore、checkpoint、prune、status")
	}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			c.block = true
		}
	}
	storage, flags, err := Flags("compactfs history "+c.action, c.block)
	if err != nil {
		return err
	}
	if c.action == "rollback" {
		c.action = "restore" // same offline lock, preimage and replacement checks
	}
	if c.action == "versions" {
		c.action = "list"
	}
	c.storage = storage
	flags.BoolVar(&c.block, "block", c.block, "使用 block.storage 配置；先停止 NBD")
	flags.BoolVar(&c.json, "json", false, "输出 JSON")
	flags.StringVar(&c.path, "path", "", "卷内绝对历史路径，例如 /notes.txt 或 /.blk/disk")
	flags.BoolVar(&c.recursive, "recursive", true, "路径为目录时包含所有子目录和子文件；false 只查询自身")
	flags.Uint64Var(&c.inode, "inode", 0, "按原 inode 查询，或 checkpoint 当前 inode")
	flags.Uint64Var(&c.version, "version", 0, "show/rollback/restore 的版本 ID")
	flags.StringVar(&c.atText, "at", "", "按时间恢复各路径最新保留镜像，RFC3339，例如 2026-11-05T12:00:00+08:00")
	flags.BoolVar(&c.dryRun, "dry-run", false, "预览 --at 的版本选择和冲突检查，不恢复路径")
	flags.StringVar(&c.planBytes, "plan-bytes", "64MiB", "时间恢复路径摘要内存估算上限，1KiB..1GiB")
	flags.StringVar(&c.tempDir, "restore-temp-dir", "", "时间恢复镜像临时目录；默认系统临时目录")
	flags.Uint64Var(&c.after, "after", 0, "只返回此 ID 之后的版本（升序）")
	flags.IntVar(&c.limit, "limit", 100, "列表分页上限，1..4096")
	flags.StringVar(&c.to, "to", "", "恢复到卷内绝对路径；默认使用版本原路径")
	flags.StringVar(&c.label, "label", "", "checkpoint 说明")
	flags.BoolVar(&c.replace, "replace", false, "允许替换兼容目标，替换前保存目标版本")
	flags.BoolVar(&c.parents, "parents", false, "恢复时创建缺少的父目录（0755）")
	flags.DurationVar(&c.timeout, "timeout", 10*time.Minute, "本次历史操作超时")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) > 1 {
		return errors.New("history 只接受一个卷内路径，例如 history list /dir -c volume.toml")
	}
	if len(flags.Args()) == 1 {
		if c.path != "" && c.path != flags.Args()[0] {
			return errors.New("位置路径与 --path 冲突")
		}
		c.path = flags.Args()[0]
	}
	if c.limit < 1 || c.limit > 4096 || c.timeout <= 0 {
		return errors.New("limit 必须 1..4096，timeout 必须为正")
	}
	for _, p := range []string{c.path, c.to} {
		if p != "" && (!strings.HasPrefix(p, "/") || p != path.Clean(p)) {
			return errors.New("路径须为卷内 clean 绝对路径，如 /dir/file")
		}
	}
	c.at = time.Time{}
	if c.atText != "" {
		var err error
		c.at, err = time.Parse(time.RFC3339Nano, c.atText)
		if err != nil || c.at.IsZero() {
			return errors.New("--at 需要带时区的 RFC3339 时间，例如 2026-11-05T12:00:00+08:00")
		}
		if c.action != "restore" || c.path == "" || c.version != 0 || c.inode != 0 {
			return errors.New("--at 用于 rollback/restore，须指定路径，不能与 --version/--inode 同用")
		}
	}
	if (c.action == "show" || c.action == "restore") && c.version == 0 && c.at.IsZero() {
		return errors.New("需要 --version ID；按时间回滚使用 路径 --at RFC3339")
	}
	if c.dryRun && c.at.IsZero() {
		return errors.New("--dry-run 需与 --at 同用")
	}
	if size, err := cmdconfig.ParseBytes(c.planBytes); err != nil || size < 1024 || size > 1<<30 {
		return errors.New("--plan-bytes 必须为 1KiB..1GiB")
	}
	if c.action == "checkpoint" && c.path == "" && c.inode == 0 {
		return errors.New("checkpoint 需要 --path 或 --inode")
	}
	// Maintenance never requires the original FPGA/codec worker and never
	// starts an automatic backup scheduler. Recorded refs carry their codecs.
	storage.codecName, storage.workerMode, storage.metadataBackup = "none", "local", false
	storage.requireExistingVolume = true
	return storage.Validate()
}

func (c *historyCommand) Run(...string) error { return c.run(os.Stdout) }

func (c *historyCommand) run(output io.Writer) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	if c.action == "checkpoint" || c.action == "restore" {
		c.storage.historyEnabled = true // explicit operation, does not edit config
		runtime, openErr := Open(c.storage)
		if openErr != nil {
			return openErr
		}
		defer func() { err = errors.Join(err, runtime.Close()) }()
		f := runtime.FileSystem
		if c.action == "checkpoint" {
			inode := c.inode
			if inode == 0 {
				entry, e := historyLookup(f.Namespace(), c.path)
				if e != nil {
					return e
				}
				inode = entry.Inode
			}
			entry, _, e := f.Namespace().GetChunk(inode, -1)
			if e != nil {
				return e
			}
			if c.recursive && entry.Kind == meta.KindDirectory {
				return f.CheckpointTree(ctx, inode, c.label, func(v meta.HistoryVersion) error { return c.printVersion(output, v) })
			}
			v, err := f.CheckpointFile(ctx, inode, c.label)
			if err != nil {
				return err
			}
			return c.printVersion(output, v)
		}
		if !c.at.IsZero() {
			budget, _ := cmdconfig.ParseBytes(c.planBytes) // checked by Init
			result, restoreErr := f.RestoreHistory(ctx, core.HistoryRestoreOptions{
				Path: c.path, At: c.at, To: c.to, Recursive: c.recursive,
				Replace: c.replace, Parents: c.parents, DryRun: c.dryRun,
				PlanBytes: budget, TempDir: c.tempDir,
			})
			return errors.Join(restoreErr, c.printRestoreResult(output, result))
		}
		v, err := f.Namespace().Store().HistoryVersion(ctx, c.version)
		if err != nil {
			return err
		}
		if c.path != "" && v.Path != c.path {
			return fmt.Errorf("版本 %d 属于 %s，与指定路径 %s 不符", v.ID, v.Path, c.path)
		}
		if v.Entry.Kind == meta.KindDirectory && c.recursive {
			return errors.New("目录递归回滚请指定 路径 --at 时间；只恢复目录自身使用 --recursive=false --version ID")
		}
		destination := c.to
		if destination == "" {
			destination = v.Path
		}
		parent, name, err := historyParent(ctx, f.Namespace(), destination, c.parents)
		if err != nil {
			return err
		}
		restored, err := f.RestoreVersion(ctx, c.version, parent, name, c.replace)
		if err != nil {
			return err
		}
		result := struct {
			Version uint64 `json:"version"`
			Path    string `json:"path"`
			Inode   uint64 `json:"inode"`
		}{c.version, destination, restored.Inode}
		if c.json {
			return json.NewEncoder(output).Encode(result)
		}
		_, err = fmt.Fprintf(output, "已恢复版本 %d → %s（新 inode %d）\n", result.Version, result.Path, result.Inode)
		return err
	}
	// Listing, inspection and pruning need only the local metadata DB, no
	// backend connection, compression process, writeback queue or RAM index.
	// Journal mode first recovers/drains local deltas through the shared core.
	if c.storage.historyMode == "journal" {
		c.storage.historyEnabled = true
		runtime, openErr := Open(c.storage)
		if openErr != nil {
			return openErr
		}
		defer func() { err = errors.Join(err, runtime.Close()) }()
		if err := runtime.FileSystem.Sync(ctx); err != nil {
			return err
		}
		return c.runStore(ctx, output, runtime.FileSystem.Namespace().Store())
	}
	unlock, err := utils.LockState(c.storage.metadataPath)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := os.Stat(c.storage.metadataPath); err != nil {
		return err
	}
	opts, err := c.storage.metadataSelection.options(c.storage.metadataPath)
	if err != nil {
		return err
	}
	engine, err := meta.Open(opts)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, engine.Close()) }()
	store := &meta.EngineStore{Engine: engine}
	if _, active, err := store.ActiveHistoryJournal(ctx); err != nil {
		return err
	} else if active {
		return errors.New("存在未提交历史日志，请使用 --history-mode journal 和原 cache 路径恢复")
	}
	if _, found, e := meta.ReadFormat(ctx, engine); e != nil {
		return e
	} else if !found {
		return meta.ErrLegacyVolume
	}
	return c.runStore(ctx, output, store)
}

func (c *historyCommand) runStore(ctx context.Context, output io.Writer, store *meta.EngineStore) error {
	switch c.action {
	case "status":
		stats, err := store.HistoryStats(ctx)
		if err != nil {
			return err
		}
		if c.json {
			return json.NewEncoder(output).Encode(stats)
		}
		_, err = fmt.Fprintf(output, "历史版本：%d\n记录大小：%s（不含 chunk/索引/数据库页）\n最新 ID：%d\n", stats.Versions, formatBytes(stats.MetadataBytes), stats.LastID)
		return err
	case "show":
		v, err := store.HistoryVersion(ctx, c.version)
		if err != nil {
			return err
		}
		if c.path != "" && v.Path != c.path {
			return fmt.Errorf("版本 %d 属于 %s，与指定路径 %s 不符", v.ID, v.Path, c.path)
		}
		if c.json {
			return json.NewEncoder(output).Encode(v)
		}
		return c.printVersion(output, v)
	case "prune":
		r, err := storageHistory(c.storage)
		if err != nil {
			return err
		}
		retention, err := r.Normalize()
		if err != nil {
			return err
		}
		count, err := store.PruneHistory(ctx, retention)
		if err != nil {
			return err
		}
		if c.json {
			return json.NewEncoder(output).Encode(map[string]uint64{"removed": count})
		}
		_, err = fmt.Fprintf(output, "已清理 %d 条历史记录；未删除共享 backend 对象\n", count)
		return err
	default:
		versions, err := store.ListHistory(ctx, meta.HistoryQuery{Inode: c.inode, Path: c.path, After: c.after, Limit: c.limit, Recursive: c.recursive})
		if err != nil {
			return err
		}
		rows := make([]historyRow, 0, len(versions))
		for _, v := range versions {
			rows = append(rows, newHistoryRow(v))
		}
		if c.json {
			return json.NewEncoder(output).Encode(rows)
		}
		for _, v := range versions {
			if err := c.printVersion(output, v); err != nil {
				return err
			}
		}
		return nil
	}
}

type historyRow struct {
	ID        uint64    `json:"id"`
	Time      time.Time `json:"time"`
	Operation string    `json:"operation"`
	Path      string    `json:"path"`
	Inode     uint64    `json:"inode"`
	Size      int64     `json:"size"`
	Offset    int64     `json:"offset"`
	Length    int64     `json:"length"`
	Label     string    `json:"label,omitempty"`
}

func newHistoryRow(v meta.HistoryVersion) historyRow {
	return historyRow{v.ID, v.Time, v.Operation, v.Path, v.Entry.Inode, v.Entry.Size, v.Offset, v.Length, v.Label}
}
func (c *historyCommand) printVersion(w io.Writer, v meta.HistoryVersion) error {
	if c.json {
		return json.NewEncoder(w).Encode(newHistoryRow(v))
	}
	_, err := fmt.Fprintf(w, "%d\t%s\t%s\t%d bytes\tinode=%d\t%s\t%s\n", v.ID, v.Time.Format(time.RFC3339Nano), v.Operation, v.Entry.Size, v.Entry.Inode, v.Path, v.Label)
	return err
}

func (c *historyCommand) printRestoreResult(w io.Writer, result core.HistoryRestoreResult) error {
	if c.json {
		return json.NewEncoder(w).Encode(result)
	}
	for i, item := range result.Items {
		state := "未执行"
		if result.DryRun {
			state = "预览"
		} else if i < result.Completed {
			state = "已恢复"
		}
		if _, err := fmt.Fprintf(w, "%s\t版本=%d\t%s\t%s → %s\n", state, item.Version, item.Time.Format(time.RFC3339Nano), item.Path, item.To); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "选中 %d 个路径，已恢复 %d 个（不删除未选中的文件）\n", len(result.Items), result.Completed)
	return err
}

func historyLookup(ns *meta.Namespace, p string) (meta.Entry, error) {
	entry, err := ns.Get(1)
	if err != nil {
		return entry, err
	}
	for _, name := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
		if name == "" {
			continue
		}
		entry, err = ns.LookupAttr(entry.Inode, name)
		if err != nil {
			return meta.Entry{}, err
		}
	}
	return entry, nil
}

func historyParent(ctx context.Context, ns *meta.Namespace, p string, parents bool) (uint64, string, error) {
	if p == "/" || p == "" {
		return 0, "", errors.New("不能恢复为根目录")
	}
	parent := uint64(1)
	for _, name := range strings.Split(strings.TrimPrefix(path.Dir(p), "/"), "/") {
		if name == "" {
			continue
		}
		entry, err := ns.LookupAttr(parent, name)
		if errors.Is(err, meta.ErrNotFound) && parents {
			entry, err = ns.Create(ctx, parent, name, meta.KindDirectory, 0755, 0, 0)
		}
		if err != nil {
			return 0, "", err
		}
		if entry.Kind != meta.KindDirectory {
			return 0, "", meta.ErrNotDirectory
		}
		parent = entry.Inode
	}
	return parent, path.Base(p), nil
}
