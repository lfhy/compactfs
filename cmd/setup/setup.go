package setup

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/cmd/automount"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
	"github.com/pelletier/go-toml/v2"
)

// Command is also exposed as new/mkfs. It never overwrites an existing
// config or metadata path. Leaf storage is opened only after the plan is saved.
type Command struct {
	storage.FUSEConfig
	path, root, mountpoint, level, codec, engine, cachePath, cacheBytes, quota string
	backendType                                                                string
	spdk                                                                       backend.SPDKConfig
	members                                                                    []string
	data, parity, group                                                        int
	yes, configOnly                                                            bool
	autoMount                                                                  bool
	s3                                                                         backend.S3Config
	history                                                                    bool
	historyVersions                                                            int
	historyAge                                                                 time.Duration
	historyBytes                                                               string
	historyMode                                                                string
	historyJournalBytes                                                        string
	historyJournalCodec                                                        string
}

func (*Command) Name() string { return "setup" }
func (*Command) Help() string {
	return "引导创建新文件系统和挂载配置（别名 new、mkfs）"
}
func (c *Command) Init(args ...string) error {
	path, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs setup", lfhflag.ContinueOnError)
	// This is an output path: do not load the target as an input config.
	f.StringVar(&c.path, "config", path, "新配置文件路径；拒绝覆盖已有文件")
	f.Alias("config", "c")
	f.SetConfigFlagName("setup-input") // keep the output path out of config loading
	f.BoolVar(&c.yes, "yes", false, "非交互创建，使用给定参数及默认值")
	f.BoolVar(&c.configOnly, "config-only", false, "仅保存配置，第一次 mount 时初始化卷")
	f.BoolVar(&c.autoMount, "auto-mount", false, "创建成功后用当前用户 crontab @reboot 启用开机挂载")
	f.StringVar(&c.root, "root", "", "本地元数据、缓存和临时文件的根目录")
	f.StringVar(&c.mountpoint, "mountpoint", "", "默认 FUSE 挂载点")
	f.StringVar(&c.level, "level", "single", "single、raid0/1/5/6/10/50/60 或 ec")
	f.StringVar(&c.backendType, "backend-type", "", "spdk 连接原生对象服务；留空使用 level/members 选择后端")
	storage.SPDKFlags(f, &c.spdk, "storage.spdk")
	f.StringsVar(&c.members, "members", "", "逗号分隔成员：本地路径、local:/path、s3://bucket/prefix、spdk:/absolute/socket 或 memory")
	f.IntVar(&c.data, "data-shards", 0, "EC 数据片数，默认 4")
	f.IntVar(&c.parity, "parity-shards", 0, "EC 校验片数，默认 2")
	f.IntVar(&c.group, "group-size", 0, "RAID50/60 每组成员数，默认 3/4")
	f.StringVar(&c.codec, "codec", "gzip", "压缩算法；none 关闭，fpga 使用 FPGA gzip")
	f.StringVar(&c.engine, "metadata-engine", "bbolt", "bbolt 或 pebble")
	f.StringVar(&c.cachePath, "cache", "", "可选缓存目录；默认 root/cache，none 禁用")
	f.StringVar(&c.cacheBytes, "cache-bytes", "100GiB", "本地缓存容量")
	f.StringVar(&c.quota, "quota", "0", "文件系统逻辑容量上限，0 不限")
	c.FUSEConfig.Flags(f)
	f.BoolVar(&c.history, "history", false, "启用逐次修改历史；写入等待 backend，默认关闭")
	f.IntVar(&c.historyVersions, "history-max-versions", 64, "每文件保留版本数")
	f.DurationVar(&c.historyAge, "history-max-age", 7*24*time.Hour, "历史保留时间")
	f.StringVar(&c.historyBytes, "history-max-bytes", "256MiB", "全卷历史记录容量，不含旧 chunk")
	f.StringVar(&c.historyMode, "history-mode", "backend", "历史模式：backend 或 journal")
	f.StringVar(&c.historyJournalBytes, "history-journal-bytes", "64MiB", "journal 模式的本地日志上限")
	f.StringVar(&c.historyJournalCodec, "history-journal-codec", "minlz", "本地日志编码：minlz 或 raw；不改变 backend 算法")
	f.StringVar(&c.s3.Endpoint, "s3-endpoint", "", "S3 兼容服务 endpoint（应用到所有 S3 成员）")
	f.StringVar(&c.s3.Region, "s3-region", "", "S3 region，空则 AWS 默认配置")
	f.StringVar(&c.s3.AddressingStyle, "s3-addressing-style", "auto", "auto、path 或 virtual")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("setup 不接受位置参数；请用 --mountpoint 和 -c")
	}
	c.backendType = strings.ToLower(strings.TrimSpace(c.backendType))
	c.path, err = filepath.Abs(conf.ExpandUser(c.path))
	return err
}
func (c *Command) Run(...string) error { return c.run(os.Stdin, os.Stdout) }

func (c *Command) run(input io.Reader, output io.Writer) error {
	if c.path == "" {
		return errors.New("setup 参数未初始化")
	}
	if _, err := os.Lstat(c.path); err == nil {
		return fmt.Errorf("配置已存在，拒绝覆盖：%s", c.path)
	} else if !os.IsNotExist(err) {
		return err
	}
	if !c.yes {
		scanner := bufio.NewScanner(input)
		ask := func(label string, target *string) error {
			fmt.Fprintf(output, "%s [%s]: ", label, *target)
			if !scanner.Scan() {
				if err := scanner.Err(); err != nil {
					return err
				}
				return errors.New("引导输入已结束；自动化创建请使用 --yes")
			}
			if s := strings.TrimSpace(scanner.Text()); s != "" {
				*target = s
			}
			return nil
		}
		for _, q := range []struct {
			label string
			value *string
		}{
			{"本地状态根目录", &c.root}, {"挂载点", &c.mountpoint},
			{"存储布局 single/raid0/raid1/raid5/raid6/raid10/raid50/raid60/ec", &c.level},
		} {
			if q.value == &c.root && c.root == "" {
				c.root = c.defaultRoot()
			}
			if q.value == &c.mountpoint && c.mountpoint == "" {
				c.mountpoint = filepath.Join(conf.ExpandUser(c.root), "mnt")
			}
			if err := ask(q.label, q.value); err != nil {
				return err
			}
		}
		c.normalizeGeometry()
		if c.level == "ec" {
			if err := askSetupInt(ask, "EC 数据片数", &c.data); err != nil {
				return err
			}
			if err := askSetupInt(ask, "EC 校验片数", &c.parity); err != nil {
				return err
			}
		}
		if c.level == "raid50" || c.level == "raid60" {
			if err := askSetupInt(ask, "每组成员数", &c.group); err != nil {
				return err
			}
		}
		if len(c.members) == 0 && c.backendType != "spdk" {
			count := c.defaultMemberCount()
			if err := askSetupInt(ask, "成员数量", &count); err != nil {
				return err
			}
			if count < 1 || count > 256 {
				return errors.New("成员数量必须在 1..256")
			}
			fmt.Fprintln(output, "成员可以混合本地路径、s3://bucket/prefix 和 memory（仅测试）；本地冗余成员应位于独立磁盘。")
			for i := 0; i < count; i++ {
				member := filepath.Join(conf.ExpandUser(c.root), "members", fmt.Sprintf("member-%02d", i+1))
				if c.level == "single" {
					member = filepath.Join(conf.ExpandUser(c.root), "backend")
				}
				if err := ask(fmt.Sprintf("成员 %d", i+1), &member); err != nil {
					return err
				}
				c.members = append(c.members, member)
			}
		}
		hasS3 := false
		for _, m := range c.members {
			hasS3 = hasS3 || strings.HasPrefix(m, "s3://")
		}
		if hasS3 {
			for _, q := range []struct {
				label string
				value *string
			}{
				{"S3 endpoint（空为 AWS）", &c.s3.Endpoint}, {"S3 region（空使用 SDK 默认）", &c.s3.Region}, {"S3 寻址 auto/path/virtual", &c.s3.AddressingStyle},
			} {
				if err := ask(q.label, q.value); err != nil {
					return err
				}
			}
			fmt.Fprintln(output, "S3 凭据使用 AWS SDK 凭据链；也可稍后在配置中为每个成员分别设置。")
		}
		if c.cachePath == "" {
			c.cachePath = filepath.Join(conf.ExpandUser(c.root), "cache")
		}
		for _, q := range []struct {
			label string
			value *string
		}{
			{"压缩算法", &c.codec}, {"元数据引擎 bbolt/pebble", &c.engine},
			{"缓存目录（none 禁用）", &c.cachePath}, {"缓存容量", &c.cacheBytes}, {"逻辑 quota（0 不限）", &c.quota},
		} {
			if err := ask(q.label, q.value); err != nil {
				return err
			}
		}
		history := strconv.FormatBool(c.history)
		if err := ask("记录修改前版本（每次写等待 backend，影响吞吐）true/false", &history); err != nil {
			return err
		}
		value, err := strconv.ParseBool(history)
		if err != nil {
			return fmt.Errorf("history: %w", err)
		}
		c.history = value
	}
	settings, err := c.settings()
	if err != nil {
		return err
	}
	data, err := toml.Marshal(settings)
	if err != nil {
		return err
	}
	metadata := filepath.Join(c.root, "metadata.db")
	if _, err := os.Lstat(metadata); err == nil {
		return fmt.Errorf("新文件系统不能覆盖已有元数据：%s", metadata)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := conf.WriteNew(c.path, data); err != nil {
		return err
	}
	fmt.Fprintf(output, "配置已保存：%s\n", c.path)
	if !c.configOnly {
		config, _, err := storage.ParseMount("compactfs mount", []string{"-c", c.path, "--foreground"}, conf.GatewayOptions{})
		if err != nil {
			return err
		}
		runtime, err := storage.Open(config.Profile.ForNewVolume())
		if err != nil {
			return fmt.Errorf("配置已保留，但新卷初始化失败：%w", err)
		}
		id := runtime.FileSystem.Namespace().VolumeID()
		if err := runtime.Close(); err != nil {
			return fmt.Errorf("新卷同步失败：%w", err)
		}
		fmt.Fprintf(output, "新文件系统已初始化：%s\n", id)
	}
	for _, m := range c.members {
		if m == "memory" {
			fmt.Fprintln(output, "Memory 成员仅供测试，进程退出后内容消失。")
			break
		}
	}
	if c.autoMount {
		entry, err := automount.Prepare(c.path, nil)
		if err == nil {
			err = automount.Update(c.path, entry, output)
		}
		if err != nil {
			return fmt.Errorf("配置已保存，但启用开机挂载失败；可重试 cpfs service enable -c %q: %w", c.path, err)
		}
	}
	fmt.Fprintf(output, "挂载：cpfs mount -c %q\n", c.path)
	return nil
}
func askSetupInt(ask func(string, *string) error, label string, target *int) error {
	text := strconv.Itoa(*target)
	if err := ask(label, &text); err != nil {
		return err
	}
	value, err := strconv.Atoi(text)
	if err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	*target = value
	return nil
}
func (c *Command) defaultRoot() string {
	name := strings.TrimSuffix(filepath.Base(c.path), filepath.Ext(c.path))
	return filepath.Join(filepath.Dir(c.path), "volumes", name)
}
func (c *Command) normalizeGeometry() {
	c.level = strings.ToLower(strings.TrimSpace(c.level))
	if c.level == "ec" {
		if c.data == 0 {
			c.data = 4
		}
		if c.parity == 0 {
			c.parity = 2
		}
	}
	if c.group == 0 {
		if c.level == "raid50" {
			c.group = 3
		}
		if c.level == "raid60" {
			c.group = 4
		}
	}
}
func (c *Command) defaultMemberCount() int {
	switch c.level {
	case "single":
		return 1
	case "raid0", "raid1":
		return 2
	case "raid5":
		return 3
	case "raid6", "raid10":
		return 4
	case "raid50", "raid60":
		return 2 * c.group
	case "ec":
		return c.data + c.parity
	default:
		return 1
	}
}
func (c *Command) settings() (map[string]any, error) {
	if _, err := c.FUSEConfig.Options(); err != nil {
		return nil, err
	}
	c.normalizeGeometry()
	if c.backendType != "" && c.backendType != "spdk" {
		return nil, errors.New("setup 的 backend-type 支持 spdk；其他后端通过 level/members 选择")
	}
	if c.backendType == "spdk" {
		if c.level != "single" || len(c.members) != 0 || c.data != 0 || c.parity != 0 || c.group != 0 {
			return nil, errors.New("SPDK 对象服务不与 setup 的 members 或 RAID/EC 几何混用")
		}
		options := storage.BackendConfig{Kind: "spdk", SPDK: c.spdk}
		if err := options.Validate(); err != nil {
			return nil, err
		}
		c.spdk = options.SPDK
	} else if c.spdk.Socket != "" || c.spdk.ExpectedIdentity != "" {
		return nil, errors.New("SPDK 选项需要 --backend-type=spdk")
	}
	var err error
	if c.root == "" {
		c.root = c.defaultRoot()
	}
	c.root, err = filepath.Abs(conf.ExpandUser(c.root))
	if err != nil {
		return nil, err
	}
	if c.mountpoint == "" {
		c.mountpoint = filepath.Join(c.root, "mnt")
	}
	c.mountpoint, err = filepath.Abs(conf.ExpandUser(c.mountpoint))
	if err != nil {
		return nil, err
	}
	if c.cachePath == "" {
		c.cachePath = filepath.Join(c.root, "cache")
	}
	if c.cachePath == "none" {
		c.cachePath = ""
	} else {
		c.cachePath, err = filepath.Abs(conf.ExpandUser(c.cachePath))
		if err != nil {
			return nil, err
		}
	}
	if c.history && c.historyMode == "journal" && c.cachePath == "" {
		return nil, errors.New("history journal 需要持久 cache，不能使用 --cache none")
	}
	if size, err := conf.ParseBytes(c.cacheBytes); err != nil || size < 8<<20 {
		return nil, errors.New("cache-bytes 至少为 8MiB")
	}
	if _, err := conf.ParseBytes(c.quota); err != nil {
		return nil, err
	}
	if c.engine != "bbolt" && c.engine != "pebble" {
		return nil, errors.New("metadata-engine 必须为 bbolt 或 pebble")
	}
	switch c.codec {
	case "none", "raw", "gzip", "lz4", "zstd", "minlz", "fpga", "fpga-gzip", "fpga-lz4", "fpga-zstd", "fpga-minlz", "fpga-auto":
	default:
		return nil, fmt.Errorf("未知压缩算法 %q", c.codec)
	}
	if len(c.members) == 0 && c.backendType != "spdk" {
		count := c.defaultMemberCount()
		if count < 1 || count > 256 {
			return nil, errors.New("成员数量必须在 1..256")
		}
		for i := 0; i < count; i++ {
			path := filepath.Join(c.root, "members", fmt.Sprintf("member-%02d", i+1))
			if c.level == "single" {
				path = filepath.Join(c.root, "backend")
			}
			c.members = append(c.members, path)
		}
	}
	var members []backend.MemberConfig
	for i, location := range c.members {
		m := backend.MemberConfig{ID: fmt.Sprintf("member-%02d", i+1)}
		location = strings.TrimSpace(location)
		switch {
		case location == "memory":
			m.Type = "memory"
		case strings.HasPrefix(location, "s3://"):
			m.Type, m.S3 = "s3", c.s3
			m.S3.URL = location
			if err := m.S3.Validate(); err != nil {
				return nil, err
			}
		case strings.HasPrefix(location, "spdk:"):
			m.Type = "spdk"
			m.SPDK.Socket = conf.ExpandUser(strings.TrimPrefix(location, "spdk:"))
			if err := m.SPDK.Validate(); err != nil {
				return nil, err
			}
		default:
			if location == "" {
				return nil, errors.New("成员位置不能为空")
			}
			m.Type = "local"
			m.Path, err = filepath.Abs(conf.ExpandUser(strings.TrimPrefix(location, "local:")))
			if err != nil {
				return nil, err
			}
		}
		members = append(members, m)
	}
	storage := map[string]any{"metadata": filepath.Join(c.root, "metadata.db"), "metadata_engine": c.engine,
		"cache": c.cachePath, "cache_bytes": c.cacheBytes, "backup": map[string]any{"enabled": true, "interval": "5m", "retain": 7}}
	historyBytes, err := conf.ParseBytes(c.historyBytes)
	if err != nil {
		return nil, err
	}
	retention, err := (meta.HistoryRetention{MaxVersions: c.historyVersions, MaxAge: c.historyAge, MaxBytes: historyBytes}).Normalize()
	if err != nil {
		return nil, err
	}
	if c.historyMode != "backend" && c.historyMode != "journal" {
		return nil, errors.New("history-mode 必须 backend 或 journal")
	}
	journalBytes, err := conf.ParseBytes(c.historyJournalBytes)
	if err != nil || journalBytes < 1024 || journalBytes > 1<<30 {
		return nil, errors.New("history-journal-bytes 必须 1KiB..1GiB")
	}
	if c.historyJournalCodec != "minlz" && c.historyJournalCodec != "raw" {
		return nil, errors.New("history-journal-codec 必须 minlz 或 raw")
	}
	storage["history"] = map[string]any{"enabled": c.history, "max_versions": retention.MaxVersions, "max_age": retention.MaxAge.String(), "max_bytes": retention.MaxBytes, "mode": c.historyMode, "journal_bytes": journalBytes, "journal_codec": c.historyJournalCodec}
	if c.backendType == "spdk" {
		storage["backend_type"], storage["spdk"] = "spdk", c.spdk
	} else if c.level == "single" {
		if len(members) != 1 || c.data != 0 || c.parity != 0 || c.group != 0 {
			return nil, errors.New("single 只接受一个成员，且不使用 RAID/EC 几何参数")
		}
		m := members[0]
		storage["backend_type"] = m.Type
		if m.Type == "local" {
			storage["backend"] = m.Path
		}
		if m.Type == "s3" {
			storage["s3"] = m.S3
		}
		if m.Type == "spdk" {
			storage["spdk"] = m.SPDK
		}
	} else {
		id := make([]byte, 16)
		if _, err := rand.Read(id); err != nil {
			return nil, err
		}
		array := backend.ArrayConfig{ID: hex.EncodeToString(id), Level: c.level, Members: members, DataShards: c.data, ParityShards: c.parity, GroupSize: c.group, TempDir: filepath.Join(c.root, "spool"), Parallel: 8}
		if err := array.Validate(); err != nil {
			return nil, err
		}
		storage["backend_type"], storage["array"] = "array", array
	}
	fuseSettings := c.FUSEConfig.Settings()
	fuseSettings["mountpoint"], fuseSettings["quota_bytes"] = c.mountpoint, c.quota
	return map[string]any{
		"storage":     storage,
		"fuse":        fuseSettings,
		"compression": map[string]any{"codec": c.codec, "gzip_level": 1, "chunk_size": "4MiB", "chunking": "fixed"},
		"writeback":   map[string]any{"enabled": c.cachePath != "", "sync_mode": "local"},
		"worker":      map[string]any{"mode": "auto"},
		"daemon":      map[string]any{"enabled": true, "log_file": filepath.Join(c.root, "mount.log"), "startup_timeout": "60s"},
	}, nil
}
