package format

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the format CLI configuration and execution lifecycle.
type Command struct {
	opts *formatOptions
}

type formatOptions struct {
	storage.MetadataSelection
	metadataPath string
	block        bool
	json         bool
}

type formatReport struct {
	VolumeID       string              `json:"volume_id"`
	Metadata       string              `json:"metadata"`
	MetadataEngine string              `json:"metadata_engine"`
	Version        uint16              `json:"version"`
	CodecRegistry  uint16              `json:"codec_registry"`
	ChunkSize      uint64              `json:"chunk_size"`
	Chunking       string              `json:"chunking"`
	ChunkMin       uint64              `json:"chunk_min"`
	ChunkAvg       uint64              `json:"chunk_avg"`
	ChunkMax       uint64              `json:"chunk_max"`
	Hash           string              `json:"hash_algorithm"`
	Features       uint64              `json:"features"`
	Codecs         []formatCodecReport `json:"codecs"`
}

type formatCodecReport struct {
	Name      string `json:"name"`
	Canonical string `json:"canonical,omitempty"`
	Frame     string `json:"frame,omitempty"`
	Chunks    int64  `json:"chunks"`
	Available bool   `json:"decoder_available"`
}

func (c *Command) Name() string { return "format" }

func (c *Command) Help() string {
	return "查看卷的持久格式版本、chunk 边界、哈希和实际使用的 codec"
}

func (c *Command) Init(args ...string) error {
	defaultConfig, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	_, defaultMetadata, _, err := storage.DefaultPaths()
	if err != nil {
		return err
	}
	opts := &formatOptions{}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.block = true
		}
	}
	group := "storage"
	if opts.block {
		group = "block.storage"
		defaultMetadata = filepath.Join(filepath.Dir(defaultConfig), "blk", "metadata.db")
	}
	flags := lfhflag.NewFlagSet("compactfs format", lfhflag.ContinueOnError)
	flags.ConfigFile(defaultConfig).Name("config").Alias("c")
	flags.StringConfigVar(&opts.metadataPath, "metadata", group, "metadata", defaultMetadata, "元数据路径：bbolt 文件或 Pebble 目录")
	opts.MetadataSelection.Flags(flags, group)
	flags.BoolVar(&opts.block, "block", opts.block, "使用 block.storage 配置")
	flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 {
		return errors.New("format 不接受位置参数；使用 --metadata 指定卷")
	}
	if strings.TrimSpace(opts.metadataPath) == "" {
		return errors.New("metadata 路径不能为空")
	}
	opts.metadataPath = conf.ExpandUser(opts.metadataPath)
	if _, err := opts.MetadataSelection.Options(opts.metadataPath); err != nil {
		return err
	}
	c.opts = opts
	return nil
}

func (c *Command) Run(args ...string) error {
	if c.opts == nil {
		return errors.New("format 参数未初始化")
	}
	path := filepath.Clean(c.opts.metadataPath)
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("open metadata: %w", err)
	}
	unlock, err := utils.LockState(path)
	if err != nil {
		return err
	}
	defer unlock()
	ctx := context.Background()
	selection, err := c.opts.MetadataSelection.Options(path)
	if err != nil {
		return err
	}
	selection.SyncPolicy = meta.SyncAlways
	engine, err := meta.Open(selection)
	if err != nil {
		return err
	}
	defer engine.Close()
	volume, found, err := meta.ReadFormat(ctx, engine)
	if err != nil {
		return err
	}
	if !found {
		return meta.ErrLegacyVolume
	}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		return err
	}
	counts := make(map[string]int64)
	for _, entry := range namespace.Snapshot().Entries {
		for _, ref := range entry.Chunks {
			if ref.Hash != "" {
				leaves, err := chunk.LeafRefs(ref)
				if err != nil {
					return err
				}
				for _, leaf := range leaves {
					counts[leaf.Codec]++
				}
			}
		}
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	report := formatReport{Metadata: path, VolumeID: namespace.VolumeID(), Version: volume.Version, CodecRegistry: volume.CodecRegistry,
		MetadataEngine: meta.EngineName(engine),
		ChunkSize:      volume.ChunkSize, Hash: volume.HashAlgorithm, Features: volume.Features,
		Chunking: volume.Chunking, ChunkMin: volume.ChunkMin, ChunkAvg: volume.ChunkAvg, ChunkMax: volume.ChunkMax,
		Codecs: make([]formatCodecReport, 0, len(names))}
	for _, name := range names {
		item := formatCodecReport{Name: name, Chunks: counts[name]}
		if name == chunk.StagedCodec {
			item.Canonical, item.Frame, item.Available = "staged", "pending raw writeback cache", true
		} else if info, ok := chunk.LookupCodec(name); ok {
			item.Canonical, item.Frame, item.Available = info.Canonical, info.Frame, true
		}
		report.Codecs = append(report.Codecs, item)
	}
	if c.opts.json {
		return json.NewEncoder(os.Stdout).Encode(report)
	}
	fmt.Printf("卷格式: compactfs v%d\n", report.Version)
	fmt.Printf("卷 ID: %s\n", report.VolumeID)
	fmt.Printf("元数据引擎: %s\n", report.MetadataEngine)
	fmt.Printf("codec 注册表: v%d\n", report.CodecRegistry)
	fmt.Printf("chunk 大小: %s (%d bytes)\n", conf.FormatBytes(int64(report.ChunkSize)), report.ChunkSize)
	fmt.Printf("分块模式: %s\n", report.Chunking)
	if report.Chunking == "fastcdc" {
		fmt.Printf("CDC 子块: min=%s avg=%s max=%s\n", conf.FormatBytes(int64(report.ChunkMin)), conf.FormatBytes(int64(report.ChunkAvg)), conf.FormatBytes(int64(report.ChunkMax)))
	}
	fmt.Printf("内容哈希: %s\n", report.Hash)
	fmt.Printf("feature flags: 0x%x\n", report.Features)
	if len(report.Codecs) == 0 {
		fmt.Println("已引用 codec: 无")
		return nil
	}
	fmt.Println("已引用 codec:")
	for _, codec := range report.Codecs {
		state := "缺少解码器"
		if codec.Available {
			state = codec.Frame
		}
		fmt.Printf("  %s: %d chunks (%s)\n", codec.Name, codec.Chunks, state)
	}
	return nil
}
