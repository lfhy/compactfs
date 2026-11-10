package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	lfhflag "github.com/lfhy/flag"
)

type statCommand struct {
	opts *statOptions
}

type statOptions struct {
	mountpoint string
	json       bool
	detail     bool
	watch      bool
	interval   time.Duration
}

func (c *statCommand) Name() string { return "stat" }

func (c *statCommand) Help() string {
	return "查看挂载的元数据请求、实时队列、压缩、缓存和 backend 统计"
}

func (c *statCommand) Init(args ...string) error {
	opts := &statOptions{detail: true, interval: time.Second}
	flags := lfhflag.NewFlagSet("compactfs stat", lfhflag.ContinueOnError)
	flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
	flags.BoolVar(&opts.detail, "detail", true, "输出完整统计（默认开启）")
	flags.BoolVar(&opts.watch, "watch", false, "持续刷新统计")
	flags.DurationVar(&opts.interval, "interval", time.Second, "刷新间隔，例如 1s")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 {
		return fmt.Errorf("stat 需要 FUSE 挂载点或 blk 元数据目录，例如 compactfs stat /mnt/compactfs")
	}
	if opts.interval <= 0 {
		return fmt.Errorf("stat interval 必须大于 0")
	}
	opts.mountpoint = flags.Args()[0]
	c.opts = opts
	return nil
}

func (c *statCommand) Run(args ...string) error {
	if c.opts == nil {
		return fmt.Errorf("stat 参数未初始化")
	}
	for {
		var stats core.Stats
		if err := diagnosticJSON(c.opts.mountpoint, "/stats", nil, &stats); err != nil {
			return err
		}
		if c.opts.json {
			if err := json.NewEncoder(os.Stdout).Encode(stats); err != nil {
				return err
			}
		} else if c.opts.detail {
			printStats(stats)
		} else {
			printStatsBrief(stats)
		}
		if !c.opts.watch {
			return nil
		}
		time.Sleep(c.opts.interval)
	}
}

type logCommand struct {
	opts *logOptions
}

type logOptions struct {
	mountpoint string
	tail       int
	follow     bool
	interval   time.Duration
	errorsOnly bool
	path       string
	json       bool
}

func (c *logCommand) Name() string { return "log" }

func (c *logCommand) Help() string {
	return "查看挂载的写回、压缩、缓存和错误事件"
}

func (c *logCommand) Init(args ...string) error {
	opts := &logOptions{tail: 200, interval: time.Second}
	flags := lfhflag.NewFlagSet("compactfs log", lfhflag.ContinueOnError)
	flags.IntVar(&opts.tail, "tail", 200, "显示最近事件数量")
	flags.BoolVar(&opts.follow, "follow", false, "持续跟踪新事件")
	flags.DurationVar(&opts.interval, "interval", time.Second, "跟踪间隔，例如 1s")
	flags.BoolVar(&opts.errorsOnly, "errors", false, "只显示错误事件")
	flags.StringVar(&opts.path, "path", "", "按文件名或路径过滤")
	flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 {
		return fmt.Errorf("log 需要一个挂载点，例如 compactfs log /mnt/compactfs")
	}
	if opts.tail <= 0 {
		return fmt.Errorf("log tail 必须大于 0")
	}
	if opts.interval <= 0 {
		return fmt.Errorf("log interval 必须大于 0")
	}
	opts.mountpoint = flags.Args()[0]
	c.opts = opts
	return nil
}

func (c *logCommand) Run(args ...string) error {
	if c.opts == nil {
		return fmt.Errorf("log 参数未初始化")
	}
	var after uint64
	for {
		query := url.Values{}
		query.Set("after", fmt.Sprintf("%d", after))
		query.Set("limit", fmt.Sprintf("%d", c.opts.tail))
		if c.opts.errorsOnly {
			query.Set("errors", "1")
		}
		if c.opts.path != "" {
			query.Set("path", c.opts.path)
		}
		var snapshot core.LogSnapshot
		if err := diagnosticJSON(c.opts.mountpoint, "/logs", query, &snapshot); err != nil {
			return err
		}
		if c.opts.json {
			for _, entry := range snapshot.Entries {
				if err := json.NewEncoder(os.Stdout).Encode(entry); err != nil {
					return err
				}
			}
		} else {
			for _, entry := range snapshot.Entries {
				printLogEntry(entry)
			}
		}
		after = snapshot.NextSeq
		if !c.opts.follow {
			return nil
		}
		time.Sleep(c.opts.interval)
	}
}

func diagnosticJSON(mountpoint, endpoint string, query url.Values, output any) error {
	return diagnosticRequest(mountpoint, endpoint, query, output, http.MethodGet, 5*time.Second)
}

func diagnosticRequest(mountpoint, endpoint string, query url.Values, output any, method string, timeout time.Duration) error {
	path, err := core.ControlSocketPath(mountpoint)
	if err != nil {
		return err
	}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", path)
		},
	}
	client := &http.Client{Transport: transport, Timeout: timeout}
	defer transport.CloseIdleConnections()
	target := "http://compactfs.local" + endpoint
	if len(query) != 0 {
		target += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(context.Background(), method, target, nil)
	if err != nil {
		return err
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("连接 compactfs 挂载诊断接口失败（%s）: %w", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
		return fmt.Errorf("compactfs 诊断接口返回 HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.NewDecoder(response.Body).Decode(output); err != nil {
		return fmt.Errorf("解析 compactfs 诊断响应: %w", err)
	}
	return nil
}

func printStats(stats core.Stats) {
	fmt.Printf("存储实例: %s  PID: %d  运行: %s\n", stats.MountPoint, stats.PID, formatDuration(stats.UptimeNanos))
	fmt.Printf("内容哈希: %s\n", stats.HashAlgorithm)
	fmt.Printf("元数据引擎: %s\n", stats.MetadataEngine)
	if b := stats.MetadataBackup; b != nil {
		fmt.Printf("元数据备份: volume=%s 完成=%d errors=%d running=%t 最近=%s\n", b.VolumeID, b.Completed, b.Errors, b.Running, b.LastKey)
		if b.LastError != "" {
			fmt.Printf("元数据备份错误: %s\n", b.LastError)
		}
	}
	if r := stats.RawRefill; r != nil {
		fmt.Printf("异步 raw 回填: 完成 %d/%s，待处理 %d/%s，跳过 %d，errors %d\n", r.Completed, formatBytes(r.Bytes), r.Pending, formatBytes(r.PendingBytes), r.Skipped, r.Errors)
	}
	if r := stats.ReadCache; r != nil {
		fmt.Printf("解压内存缓存: %s/%s，加载中 %d/%s，命中 %d，miss %d，合并等待 %d，预取 %d/命中 %d，errors %d\n", formatBytes(r.UsedBytes), formatBytes(r.CapacityBytes), r.InFlight, formatBytes(r.ReservedBytes), r.Hits, r.Misses, r.Coalesced, r.Prefetches, r.PrefetchHits, r.Errors)
	}
	if w := stats.Writeback; w != nil {
		fmt.Printf("原始写回缓存: fsync=%s  用量 %s/%s  dirty %s (%d chunks)  clean %s  容量等待 %s  淘汰 %d\n", stats.SyncMode, formatBytes(w.UsedBytes), formatBytes(w.CapacityBytes), formatBytes(w.DirtyBytes), w.DirtyChunks, formatBytes(w.CleanBytes), formatDuration(w.WaitNanos), w.Evictions)
		fmt.Printf("原始缓存写入: %s（%s）  raw 读命中 %d，miss %d\n", formatBytes(w.PutBytes), formatDuration(w.PutNanos), w.ReadHits, w.ReadMisses)
		if w.ReservedBytes != 0 {
			fmt.Printf("原始缓存落盘中预留: %s\n", formatBytes(w.ReservedBytes))
		}
		fmt.Printf("本地写入队列: pending %d jobs/%s  raw 缓冲 %s  errors %d\n", stats.RawPendingJobs, formatBytes(stats.RawPendingBytes), formatBytes(stats.WriteBufferBytes), stats.RawErrors)
		fmt.Printf("raw 缓冲池: 空闲 %s，分配 %d 次，复用 %d 次\n", formatBytes(stats.WriteBufferPoolBytes), stats.WriteBufferAllocations, stats.WriteBufferReuses)
		fmt.Printf("raw 缓冲补零: %s\n", formatBytes(stats.WriteBufferZeroBytes))
	}
	if w := stats.CodecWorker; w != nil {
		fmt.Printf("算法 worker: PID %d  version=%s  protocol=%d  retries=%d  cpu_fallbacks=%d  socket=%s\n", w.PID, w.Version, w.Protocol, w.Retries, w.CPUFallbacks, w.Socket)
		fmt.Printf("worker 输出文件: %d 次/%s\n", w.FileOutputRequests, formatBytes(w.FileOutputBytes))
		fmt.Printf("worker 共享解压: %d 次/%s\n", w.FileDecodeRequests, formatBytes(w.FileDecodeBytes))
		fmt.Printf("worker 文件传递: %d chunks/%s，字节通道回退 %d 次\n", w.FileRequests, formatBytes(w.FileBytes), w.FileFallbacks)
		if p := w.Prediction; p != nil {
			fmt.Printf("压缩预测: %s  检查 %d chunks/%s，取样 %s（%s），跳过 %d chunks/%s，errors %d\n",
				p.Mode, p.Checks, formatBytes(p.RawBytes), formatBytes(p.SampleBytes), formatDuration(p.Nanos),
				p.SkippedChunks, formatBytes(p.SkippedBytes), p.Errors)
		}
	}
	if stats.CodecName != "" {
		if stats.CodecHealth != "" {
			fmt.Printf("codec: %s  health: %s\n", stats.CodecName, stats.CodecHealth)
		} else {
			fmt.Printf("codec: %s\n", stats.CodecName)
		}
	}
	m := stats.FuseMetadata
	fmt.Printf("FUSE 元数据请求: lookup %d，getattr %d，opendir %d，readdir %d，readdirplus %d，getxattr %d\n",
		m.LookupRequests, m.GetattrRequests, m.OpenDirRequests, m.ReadDirRequests, m.ReadDirPlusRequests, m.GetXattrRequests)
	fmt.Printf("FUSE: 读 %d 次/%s (%s)，写 %d 次/%s (%s)，flush %d (%s)，fsync %d (%s)，release %d (%s)\n",
		stats.ReadOperations, formatBytes(stats.ReadBytes), formatDuration(stats.ReadNanos),
		stats.WriteOperations, formatBytes(stats.WriteBytes), formatDuration(stats.WriteNanos),
		stats.FlushOperations, formatDuration(stats.FlushNanos),
		stats.FsyncOperations, formatDuration(stats.FsyncNanos), stats.ReleaseOperations, formatDuration(stats.ReleaseNanos))
	fmt.Printf("队列: pending %d jobs/%s，submitted %d，completed %d，errors %d\n",
		stats.QueuePendingJobs, formatBytes(stats.QueuePendingBytes), stats.QueueSubmittedJobs, stats.QueueCompletedJobs, stats.QueueErrors)
	fmt.Printf("chunk: %d 次/%s，耗时 %s，errors %d\n",
		stats.ChunkPutOperations, formatBytes(stats.ChunkPutBytes), formatDuration(stats.ChunkPutNanos), stats.ChunkPutErrors)
	fmt.Printf("压缩/预测: %d 次/%s，耗时 %s，吞吐 %s，errors %d\n",
		stats.EncodeOperations, formatBytes(stats.EncodeBytes), formatDuration(stats.EncodeNanos), formatRate(stats.EncodeBytes, stats.EncodeNanos), stats.EncodeErrors)
	fmt.Printf("编码缓冲: 新分配 %d，复用 %d，空闲 %s\n", stats.EncodeBufferAllocations, stats.EncodeBufferReuses, formatBytes(stats.EncodeBufferPoolBytes))
	fmt.Printf("backend 写: %d 次/%s，耗时 %s，吞吐 %s，errors %d\n",
		stats.BackendPutOperations, formatBytes(stats.BackendPutBytes), formatDuration(stats.BackendPutNanos), formatRate(stats.BackendPutBytes, stats.BackendPutNanos), stats.BackendPutErrors)
	if stats.BackendImportOperations > 0 || stats.BackendImportFallbacks > 0 {
		fmt.Printf("backend 文件导入: %d 次/%s（%s），普通写入回退 %d 次\n", stats.BackendImportOperations, formatBytes(stats.BackendImportBytes), formatDuration(stats.BackendImportNanos), stats.BackendImportFallbacks)
	}
	fmt.Printf("backend stat: %d 次，耗时 %s；cache: hit %d，miss %d，读 %s（%s），写 %s（%s）\n",
		stats.BackendStatOperations, formatDuration(stats.BackendStatNanos), stats.CacheHits, stats.CacheMisses,
		formatBytes(stats.CacheGetBytes), formatDuration(stats.CacheGetNanos), formatBytes(stats.CachePutBytes), formatDuration(stats.CachePutNanos))
	fmt.Printf("backend 读: %d 次/%s，耗时 %s；解压: %d 次/%s，耗时 %s\n",
		stats.BackendGetOperations, formatBytes(stats.BackendGetBytes), formatDuration(stats.BackendGetNanos),
		stats.DecodeOperations, formatBytes(stats.DecodeBytes), formatDuration(stats.DecodeNanos))
	if stats.LastError != "" {
		fmt.Printf("最后错误: %s (%s)\n", stats.LastError, stats.LastErrorAt.Format(time.RFC3339Nano))
	}
}

type syncCommand struct {
	mountpoint string
	timeout    time.Duration
	json       bool
}

func (c *syncCommand) Name() string { return "sync" }
func (c *syncCommand) Help() string {
	return "刷新原始缓存并等待所有压缩和后端写入完成"
}
func (c *syncCommand) Init(args ...string) error {
	flags := lfhflag.NewFlagSet("compactfs sync", lfhflag.ContinueOnError)
	flags.DurationVar(&c.timeout, "timeout", 10*time.Minute, "等待后端排空的时间上限")
	flags.BoolVar(&c.json, "json", false, "以 JSON 输出同步后的统计")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 || c.timeout <= 0 {
		return fmt.Errorf("sync 需要一个挂载点及正数 timeout")
	}
	c.mountpoint = flags.Args()[0]
	return nil
}
func (c *syncCommand) Run(args ...string) error {
	var stats core.Stats
	if err := diagnosticRequest(c.mountpoint, "/sync", nil, &stats, http.MethodPost, c.timeout); err != nil {
		return err
	}
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(stats)
	}
	fmt.Printf("后端同步完成：pending %d jobs/%s\n", stats.QueuePendingJobs, formatBytes(stats.QueuePendingBytes))
	return nil
}

func printStatsBrief(stats core.Stats) {
	fmt.Printf("挂载: %s  codec: %s  pending: %d jobs/%s  写入: %s  压缩: %s  backend: %s\n",
		stats.MountPoint, stats.CodecName, stats.QueuePendingJobs, formatBytes(stats.QueuePendingBytes),
		formatBytes(stats.WriteBytes), formatRate(stats.EncodeBytes, stats.EncodeNanos), formatRate(stats.BackendPutBytes, stats.BackendPutNanos))
}

func printLogEntry(entry core.LogEntry) {
	when := entry.Time.Format("15:04:05.000")
	location := entry.Path
	if location == "" && entry.Inode != 0 {
		location = fmt.Sprintf("inode=%d", entry.Inode)
	}
	detail := fmt.Sprintf("%s %s", entry.Kind, entry.Operation)
	if location != "" {
		detail += " " + location
	}
	if entry.Bytes != 0 {
		detail += " " + formatBytes(entry.Bytes)
	}
	if entry.DurationNanos != 0 {
		detail += " " + formatDuration(entry.DurationNanos)
	}
	if entry.Error != "" {
		detail += " error=" + entry.Error
	}
	fmt.Printf("%s #%d %s\n", when, entry.Seq, detail)
}

func formatDuration(nanos int64) string {
	if nanos <= 0 {
		return "0s"
	}
	return (time.Duration(nanos)).String()
}

func formatRate(bytes, nanos int64) string {
	if bytes <= 0 || nanos <= 0 {
		return "0 B/s"
	}
	perSecond := float64(bytes) * float64(time.Second) / float64(nanos)
	return formatBytes(int64(perSecond)) + "/s"
}
