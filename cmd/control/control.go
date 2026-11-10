package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/diagnostics"
)

// JSON queries a diagnostic endpoint using the normal read timeout.
func JSON(mountpoint, endpoint string, query url.Values, output any) error {
	return Request(mountpoint, endpoint, query, output, http.MethodGet, 5*time.Second)
}

// Request owns a bounded diagnostic connection and closes its response before returning.
func Request(mountpoint, endpoint string, query url.Values, output any, method string, timeout time.Duration) error {
	path, err := diagnostics.SocketPath(mountpoint)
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

// PrintStats renders the complete daemon statistics.
func PrintStats(stats core.Stats) {
	fmt.Printf("存储实例: %s  PID: %d  运行: %s\n", stats.MountPoint, stats.PID, FormatDuration(stats.UptimeNanos))
	fmt.Printf("内容哈希: %s\n", stats.HashAlgorithm)
	fmt.Printf("元数据引擎: %s\n", stats.MetadataEngine)
	if b := stats.MetadataBackup; b != nil {
		fmt.Printf("元数据备份: volume=%s 完成=%d errors=%d running=%t 最近=%s\n", b.VolumeID, b.Completed, b.Errors, b.Running, b.LastKey)
		if b.LastError != "" {
			fmt.Printf("元数据备份错误: %s\n", b.LastError)
		}
	}
	if r := stats.RawRefill; r != nil {
		fmt.Printf("异步 raw 回填: 完成 %d/%s，待处理 %d/%s，跳过 %d，errors %d\n", r.Completed, conf.FormatBytes(r.Bytes), r.Pending, conf.FormatBytes(r.PendingBytes), r.Skipped, r.Errors)
	}
	if r := stats.ReadCache; r != nil {
		fmt.Printf("解压内存缓存: %s/%s，加载中 %d/%s，命中 %d，miss %d，合并等待 %d，预取 %d/命中 %d，errors %d\n", conf.FormatBytes(r.UsedBytes), conf.FormatBytes(r.CapacityBytes), r.InFlight, conf.FormatBytes(r.ReservedBytes), r.Hits, r.Misses, r.Coalesced, r.Prefetches, r.PrefetchHits, r.Errors)
	}
	if w := stats.Writeback; w != nil {
		fmt.Printf("原始写回缓存: fsync=%s  用量 %s/%s  dirty %s (%d chunks)  clean %s  容量等待 %s  淘汰 %d\n", stats.SyncMode, conf.FormatBytes(w.UsedBytes), conf.FormatBytes(w.CapacityBytes), conf.FormatBytes(w.DirtyBytes), w.DirtyChunks, conf.FormatBytes(w.CleanBytes), FormatDuration(w.WaitNanos), w.Evictions)
		fmt.Printf("原始缓存写入: %s（%s）  raw 读命中 %d，miss %d\n", conf.FormatBytes(w.PutBytes), FormatDuration(w.PutNanos), w.ReadHits, w.ReadMisses)
		if w.ReservedBytes != 0 {
			fmt.Printf("原始缓存落盘中预留: %s\n", conf.FormatBytes(w.ReservedBytes))
		}
		fmt.Printf("本地写入队列: pending %d jobs/%s  raw 缓冲 %s  errors %d\n", stats.RawPendingJobs, conf.FormatBytes(stats.RawPendingBytes), conf.FormatBytes(stats.WriteBufferBytes), stats.RawErrors)
		fmt.Printf("raw 缓冲池: 空闲 %s，分配 %d 次，复用 %d 次\n", conf.FormatBytes(stats.WriteBufferPoolBytes), stats.WriteBufferAllocations, stats.WriteBufferReuses)
		fmt.Printf("raw 缓冲补零: %s\n", conf.FormatBytes(stats.WriteBufferZeroBytes))
	}
	if w := stats.CodecWorker; w != nil {
		fmt.Printf("算法 worker: PID %d  version=%s  protocol=%d  retries=%d  cpu_fallbacks=%d  socket=%s\n", w.PID, w.Version, w.Protocol, w.Retries, w.CPUFallbacks, w.Socket)
		fmt.Printf("worker 输出文件: %d 次/%s\n", w.FileOutputRequests, conf.FormatBytes(w.FileOutputBytes))
		fmt.Printf("worker 共享解压: %d 次/%s\n", w.FileDecodeRequests, conf.FormatBytes(w.FileDecodeBytes))
		fmt.Printf("worker 文件传递: %d chunks/%s，字节通道回退 %d 次\n", w.FileRequests, conf.FormatBytes(w.FileBytes), w.FileFallbacks)
		if p := w.Prediction; p != nil {
			fmt.Printf("压缩预测: %s  检查 %d chunks/%s，取样 %s（%s），跳过 %d chunks/%s，errors %d\n",
				p.Mode, p.Checks, conf.FormatBytes(p.RawBytes), conf.FormatBytes(p.SampleBytes), FormatDuration(p.Nanos),
				p.SkippedChunks, conf.FormatBytes(p.SkippedBytes), p.Errors)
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
		stats.ReadOperations, conf.FormatBytes(stats.ReadBytes), FormatDuration(stats.ReadNanos),
		stats.WriteOperations, conf.FormatBytes(stats.WriteBytes), FormatDuration(stats.WriteNanos),
		stats.FlushOperations, FormatDuration(stats.FlushNanos),
		stats.FsyncOperations, FormatDuration(stats.FsyncNanos), stats.ReleaseOperations, FormatDuration(stats.ReleaseNanos))
	fmt.Printf("队列: pending %d jobs/%s，submitted %d，completed %d，errors %d\n",
		stats.QueuePendingJobs, conf.FormatBytes(stats.QueuePendingBytes), stats.QueueSubmittedJobs, stats.QueueCompletedJobs, stats.QueueErrors)
	fmt.Printf("chunk: %d 次/%s，耗时 %s，errors %d\n",
		stats.ChunkPutOperations, conf.FormatBytes(stats.ChunkPutBytes), FormatDuration(stats.ChunkPutNanos), stats.ChunkPutErrors)
	fmt.Printf("压缩/预测: %d 次/%s，耗时 %s，吞吐 %s，errors %d\n",
		stats.EncodeOperations, conf.FormatBytes(stats.EncodeBytes), FormatDuration(stats.EncodeNanos), FormatRate(stats.EncodeBytes, stats.EncodeNanos), stats.EncodeErrors)
	fmt.Printf("编码缓冲: 新分配 %d，复用 %d，空闲 %s\n", stats.EncodeBufferAllocations, stats.EncodeBufferReuses, conf.FormatBytes(stats.EncodeBufferPoolBytes))
	fmt.Printf("backend 写: %d 次/%s，耗时 %s，吞吐 %s，errors %d\n",
		stats.BackendPutOperations, conf.FormatBytes(stats.BackendPutBytes), FormatDuration(stats.BackendPutNanos), FormatRate(stats.BackendPutBytes, stats.BackendPutNanos), stats.BackendPutErrors)
	if stats.BackendImportOperations > 0 || stats.BackendImportFallbacks > 0 {
		fmt.Printf("backend 文件导入: %d 次/%s（%s），普通写入回退 %d 次\n", stats.BackendImportOperations, conf.FormatBytes(stats.BackendImportBytes), FormatDuration(stats.BackendImportNanos), stats.BackendImportFallbacks)
	}
	fmt.Printf("backend stat: %d 次，耗时 %s；cache: hit %d，miss %d，读 %s（%s），写 %s（%s）\n",
		stats.BackendStatOperations, FormatDuration(stats.BackendStatNanos), stats.CacheHits, stats.CacheMisses,
		conf.FormatBytes(stats.CacheGetBytes), FormatDuration(stats.CacheGetNanos), conf.FormatBytes(stats.CachePutBytes), FormatDuration(stats.CachePutNanos))
	fmt.Printf("backend 读: %d 次/%s，耗时 %s；解压: %d 次/%s，耗时 %s\n",
		stats.BackendGetOperations, conf.FormatBytes(stats.BackendGetBytes), FormatDuration(stats.BackendGetNanos),
		stats.DecodeOperations, conf.FormatBytes(stats.DecodeBytes), FormatDuration(stats.DecodeNanos))
	if stats.LastError != "" {
		fmt.Printf("最后错误: %s (%s)\n", stats.LastError, stats.LastErrorAt.Format(time.RFC3339Nano))
	}
}

// PrintStatsBrief renders the compact daemon statistics.
func PrintStatsBrief(stats core.Stats) {
	fmt.Printf("挂载: %s  codec: %s  pending: %d jobs/%s  写入: %s  压缩: %s  backend: %s\n",
		stats.MountPoint, stats.CodecName, stats.QueuePendingJobs, conf.FormatBytes(stats.QueuePendingBytes),
		conf.FormatBytes(stats.WriteBytes), FormatRate(stats.EncodeBytes, stats.EncodeNanos), FormatRate(stats.BackendPutBytes, stats.BackendPutNanos))
}

// PrintLogEntry renders one diagnostic event.
func PrintLogEntry(entry core.LogEntry) {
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
		detail += " " + conf.FormatBytes(entry.Bytes)
	}
	if entry.DurationNanos != 0 {
		detail += " " + FormatDuration(entry.DurationNanos)
	}
	if entry.Error != "" {
		detail += " error=" + entry.Error
	}
	fmt.Printf("%s #%d %s\n", when, entry.Seq, detail)
}

// FormatDuration renders a diagnostic duration.
func FormatDuration(nanos int64) string {
	if nanos <= 0 {
		return "0s"
	}
	return (time.Duration(nanos)).String()
}

// FormatRate renders a byte throughput measured over the supplied duration.
func FormatRate(bytes, nanos int64) string {
	if bytes <= 0 || nanos <= 0 {
		return "0 B/s"
	}
	perSecond := float64(bytes) * float64(time.Second) / float64(nanos)
	return conf.FormatBytes(int64(perSecond)) + "/s"
}
