//go:build ignore

// Replay a bounded-memory dat/idx append trace on private native, core or FUSE
// storage. This tool never formats devices, removes data or uses existing mounts.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	cpfsfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/zeebo/xxh3"
	"golang.org/x/sys/unix"
)

type paths []string

func (p *paths) String() string     { return strings.Join(*p, ",") }
func (p *paths) Set(s string) error { *p = append(*p, s); return nil }

type config struct {
	Mode           string `json:"mode"`
	Output         string `json:"output"`
	Members        paths  `json:"members"`
	Spool          string `json:"spool"`
	Workers        int    `json:"workers"`
	Files          int    `json:"files_total"`
	FileMiB        int64  `json:"file_capacity_mib"`
	BatchMiB       int64  `json:"record_payload_mib"`
	BlockKiB       int64  `json:"write_block_kib"`
	RecordOverhead int64  `json:"record_overhead_bytes"`
	FileHeader     int64  `json:"file_header_bytes"`
	SyncBatches    int    `json:"records_per_dat_sync"`
	Seed           uint64 `json:"seed"`
	Profile        bool   `json:"independent_profile_replay"`
}

type trace struct {
	Records                                                int
	Batch, Block, Header, Overhead, DatBytes, PayloadBytes int64
}
type expected struct{ Dat, Index xxh3.Uint128 }
type buffers struct{ data, header, overhead []byte }

// Only the small position marker changes during replay; random filling and the
// full expected hash pass happen before timing. Caller buffers are reused only
// after WriteAt has returned, for every adapter.
func (b *buffers) tag(p []byte, file int, offset int64) []byte {
	var tag [16]byte
	binary.LittleEndian.PutUint64(tag[:8], uint64(file+1))
	binary.LittleEndian.PutUint64(tag[8:], uint64(offset))
	copy(p, tag[:])
	return p
}

func newBuffers(c config, t trace, worker int) buffers {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:8], c.Seed)
	binary.LittleEndian.PutUint64(seed[8:16], uint64(worker))
	rng := rand.NewChaCha8(seed)
	b := buffers{data: make([]byte, t.Block), header: make([]byte, t.Header), overhead: make([]byte, t.Overhead)}
	_, _ = rng.Read(b.data)
	_, _ = rng.Read(b.header)
	_, _ = rng.Read(b.overhead)
	return b
}

func indexRecord(file, record int, end int64) [17]byte {
	var p [17]byte
	binary.LittleEndian.PutUint64(p[:8], uint64(end))
	binary.LittleEndian.PutUint64(p[8:16], uint64(file)<<32|uint64(record))
	p[16] = 1
	return p
}

func expectedHashes(c config, t trace, bs []buffers) []expected {
	result := make([]expected, c.Files)
	for file := range c.Files {
		b := &bs[file%c.Workers]
		dat, idx := xxh3.New(), xxh3.New()
		offset := int64(0)
		if t.Header > 0 {
			_, _ = dat.Write(b.tag(b.header, file, offset))
			offset += t.Header
		}
		for record := range t.Records {
			for done := int64(0); done < t.Batch; {
				n := min(t.Block, t.Batch-done)
				_, _ = dat.Write(b.tag(b.data[:n], file, offset))
				offset += n
				done += n
			}
			if t.Overhead > 0 {
				_, _ = dat.Write(b.tag(b.overhead, file, offset))
				offset += t.Overhead
			}
			entry := indexRecord(file, record, offset)
			_, _ = idx.Write(entry[:])
		}
		result[file] = expected{Dat: dat.Sum128(), Index: idx.Sum128()}
	}
	return result
}

type dataFile interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Close() error
}
type coreFile struct {
	file *core.File
	ctx  context.Context
}

func (f coreFile) ReadAt(p []byte, off int64) (int, error)  { return f.file.ReadAt(f.ctx, p, off) }
func (f coreFile) WriteAt(p []byte, off int64) (int, error) { return f.file.WriteAt(f.ctx, p, off) }
func (f coreFile) Sync() error                              { return f.file.Sync(f.ctx, true) }
func (f coreFile) Close() error {
	// Match OS close/FUSE Release after the trace's explicit Sync calls. The
	// SDK's Close API would establish an additional metadata fsync boundary.
	if status := f.file.Release(context.Background()); status != 0 {
		return status
	}
	return nil
}

type storage struct {
	core    *core.FileSystem
	server  *gofuse.Server
	objects backend.Backend
	roots   []string
	ctx     context.Context
}

func openStorage(ctx context.Context, c config, dir, phase string) (_ *storage, err error) {
	s := &storage{ctx: ctx}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	for _, root := range c.Members {
		s.roots = append(s.roots, filepath.Join(root, phase))
	}
	if len(s.roots) == 0 {
		s.roots = []string{filepath.Join(dir, "files")}
	}
	if c.Mode == "native" {
		for _, root := range s.roots {
			if err := os.Mkdir(root, 0o700); err != nil {
				return nil, err
			}
		}
		return s, nil
	}
	if strings.HasSuffix(c.Mode, "array") {
		layout := backend.ArrayConfig{ID: filepath.Base(c.Output) + "-" + phase, Level: "raid0", Parallel: 8, TempDir: filepath.Join(c.Spool, phase)}
		for i, root := range s.roots {
			layout.Members = append(layout.Members, backend.MemberConfig{ID: fmt.Sprintf("member%d", i), Type: "local", Path: root})
		}
		s.objects, err = layout.Open(ctx)
	} else {
		s.objects, err = backend.NewLocal(s.roots[0])
	}
	if err != nil {
		return nil, err
	}
	s.core, err = core.New(option.Config{Metadata: &meta.Options{Path: filepath.Join(dir, "metadata.db"), Engine: "bbolt"}, Chunks: &chunk.Store{Backend: s.objects, Codec: codec.Raw{}}},
		option.WithChunkSize(4<<20), option.WithWorkers(32), option.WithWriteQueue(128), option.WithSyncBackend(true),
		option.WithRead(option.ReadConfig{CacheBytes: 512 << 20, Workers: 32, Ahead: 0}))
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(c.Mode, "fuse-") {
		mount := filepath.Join(dir, "mnt")
		if err := os.Mkdir(mount, 0o700); err != nil {
			return nil, err
		}
		s.server, err = cpfsfuse.Mount(s.core, mount, cpfsfuse.Options{Mount: gofuse.MountOptions{Name: "cpfs-profile", FsName: filepath.Base(c.Output)}})
		if err != nil {
			return nil, err
		}
		s.roots = []string{mount}
	}
	return s, nil
}

func (s *storage) Close() error {
	var err error
	if s.server != nil {
		if e := s.server.Unmount(); e != nil {
			return e
		} // Never close storage while its mount remains live.
		s.server.Wait()
		s.server = nil
	}
	if s.core != nil {
		err = s.core.Close()
		s.core = nil
	}
	if closer, ok := s.objects.(io.Closer); ok {
		err = errors.Join(err, closer.Close())
		s.objects = nil
	}
	return err
}

func (s *storage) file(file int, index, create bool) (dataFile, error) {
	suffix := "dat"
	if index {
		suffix = "idx"
	}
	name := fmt.Sprintf("file-%06d.%s", file, suffix)
	if s.core != nil && s.server == nil {
		var f *core.File
		var err error
		if create {
			f, err = s.core.CreateFile(s.ctx, 1, name, 0)
		} else {
			f, err = s.core.OpenFile(s.ctx, 1, name)
		}
		if err != nil {
			return nil, err
		}
		return coreFile{file: f, ctx: s.ctx}, nil
	}
	flag := os.O_RDONLY
	if create {
		flag = os.O_CREATE | os.O_EXCL | os.O_RDWR
	}
	return os.OpenFile(filepath.Join(s.roots[file%len(s.roots)], name), flag, 0o600)
}

type samples map[string][]int64

func (s samples) measure(ctx context.Context, label string, profile bool, fn func() error) error {
	started := time.Now()
	var err error
	if profile {
		pprof.Do(ctx, pprof.Labels("stage", label), func(context.Context) { err = fn() })
	} else {
		err = fn()
	}
	s[label] = append(s[label], time.Since(started).Nanoseconds())
	return err
}

func writeExact(f dataFile, p []byte, offset int64) error {
	n, err := f.WriteAt(p, offset)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return err
}

func writeOne(ctx context.Context, c config, t trace, b *buffers, s *storage, file int, timings samples, profile bool) (err error) {
	var dat, idx dataFile
	defer func() {
		if dat != nil {
			err = errors.Join(err, dat.Close())
		}
		if idx != nil {
			err = errors.Join(err, idx.Close())
		}
	}()
	err = timings.measure(ctx, "create", profile, func() error { var e error; dat, e = s.file(file, false, true); return e })
	if err != nil {
		return err
	}
	err = timings.measure(ctx, "create", profile, func() error { var e error; idx, e = s.file(file, true, true); return e })
	if err != nil {
		return err
	}
	offset := int64(0)
	write := func(p []byte) error {
		err := timings.measure(ctx, "dat.write", profile, func() error { return writeExact(dat, p, offset) })
		offset += int64(len(p))
		return err
	}
	if t.Header > 0 {
		if err := write(b.tag(b.header, file, offset)); err != nil {
			return err
		}
	}
	for record := range t.Records {
		for done := int64(0); done < t.Batch; {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := min(t.Block, t.Batch-done)
			if err := write(b.tag(b.data[:n], file, offset)); err != nil {
				return err
			}
			done += n
		}
		if t.Overhead > 0 {
			if err := write(b.tag(b.overhead, file, offset)); err != nil {
				return err
			}
		}
		entry := indexRecord(file, record, offset)
		if err := timings.measure(ctx, "idx.write", profile, func() error { return writeExact(idx, entry[:], int64(record)*17) }); err != nil {
			return err
		}
		if (record+1)%c.SyncBatches == 0 || record+1 == t.Records {
			if err := timings.measure(ctx, "dat.sync", profile, dat.Sync); err != nil {
				return err
			}
		}
	}
	if err := timings.measure(ctx, "idx.sync", profile, idx.Sync); err != nil {
		return err
	}
	if err := timings.measure(ctx, "dat.close", profile, dat.Close); err != nil {
		return err
	}
	dat = nil
	if err := timings.measure(ctx, "idx.close", profile, idx.Close); err != nil {
		return err
	}
	idx = nil
	return nil
}

func snapshot() map[string]any {
	result := map[string]any{}
	for _, name := range []string{"io", "stat"} {
		if p, e := os.ReadFile("/proc/self/" + name); e == nil {
			result["proc_"+name] = string(p)
		}
	}
	if p, e := os.ReadFile("/proc/diskstats"); e == nil {
		result["diskstats"] = string(p)
	}
	if p, e := os.ReadFile("/proc/loadavg"); e == nil {
		result["loadavg"] = strings.TrimSpace(string(p))
	}
	var r unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &r) == nil {
		result["rusage"] = map[string]any{"user_seconds": float64(r.Utime.Sec) + float64(r.Utime.Usec)/1e6, "system_seconds": float64(r.Stime.Sec) + float64(r.Stime.Usec)/1e6, "max_rss_kib": r.Maxrss, "voluntary_context_switches": r.Nvcsw, "involuntary_context_switches": r.Nivcsw, "minor_faults": r.Minflt, "major_faults": r.Majflt}
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	result["go_memory"] = map[string]any{"total_alloc": m.TotalAlloc, "heap_alloc": m.HeapAlloc, "mallocs": m.Mallocs, "num_gc": m.NumGC, "pause_total_ns": m.PauseTotalNs}
	return result
}

func latency(s samples) map[string]any {
	result := map[string]any{}
	for name, values := range s {
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		var sum int64
		for _, v := range values {
			sum += v
		}
		percentile := func(p float64) int64 { return values[max(0, int(math.Ceil(float64(len(values))*p))-1)] }
		result[name] = map[string]any{"count": len(values), "sum_seconds": float64(sum) / 1e9, "p50_ns": percentile(.50), "p95_ns": percentile(.95), "p99_ns": percentile(.99), "max_ns": values[len(values)-1], "samples_ns": values}
	}
	return result
}

func verify(s *storage, t trace, want []expected) error {
	buffer := make([]byte, 1<<20)
	for file, expected := range want {
		for _, index := range []bool{false, true} {
			f, err := s.file(file, index, false)
			if err != nil {
				return err
			}
			hash := xxh3.New()
			size := t.DatBytes
			digest := expected.Dat
			if index {
				size = int64(t.Records) * 17
				digest = expected.Index
			}
			n, e := io.CopyBuffer(hash, io.NewSectionReader(f, 0, size+1), buffer)
			err = errors.Join(e, f.Close())
			if err != nil {
				return err
			}
			if n != size || hash.Sum128() != digest {
				return fmt.Errorf("verification file=%d index=%v: bytes=%d want=%d hash=%v want=%v", file, index, n, size, hash.Sum128(), digest)
			}
		}
	}
	return nil
}

func startProfile(dir string) (func() error, error) {
	f, err := os.Create(filepath.Join(dir, "cpu.pprof"))
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	runtime.SetBlockProfileRate(1)
	previous := runtime.SetMutexProfileFraction(1)
	return func() error {
		pprof.StopCPUProfile()
		err := f.Close()
		runtime.SetBlockProfileRate(0)
		runtime.SetMutexProfileFraction(previous)
		for _, name := range []string{"block", "mutex"} {
			out, e := os.Create(filepath.Join(dir, name+".pprof"))
			if e != nil {
				err = errors.Join(err, e)
				continue
			}
			e = pprof.Lookup(name).WriteTo(out, 0)
			err = errors.Join(err, e, out.Close())
		}
		return err
	}, nil
}

func runPhase(ctx context.Context, c config, t trace, phase string, profile bool) (result map[string]any, err error) {
	dir := filepath.Join(c.Output, phase)
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	result = map[string]any{"profile": profile, "phase": phase, "completed": false}
	defer func() {
		if err != nil {
			result["completed"] = false
			result["error"] = err.Error()
		}
	}()
	s, err := openStorage(ctx, c, dir, phase)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	bs := make([]buffers, c.Workers)
	for i := range bs {
		bs[i] = newBuffers(c, t, i)
	}
	want := expectedHashes(c, t, bs)
	result["before"] = snapshot()
	if s.core != nil {
		result["core_before"] = s.core.StatsSnapshot()
	}
	stopProfile := func() error { return nil }
	if profile {
		stopProfile, err = startProfile(dir)
		if err != nil {
			return result, err
		}
	}
	stopped := false
	defer func() {
		if !stopped {
			err = errors.Join(err, stopProfile())
		}
	}()
	all := make([]samples, c.Workers)
	errs := make(chan error, c.Workers)
	var group sync.WaitGroup
	workctx, cancel := context.WithCancel(ctx)
	defer cancel()
	started := time.Now()
	for worker := range c.Workers {
		all[worker] = samples{}
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			defer func() {
				if p := recover(); p != nil {
					errs <- fmt.Errorf("worker %d panic: %v\n%s", worker, p, debug.Stack())
					cancel()
				}
			}()
			for file := worker; file < c.Files; file += c.Workers {
				if e := workctx.Err(); e != nil {
					errs <- e
					return
				}
				if e := writeOne(workctx, c, t, &bs[worker], s, file, all[worker], profile); e != nil {
					errs <- fmt.Errorf("worker %d file %d: %w", worker, file, e)
					cancel()
					return
				}
			}
		}(worker)
	}
	group.Wait()
	// Native file fsync does not persist a newly created directory entry.
	// Match the namespace confirmation included in core/FUSE file Syncs.
	if c.Mode == "native" {
		for _, root := range s.roots {
			err = errors.Join(err, all[0].measure(ctx, "namespace.sync", profile, func() error {
				directory, e := os.Open(root)
				if e != nil {
					return e
				}
				return errors.Join(directory.Sync(), directory.Close())
			}))
		}
	}
	wall := time.Since(started).Seconds()
	close(errs)
	for e := range errs {
		err = errors.Join(err, e)
	}
	result["wall_seconds"] = wall
	result["after"] = snapshot()
	if s.core != nil {
		stats := s.core.StatsSnapshot()
		result["core_after"] = stats
		if stats.QueuePendingJobs != 0 || stats.QueueErrors != 0 || stats.BackendPutErrors != 0 || stats.BackendGetErrors != 0 || stats.EncodeErrors != 0 || stats.LastError != "" {
			err = errors.Join(err, errors.New("core has pending work or storage errors after explicit Sync"))
		}
	}
	err = errors.Join(err, stopProfile())
	stopped = true
	merged := samples{}
	for _, sample := range all {
		for key, values := range sample {
			merged[key] = append(merged[key], values...)
		}
	}
	result["latency"] = latency(merged)
	datBytes := int64(c.Files) * t.DatBytes
	idxBytes := int64(c.Files*t.Records) * 17
	result["dat_bytes"] = datBytes
	result["idx_bytes"] = idxBytes
	result["payload_bytes"] = int64(c.Files) * t.PayloadBytes
	result["user_bytes"] = datBytes + idxBytes
	result["wall_user_mib_s"] = float64(datBytes+idxBytes) / (1 << 20) / wall
	if err != nil {
		return result, err
	}
	verification := time.Now()
	if err = verify(s, t, want); err != nil {
		return result, err
	}
	result["verification_seconds"] = time.Since(verification).Seconds()
	result["verified"] = true
	result["completed"] = true
	return result, nil
}

func claimEmpty(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("need ordinary empty directory: %s", path)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("refusing nonempty directory: %s", path)
	}
	return os.WriteFile(filepath.Join(path, "profile-storage-owner.json"), []byte("{\"kind\":\"compactfs-profile-storage-v1\"}\n"), 0o600)
}

func run() (err error) {
	var c config
	flag.StringVar(&c.Mode, "mode", "core-local", "native|core-local|core-array|fuse-local|fuse-array")
	flag.StringVar(&c.Output, "output", "", "new nonexistent evidence directory")
	flag.Var(&c.Members, "member", "repeatable fresh/empty member directory; native spreads files across members")
	flag.StringVar(&c.Spool, "spool", "", "fresh/empty spool directory; default output/spool")
	flag.IntVar(&c.Workers, "workers", 2, "independent append streams")
	flag.IntVar(&c.Files, "files", 16, "total dat/idx file pairs across all streams")
	flag.Int64Var(&c.FileMiB, "file-mib", 48, "dat capacity; only complete records are written")
	flag.Int64Var(&c.BatchMiB, "batch-mib", 16, "payload MiB per record")
	flag.Int64Var(&c.BlockKiB, "block-kib", 1024, "maximum payload WriteAt size in KiB")
	flag.Int64Var(&c.RecordOverhead, "record-overhead", 0, "extra bytes after each payload record; layout simulation only")
	flag.Int64Var(&c.FileHeader, "file-header", 0, "initial dat header bytes; layout simulation only")
	flag.IntVar(&c.SyncBatches, "sync-batches", 1, "records between dat Sync calls; final partial group also Syncs")
	flag.Uint64Var(&c.Seed, "seed", 20261111, "deterministic dataset seed shared across modes")
	flag.BoolVar(&c.Profile, "profile", false, "additional independent replay with CPU/block/mutex profiling")
	flag.Parse()
	if c.Output == "" || c.Workers < 1 || c.Files < 1 || c.FileMiB < 1 || c.BatchMiB < 1 || c.BlockKiB < 1 || c.SyncBatches < 1 || c.RecordOverhead < 0 || c.RecordOverhead > 1<<20 || c.FileHeader < 0 || c.FileHeader > 1<<20 || c.FileMiB > math.MaxInt64/(1<<20) || c.BatchMiB > math.MaxInt64/(1<<20) || c.BlockKiB > math.MaxInt64/1024 {
		return errors.New("need output, positive sizes/counts, and header/overhead in 0..1MiB")
	}
	switch c.Mode {
	case "native", "core-local", "core-array", "fuse-local", "fuse-array":
	default:
		return errors.New("unknown mode")
	}
	array := strings.HasSuffix(c.Mode, "array")
	if array && len(c.Members) < 2 {
		return errors.New("array needs at least two independent fresh members")
	}
	if !array && c.Mode != "native" && len(c.Members) > 1 {
		return errors.New("local mode accepts at most one member")
	}
	c.Output, err = filepath.Abs(c.Output)
	if err != nil {
		return err
	}
	if err = os.Mkdir(c.Output, 0o700); err != nil {
		return err
	}
	report := map[string]any{"tool": "compactfs-profile-storage-v1", "completed": false, "started_utc": time.Now().UTC().Format(time.RFC3339Nano), "go_version": runtime.Version(), "gomaxprocs": runtime.GOMAXPROCS(0), "argv": os.Args}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
		if err != nil {
			report["error"] = err.Error()
		}
		data, e := json.MarshalIndent(report, "", "  ")
		if e == nil {
			e = os.WriteFile(filepath.Join(c.Output, "report.json"), append(data, '\n'), 0o600)
		}
		err = errors.Join(err, e)
	}()
	if err = os.WriteFile(filepath.Join(c.Output, "owner.json"), []byte("{\"kind\":\"compactfs-profile-storage-v1\"}\n"), 0o600); err != nil {
		return err
	}
	for i, path := range c.Members {
		c.Members[i], err = filepath.Abs(path)
		if err != nil {
			return err
		}
		if err = claimEmpty(c.Members[i]); err != nil {
			return err
		}
	}
	if c.Spool == "" {
		c.Spool = filepath.Join(c.Output, "spool")
	}
	c.Spool, err = filepath.Abs(c.Spool)
	if err != nil {
		return err
	}
	if err = claimEmpty(c.Spool); err != nil {
		return err
	}
	t := trace{Batch: c.BatchMiB << 20, Block: c.BlockKiB << 10, Header: c.FileHeader, Overhead: c.RecordOverhead}
	t.Block = min(t.Block, t.Batch)
	t.Records = int(((c.FileMiB << 20) - t.Header) / (t.Batch + t.Overhead))
	if t.Records < 1 {
		return errors.New("file capacity does not fit one complete record")
	}
	t.PayloadBytes = int64(t.Records) * t.Batch
	t.DatBytes = t.Header + int64(t.Records)*(t.Batch+t.Overhead)
	report["config"] = c
	report["trace"] = t
	report["boundaries"] = map[string]any{"sequence": "dat header; per record: payload writes, overhead write, 17B idx append; dat Sync every sync-batches records; final idx Sync; close both files", "sync": "core File.Sync(ctx,true); FUSE os.File.Sync with syncBackend=true; native os.File.Sync. Core adapter closes via DataFile.Release, matching OS close/FUSE Release after explicit Sync, rather than SDK Close with its additional fsync. Final core shutdown is outside timing. Write/Sync/Close latency sums are per-call wall spans across workers, not additive elapsed time.", "wall": "all creates, writes, dat/idx Syncs and closes, plus native directory Sync/Close after workers finish; excludes random fill, expected hashing, read verification, snapshots and profiling startup/shutdown; creation of the isolated directories themselves is outside timing. Explicit confirmations are not a power-loss recovery test", "generator": "bounded worker*(block+header+overhead); unique 16B position marker update per write is included in wall but outside WriteAt call timing", "verify": "untimed full XXH3-128 for dat+idx, warm read through the same adapter; not a cold-read benchmark", "core": "bbolt, raw4MiB, decoded512MiB workers32 ahead0, writeWorkers32 queue128, syncBackend=true; no staging/encoded/history/backup", "fuse": "in-process private mount, default buffered kernel cache, MaxWrite=1MiB; actual backend requests may be split", "hardware": "shared host; diskstats include other activity. No drop_caches, device formatting or production mount access", "layout": "header/overhead bytes simulate offsets/counts only; not the real application record format"}
	if exe, e := os.Executable(); e == nil {
		if f, e := os.Open(exe); e == nil {
			h := sha256.New()
			_, e = io.Copy(h, f)
			_ = f.Close()
			if e == nil {
				report["binary_sha256"] = hex.EncodeToString(h.Sum(nil))
			}
		}
	}
	if build, ok := debug.ReadBuildInfo(); ok {
		report["build_info"] = build.String()
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	result, e := runPhase(ctx, c, t, "measure", false)
	report["benchmark"] = result
	if e != nil {
		return e
	}
	if c.Profile {
		result, e = runPhase(ctx, c, t, "profile", true)
		report["profile_replay"] = result
		if e != nil {
			return e
		}
	}
	report["completed"] = true
	fmt.Printf("%s: %.2f MiB/s, %.3fs, verified; %s\n", c.Mode, report["benchmark"].(map[string]any)["wall_user_mib_s"], report["benchmark"].(map[string]any)["wall_seconds"], filepath.Join(c.Output, "report.json"))
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
