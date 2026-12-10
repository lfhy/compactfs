//go:build ignore

// Independent SDK workload process for benchmark-multiwriter.py. Each process
// owns one session and writes one compact JSON result; raw operation samples do
// not leave the isolation directory.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type bucket struct {
	UpperUS int64 `json:"upper_us"`
	Count   int64 `json:"count"`
}

var resultOutput string

type latencyHistogram struct {
	counts      map[int64]int64
	maxUS       int64
	samples     []int64
	keepSamples bool
}

func newLatencyHistogram() *latencyHistogram {
	return &latencyHistogram{counts: make(map[int64]int64)}
}

func (h *latencyHistogram) add(d time.Duration) {
	us := d.Microseconds()
	if us < 1 {
		us = 1
	}
	if us > h.maxUS {
		h.maxUS = us
	}
	if h.keepSamples {
		h.samples = append(h.samples, us)
	}
	// About 2% relative bucket width, exact for the first 20 microseconds.
	var upper int64 = us
	if us > 20 {
		index := int64(math.Ceil(math.Log(float64(us)) / math.Log(1.02)))
		upper = int64(math.Ceil(math.Pow(1.02, float64(index))))
	}
	h.counts[upper]++
}

func (h *latencyHistogram) exactSamples() []int64 {
	out := append([]int64(nil), h.samples...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (h *latencyHistogram) buckets() []bucket {
	out := make([]bucket, 0, len(h.counts))
	for upper, count := range h.counts {
		out = append(out, bucket{UpperUS: upper, Count: count})
	}
	// Sparse result; the compact size keeps workers cheap to parse.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].UpperUS < out[j-1].UpperUS; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

type result struct {
	Action           string               `json:"action"`
	Worker           int                  `json:"worker"`
	Workers          int                  `json:"workers"`
	Requested        int                  `json:"requested"`
	Operations       int                  `json:"operations"`
	Failures         int                  `json:"failures"`
	Bytes            int64                `json:"bytes"`
	Pages            int64                `json:"pages,omitempty"`
	Entries          int64                `json:"entries,omitempty"`
	Checksum         string               `json:"checksum_sha256,omitempty"`
	ChecksumBytes    int64                `json:"checksum_bytes,omitempty"`
	Verified         int64                `json:"verified,omitempty"`
	ExecSeconds      float64              `json:"exec_seconds"`
	MeasurementSecs  float64              `json:"measurement_seconds"`
	MeasureStartNS   int64                `json:"measure_start_unix_ns,omitempty"`
	MeasureFinishNS  int64                `json:"measure_finish_unix_ns,omitempty"`
	TimedBytes       int64                `json:"timed_bytes,omitempty"`
	ListExpected     int64                `json:"list_expected,omitempty"`
	ListUnique       int64                `json:"list_unique,omitempty"`
	ListUniqueInodes int64                `json:"list_unique_inodes,omitempty"`
	CPUUserNS        int64                `json:"cpu_user_ns"`
	CPUSystemNS      int64                `json:"cpu_system_ns"`
	MaxRSSBytes      int64                `json:"max_rss_bytes"`
	GoNumGC          uint64               `json:"go_num_gc"`
	GoGCPauseNS      uint64               `json:"go_gc_pause_ns"`
	GoHeapAllocBytes uint64               `json:"go_heap_alloc_bytes"`
	GoHeapSysBytes   uint64               `json:"go_heap_sys_bytes"`
	Latency          []bucket             `json:"latency_buckets"`
	Latencies        []int64              `json:"latencies_us,omitempty"`
	MaxLatencyUS     int64                `json:"max_latency_us,omitempty"`
	Error            string               `json:"error,omitempty"`
	Checks           map[string]string    `json:"checks,omitempty"`
	WholeFileClose   *wholeFileCloseStats `json:"whole_file_close,omitempty"`
	FullReadback     bool                 `json:"full_readback,omitempty"`
	WriteBatch       *writeBatchStats     `json:"write_batch,omitempty"`
}

type wholeFileCloseStats struct {
	APIAvailable bool             `json:"api_available"`
	Attempts     int64            `json:"attempts"`
	Paths        map[string]int64 `json:"paths"`
	Outcomes     map[string]int64 `json:"outcomes"`
}

func newWholeFileCloseStats() *wholeFileCloseStats {
	return &wholeFileCloseStats{
		APIAvailable: true,
		Paths: map[string]int64{
			"combined": 0, "ordinary_fallback": 0, "create_lease_fallback": 0,
			"scalar_no_api": 0, "unknown": 0,
		},
		Outcomes: map[string]int64{
			"durable_closed": 0, "mapping_committed_close_pending": 0,
			"rejected": 0, "unknown": 0,
		},
	}
}

func (s *wholeFileCloseStats) record(path, outcome string) {
	s.Attempts++
	if path == "" {
		path = "unknown"
	}
	if outcome == "" {
		outcome = "unknown"
	}
	s.Paths[path]++
	s.Outcomes[outcome]++
}

// The workload retains the SDK's immutable capability and actual reply paths.
// Keeping these calls together also permits bounded worker tests without a cluster.
type wholeFileClient interface {
	HasWholeFileCloseBatch() bool
	CreateDataWriteClose(context.Context, uint64, string, []byte) (clusterfs.WholeFileCloseResult, error)
	CreateDataWriteCloseBatch(context.Context, uint64, []clusterfs.WholeFileWriteItem) ([]clusterfs.WholeFileCloseResult, error)
	Lookup(context.Context, uint64, string) (meta.Entry, error)
	OpenData(context.Context, uint64) (core.DataFile, error)
}

type writeBatchStats struct {
	CapabilityAvailable bool `json:"capability_available"`
	BatchK              int  `json:"batch_k"`
	RequestedRequests   int  `json:"requested_requests"`
	RequestedFiles      int  `json:"requested_files"`
	AttemptedRequests   int  `json:"attempted_requests"`
	AttemptedFiles      int  `json:"attempted_files"`
	SuccessfulRequests  int  `json:"successful_requests"`
	SuccessfulFiles     int  `json:"successful_files"`
	FailedRequests      int  `json:"failed_requests"`
	// A failed request conservatively fails all K files, even if a prefix committed.
	FailedFiles      int `json:"failed_files"`
	ReadbackFailures int `json:"readback_failures"`
}

type worker struct {
	client           *clusterfs.Client
	wholeClient      wholeFileClient
	fullReadback     bool
	writeBatch       *writeBatchStats
	action           string
	prefix           string
	dataset          string
	datasetWriters   int
	flat             bool
	worker           int
	workers          int
	start            int
	count            int
	payloadBytes     int
	batchK           int
	salt             uint64
	route            string
	renameFrom       string
	renameTo         string
	path             string
	sharedBytes      int64
	sampleEvery      int
	randomize        bool
	population       int
	barrier          string
	ctx              context.Context
	requested        int
	ops              int
	failures         int
	bytes            int64
	pages            int64
	entries          int64
	verified         int64
	hist             *latencyHistogram
	checkHash        hash.Hash
	checksumBytes    int64
	checks           map[string]string
	withLeaseCreates int64
	scalarCreates    int64
	dirCache         map[string]uint64
	measureStart     time.Time
	measureFinish    time.Time
	timedBytes       int64
	listExpected     int64
	listUnique       int64
	listUniqueInodes int64
	inodeList        string
	wholeFileClose   *wholeFileCloseStats
}

func run() (resultData result, runErr error) {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "client.json")
	route := flag.String("route", "proxy", "direct or proxy")
	action := flag.String("action", "", "workload action")
	prefix := flag.String("prefix", "", "unique directory prefix for created files")
	dataset := flag.String("dataset", "", "existing seed dataset directory prefix")
	datasetWriters := flag.Int("dataset-writers", 32, "seed writers used for a dataset")
	flat := flag.Bool("flat", false, "place created files directly under the volume root")
	workerIndex := flag.Int("worker", 0, "worker index")
	workerCount := flag.Int("workers", 1, "worker count")
	start := flag.Int("start", 0, "first global operation index")
	count := flag.Int("count", 0, "operation count")
	payloadBytes := flag.Int("payload-bytes", 64<<10, "deterministic payload bytes")
	batchK := flag.Int("batch-k", 8, "files per write_batch operation (1..8)")
	salt := flag.Uint64("salt", 1, "payload domain separation")
	renameFrom := flag.String("rename-from", "f", "source filename prefix")
	renameTo := flag.String("rename-to", "r", "destination filename prefix")
	sharedPath := flag.String("path", "", "shared correctness file name")
	sharedBytes := flag.Int64("shared-bytes", 32<<20, "shared file logical bytes")
	sampleEvery := flag.Int("sample-every", 0, "verify every Nth data operation, 0 disables per-op sampling")
	fullReadback := flag.Bool("full-readback", false, "write: verify every file after all timed writes; replaces per-op sampling")
	randomize := flag.Bool("randomize", false, "visit dataset files in a deterministic affine-random permutation")
	population := flag.Int("population", 0, "dataset population for randomized traversal; 0 means count*workers")
	barrier := flag.String("barrier", "", "coordination directory")
	resultPath := flag.String("result", "", "result JSON path")
	inodeList := flag.String("inode-list", "", "binary sorted list of observed inodes for global list validation")
	timeout := flag.Duration("timeout", 6*time.Hour, "whole worker deadline")
	coalesceWindowUS := flag.Int("whole-file-coalesce-window-us", 0, "opt-in scalar whole-file coalescing window in microseconds (0 disables)")
	coalesceMax := flag.Int("whole-file-coalesce-max", 8, "whole-file coalescing group cap (2..8)")
	concurrency := flag.Int("concurrency", 1, "write-only goroutines sharing this Client (1..64)")
	latencySamples := flag.Bool("latency-samples", false, "retain exact per-operation microsecond samples (at most 100000 per worker)")
	flag.Parse()
	resultOutput = *resultPath
	resultData = result{
		Action: *action, Worker: *workerIndex, Workers: *workerCount, Requested: *count,
		Latency: []bucket{}, Checks: make(map[string]string),
	}
	fail := func(err error) (result, error) {
		if err == nil {
			err = errors.New("unknown workload failure")
		}
		resultData.Error = err.Error()
		return resultData, err
	}
	if *server == "" || *credentials == "" || *action == "" || *barrier == "" || *resultPath == "" ||
		*workerCount < 1 || *workerIndex < 0 || *workerIndex >= *workerCount || *count < 0 || *payloadBytes < 0 ||
		*payloadBytes > 8<<20 || *sampleEvery < 0 || *population < 0 || *count > 1_000_000 || *population > 1_000_000 ||
		*batchK < 1 || *batchK > 8 || *coalesceWindowUS < 0 || *coalesceWindowUS > 25_000 ||
		*coalesceMax < 2 || *coalesceMax > 8 || *concurrency < 1 || *concurrency > 64 {
		return fail(errors.New("invalid or missing worker argument"))
	}
	if *latencySamples && *count > 100_000 {
		return fail(errors.New("-latency-samples supports at most 100000 operations per worker"))
	}
	if *action != "list" && *action != "prepare_shared" && *action != "verify_shared" && *action != "range_write" &&
		*action != "delete_shared" && *count < 1 {
		return fail(errors.New("non-list actions require a positive count"))
	}
	if (*action == "range_write" || *action == "verify_shared" || *action == "prepare_shared") && *sharedPath == "" {
		return fail(errors.New("shared file actions require -path"))
	}
	if *action == "list" && *inodeList == "" {
		return fail(errors.New("list requires -inode-list for cross-worker validation"))
	}
	if *fullReadback && *action != "write" {
		return fail(errors.New("-full-readback is only valid for write"))
	}
	if *action == "write_batch" && (*count > 1_000_000 / *batchK || !*flat) {
		return fail(errors.New("write_batch requires flat placement and at most 1000000 files"))
	}
	if *concurrency > 1 && *action != "write" {
		return fail(errors.New("-concurrency > 1 is only valid for the write action"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	cfg, err := cluster.LoadConfig(*credentials)
	if err != nil {
		return fail(err)
	}
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: *server, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID,
		AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey,
		NamespaceID: cfg.NamespaceID, DataRoute: *route,
	})
	if err != nil {
		return fail(err)
	}
	defer func() { runErr = errors.Join(runErr, client.Close()) }()
	if *population == 0 {
		*population = *count * *workerCount
	}
	hist := newLatencyHistogram()
	hist.keepSamples = *latencySamples
	w := &worker{client: client, wholeClient: client, fullReadback: *fullReadback, action: *action, prefix: *prefix, dataset: *dataset, datasetWriters: *datasetWriters,
		flat:   *flat,
		worker: *workerIndex, workers: *workerCount, start: *start, count: *count, payloadBytes: *payloadBytes,
		batchK: *batchK,
		salt:   *salt, route: *route, renameFrom: *renameFrom, renameTo: *renameTo, path: *sharedPath,
		sharedBytes: *sharedBytes, sampleEvery: *sampleEvery, randomize: *randomize, population: *population,
		barrier: *barrier, ctx: ctx, requested: *count,
		inodeList: *inodeList,
		hist:      hist, checks: make(map[string]string), dirCache: make(map[string]uint64)}
	if *coalesceWindowUS > 0 {
		if err := client.EnableWholeFileCoalescing(time.Duration(*coalesceWindowUS)*time.Microsecond, *coalesceMax); err != nil {
			return fail(fmt.Errorf("enable whole-file coalescing: %w", err))
		}
		w.checks["whole_file_coalescing"] = fmt.Sprintf("window_us=%d max=%d", *coalesceWindowUS, *coalesceMax)
	}
	if *concurrency > 1 {
		w.checks["client_threads"] = strconv.Itoa(*concurrency)
	}
	if client.HasCreateWithLease() && *action == "write" {
		w.checks["create_data_path"] = "create_data_with_lease"
	} else {
		w.checks["create_data_path"] = "scalar_create_data"
	}
	if *action == "write" || *action == "write_batch" {
		w.wholeFileClose = newWholeFileCloseStats()
	}
	if *action == "write_batch" {
		w.checks["write_batch_k"] = strconv.Itoa(*batchK)
		w.checks["write_batch_action"] = "one CreateDataWriteCloseBatch per operation; operations count files"
	}
	if w.randomize {
		w.checks["query_pattern"] = "deterministic-affine-random"
		w.checks["population"] = strconv.Itoa(w.population)
	}

	if err = os.WriteFile(filepath.Join(*barrier, fmt.Sprintf("ready-%d", *workerIndex)), []byte("ready\n"), 0600); err != nil {
		return fail(err)
	}
	if err = waitFile(ctx, filepath.Join(*barrier, "start")); err != nil {
		return fail(err)
	}
	started := time.Now()
	err = w.executeConcurrent(*concurrency)
	resultData.ExecSeconds = time.Since(started).Seconds()
	if !w.measureStart.IsZero() {
		resultData.MeasurementSecs = w.measureFinish.Sub(w.measureStart).Seconds()
		resultData.MeasureStartNS = w.measureStart.UnixNano()
		resultData.MeasureFinishNS = w.measureFinish.UnixNano()
	}
	resultData.Operations = w.ops
	if *action == "write_batch" {
		resultData.Requested = *count * *batchK
	}
	resultData.Failures = w.failures
	resultData.Bytes = w.bytes
	resultData.Pages = w.pages
	resultData.Entries = w.entries
	resultData.Verified = w.verified
	resultData.TimedBytes = w.timedBytes
	resultData.ListExpected = w.listExpected
	resultData.ListUnique = w.listUnique
	resultData.ListUniqueInodes = w.listUniqueInodes
	resultData.ChecksumBytes = w.checksumBytes
	w.checks["create_data_with_lease_files"] = strconv.FormatInt(w.withLeaseCreates, 10)
	w.checks["scalar_create_data_files"] = strconv.FormatInt(w.scalarCreates, 10)
	if w.checkHash != nil {
		resultData.Checksum = hex.EncodeToString(w.checkHash.Sum(nil))
	}
	resultData.Latency = w.hist.buckets()
	resultData.Latencies = w.hist.exactSamples()
	if *latencySamples {
		w.checks["latency_samples"] = "exact per-operation microsecond samples retained until this worker process exits"
	}
	resultData.MaxLatencyUS = w.hist.maxUS
	resultData.Checks = w.checks
	resultData.WholeFileClose = w.wholeFileClose
	resultData.FullReadback = w.fullReadback || *action == "write_batch"
	resultData.WriteBatch = w.writeBatch
	resultData.CPUUserNS, resultData.CPUSystemNS, resultData.MaxRSSBytes = processUsage()
	resultData.GoNumGC, resultData.GoGCPauseNS, resultData.GoHeapAllocBytes, resultData.GoHeapSysBytes = runtimeUsage()
	if err != nil {
		resultData.Error = err.Error()
		return resultData, err
	}
	return resultData, nil
}

func waitFile(ctx context.Context, path string) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func syncSetupBarrier(ctx context.Context, barrier string, worker, workers int) error {
	if barrier == "" {
		return errors.New("sync setup barrier directory is empty")
	}
	if workers < 1 || worker < 0 || worker >= workers {
		return fmt.Errorf("invalid sync setup barrier worker=%d workers=%d", worker, workers)
	}
	readyPath := filepath.Join(barrier, fmt.Sprintf("sync-setup-ready-%d", worker))
	if err := os.WriteFile(readyPath, []byte("ready\n"), 0600); err != nil {
		return fmt.Errorf("publish sync setup ready: %w", err)
	}
	observeFailure := func() error {
		for peer := 0; peer < workers; peer++ {
			path := filepath.Join(barrier, fmt.Sprintf("sync-setup-failed-%d", peer))
			body, err := os.ReadFile(path)
			if err == nil {
				return fmt.Errorf("peer %d sync setup failed: %s", peer, strings.TrimSpace(string(body)))
			}
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	if worker == 0 {
		for peer := 1; peer < workers; peer++ {
			ticker := time.NewTicker(5 * time.Millisecond)
			for {
				if err := observeFailure(); err != nil {
					ticker.Stop()
					return err
				}
				if _, err := os.Stat(filepath.Join(barrier, fmt.Sprintf("sync-setup-ready-%d", peer))); err == nil {
					break
				} else if !errors.Is(err, os.ErrNotExist) {
					ticker.Stop()
					return err
				}
				select {
				case <-ctx.Done():
					ticker.Stop()
					return ctx.Err()
				case <-ticker.C:
				}
			}
			ticker.Stop()
		}
		if err := os.WriteFile(filepath.Join(barrier, "sync-setup-go"), []byte("go\n"), 0600); err != nil {
			return fmt.Errorf("publish sync setup go: %w", err)
		}
		return nil
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := observeFailure(); err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(barrier, "sync-setup-go")); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func processUsage() (userNS, systemNS, maxRSSBytes int64) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err == nil {
		userNS = usage.Utime.Nano()
		systemNS = usage.Stime.Nano()
		maxRSSBytes = usage.Maxrss * 1024
	}
	return
}

func runtimeUsage() (numGC, pauseNS, heapAlloc, heapSys uint64) {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	numGC, pauseNS, heapAlloc, heapSys = uint64(stats.NumGC), uint64(stats.PauseTotalNs), stats.HeapAlloc, stats.HeapSys
	return
}

func (w *worker) execute() error {
	switch w.action {
	case "create", "seed_meta":
		return w.createEmpty()
	case "seed_data", "write", "chunk_write":
		return w.writeNew()
	case "write_batch":
		return w.writeBatchNew()
	case "sync":
		return w.syncOnly()
	case "sync_reopen":
		return w.syncReopen()
	case "lookup":
		return w.lookupOnly()
	case "stat":
		return w.statOnly()
	case "open":
		return w.openOnly()
	case "list":
		return w.list()
	case "random_read":
		return w.readExisting()
	case "random_write":
		return w.writeExisting()
	case "append":
		return w.appendExisting()
	case "rename":
		return w.renameFiles()
	case "cas_rename":
		return w.casRenameFiles()
	case "cas_race":
		return w.casRace()
	case "delete", "cleanup":
		return w.deleteFiles()
	case "remove_dirs":
		return w.removeDirectories()
	case "verify_dataset":
		return w.verifyDataset()
	case "prepare_shared":
		return w.prepareShared()
	case "range_write":
		return w.rangeWrite()
	case "verify_shared":
		return w.verifyShared()
	case "delete_shared":
		return w.deleteShared()
	default:
		return fmt.Errorf("unknown action %q", w.action)
	}
}

// executeConcurrent runs the same worker range as N goroutines that share one
// Client. This is the deployment shape of a FUSE/Afero mount: many concurrent
// application requests cross one SDK connection, so an opt-in per-Client lane
// can actually see peers. Each shard keeps disjoint indices and its own
// statistics; counters and latency buckets are merged afterwards.
func (w *worker) executeConcurrent(threads int) error {
	if threads <= 1 || w.count < threads {
		return w.execute()
	}
	shards := make([]*worker, threads)
	for index := 0; index < threads; index++ {
		start := w.count * index / threads
		end := w.count * (index + 1) / threads
		shard := *w
		shard.start = w.start + start
		shard.count = end - start
		shard.requested = shard.count
		shard.hist = newLatencyHistogram()
		shard.checks = make(map[string]string)
		shard.dirCache = make(map[string]uint64)
		shard.checkHash = nil
		if w.wholeFileClose != nil {
			shard.wholeFileClose = newWholeFileCloseStats()
		}
		shards[index] = &shard
	}
	errs := make([]error, threads)
	var wg sync.WaitGroup
	for index, shard := range shards {
		wg.Add(1)
		go func(index int, shard *worker) {
			defer wg.Done()
			errs[index] = shard.execute()
		}(index, shard)
	}
	wg.Wait()
	for _, shard := range shards {
		w.mergeShard(shard)
	}
	return errors.Join(errs...)
}

// mergeShard folds one concurrent shard into the owning worker. Name ranges are
// disjoint, so counters add; the process checksum binds each shard digest in
// shard order so the combined value stays deterministic.
func (w *worker) mergeShard(shard *worker) {
	w.ops += shard.ops
	w.failures += shard.failures
	w.bytes += shard.bytes
	w.pages += shard.pages
	w.entries += shard.entries
	w.verified += shard.verified
	w.timedBytes += shard.timedBytes
	w.checksumBytes += shard.checksumBytes
	w.withLeaseCreates += shard.withLeaseCreates
	w.scalarCreates += shard.scalarCreates
	w.listExpected += shard.listExpected
	w.listUnique += shard.listUnique
	w.listUniqueInodes += shard.listUniqueInodes
	if shard.checkHash != nil {
		if w.checkHash == nil {
			w.checkHash = sha256.New()
		}
		_, _ = w.checkHash.Write(shard.checkHash.Sum(nil))
	}
	for key, value := range shard.hist.counts {
		w.hist.counts[key] += value
	}
	w.hist.samples = append(w.hist.samples, shard.hist.samples...)
	if shard.hist.maxUS > w.hist.maxUS {
		w.hist.maxUS = shard.hist.maxUS
	}
	for key, value := range shard.checks {
		w.checks[key] = value
	}
	if w.wholeFileClose != nil && shard.wholeFileClose != nil {
		w.wholeFileClose.Attempts += shard.wholeFileClose.Attempts
		for key, value := range shard.wholeFileClose.Paths {
			w.wholeFileClose.Paths[key] += value
		}
		for key, value := range shard.wholeFileClose.Outcomes {
			w.wholeFileClose.Outcomes[key] += value
		}
	}
	if !shard.measureStart.IsZero() && (w.measureStart.IsZero() || shard.measureStart.Before(w.measureStart)) {
		w.measureStart = shard.measureStart
	}
	if shard.measureFinish.After(w.measureFinish) {
		w.measureFinish = shard.measureFinish
	}
	for name, inode := range shard.dirCache {
		if _, ok := w.dirCache[name]; !ok {
			w.dirCache[name] = inode
		}
	}
}

func (w *worker) createdDirName(index int) string {
	if w.flat {
		return ""
	}
	if w.datasetWriters < 1 {
		return fmt.Sprintf("%s-w00", w.prefix)
	}
	return fmt.Sprintf("%s-w%02d", w.prefix, index%w.datasetWriters)
}

func (w *worker) createdName(index int) string {
	if w.flat {
		return fmt.Sprintf("%s-f%010d", w.prefix, index)
	}
	if w.datasetWriters < 1 {
		return fmt.Sprintf("f%010d", index)
	}
	return fmt.Sprintf("f%010d", index/w.datasetWriters)
}

func (w *worker) ensureCreatedDir(name string) (meta.Entry, error) {
	if w.flat && name == "" {
		return meta.Entry{Inode: 1, Name: "", Kind: meta.KindDirectory}, nil
	}
	if inode, ok := w.dirCache[name]; ok {
		return meta.Entry{Inode: inode, Name: name, Kind: meta.KindDirectory}, nil
	}
	entry, err := w.client.Create(w.ctx, 1, name, meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		entry, err = w.client.Lookup(w.ctx, 1, name)
	}
	if err != nil {
		return meta.Entry{}, err
	}
	if entry.Kind != meta.KindDirectory {
		return meta.Entry{}, fmt.Errorf("%s is not a directory", name)
	}
	w.dirCache[name] = entry.Inode
	return entry, nil
}

func (w *worker) datasetRef(index int) (string, string) {
	if w.flat {
		return "", fmt.Sprintf("%s-f%010d", w.dataset, index)
	}
	if w.datasetWriters < 1 {
		return "", ""
	}
	return fmt.Sprintf("%s-w%02d", w.dataset, index%w.datasetWriters), fmt.Sprintf("f%010d", index/w.datasetWriters)
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// dataIndex is a deterministic affine permutation of the dataset population.
// Full read/write stages cover every file exactly once, but in reproducible
// random order rather than one contiguous range per process.
func (w *worker) dataIndex(logical int) int {
	if !w.randomize || w.population <= 1 {
		return logical
	}
	multiplier := int(w.salt%uint64(w.population-1)) + 1
	for gcd(multiplier, w.population) != 1 {
		multiplier++
		if multiplier >= w.population {
			multiplier = 1
		}
	}
	offset := int((w.salt >> 32) % uint64(w.population))
	return (logical*multiplier + offset) % w.population
}

func (w *worker) lookupDirName(name string) (meta.Entry, error) {
	if w.flat && name == "" {
		return meta.Entry{Inode: 1, Name: "", Kind: meta.KindDirectory}, nil
	}
	if inode, ok := w.dirCache[name]; ok {
		return meta.Entry{Inode: inode, Name: name, Kind: meta.KindDirectory}, nil
	}
	entry, err := w.client.Lookup(w.ctx, 1, name)
	if err != nil {
		return meta.Entry{}, err
	}
	if entry.Kind != meta.KindDirectory {
		return meta.Entry{}, fmt.Errorf("%s is not a directory", name)
	}
	w.dirCache[name] = entry.Inode
	return entry, nil
}

func (w *worker) op(fn func() error) error {
	started := time.Now()
	if w.measureStart.IsZero() {
		w.measureStart = started
	}
	err := fn()
	elapsed := time.Since(started)
	w.measureFinish = time.Now()
	if err != nil {
		w.failures++
		return err
	}
	w.ops++
	w.hist.add(elapsed)
	return nil
}

func (w *worker) opBytes(moved int64, fn func() error) error {
	if err := w.op(fn); err != nil {
		return err
	}
	w.timedBytes += moved
	return nil
}

func (w *worker) createEmpty() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dir, err := w.ensureCreatedDir(w.createdDirName(index))
		if err != nil {
			return err
		}
		name := w.createdName(index)
		if err := w.op(func() error {
			entry, err := w.client.Create(w.ctx, dir.Inode, name, meta.KindFile, 0644, 0, 0)
			if err == nil && (entry.Inode == 0 || entry.Kind != meta.KindFile || entry.Name != name) {
				return fmt.Errorf("create returned mismatched entry %+v", entry)
			}
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func fillPayload(buffer []byte, seed uint64) {
	state := seed
	for i := 0; i+8 <= len(buffer); i += 8 {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		binary.LittleEndian.PutUint64(buffer[i:i+8], z)
	}
	for i := len(buffer) &^ 7; i < len(buffer); i++ {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		buffer[i] = byte(z)
	}
}

func payload(index int, size int, salt uint64) []byte {
	data := make([]byte, size)
	fillPayload(data, salt^uint64(index+1)*0xd6e8feb86659fd93)
	return data
}

func (w *worker) createData(parent uint64, name string, size int64) (core.DataFile, error) {
	// Seeding and other non-target actions retain their historical scalar
	// create semantics. Only the measured new-file write action invokes the
	// optional combined create/lease API; older servers still fall back inside
	// that method before any proposal.
	var file core.DataFile
	var err error
	if w.action == "write" {
		file, err = w.client.CreateDataWithLease(w.ctx, parent, name, size)
	} else {
		file, err = w.client.CreateData(w.ctx, parent, name, size)
	}
	if err == nil {
		if leased, ok := file.(interface{ HasFirstWriteLease() bool }); ok && leased.HasFirstWriteLease() {
			w.withLeaseCreates++
		} else {
			w.scalarCreates++
		}
	}
	return file, err
}

func (w *worker) writeNew() error {
	if w.checkHash == nil {
		w.checkHash = sha256.New()
	}
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dir, err := w.ensureCreatedDir(w.createdDirName(index))
		if err != nil {
			return err
		}
		name := w.createdName(index)
		body := payload(index, w.payloadBytes, w.salt)
		if err := w.opBytes(int64(len(body)), func() error {
			if w.action == "write" {
				result, err := w.wholeFileAccess().CreateDataWriteClose(w.ctx, dir.Inode, name, body)
				w.wholeFileClose.record(string(result.Path), string(result.Outcome))
				if err != nil {
					return err
				}
				if !result.Closed || result.Outcome != clusterfs.WholeFileCloseDurableClosed {
					return fmt.Errorf("whole-file write did not confirm durable close: outcome=%s closed=%t path=%s", result.Outcome, result.Closed, result.Path)
				}
				return nil
			}
			file, err := w.createData(dir.Inode, name, int64(len(body)))
			if err != nil {
				return err
			}
			n, writeErr := file.WriteAt(w.ctx, body, 0)
			if writeErr == nil && n != len(body) {
				writeErr = io.ErrShortWrite
			}
			if writeErr == nil {
				writeErr = file.Sync(w.ctx, true)
			}
			closeErr := file.Close(w.ctx)
			return errors.Join(writeErr, closeErr)
		}); err != nil {
			return err
		}
		w.bytes += int64(len(body))
		_, _ = w.checkHash.Write(body)
		w.checksumBytes += int64(len(body))
		if !w.fullReadback && w.sampleEvery > 0 && i%w.sampleEvery == 0 {
			if err := w.verifyFile(dir.Inode, name, body); err != nil {
				return err
			}
			w.verified++
		}
	}
	if w.fullReadback {
		return w.readbackCreated(1)
	}
	return nil
}

func (w *worker) writeBatchNew() error {
	k := w.batchK
	if k < 1 || k > 8 {
		return errors.New("invalid write_batch width")
	}
	w.writeBatch = &writeBatchStats{
		CapabilityAvailable: w.wholeFileAccess().HasWholeFileCloseBatch(), BatchK: k,
		RequestedRequests: w.count, RequestedFiles: w.count * k,
	}
	// Refuse before even creating a parent: the SDK may otherwise fall back
	// to K scalar writes while returning the same per-file combined path.
	if !w.writeBatch.CapabilityAvailable {
		return errors.New("write_batch requires immutable HasWholeFileCloseBatch capability")
	}
	if w.checkHash == nil {
		w.checkHash = sha256.New()
	}
	for i := 0; i < w.count; i++ {
		batchIndex := w.start + i
		first := batchIndex * k
		dir, err := w.ensureCreatedDir(w.createdDirName(first))
		if err != nil {
			return err
		}
		items := make([]clusterfs.WholeFileWriteItem, k)
		bodies := make([][]byte, k)
		total := 0
		for offset := 0; offset < k; offset++ {
			index := first + offset
			body := payload(index, w.payloadBytes, w.salt)
			bodies[offset] = body
			total += len(body)
			items[offset] = clusterfs.WholeFileWriteItem{Name: w.createdName(index), Body: body}
		}
		w.writeBatch.AttemptedRequests++
		w.writeBatch.AttemptedFiles += k
		if err := w.opBytes(int64(total), func() error {
			results, err := w.wholeFileAccess().CreateDataWriteCloseBatch(w.ctx, dir.Inode, items)
			for _, result := range results {
				w.wholeFileClose.record(string(result.Path), string(result.Outcome))
			}
			if err != nil {
				return err
			}
			if len(results) != k {
				return fmt.Errorf("write_batch returned %d results, want %d", len(results), k)
			}
			for offset, result := range results {
				if !result.Closed || result.Outcome != clusterfs.WholeFileCloseDurableClosed {
					return fmt.Errorf("write_batch item %d did not confirm durable close: outcome=%s closed=%t path=%s",
						offset, result.Outcome, result.Closed, result.Path)
				}
				if result.Path != clusterfs.WholeFileClosePathCombined {
					return fmt.Errorf("write_batch item %d used %s instead of the combined path", offset, result.Path)
				}
			}
			return nil
		}); err != nil {
			w.writeBatch.FailedRequests++
			w.writeBatch.FailedFiles += k
			return err
		}
		w.writeBatch.SuccessfulRequests++
		w.writeBatch.SuccessfulFiles += k
		w.ops += k - 1
		w.bytes += int64(total)
		w.checksumBytes += int64(total)
		for _, body := range bodies {
			_, _ = w.checkHash.Write(body)
		}
	}
	return w.readbackCreated(k)
}

func (w *worker) wholeFileAccess() wholeFileClient {
	if w.wholeClient != nil {
		return w.wholeClient
	}
	return w.client
}

// Full verification starts only after the last timed write has finished. It
// never calls op/opBytes, so the write window and latency samples stay intact.
func (w *worker) readbackCreated(k int) error {
	for i := 0; i < w.count; i++ {
		first := (w.start + i) * k
		dir, err := w.ensureCreatedDir(w.createdDirName(first))
		if err != nil {
			return err
		}
		for offset := 0; offset < k; offset++ {
			index := first + offset
			if err := w.verifyFile(dir.Inode, w.createdName(index), payload(index, w.payloadBytes, w.salt)); err != nil {
				if w.writeBatch != nil {
					w.writeBatch.ReadbackFailures++
				}
				return fmt.Errorf("%s readback %d: %w", w.action, index, err)
			}
			w.verified++
		}
	}
	return nil
}

func (w *worker) verifyFile(parent uint64, name string, want []byte) error {
	entry, err := w.wholeFileAccess().Lookup(w.ctx, parent, name)
	if err != nil {
		return err
	}
	file, err := w.wholeFileAccess().OpenData(w.ctx, entry.Inode)
	if err != nil {
		return err
	}
	got := make([]byte, len(want))
	n, readErr := file.ReadAt(w.ctx, got, 0)
	closeErr := file.Close(w.ctx)
	if readErr == io.EOF {
		readErr = nil
	}
	if readErr == nil && n != len(want) {
		readErr = io.ErrUnexpectedEOF
	}
	if readErr == nil && !bytes.Equal(got, want) {
		readErr = errors.New("checksum payload mismatch")
	}
	return errors.Join(readErr, closeErr)
}

func (w *worker) syncOnly() (err error) {
	files := make([]core.DataFile, 0, w.count)
	defer func() {
		if err != nil && w.measureStart.IsZero() {
			path := filepath.Join(w.barrier, fmt.Sprintf("sync-setup-failed-%d", w.worker))
			_ = os.WriteFile(path, []byte(err.Error()+"\n"), 0600)
		}
	}()
	closeAll := func() error {
		var err error
		for _, file := range files {
			err = errors.Join(err, file.Close(w.ctx))
		}
		return err
	}
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dir, err := w.ensureCreatedDir(w.createdDirName(index))
		if err != nil {
			w.failures++
			_ = closeAll()
			return err
		}
		name := w.createdName(index)
		body := payload(index, w.payloadBytes, w.salt)
		file, err := w.createData(dir.Inode, name, int64(len(body)))
		if err != nil {
			w.failures++
			_ = closeAll()
			return err
		}
		n, err := file.WriteAt(w.ctx, body, 0)
		if err == nil && n != len(body) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = file.Sync(w.ctx, false)
		}
		if err != nil {
			w.failures++
			_ = file.Close(w.ctx)
			_ = closeAll()
			return err
		}
		w.bytes += int64(len(body))
		files = append(files, file)
	}
	if err := syncSetupBarrier(w.ctx, w.barrier, w.worker, w.workers); err != nil {
		_ = closeAll()
		return err
	}
	w.checks["sync_setup_barrier"] = "all workers completed Create/Write/Sync(false) setup before timed Sync(true)"
	for _, file := range files {
		if err := w.opBytes(int64(w.payloadBytes), func() error { return file.Sync(w.ctx, true) }); err != nil {
			_ = closeAll()
			return err
		}
	}
	return closeAll()
}

// syncReopen is the adapter-normalized counterpart of opening each file,
// calling fsync, and closing it again. Lookup, OpenData, the backend-confirmed
// File.Sync(true), and Close all stay inside the timed operation so this stage
// is not the setup-only barrier measured by the older "sync" action.
func (w *worker) syncReopen() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dirName, name := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		if err := w.opBytes(0, func() error {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			syncErr := file.Sync(w.ctx, true)
			closeErr := file.Close(w.ctx)
			return errors.Join(syncErr, closeErr)
		}); err != nil {
			return fmt.Errorf("sync_reopen %s: %w", name, err)
		}
		if i%1024 == 0 {
			w.verified++
		}
	}
	return nil
}

func (w *worker) lookupOnly() error {
	for i := 0; i < w.count; i++ {
		dirName, name := w.datasetRef(w.start + i)
		if err := w.op(func() error {
			dir, err := w.lookupDirName(dirName)
			if err != nil {
				return err
			}
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err == nil && (entry.Kind != meta.KindFile || entry.Name != name) {
				return fmt.Errorf("lookup returned %s/%v", entry.Name, entry.Kind)
			}
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *worker) statOnly() error {
	for i := 0; i < w.count; i++ {
		dirName, name := w.datasetRef(w.start + i)
		if err := w.op(func() error {
			dir, err := w.lookupDirName(dirName)
			if err != nil {
				return err
			}
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			attr, err := w.client.GetAttr(w.ctx, entry.Inode)
			if err == nil && attr.Inode != entry.Inode {
				return fmt.Errorf("stat inode mismatch")
			}
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *worker) openOnly() error {
	for i := 0; i < w.count; i++ {
		dirName, name := w.datasetRef(w.start + i)
		if err := w.op(func() error {
			dir, err := w.lookupDirName(dirName)
			if err != nil {
				return err
			}
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			return file.Close(w.ctx)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *worker) list() error {
	if w.flat && w.workers != 1 {
		return errors.New("flat list requires exactly one reader because the SDK cursor is directory-global")
	}
	if w.population < 1 || w.population > 1_000_000 {
		return errors.New("list requires a bounded population")
	}
	seen := make([]uint64, (w.population+63)/64)
	seenInodes := make(map[uint64]struct{}, w.population)
	unique := 0
	listDirectory := func(dir meta.Entry, directory int) error {
		cursor := ""
		for {
			done := false
			err := w.op(func() error {
				entries, err := w.client.ReadDirectory(w.ctx, dir.Inode, cursor, 256)
				if err != nil {
					return err
				}
				if len(entries) == 0 {
					done = true
					return nil
				}
				for _, entry := range entries {
					if entry.Kind != meta.KindFile {
						return fmt.Errorf("list returned non-regular entry %q kind=%v", entry.Name, entry.Kind)
					}
					if entry.Inode == 0 {
						return fmt.Errorf("list returned zero inode for %q", entry.Name)
					}
					index, ok := w.parseListIndex(entry.Name, directory)
					if !ok || index < 0 || index >= w.population {
						return fmt.Errorf("list returned unexpected name %q in directory %d", entry.Name, directory)
					}
					if !w.flat && index%w.datasetWriters != directory {
						return fmt.Errorf("list name %q belongs to directory %d", entry.Name, index%w.datasetWriters)
					}
					word, bit := index/64, uint(index%64)
					if seen[word]&(1<<bit) != 0 {
						return fmt.Errorf("list returned duplicate index %d", index)
					}
					if _, exists := seenInodes[entry.Inode]; exists {
						return fmt.Errorf("list returned duplicate inode %d at index %d", entry.Inode, index)
					}
					seen[word] |= 1 << bit
					seenInodes[entry.Inode] = struct{}{}
					unique++
				}
				w.entries += int64(len(entries))
				cursor = entries[len(entries)-1].Name
				return nil
			})
			if err != nil {
				return err
			}
			w.pages++
			if done {
				break
			}
		}
		return nil
	}
	if w.flat {
		if err := listDirectory(meta.Entry{Inode: 1, Kind: meta.KindDirectory}, 0); err != nil {
			return err
		}
	} else {
		for directory := w.worker; directory < w.datasetWriters; directory += w.workers {
			name := fmt.Sprintf("%s-w%02d", w.dataset, directory)
			dir, err := w.lookupDirName(name)
			if err != nil {
				return err
			}
			if err = listDirectory(dir, directory); err != nil {
				return err
			}
		}
	}
	expected := 0
	if w.flat {
		expected = w.population
	} else {
		for directory := w.worker; directory < w.datasetWriters && directory < w.population; directory += w.workers {
			expected += (w.population-1-directory)/w.datasetWriters + 1
		}
	}
	w.listExpected = int64(expected)
	w.listUnique = int64(unique)
	w.listUniqueInodes = int64(len(seenInodes))
	if unique != expected {
		return fmt.Errorf("list identity validation expected %d entries, observed %d", expected, unique)
	}
	w.checks["list_exact_name_and_per_worker_inode_uniqueness"] = "true"
	w.checks["list_expected_entries"] = strconv.Itoa(expected)
	w.checks["list_unique_entries"] = strconv.Itoa(unique)
	w.checks["list_unique_inodes"] = strconv.Itoa(len(seenInodes))
	inodes := make([]uint64, 0, len(seenInodes))
	for inode := range seenInodes {
		inodes = append(inodes, inode)
	}
	sort.Slice(inodes, func(i, j int) bool { return inodes[i] < inodes[j] })
	if err := writeUint64Sidecar(w.inodeList, inodes); err != nil {
		return fmt.Errorf("write inode sidecar: %w", err)
	}
	return nil
}

func writeUint64Sidecar(path string, values []uint64) (err error) {
	if path == "" {
		return errors.New("empty inode sidecar path")
	}
	body := make([]byte, len(values)*8)
	for index, value := range values {
		binary.LittleEndian.PutUint64(body[index*8:], value)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	n, writeErr := file.Write(body)
	if writeErr != nil {
		return writeErr
	}
	if n != len(body) {
		return io.ErrShortWrite
	}
	return file.Sync()
}

func (w *worker) parseListIndex(name string, directory int) (int, bool) {
	if w.flat {
		prefix := w.dataset + "-f"
		if !strings.HasPrefix(name, prefix) {
			return 0, false
		}
		suffix := strings.TrimPrefix(name, prefix)
		if len(suffix) != 10 {
			return 0, false
		}
		value, err := strconv.Atoi(suffix)
		return value, err == nil && value >= 0
	}
	if len(name) != 11 || name[0] != 'f' {
		return 0, false
	}
	seq, err := strconv.Atoi(name[1:])
	if err != nil || seq < 0 {
		return 0, false
	}
	return seq*w.datasetWriters + directory, true
}

func (w *worker) readExisting() error {
	if w.checkHash == nil {
		w.checkHash = sha256.New()
	}
	for i := 0; i < w.count; i++ {
		index := w.dataIndex(w.start + i)
		dirName, name := w.datasetRef(index)
		want := payload(index, w.payloadBytes, w.salt)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		got := make([]byte, len(want))
		if err := w.opBytes(int64(len(got)), func() error {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			n, readErr := file.ReadAt(w.ctx, got, 0)
			closeErr := file.Close(w.ctx)
			if readErr == io.EOF {
				readErr = nil
			}
			if readErr == nil && n != len(want) {
				readErr = io.ErrUnexpectedEOF
			}
			if readErr == nil && !bytes.Equal(got, want) {
				readErr = errors.New("read payload mismatch")
			}
			return errors.Join(readErr, closeErr)
		}); err != nil {
			return err
		}
		w.bytes += int64(len(got))
		w.verified++
		_, _ = w.checkHash.Write(got)
		w.checksumBytes += int64(len(got))
	}
	return nil
}

func (w *worker) writeExisting() error {
	for i := 0; i < w.count; i++ {
		index := w.dataIndex(w.start + i)
		dirName, name := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		body := payload(index, w.payloadBytes, w.salt)
		if err := w.opBytes(int64(len(body)), func() error {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			n, writeErr := file.WriteAt(w.ctx, body, 0)
			if writeErr == nil && n != len(body) {
				writeErr = io.ErrShortWrite
			}
			if writeErr == nil {
				writeErr = file.Sync(w.ctx, true)
			}
			return errors.Join(writeErr, file.Close(w.ctx))
		}); err != nil {
			return err
		}
		w.bytes += int64(len(body))
		if w.sampleEvery > 0 && i%w.sampleEvery == 0 {
			if err := w.verifyFile(dir.Inode, name, body); err != nil {
				return err
			}
			w.verified++
		}
	}
	return nil
}

func (w *worker) appendExisting() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dirName, name := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		body := payload(index, w.payloadBytes, w.salt)
		var offset int64
		if err := w.opBytes(int64(len(body)), func() error {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, name)
			if err != nil {
				return err
			}
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			appender, ok := file.(core.AtomicAppender)
			if !ok {
				_ = file.Close(w.ctx)
				return errors.New("atomic append capability unavailable")
			}
			var n int
			var appendErr error
			offset, n, appendErr = appender.Append(w.ctx, body)
			if appendErr == nil && n != len(body) {
				appendErr = io.ErrShortWrite
			}
			if appendErr == nil {
				appendErr = file.Sync(w.ctx, true)
			}
			return errors.Join(appendErr, file.Close(w.ctx))
		}); err != nil {
			return err
		}
		if i == 0 {
			w.checks[fmt.Sprintf("append-%d-offset", index)] = strconv.FormatInt(offset, 10)
		}
		w.bytes += int64(len(body))
		if w.sampleEvery > 0 && i%w.sampleEvery == 0 {
			entry, lookupErr := w.client.Lookup(w.ctx, dir.Inode, name)
			if lookupErr != nil {
				return lookupErr
			}
			file, openErr := w.client.OpenData(w.ctx, entry.Inode)
			if openErr != nil {
				return openErr
			}
			got := make([]byte, len(body))
			n, readErr := file.ReadAt(w.ctx, got, offset)
			closeErr := file.Close(w.ctx)
			if readErr == io.EOF {
				readErr = nil
			}
			if readErr == nil && (n != len(body) || !bytes.Equal(got, body)) {
				readErr = errors.New("append readback mismatch")
			}
			if readErr != nil || closeErr != nil {
				return errors.Join(readErr, closeErr)
			}
			w.verified++
		}
	}
	return nil
}

// mutationName rewrites the generated basename for rename/delete. Flat
// datasets keep their unique "<dataset>-f..." spelling, so stripping a leading
// "f" would address a different file; non-flat datasets retain the historical
// f.../r... spelling. An empty prefix addresses the already renamed basename
// unchanged and is used by setup cleanup.
func mutationName(base, prefix string, flat bool) (string, error) {
	if prefix == "" {
		return base, nil
	}
	if !flat {
		return prefix + strings.TrimPrefix(base, "f"), nil
	}
	marker := strings.LastIndex(base, "-")
	if marker < 0 || marker+2 == len(base) {
		return "", fmt.Errorf("flat dataset basename %q lacks a -<prefix><index> suffix", base)
	}
	suffix := base[marker+1:]
	if strings.HasPrefix(suffix, prefix) {
		digits := suffix[len(prefix):]
		if digits == "" || strings.Trim(digits, "0123456789") != "" {
			return "", fmt.Errorf("flat dataset basename %q has a non-numeric index", base)
		}
		return base, nil
	}
	if strings.HasPrefix(suffix, "f") {
		digits := suffix[1:]
		if digits == "" || strings.Trim(digits, "0123456789") != "" {
			return "", fmt.Errorf("flat dataset basename %q has a non-numeric index", base)
		}
		return base[:marker] + "-" + prefix + digits, nil
	}
	return "", fmt.Errorf("flat dataset basename %q has an unknown mutation prefix", base)
}

func (w *worker) renameFiles() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dirName, base := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		from, err := mutationName(base, w.renameFrom, w.flat)
		if err != nil {
			return err
		}
		to, err := mutationName(base, w.renameTo, w.flat)
		if err != nil {
			return err
		}
		if err := w.op(func() error {
			return w.client.RenameEntry(w.ctx, dir.Inode, from, dir.Inode, to)
		}); err != nil {
			return err
		}
		if i%1024 == 0 {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, to)
			if err != nil {
				return err
			}
			if _, err = w.client.Lookup(w.ctx, dir.Inode, from); !errors.Is(err, meta.ErrNotFound) {
				return fmt.Errorf("renamed source %s remains: %v", from, err)
			}
			w.verified++
			_ = entry
		}
	}
	return nil
}

func (w *worker) casRenameFiles() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dirName, base := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		from, err := mutationName(base, w.renameFrom, w.flat)
		if err != nil {
			return err
		}
		to, err := mutationName(base, w.renameTo, w.flat)
		if err != nil {
			return err
		}
		observed, err := w.client.EntryVersion(w.ctx, dir.Inode, from)
		if err != nil {
			return fmt.Errorf("observe CAS source %s: %w", from, err)
		}
		if observed.Inode == 0 {
			return fmt.Errorf("CAS source %s has zero inode", from)
		}
		if err := w.op(func() error {
			return w.client.RenameEntryCAS(w.ctx, dir.Inode, from, dir.Inode, to, observed, meta.EntryVersion{})
		}); err != nil {
			return err
		}
		if i%1024 == 0 {
			entry, err := w.client.Lookup(w.ctx, dir.Inode, to)
			if err != nil {
				return err
			}
			if entry.Inode != observed.Inode {
				return fmt.Errorf("CAS destination %s inode=%d want %d", to, entry.Inode, observed.Inode)
			}
			if _, err = w.client.Lookup(w.ctx, dir.Inode, from); !errors.Is(err, meta.ErrNotFound) {
				return fmt.Errorf("CAS source %s remains: %v", from, err)
			}
			w.verified++
		}
	}
	return nil
}

func (w *worker) casRace() error {
	if !w.flat || w.workers != 2 || w.count != 1 || w.start < 0 || w.start > 1 {
		return errors.New("cas_race requires two workers, one operation each, and a flat two-file dataset")
	}
	dirName, source := w.datasetRef(w.worker)
	if dirName != "" {
		return errors.New("cas_race requires flat source names")
	}
	sourceVersion, err := w.client.EntryVersion(w.ctx, 1, source)
	if err != nil {
		return fmt.Errorf("observe CAS race source %s: %w", source, err)
	}
	if sourceVersion.Inode == 0 {
		return fmt.Errorf("CAS race source %s has zero inode", source)
	}
	if err := os.WriteFile(filepath.Join(w.barrier, fmt.Sprintf("cas-ready-%d", w.worker)), []byte("ready\n"), 0600); err != nil {
		return err
	}
	if w.worker == 0 {
		if err := waitFile(w.ctx, filepath.Join(w.barrier, "cas-ready-1")); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(w.barrier, "cas-go"), []byte("go\n"), 0600); err != nil {
			return err
		}
	} else if err := waitFile(w.ctx, filepath.Join(w.barrier, "cas-go")); err != nil {
		return err
	}
	target := "bench-cas-race-target"
	started := time.Now()
	if w.measureStart.IsZero() {
		w.measureStart = started
	}
	casErr := w.client.RenameEntryCAS(w.ctx, 1, source, 1, target, sourceVersion, meta.EntryVersion{})
	w.measureFinish = time.Now()
	w.hist.add(w.measureFinish.Sub(started))
	w.ops++
	outcome := "winner"
	conflict := errors.Is(casErr, meta.ErrVersionConflict)
	if casErr != nil && !conflict {
		w.failures++
		return fmt.Errorf("CAS race unexpected error: %w", casErr)
	}
	if conflict {
		outcome = "loser"
	}

	entry, err := w.client.Lookup(w.ctx, 1, target)
	if err != nil {
		return fmt.Errorf("CAS race target missing: %w", err)
	}
	file, err := w.client.OpenData(w.ctx, entry.Inode)
	if err != nil {
		return err
	}
	targetBody := make([]byte, w.payloadBytes)
	n, readErr := file.ReadAt(w.ctx, targetBody, 0)
	closeErr := file.Close(w.ctx)
	if readErr == io.EOF {
		readErr = nil
	}
	if readErr == nil && n != len(targetBody) {
		readErr = io.ErrUnexpectedEOF
	}
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	first, second := payload(0, w.payloadBytes, w.salt), payload(1, w.payloadBytes, w.salt)
	var targetMatches int
	switch {
	case bytes.Equal(targetBody, first):
		targetMatches = 0
	case bytes.Equal(targetBody, second):
		targetMatches = 1
	default:
		return errors.New("CAS race target payload matched neither source")
	}
	switch outcome {
	case "winner":
		if targetMatches != w.worker {
			return fmt.Errorf("CAS winner source=%d but target payload came from %d", w.worker, targetMatches)
		}
		if _, err := w.client.Lookup(w.ctx, 1, source); !errors.Is(err, meta.ErrNotFound) {
			return fmt.Errorf("CAS winner source %s remains: %v", source, err)
		}
		w.checks["cas_race_source_checksum"] = "absent"
	case "loser":
		if targetMatches == w.worker {
			return fmt.Errorf("CAS loser source=%d unexpectedly owns target payload", w.worker)
		}
		own := payload(w.worker, w.payloadBytes, w.salt)
		if err := w.verifyFile(1, source, own); err != nil {
			return fmt.Errorf("CAS loser source verification: %w", err)
		}
		w.checks["cas_race_source_checksum"] = hex.EncodeToString(digest(own))
	}
	w.checks["cas_race_outcome"] = outcome
	w.checks["cas_race_target_checksum"] = hex.EncodeToString(digest(targetBody))
	w.checks["cas_race_verified"] = "true"
	w.verified++
	return nil
}

func digest(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

func (w *worker) deleteFiles() error {
	for i := 0; i < w.count; i++ {
		index := w.start + i
		dirName, base := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		name, err := mutationName(base, w.renameFrom, w.flat)
		if err != nil {
			return err
		}
		if err := w.op(func() error {
			return w.client.Unlink(w.ctx, dir.Inode, name, meta.UnlinkNonDirectory)
		}); err != nil {
			return err
		}
		if i%1024 == 0 {
			if _, err := w.client.Lookup(w.ctx, dir.Inode, name); !errors.Is(err, meta.ErrNotFound) {
				return fmt.Errorf("deleted name %s remains: %v", name, err)
			}
			w.verified++
		}
	}
	return nil
}

func (w *worker) removeDirectories() error {
	if w.flat {
		return errors.New("flat datasets do not own directory containers")
	}
	for index := w.start; index < w.start+w.count; index++ {
		name := fmt.Sprintf("%s-w%02d", w.dataset, index)
		if err := w.op(func() error {
			return w.client.Unlink(w.ctx, 1, name, meta.UnlinkDirectory)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *worker) verifyDataset() error {
	if w.checkHash == nil {
		w.checkHash = sha256.New()
	}
	for i := 0; i < w.count; i++ {
		index := w.dataIndex(w.start + i)
		dirName, name := w.datasetRef(index)
		dir, err := w.lookupDirName(dirName)
		if err != nil {
			return err
		}
		want := payload(index, w.payloadBytes, w.salt)
		if err := w.opBytes(int64(len(want)), func() error { return w.verifyFile(dir.Inode, name, want) }); err != nil {
			return err
		}
		w.bytes += int64(len(want))
		w.verified++
		_, _ = w.checkHash.Write(want)
		w.checksumBytes += int64(len(want))
	}
	return nil
}

func (w *worker) prepareShared() error {
	if w.worker != 0 {
		return nil
	}
	if w.sharedBytes < 1 {
		return errors.New("shared bytes must be positive")
	}
	entry, err := w.client.Create(w.ctx, 1, w.path, meta.KindFile, 0644, 0, 0)
	if err != nil {
		return err
	}
	file, err := w.client.OpenData(w.ctx, entry.Inode)
	if err != nil {
		return err
	}
	if err = file.Truncate(w.ctx, w.sharedBytes); err == nil {
		err = file.Sync(w.ctx, true)
	}
	return errors.Join(err, file.Close(w.ctx))
}

func (w *worker) rangeWrite() error {
	entry, err := w.client.Lookup(w.ctx, 1, w.path)
	if err != nil {
		return err
	}
	children := int((w.sharedBytes + int64(w.payloadBytes) - 1) / int64(w.payloadBytes))
	for window := w.worker; window < children; window += w.workers {
		body := payload(window, w.payloadBytes, w.salt)
		if err := w.opBytes(int64(len(body)), func() error {
			file, err := w.client.OpenData(w.ctx, entry.Inode)
			if err != nil {
				return err
			}
			n, writeErr := file.WriteAt(w.ctx, body, int64(window*w.payloadBytes))
			if writeErr == nil && n != len(body) {
				writeErr = io.ErrShortWrite
			}
			if writeErr == nil {
				writeErr = file.Sync(w.ctx, true)
			}
			return errors.Join(writeErr, file.Close(w.ctx))
		}); err != nil {
			return err
		}
		w.bytes += int64(len(body))
	}
	return nil
}

func (w *worker) verifyShared() (err error) {
	entry, err := w.client.Lookup(w.ctx, 1, w.path)
	if err != nil {
		return err
	}
	file, err := w.client.OpenData(w.ctx, entry.Inode)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close(w.ctx)) }()
	children := int((w.sharedBytes + int64(w.payloadBytes) - 1) / int64(w.payloadBytes))
	hasher := sha256.New()
	for window := 0; window < children; window++ {
		want := payload(window, w.payloadBytes, w.salt)
		got := make([]byte, len(want))
		n, readErr := file.ReadAt(w.ctx, got, int64(window*w.payloadBytes))
		if readErr == io.EOF {
			readErr = nil
		}
		if readErr == nil && n != len(got) {
			readErr = io.ErrUnexpectedEOF
		}
		if readErr == nil && !bytes.Equal(got, want) {
			readErr = fmt.Errorf("shared range %d checksum mismatch", window)
		}
		if readErr != nil {
			return readErr
		}
		_, _ = hasher.Write(got)
	}
	w.checksumBytes = w.sharedBytes
	w.checks["shared_sha256"] = hex.EncodeToString(hasher.Sum(nil))
	w.verified = int64(children)
	return nil
}

func (w *worker) deleteShared() error {
	entry, err := w.client.Lookup(w.ctx, 1, w.path)
	if err != nil {
		return err
	}
	if err = w.client.Unlink(w.ctx, 1, w.path, meta.UnlinkNonDirectory); err != nil {
		return err
	}
	if _, err = w.client.Lookup(w.ctx, 1, w.path); !errors.Is(err, meta.ErrNotFound) {
		return fmt.Errorf("shared file %s remains after unlink: %v", w.path, err)
	}
	w.checks["deleted"] = "true"
	w.checks["unlinked_inode"] = strconv.FormatUint(entry.Inode, 10)
	return nil
}

func main() {
	data, err := run()
	if resultOutput != "" {
		encoded, encodeErr := json.MarshalIndent(data, "", "  ")
		if encodeErr == nil {
			encoded = append(encoded, '\n')
			encodeErr = os.WriteFile(resultOutput, encoded, 0600)
		}
		err = errors.Join(err, encodeErr)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
