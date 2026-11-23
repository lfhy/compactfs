//go:build ignore

// SPDX-License-Identifier: MIT

// Command benchmark-singlewriter runs one single-process native Afero workload
// against whichever CompactFS source tree compiles it. The same source file is
// built against the pre-distributed single-writer commit and a current tree; it
// is never used to label a distributed cluster run as the old implementation.
//
// Run from an isolated, freshly created and empty volume root:
//
//	CGO_ENABLED=0 GOWORK=off go run scripts/benchmark-singlewriter.go \
//	  -root /absolute/fresh/root -output /absolute/report.json \
//	  -variant old-f761ef6 -source-commit <sha> -harness-sha256 <sha> \
//	  -workload all -files 1000
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

const (
	reportVersion      = 1
	maxErrorsPerStage  = 10
	maxAppendixEntries = 100
	maxFiles           = 1_000_000
)

var (
	buildSourceCommit = "unbound"
	buildSourceTree   = "unbound"
	buildHarnessSHA   = "unbound"
	buildVariant      = "unbound"
)

type stageReport struct {
	Key                    string   `json:"key"`
	Action                 string   `json:"action"`
	Scale                  int      `json:"scale"`
	Concurrency            int      `json:"concurrency"`
	SetupOnly              bool     `json:"setup_only"`
	Operations             int64    `json:"operations"`
	Successes              int64    `json:"successes"`
	Failures               int64    `json:"failures"`
	Errors                 []string `json:"errors"`
	Bytes                  int64    `json:"bytes"`
	WallSeconds            float64  `json:"wall_seconds"`
	MeasuredSeconds        float64  `json:"measured_seconds"`
	OpsPerSecond           float64  `json:"ops_per_second"`
	MiBPerSecond           float64  `json:"MiB_per_second"`
	P50NS                  int64    `json:"p50_ns,omitempty"`
	P95NS                  int64    `json:"p95_ns,omitempty"`
	P99NS                  int64    `json:"p99_ns,omitempty"`
	LatencySamples         int      `json:"latency_samples"`
	VerifiedOperations     int64    `json:"verified_operations,omitempty"`
	ListEntries            int64    `json:"list_entries,omitempty"`
	ListPages              int64    `json:"list_pages,omitempty"`
	EntriesPerPage         float64  `json:"entries_per_page,omitempty"`
	ConfirmationBoundary   string   `json:"confirmation_boundary"`
	DatasetReuse           bool     `json:"dataset_reuse"`
	PercentileMethod       string   `json:"percentile_method,omitempty"`
	Verification           string   `json:"verification,omitempty"`
	FirstOperationUnixNano int64    `json:"-"`
	LastOperationUnixNano  int64    `json:"-"`
}

type processSnapshot struct {
	UTimeSeconds     float64 `json:"utime_seconds"`
	STimeSeconds     float64 `json:"stime_seconds"`
	MaxRSSBytes      uint64  `json:"max_rss_bytes"`
	HeapAllocBytes   uint64  `json:"heap_alloc_bytes"`
	HeapSysBytes     uint64  `json:"heap_sys_bytes"`
	HeapInuseBytes   uint64  `json:"heap_inuse_bytes"`
	TotalAllocBytes  uint64  `json:"total_alloc_bytes"`
	NumGC            uint32  `json:"num_gc"`
	GCPauseTotalNS   uint64  `json:"gc_pause_total_ns"`
	NumGoroutine     int     `json:"num_goroutine"`
	OpenFileFDs      int     `json:"open_file_fds"`
	ProcessStatusRSS uint64  `json:"process_status_rss_bytes"`
}

type report struct {
	Version            int             `json:"version"`
	Kind               string          `json:"kind"`
	Success            bool            `json:"success"`
	Error              string          `json:"error,omitempty"`
	Variant            string          `json:"variant"`
	SourceCommit       string          `json:"source_commit"`
	HarnessSHA256      string          `json:"harness_sha256"`
	BuildSourceCommit  string          `json:"build_source_commit"`
	BuildSourceTree    string          `json:"build_source_tree"`
	BuildHarnessSHA256 string          `json:"build_harness_sha256"`
	BuildVariant       string          `json:"build_variant"`
	BuildProvenance    string          `json:"build_provenance"`
	Workload           string          `json:"workload"`
	Root               string          `json:"root"`
	Files              int             `json:"files"`
	PayloadBytes       int             `json:"payload_bytes"`
	AppendBytes        int             `json:"append_bytes"`
	DirectoryPageSize  int             `json:"directory_page_size"`
	ChunkSize          int             `json:"chunk_size"`
	Codec              string          `json:"codec"`
	MetadataEngine     string          `json:"metadata_engine"`
	SyncBackend        bool            `json:"sync_backend"`
	ReadCacheBytes     int64           `json:"read_cache_bytes"`
	Workers            int             `json:"workers"`
	WriteQueue         int             `json:"write_queue"`
	Warmup             bool            `json:"warmup"`
	WarmupOperations   int             `json:"warmup_operations"`
	GoVersion          string          `json:"go_version"`
	GOOS               string          `json:"goos"`
	GOARCH             string          `json:"goarch"`
	GOMAXPROCS         int             `json:"gomaxprocs"`
	VerifyEvery        int             `json:"verify_every"`
	CommandLine        []string        `json:"command_line"`
	StartedUTC         string          `json:"started_utc"`
	FinishedUTC        string          `json:"finished_utc"`
	WallSeconds        float64         `json:"wall_seconds"`
	ProcessBefore      processSnapshot `json:"process_before"`
	ProcessAfter       processSnapshot `json:"process_after"`
	Stages             []stageReport   `json:"stages"`
	Errors             []string        `json:"errors"`
	DiskUsage          diskUsage       `json:"disk_usage"`
	DurabilityBoundary string          `json:"durability_boundary"`
	CorrectnessChecks  []string        `json:"correctness_checks"`
	Limitations        []string        `json:"limitations"`
}

type diskUsage struct {
	ApparentBytes  int64 `json:"apparent_bytes"`
	AllocatedBytes int64 `json:"allocated_bytes"`
	RegularFiles   int64 `json:"regular_files"`
	Directories    int64 `json:"directories"`
	Symlinks       int64 `json:"symlinks"`
}

type meter struct {
	stage     stageReport
	latencies []int64
	start     time.Time
	first     time.Time
	last      time.Time
}

func newMeter(action string, scale int, setupOnly bool, confirmation string, reuse bool) *meter {
	key := fmt.Sprintf("%s-n%d-c1", strings.ReplaceAll(action, "_", ""), scale)
	if setupOnly {
		key = fmt.Sprintf("%s-setup-n%d", strings.ReplaceAll(action, "_", ""), scale)
	}
	return &meter{
		stage: stageReport{
			Key:                  key,
			Action:               action,
			Scale:                scale,
			Concurrency:          1,
			SetupOnly:            setupOnly,
			Errors:               make([]string, 0),
			ConfirmationBoundary: confirmation,
			DatasetReuse:         reuse,
			PercentileMethod:     "nearest-rank over every measured operation/page; no histogram approximation",
		},
		latencies: make([]int64, 0, scale),
	}
}

func (m *meter) begin() { m.start = time.Now() }

func (m *meter) record(started time.Time, err error, bytes int64) {
	finished := time.Now()
	if m.first.IsZero() {
		m.first = started
	}
	m.last = finished
	m.latencies = append(m.latencies, finished.Sub(started).Nanoseconds())
	m.stage.Operations++
	if err == nil {
		m.stage.Successes++
	} else {
		m.stage.Failures++
		if len(m.stage.Errors) < maxErrorsPerStage {
			m.stage.Errors = append(m.stage.Errors, err.Error())
		}
	}
	m.stage.Bytes += bytes
}

func (m *meter) recordTimed(bytes int64, fn func() error) error {
	started := time.Now()
	err := fn()
	m.record(started, err, bytes)
	return err
}

func percentile(sorted []int64, fraction float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(fraction*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func (m *meter) finish() stageReport {
	finished := time.Now()
	m.stage.WallSeconds = finished.Sub(m.start).Seconds()
	if !m.first.IsZero() {
		m.stage.MeasuredSeconds = m.last.Sub(m.first).Seconds()
		m.stage.FirstOperationUnixNano = m.first.UnixNano()
		m.stage.LastOperationUnixNano = m.last.UnixNano()
	}
	if m.stage.MeasuredSeconds > 0 {
		m.stage.OpsPerSecond = float64(m.stage.Operations) / m.stage.MeasuredSeconds
		m.stage.MiBPerSecond = float64(m.stage.Bytes) / (1 << 20) / m.stage.MeasuredSeconds
	}
	if len(m.latencies) > 0 {
		sorted := append([]int64(nil), m.latencies...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		m.stage.LatencySamples = len(sorted)
		m.stage.P50NS = percentile(sorted, 0.50)
		m.stage.P95NS = percentile(sorted, 0.95)
		m.stage.P99NS = percentile(sorted, 0.99)
	}
	return m.stage
}

type app struct {
	fs          *compactafero.FS
	storage     *core.FileSystem
	files       int
	payload     int
	append      int
	pageSize    int
	verifyEvery int
	stages      []stageReport
	errors      []string
	correctness []string
}

func (a *app) addError(format string, args ...any) {
	if len(a.errors) < maxAppendixEntries {
		a.errors = append(a.errors, fmt.Sprintf(format, args...))
	}
}

func (a *app) recordStage(stage stageReport) { a.stages = append(a.stages, stage) }

func (a *app) check(ok bool, format string, args ...any) error {
	message := fmt.Sprintf(format, args...)
	if !ok {
		a.addError("correctness: %s", message)
		return errors.New(message)
	}
	a.correctness = append(a.correctness, message)
	return nil
}

func nameAt(prefix string, index int) string { return prefix + fmt.Sprintf("%09d", index) }

func (a *app) path(dataset, prefix string, index int) string {
	return dataset + "/" + nameAt(prefix, index)
}

func fillPayload(data []byte, index int) {
	if len(data) == 0 {
		return
	}
	state := uint64(index+1)*0x9e3779b97f4a7c15 + 0xd1b54a32d192ed03
	for offset := 0; offset < len(data); {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		remaining := len(data) - offset
		if remaining >= 8 {
			binary.LittleEndian.PutUint64(data[offset:offset+8], state)
			offset += 8
			continue
		}
		for i := 0; i < remaining; i++ {
			data[offset+i] = byte(state >> (8 * i))
		}
		break
	}
}

func permutationStep(size int) int {
	if size < 2 {
		return 1
	}
	// A 128-bit multiply/divide avoids the int overflow that made 100,000 and
	// larger data sets degrade to step=1 and silently became sequential I/O.
	hi, lo := bits.Mul64(uint64(size), 6180339887498949)
	quotient, _ := bits.Div64(hi, lo, 10000000000000000)
	candidate := int(quotient)*2 + 1
	if candidate >= size {
		candidate = size - 1
	}
	if candidate%2 == 0 {
		candidate--
	}
	for candidate > 1 && gcd(candidate, size) != 1 {
		candidate -= 2
	}
	if candidate < 1 {
		candidate = 1
	}
	return candidate
}

func gcd(left, right int) int {
	for right != 0 {
		left, right = right, left%right
	}
	return left
}

func (a *app) createDataset(name string) error {
	if err := a.fs.Mkdir(name, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", name, err)
	}
	return nil
}

func (a *app) createDatasetFiles(dataset string) error {
	m := newMeter("create", a.files, false, "Afero OpenFile(O_CREATE|O_EXCL)+Close; no explicit File.Sync", false)
	m.begin()
	for i := 0; i < a.files; i++ {
		path := a.path(dataset, "f", i)
		err := m.recordTimed(0, func() error {
			file, err := a.fs.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				return err
			}
			return file.Close()
		})
		if err != nil {
			a.addError("create %s: %v", path, err)
			break
		}
	}
	m.stage.ListEntries = m.stage.Successes
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return fmt.Errorf("create failed %d of %d files", m.stage.Failures, a.files)
	}
	return a.check(m.stage.Successes == int64(a.files), "create produced exactly %d files", a.files)
}

func (a *app) statFiles(dataset string) error {
	m := newMeter("stat", a.files, false, "Afero Stat; local namespace lookup plus inode attributes", true)
	m.begin()
	for i := 0; i < a.files; i++ {
		path := a.path(dataset, "f", i)
		err := m.recordTimed(0, func() error {
			info, err := a.fs.Stat(path)
			if err != nil {
				return err
			}
			if info.IsDir() {
				return errors.New("expected regular file")
			}
			return nil
		})
		if err != nil {
			a.addError("stat %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("stat failed")
	}
	return nil
}

func (a *app) openFiles(dataset string) error {
	m := newMeter("open", a.files, false, "Afero OpenFile(O_RDONLY)+Close", true)
	m.begin()
	for i := 0; i < a.files; i++ {
		path := a.path(dataset, "f", i)
		err := m.recordTimed(0, func() error {
			file, err := a.fs.OpenFile(path, os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			return file.Close()
		})
		if err != nil {
			a.addError("open %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("open failed")
	}
	return nil
}

func (a *app) listDataset(dataset string) error {
	m := newMeter("list", a.files, false, "Afero Readdir on one flat directory; latency is per page, throughput is entries/second", true)
	m.begin()
	directory, err := a.fs.Open(dataset)
	if err != nil {
		a.recordStage(m.finish())
		return fmt.Errorf("list open %s: %w", dataset, err)
	}
	seen := 0
	for {
		started := time.Now()
		entries, readErr := directory.Readdir(a.pageSize)
		finished := time.Now()
		if len(entries) > 0 {
			m.latencies = append(m.latencies, finished.Sub(started).Nanoseconds())
			m.stage.ListPages++
			m.stage.ListEntries += int64(len(entries))
			seen += len(entries)
		}
		if m.first.IsZero() || m.first.After(started) {
			m.first = started
		}
		m.last = finished
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			a.addError("list %s after %d entries: %v", dataset, seen, readErr)
			break
		}
		if len(entries) == 0 {
			a.addError("list %s returned an empty page before EOF", dataset)
			break
		}
	}
	if closeErr := directory.Close(); closeErr != nil {
		a.addError("list close %s: %v", dataset, closeErr)
	}
	m.stage.Operations = m.stage.ListEntries
	m.stage.Successes = m.stage.ListEntries
	if m.stage.ListPages > 0 {
		m.stage.EntriesPerPage = float64(m.stage.ListEntries) / float64(m.stage.ListPages)
	}
	if seen != a.files {
		m.stage.Failures = int64(abs(a.files - seen))
		a.addError("list saw %d entries, want %d", seen, a.files)
	}
	a.recordStage(m.finish())
	if m.stage.ListEntries != int64(a.files) || len(m.stage.Errors) != 0 {
		return errors.New("list population mismatch")
	}
	return a.check(true, "list returned exactly %d entries in %d pages", a.files, m.stage.ListPages)
}

func abs(value int) int {
	if value < 0 {
		return -value
	}
	return value
}

func (a *app) renameFiles(dataset string) error {
	m := newMeter("rename", a.files, false, "Afero Rename fNNNNNNNNN -> rNNNNNNNNN; no explicit metadata Sync", true)
	m.begin()
	for i := 0; i < a.files; i++ {
		oldName, newName := a.path(dataset, "f", i), a.path(dataset, "r", i)
		err := m.recordTimed(0, func() error { return a.fs.Rename(oldName, newName) })
		if err != nil {
			a.addError("rename %s -> %s: %v", oldName, newName, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("rename failed")
	}
	return nil
}

func (a *app) deleteFiles(dataset string) error {
	m := newMeter("delete", a.files, false, "Afero Remove of renamed files; no explicit metadata Sync", false)
	m.begin()
	for i := 0; i < a.files; i++ {
		path := a.path(dataset, "r", i)
		err := m.recordTimed(0, func() error { return a.fs.Remove(path) })
		if err != nil {
			a.addError("delete %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("delete failed")
	}
	return nil
}

func emptyDirectoryReadError(readErr, closeErr error) error {
	if errors.Is(readErr, io.EOF) {
		readErr = nil
	}
	return errors.Join(readErr, closeErr)
}

func (a *app) verifyEmpty(dataset string) error {
	m := newMeter("verify_empty", 1, true, "Readdir until EOF and assert no entries remain", true)
	m.begin()
	directory, err := a.fs.Open(dataset)
	if err == nil {
		var entries []os.FileInfo
		var readErr error
		entries, readErr = directory.Readdir(1)
		closeErr := directory.Close()
		err = emptyDirectoryReadError(readErr, closeErr)
		if err == nil && len(entries) != 0 {
			err = fmt.Errorf("directory still contains %d visible entry", len(entries))
		}
	}
	m.record(m.start, err, 0)
	a.recordStage(m.finish())
	if err != nil {
		return fmt.Errorf("verify empty: %w", err)
	}
	return a.check(true, "metadata dataset is empty after rename/delete")
}

func (a *app) seedData(dataset string) error {
	m := newMeter("seed_data", a.files, true, "create+full payload write+Close setup; excluded from timed stages", false)
	m.begin()
	payload := make([]byte, a.payload)
	for i := 0; i < a.files; i++ {
		fillPayload(payload, i)
		path := a.path(dataset, "d", i)
		err := m.recordTimed(int64(len(payload)), func() error {
			file, err := a.fs.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				return err
			}
			_, writeErr := file.Write(payload)
			closeErr := file.Close()
			return errors.Join(writeErr, closeErr)
		})
		if err != nil {
			a.addError("seed %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("seed_data failed")
	}
	return a.check(m.stage.Successes == int64(a.files), "seeded %d data files", a.files)
}

func (a *app) randomRead(dataset string) error {
	m := newMeter("random_read", a.files, false, "OpenFile + full payload read + exact byte comparison + Close", true)
	m.begin()
	step := permutationStep(a.files)
	buffer := make([]byte, a.payload)
	validated := 0
	for n := 0; n < a.files; n++ {
		i := (n * step) % a.files
		expected := make([]byte, a.payload)
		fillPayload(expected, i)
		path := a.path(dataset, "d", i)
		started := time.Now()
		file, err := a.fs.OpenFile(path, os.O_RDONLY, 0)
		if err == nil {
			_, err = io.ReadFull(file, buffer)
			if err == nil && !bytes.Equal(buffer, expected) {
				err = errors.New("payload byte comparison failed")
			}
			err = errors.Join(err, file.Close())
		}
		m.record(started, err, int64(a.payload))
		if err != nil {
			a.addError("random_read %s: %v", path, err)
			break
		}
		validated++
	}
	m.stage.Verification = fmt.Sprintf("%d/%d full-payload byte comparisons", validated, a.files)
	m.stage.VerifiedOperations = int64(validated)
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("random_read failed")
	}
	return a.check(validated == a.files, "random_read verified all %d payloads byte-for-byte", a.files)
}

func (a *app) writeExisting(dataset, action string, randomOrder bool) error {
	m := newMeter(action, a.files, false, "OpenFile + full overwrite + File.Sync with WithSyncBackend(true) + Close", true)
	m.begin()
	step := 1
	if randomOrder {
		step = permutationStep(a.files)
	}
	payload := make([]byte, a.payload)
	for n := 0; n < a.files; n++ {
		i := n
		if randomOrder {
			i = (n * step) % a.files
		}
		fillPayload(payload, i+1000003)
		path := a.path(dataset, "d", i)
		started := time.Now()
		file, err := a.fs.OpenFile(path, os.O_RDWR, 0)
		if err == nil {
			_, err = file.Write(payload)
			if err == nil {
				err = file.Sync()
			}
			err = errors.Join(err, file.Close())
		}
		m.record(started, err, int64(a.payload))
		if err != nil {
			a.addError("%s %s: %v", action, path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return fmt.Errorf("%s failed", action)
	}
	return nil
}

func (a *app) appendExisting(dataset string) error {
	m := newMeter("append", a.files, false, "OpenFile(O_APPEND)+append+File.Sync with WithSyncBackend(true)+Close; single process", true)
	m.begin()
	payload := make([]byte, a.append)
	for i := 0; i < a.files; i++ {
		fillPayload(payload, i+2000003)
		path := a.path(dataset, "d", i)
		err := m.recordTimed(int64(a.append), func() error {
			file, err := a.fs.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
			if err != nil {
				return err
			}
			_, writeErr := file.Write(payload)
			if writeErr == nil {
				writeErr = file.Sync()
			}
			return errors.Join(writeErr, file.Close())
		})
		if err != nil {
			a.addError("append %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("append failed")
	}
	return nil
}

func (a *app) syncExisting(dataset string) error {
	m := newMeter("sync", a.files, false, "OpenFile+File.Sync with WithSyncBackend(true)+Close on an existing durable dataset; open/close are inside this adapter's timed operation", true)
	m.begin()
	for i := 0; i < a.files; i++ {
		path := a.path(dataset, "d", i)
		err := m.recordTimed(0, func() error {
			file, err := a.fs.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				return err
			}
			return errors.Join(file.Sync(), file.Close())
		})
		if err != nil {
			a.addError("sync %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("sync failed")
	}
	return nil
}

func (a *app) writeNew(dataset string) error {
	m := newMeter("write", a.files, false, "OpenFile(O_CREATE|O_EXCL)+full write+File.Sync with WithSyncBackend(true)+Close", false)
	m.begin()
	payload := make([]byte, a.payload)
	for i := 0; i < a.files; i++ {
		fillPayload(payload, i+3000003)
		path := a.path(dataset, "w", i)
		err := m.recordTimed(int64(a.payload), func() error {
			file, err := a.fs.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
			if err != nil {
				return err
			}
			_, writeErr := file.Write(payload)
			if writeErr == nil {
				writeErr = file.Sync()
			}
			return errors.Join(writeErr, file.Close())
		})
		if err != nil {
			a.addError("write %s: %v", path, err)
			break
		}
	}
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("write failed")
	}
	return nil
}

func rangePayload(length, generation int) []byte {
	expected := make([]byte, length)
	fillPayload(expected, generation)
	return expected
}

func (a *app) verifyRange(dataset, prefix string, index, offset, length, generation int) error {
	path := a.path(dataset, prefix, index)
	body := make([]byte, length)
	// Each write and append starts a new deterministic payload stream. The
	// bytes at a later file offset are not the suffix of a freshly generated
	// offset+length stream, so verify the exact operation payload length.
	expected := rangePayload(length, generation)
	file, err := a.fs.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	n, readErr := file.ReadAt(body, int64(offset))
	closeErr := file.Close()
	err = errors.Join(readErr, closeErr)
	if err != nil {
		return err
	}
	if n != len(body) {
		return fmt.Errorf("short range read: got %d, want %d", n, len(body))
	}
	if !bytes.Equal(body, expected) {
		return errors.New("payload byte comparison failed")
	}
	return nil
}

func (a *app) verifySamples(dataset, prefix string, generation int, offset int) error {
	m := newMeter("verify_samples", a.files, true, "sampled byte comparisons outside the timed stage", true)
	m.begin()
	step := a.verifyEvery
	if step < 1 {
		step = a.files
	}
	checked := 0
	for i := 0; i < a.files; i += step {
		err := m.recordTimed(0, func() error {
			if offset == 0 {
				return a.verifyRange(dataset, prefix, i, 0, a.payload, generation+i)
			}
			return a.verifyRange(dataset, prefix, i, offset, a.append, generation+i)
		})
		if err != nil {
			a.addError("verify %s/%s%d: %v", dataset, prefix, i, err)
			break
		}
		checked++
	}
	m.stage.Verification = fmt.Sprintf("%d sampled payloads", checked)
	m.stage.VerifiedOperations = int64(checked)
	a.recordStage(m.finish())
	if m.stage.Failures != 0 {
		return errors.New("sample verification failed")
	}
	return a.check(checked > 0, "%s samples for %s matched deterministic payloads", dataset, prefix)
}

func (a *app) warmup() (int, error) {
	count := a.files
	if count > 64 {
		count = 64
	}
	if count < 1 {
		return 0, nil
	}
	if err := a.fs.Mkdir("warmup", 0o755); err != nil {
		return 0, err
	}
	defer a.fs.RemoveAll("warmup")
	payloadSize := a.payload
	if payloadSize < 1 {
		payloadSize = 64
	}
	body := make([]byte, payloadSize)
	operations := 0
	for i := 0; i < count; i++ {
		fillPayload(body, i)
		path := fmt.Sprintf("warmup/w%09d", i)
		file, err := a.fs.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return operations, err
		}
		operations++
		_, writeErr := file.Write(body)
		if writeErr == nil {
			writeErr = file.Sync()
		}
		if _, statErr := a.fs.Stat(path); writeErr == nil {
			writeErr = statErr
		}
		if openFile, openErr := a.fs.OpenFile(path, os.O_RDONLY, 0); writeErr == nil {
			if openErr != nil {
				writeErr = openErr
			} else {
				got := make([]byte, len(body))
				_, readErr := io.ReadFull(openFile, got)
				closeErr := openFile.Close()
				writeErr = errors.Join(readErr, closeErr)
				if writeErr == nil && !bytes.Equal(got, body) {
					writeErr = errors.New("warmup readback mismatch")
				}
			}
		}
		if closeErr := file.Close(); writeErr == nil {
			writeErr = closeErr
		}
		if writeErr != nil {
			return operations, writeErr
		}
		operations += 4
	}
	directory, err := a.fs.Open("warmup")
	if err != nil {
		return operations, err
	}
	_, readErr := directory.Readdir(count)
	closeErr := directory.Close()
	if readErr != nil && readErr != io.EOF {
		return operations, readErr
	}
	if closeErr != nil {
		return operations, closeErr
	}
	operations++
	for i := 0; i < count; i++ {
		from, to := fmt.Sprintf("warmup/w%09d", i), fmt.Sprintf("warmup/r%09d", i)
		if err := a.fs.Rename(from, to); err != nil {
			return operations + i, err
		}
	}
	operations += count
	for i := 0; i < count; i++ {
		if err := a.fs.Remove(fmt.Sprintf("warmup/r%09d", i)); err != nil {
			return operations + i, err
		}
	}
	return operations + count, nil
}

func (a *app) runMetadata() error {
	if err := a.createDataset("metadata"); err != nil {
		return err
	}
	if err := a.createDatasetFiles("metadata"); err != nil {
		return err
	}
	if err := a.statFiles("metadata"); err != nil {
		return err
	}
	if err := a.openFiles("metadata"); err != nil {
		return err
	}
	if err := a.listDataset("metadata"); err != nil {
		return err
	}
	if err := a.renameFiles("metadata"); err != nil {
		return err
	}
	if err := a.deleteFiles("metadata"); err != nil {
		return err
	}
	return a.verifyEmpty("metadata")
}

func (a *app) runData() error {
	if err := a.createDataset("data"); err != nil {
		return err
	}
	if err := a.createDataset("written"); err != nil {
		return err
	}
	if err := a.seedData("data"); err != nil {
		return err
	}
	if err := a.randomRead("data"); err != nil {
		return err
	}
	if err := a.writeExisting("data", "random_write", true); err != nil {
		return err
	}
	if err := a.verifySamples("data", "d", 1000003, 0); err != nil {
		return err
	}
	if err := a.appendExisting("data"); err != nil {
		return err
	}
	if err := a.verifySamples("data", "d", 2000003, a.payload); err != nil {
		return err
	}
	if err := a.syncExisting("data"); err != nil {
		return err
	}
	if err := a.writeNew("written"); err != nil {
		return err
	}
	return a.verifySamples("written", "w", 3000003, 0)
}

func processSnapshotNow() processSnapshot {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	snapshot := processSnapshot{
		UTimeSeconds:    float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6,
		STimeSeconds:    float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6,
		MaxRSSBytes:     uint64(usage.Maxrss) * 1024,
		HeapAllocBytes:  stats.HeapAlloc,
		HeapSysBytes:    stats.HeapSys,
		HeapInuseBytes:  stats.HeapInuse,
		TotalAllocBytes: stats.TotalAlloc,
		NumGC:           stats.NumGC,
		GCPauseTotalNS:  stats.PauseTotalNs,
		NumGoroutine:    runtime.NumGoroutine(),
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		snapshot.OpenFileFDs = len(entries)
	}
	if body, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(body), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && fields[0] == "VmRSS:" {
				if value, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
					snapshot.ProcessStatusRSS = value * 1024
				}
			}
		}
	}
	return snapshot
}

func directoryUsage(root string) (diskUsage, error) {
	var result diskUsage
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			if !info.IsDir() {
				return errors.New("root is not a directory")
			}
			result.Directories++
			return nil
		}
		switch {
		case info.Mode().IsRegular():
			result.RegularFiles++
			result.ApparentBytes += info.Size()
			if stat, ok := info.Sys().(*syscall.Stat_t); ok {
				result.AllocatedBytes += int64(stat.Blocks) * 512
			}
		case info.IsDir():
			result.Directories++
		case info.Mode()&os.ModeSymlink != 0:
			result.Symlinks++
		}
		return nil
	})
	return result, err
}

func validateEmptyRoot(root string) error {
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("benchmark root must be a directory")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("benchmark root must be newly created and empty; found %d entries", len(entries))
	}
	return nil
}

func atomicJSONNoReplace(path string, value any) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("refusing to overwrite existing output %s", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	tmp := fmt.Sprintf("%s.part-%d", path, os.Getpid())
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err = file.Write(body); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if joinErr := errors.Join(err, closeErr); joinErr != nil {
		_ = os.Remove(tmp)
		return joinErr
	}
	if err := os.Link(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("publish report without replacing an existing artifact: %w", err)
	}
	removeErr := os.Remove(tmp)
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return errors.Join(removeErr, err)
	}
	syncErr := directory.Sync()
	closeErr = directory.Close()
	return errors.Join(removeErr, syncErr, closeErr)
}

func writeReport(path string, rep *report) error {
	rep.FinishedUTC = time.Now().UTC().Format(time.RFC3339Nano)
	return atomicJSONNoReplace(path, rep)
}

func openEngine(root string, pageSize int) (*compactafero.FS, *core.FileSystem, error) {
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		return nil, nil, err
	}
	store := &chunk.Store{Backend: objects, Codec: codec.Raw{}}
	storage, err := core.New(option.Config{Chunks: store},
		option.WithMetadata(meta.Options{Path: filepath.Join(root, "metadata.db"), Engine: meta.EngineBolt}),
		option.WithChunkSize(1<<20),
		option.WithDirectoryPageSize(pageSize),
		option.WithRead(option.ReadConfig{}),
		option.WithWorkers(1),
		option.WithWriteQueue(64),
		option.WithSyncBackend(true),
		option.WithoutMetadataBackup(),
	)
	if err != nil {
		return nil, nil, err
	}
	view, err := compactafero.New(storage, compactafero.Options{SyncBackend: true})
	if err != nil {
		_ = storage.Close()
		return nil, nil, err
	}
	return view, storage, nil
}

func main() {
	root := flag.String("root", "", "new empty root for this isolated benchmark")
	output := flag.String("output", "", "new report JSON path outside the benchmark root")
	variant := flag.String("variant", "", "old or current label, recorded verbatim")
	commit := flag.String("source-commit", "", "source commit recorded in the report")
	harnessSHA := flag.String("harness-sha256", "", "SHA-256 of this workload source")
	workload := flag.String("workload", "all", "metadata, data or all")
	files := flag.Int("files", 1000, "number of files/operations; at most 1,000,000")
	payloadBytes := flag.Int("payload-bytes", 4096, "data payload per file; metadata workload also accepts zero")
	appendBytes := flag.Int("append-bytes", 1024, "append payload per file")
	pageSize := flag.Int("directory-page-size", 256, "Afero Readdir page size")
	verifyEvery := flag.Int("verify-every", 64, "sample full payload checks; 1 verifies every file")
	warmup := flag.Bool("warmup", true, "perform an untimed bounded native Afero warmup")
	flag.Parse()

	if runtime.GOOS != "linux" {
		fmt.Fprintln(os.Stderr, "benchmark-singlewriter requires Linux /proc and syscall.Getrusage")
		os.Exit(2)
	}
	if *root == "" || *output == "" || *variant == "" || *commit == "" || *harnessSHA == "" {
		fmt.Fprintln(os.Stderr, "root, output, variant, source-commit and harness-sha256 are required")
		os.Exit(2)
	}
	if *workload != "metadata" && *workload != "data" && *workload != "all" {
		fmt.Fprintln(os.Stderr, "workload must be metadata, data or all")
		os.Exit(2)
	}
	if *files < 1 || *files > maxFiles || *appendBytes < 0 || *pageSize < 1 || *payloadBytes < 0 || *verifyEvery < 1 {
		fmt.Fprintf(os.Stderr, "files must be in 1..%d; sizes non-negative; page and verification intervals positive\n", maxFiles)
		os.Exit(2)
	}
	if *workload != "metadata" && (*payloadBytes < 1 || *appendBytes < 1) {
		fmt.Fprintln(os.Stderr, "data and all workloads require positive payload and append sizes")
		os.Exit(2)
	}
	absoluteRoot, err := filepath.Abs(*root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	absoluteOutput, err := filepath.Abs(*output)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if rel, err := filepath.Rel(absoluteRoot, absoluteOutput); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		fmt.Fprintln(os.Stderr, "output must not be inside the benchmark root")
		os.Exit(2)
	}
	if err := validateEmptyRoot(absoluteRoot); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	started := time.Now()
	rep := report{
		Version:            reportVersion,
		Kind:               "compactfs-singlewriter-native-benchmark",
		Variant:            *variant,
		SourceCommit:       *commit,
		HarnessSHA256:      *harnessSHA,
		BuildSourceCommit:  buildSourceCommit,
		BuildSourceTree:    buildSourceTree,
		BuildHarnessSHA256: buildHarnessSHA,
		BuildVariant:       buildVariant,
		BuildProvenance:    "trusted coordinator go build -ldflags -X injection from a clean detached source commit; ELF VCS stamp is not claimed",
		Workload:           *workload,
		Root:               absoluteRoot,
		Files:              *files,
		PayloadBytes:       *payloadBytes,
		AppendBytes:        *appendBytes,
		DirectoryPageSize:  *pageSize,
		ChunkSize:          1 << 20,
		Codec:              "raw",
		MetadataEngine:     "bbolt",
		SyncBackend:        true,
		ReadCacheBytes:     0,
		Workers:            1,
		WriteQueue:         64,
		Warmup:             *warmup,
		VerifyEvery:        *verifyEvery,
		GoVersion:          runtime.Version(),
		GOOS:               runtime.GOOS,
		GOARCH:             runtime.GOARCH,
		GOMAXPROCS:         runtime.GOMAXPROCS(0),
		CommandLine:        append([]string(nil), os.Args...),
		StartedUTC:         started.UTC().Format(time.RFC3339Nano),
		ProcessBefore:      processSnapshotNow(),
		DurabilityBoundary: "local bbolt metadata and Local backend; File.Sync uses WithSyncBackend(true) and waits for backend persistence; no distributed RF3 or Raft quorum is present",
		Errors:             make([]string, 0),
		Stages:             make([]stageReport, 0, 16),
		Limitations: []string{
			"Single-process native Afero adapter. This is not a distributed cluster benchmark and c=1 elsewhere must never be relabeled as this legacy implementation.",
			"Metadata operations and data payloads use one fixed Local backend and bbolt on the same host filesystem.",
			"Reads follow writes on the same filesystem and may consume the host page cache; global caches are not dropped.",
			"Percentiles are exact nearest-rank values over every measured operation or directory page in this one process.",
			"Cross-generation comparison must use the Python coordinator's round and adapter normalization; this report alone is not a comparison conclusion.",
		},
	}

	view, storage, err := openEngine(absoluteRoot, *pageSize)
	if err != nil {
		rep.Error = err.Error()
		rep.Errors = append(rep.Errors, err.Error())
		rep.ProcessAfter = processSnapshotNow()
		rep.WallSeconds = time.Since(started).Seconds()
		if writeErr := writeReport(absoluteOutput, &rep); writeErr != nil {
			fmt.Fprintln(os.Stderr, writeErr)
			os.Exit(1)
		}
		os.Exit(1)
	}
	rep.ProcessBefore = processSnapshotNow()
	runner := &app{
		fs:          view,
		storage:     storage,
		files:       *files,
		payload:     *payloadBytes,
		append:      *appendBytes,
		pageSize:    *pageSize,
		verifyEvery: *verifyEvery,
	}
	if *warmup {
		rep.WarmupOperations, err = runner.warmup()
		if err != nil {
			runner.addError("warmup: %v", err)
		}
	}
	if err == nil {
		switch *workload {
		case "metadata":
			err = runner.runMetadata()
		case "data":
			err = runner.runData()
		default:
			if err = runner.runMetadata(); err == nil {
				err = runner.runData()
			}
		}
	}
	closeViewErr := view.Close()
	closeStorageErr := storage.Close()
	if joinErr := errors.Join(closeViewErr, closeStorageErr); joinErr != nil {
		rep.Errors = append(rep.Errors, "close: "+joinErr.Error())
		if err == nil {
			err = joinErr
		}
	}
	rep.Stages = append(rep.Stages, runner.stages...)
	rep.Errors = append(rep.Errors, runner.errors...)
	rep.CorrectnessChecks = append(rep.CorrectnessChecks, runner.correctness...)
	if err != nil {
		rep.Error = err.Error()
	}
	rep.Success = err == nil
	rep.WallSeconds = time.Since(started).Seconds()
	rep.ProcessAfter = processSnapshotNow()
	if usage, usageErr := directoryUsage(absoluteRoot); usageErr == nil {
		rep.DiskUsage = usage
	} else {
		rep.Errors = append(rep.Errors, "disk usage: "+usageErr.Error())
		rep.Success = false
	}
	if writeErr := writeReport(absoluteOutput, &rep); writeErr != nil {
		fmt.Fprintln(os.Stderr, writeErr)
		os.Exit(1)
	}
	if !rep.Success {
		fmt.Fprintln(os.Stderr, rep.Error)
		os.Exit(1)
	}
}
