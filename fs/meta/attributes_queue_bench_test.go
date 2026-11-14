package meta

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

const attributesQueueFiles = 100_000

type attributesQueueGeneration struct {
	Role        string `json:"role"`
	OpenedUTC   string `json:"opened_utc"`
	CloseCalled bool   `json:"close_called"`
	ClosedUTC   string `json:"closed_utc,omitempty"`
	CloseError  string `json:"close_error,omitempty"`
	engine      Engine
}

type attributesQueueAudit struct {
	Benchmark            string                       `json:"benchmark"`
	PID                  int                          `json:"pid"`
	Engine               string                       `json:"engine"`
	Shape                string                       `json:"shape"`
	Workers              int                          `json:"workers"`
	GOMAXPROCS           int                          `json:"gomaxprocs"`
	Operations           int                          `json:"operations"`
	ProbeSized           bool                         `json:"probe_sized_invocation"`
	HeldView             bool                         `json:"held_view,omitempty"`
	HeldViewBefore       bool                         `json:"held_view_verified_before,omitempty"`
	HeldViewAfter        bool                         `json:"held_view_verified_after,omitempty"`
	HeldViewReleased     bool                         `json:"held_view_released,omitempty"`
	Unit                 string                       `json:"unit,omitempty"`
	CreateAttempted      int                          `json:"create_attempted,omitempty"`
	CreateSucceeded      int                          `json:"create_succeeded,omitempty"`
	UnlinkAttempted      int                          `json:"unlink_attempted,omitempty"`
	UnlinkSucceeded      int                          `json:"unlink_succeeded,omitempty"`
	ActualAPIOperations  int                          `json:"actual_api_operations,omitempty"`
	RootTimeOracle       string                       `json:"root_time_oracle,omitempty"`
	OwnedRoot            string                       `json:"owned_root"`
	MetadataPath         string                       `json:"metadata_path"`
	SeedTemplateRoot     string                       `json:"seed_template_root"`
	SeedManifestSHA256   string                       `json:"seed_manifest_sha256"`
	SeedVolumeID         string                       `json:"seed_volume_id"`
	SeedFilesCopied      int                          `json:"seed_files_copied"`
	SeedVerifiedBefore   bool                         `json:"seed_verified_before"`
	SeedVerifiedAfter    bool                         `json:"seed_verified_after"`
	Generations          []*attributesQueueGeneration `json:"generations"`
	Attempted            int                          `json:"attempted"`
	Succeeded            int                          `json:"succeeded"`
	APIStartedUTC        time.Time                    `json:"api_started_utc"`
	APIFinishedUTC       time.Time                    `json:"api_finished_utc"`
	WriteReturnNS        int64                        `json:"write_return_ns"`
	TerminalSyncNS       int64                        `json:"terminal_sync_ns"`
	TimedTotalNS         int64                        `json:"timed_total_ns"`
	PreflightVerified    bool                         `json:"preflight_verified"`
	RAMVerified          bool                         `json:"ram_verified"`
	ReopenVerified       bool                         `json:"reopen_verified"`
	AllGenerationsClosed bool                         `json:"all_generations_closed"`
	OwnedRootRemoved     bool                         `json:"owned_root_removed"`
	Completed            bool                         `json:"completed"`
	Error                string                       `json:"error,omitempty"`
}

func attributesQueueSeedEntry(index int) Entry {
	stamp := time.Unix(1_600_000_000, 123_456_789).UTC()
	entry := Entry{Inode: uint64(index + 2), Parent: 1, Name: fmt.Sprintf("f%09d", index), Kind: KindFile,
		Nlink: 1, Mode: 0644, UID: 12001, GID: 12002, ModTime: stamp, AccessTime: stamp, ChangeTime: stamp}
	if index == 0 {
		// One metadata-only data/xattr sentinel; the other 99,999 files are empty.
		// No backend is opened and no payload read/write is being measured.
		entry.Size = 1
		entry.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte{0x5a}), Codec: "raw", RawSize: 1, StoredSize: 1}}
		entry.Xattrs = map[string][]byte{"user.keep": {0, 0xff, 'x'}}
	}
	return entry
}

func attributesQueueSeed() (Snapshot, Entry) {
	snapshot := NewSnapshot()
	root := snapshot.Entries[1]
	root.Nlink = 2
	root.ModTime = time.Unix(1_600_000_000, 11).UTC()
	root.AccessTime = time.Unix(1_600_000_000, 22).UTC()
	root.ChangeTime = time.Unix(1_600_000_000, 33).UTC()
	snapshot.Entries[1] = root
	snapshot.NextInode = attributesQueueFiles + 2
	for index := 0; index < attributesQueueFiles; index++ {
		entry := attributesQueueSeedEntry(index)
		snapshot.Entries[entry.Inode] = entry
	}
	return snapshot, root
}

// The expected final mode comes from the fixed worker operation count, never
// from the API's observed mode. Only ctime is obtained from the last accepted
// return: it must also be in the API UTC bounds and survive Sync/close/reopen.
// Fixed seed mtime/atime and every unrelated field remain independently known.
func attributesQueueVerify(got Snapshot, root Entry, visits []int, changes []time.Time, start, end time.Time) error {
	if err := got.Validate(); err != nil {
		return err
	}
	if got.Version != CurrentVersion || got.NextInode != attributesQueueFiles+2 || len(got.Entries) != attributesQueueFiles+1 || len(got.Dentries) != attributesQueueFiles || len(got.Orphans) != 0 {
		return fmt.Errorf("snapshot shape changed: version=%d next=%d entries=%d dentries=%d orphans=%d", got.Version, got.NextInode, len(got.Entries), len(got.Dentries), len(got.Orphans))
	}
	if !reflect.DeepEqual(got.Entries[1], root) {
		return fmt.Errorf("root attributes changed")
	}
	for index := 0; index < attributesQueueFiles; index++ {
		want := attributesQueueSeedEntry(index)
		if visits != nil && visits[index] > 0 {
			if visits[index]%2 != 0 {
				want.Mode = 0600
			}
			change := changes[index]
			if change.IsZero() || change.Before(start) || change.After(end) {
				return fmt.Errorf("inode %d ctime outside API UTC bounds: %s not [%s,%s]", want.Inode, change, start, end)
			}
			want.ChangeTime = change
		}
		if entry, ok := got.Entries[want.Inode]; !ok || !reflect.DeepEqual(entry, want) {
			return fmt.Errorf("inode %d attributes/data/xattrs mismatch: got=%+v want=%+v", want.Inode, entry, want)
		}
		if got.Dentries[index] != (Dentry{Parent: 1, Name: want.Name, Inode: want.Inode}) {
			return fmt.Errorf("dentry %d changed: %+v", index, got.Dentries[index])
		}
	}
	return nil
}

func attributesQueueClose(generation *attributesQueueGeneration) error {
	if generation.CloseCalled {
		if generation.CloseError != "" {
			return fmt.Errorf("earlier Close: %s", generation.CloseError)
		}
		return nil
	}
	generation.CloseCalled = true
	err := generation.engine.Close()
	generation.ClosedUTC = time.Now().UTC().Format(time.RFC3339Nano)
	if err != nil {
		generation.CloseError = err.Error()
	} else {
		// Audit metadata must not retain a closed seed's complete native tree
		// throughout the measured generation. No forced GC is introduced.
		generation.engine = nil
	}
	return err
}

func attributesQueueWriteAudit(path string, audit *attributesQueueAudit) error {
	if path == "" {
		return nil
	}
	path = filepath.Clean(path)
	if !filepath.IsAbs(path) || path == audit.OwnedRoot || strings.HasPrefix(path, audit.OwnedRoot+string(os.PathSeparator)) {
		return fmt.Errorf("audit path must be absolute and outside the owned volume")
	}
	data, err := json.Marshal(audit)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	n, writeErr := file.Write(data)
	closeErr := file.Close()
	if writeErr != nil {
		return writeErr
	}
	if n != len(data) {
		return fmt.Errorf("short audit write: %d/%d", n, len(data))
	}
	return closeErr
}

// BenchmarkAttributesQueueSync is a real namespace/queue/Sync component screen,
// not FUSE or a data-throughput test. Run with -benchtime=4000000x -count=1;
// b.N is the TOTAL API count across workers, not a per-worker count. Go may also
// invoke b.N=1 as its framework probe. Every invocation gets its own fresh disk
// volume and full validation; optional audit JSONL records their actual number.
//
// COMPACTFS_ATTR_SEED_TEMPLATE_ROOT must name the immutable baseline-prepared
// template. Each invocation copies ordinary files to new inodes before public
// OpenNamespace; neither version opens an engine on the template. Native's
// preparation uses public Compact/close/reopen, while both versions copy the
// same bbolt physical layout. Copy/hash/preflight are outside the timer.
// Both engines retain default 50ms SyncInterval and their actual asynchronous
// queue. Every invocation has a measured and a fresh-verification generation.
// No private tree,
// fake Tx, experiment-added GC, bypass of mutationMu, or alternative ACK policy
// is used. Go testing runN still performs framework GC before the fixture.
//
// Timer covers barrier release -> worker join -> immediately Sync -> return.
// write-return-ns/op includes worker scheduling/join; terminal-sync-ns/op is the
// subsequent drain/fsync call. Full field/data/xattr/topology checks happen only
// after that Sync, followed by close and a fresh same-volume namespace reopen.
func BenchmarkAttributesQueueSync(b *testing.B) {
	benchmarkAttributesQueueSync(b, []string{EngineNative, EngineBolt}, false)
}

// BenchmarkAttributesQueueHeldViewSync is the native held-View COW control.
// One public View starts before timing, remains live through terminal Sync, and
// verifies the complete unchanged seed through that same transaction before
// and after the measured updates. The lease is released before ordinary close.
// The original eight cells above use exactly the same worker/timing/validation
// path without the additional lease. No held-View result measures a zero-reader
// publication fast path.
func BenchmarkAttributesQueueHeldViewSync(b *testing.B) {
	benchmarkAttributesQueueSync(b, []string{EngineNative}, true)
}

// This adapter lets the production Store decoder inspect a borrowed ReadTx
// without opening a second View at the new root. It neither owns the Engine nor
// permits writes. All decoding and full-seed verification remain outside timing.
type attributesQueueReadLease struct{ tx ReadTx }

func (l attributesQueueReadLease) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(l.tx)
}
func (attributesQueueReadLease) Update(context.Context, func(Tx) error) error {
	return fmt.Errorf("held benchmark View is read-only")
}
func (attributesQueueReadLease) Close() error {
	return fmt.Errorf("held benchmark View does not own an Engine")
}

func attributesQueueVerifyHeld(ctx context.Context, view ReadTx, root Entry, volumeID string) error {
	value, err := view.Get([]byte(stateBucket), []byte(stateVolumeID))
	if err != nil {
		return err
	}
	if string(value) != volumeID {
		return fmt.Errorf("held View changed volume ID")
	}
	snapshot, err := (&EngineStore{Engine: attributesQueueReadLease{tx: view}}).Load(ctx)
	if err != nil {
		return err
	}
	return attributesQueueVerify(cloneSnapshot(snapshot), root, nil, nil, time.Time{}, time.Time{})
}

func benchmarkAttributesQueueSync(b *testing.B, kinds []string, heldView bool) {
	for _, kind := range kinds {
		for _, shape := range []struct {
			name    string
			targets int
		}{{"hot1024", 1024}, {"wide100k", attributesQueueFiles}} {
			for _, workers := range []int{1, 16} {
				b.Run(fmt.Sprintf("%s/%s/P%d", kind, shape.name, workers), func(b *testing.B) {
					ctx := context.Background()
					audit := &attributesQueueAudit{Benchmark: b.Name(), PID: os.Getpid(), Engine: kind, Shape: shape.name,
						Workers: workers, GOMAXPROCS: runtime.GOMAXPROCS(0), Operations: b.N, ProbeSized: b.N == 1, HeldView: heldView}
					fail := func(format string, args ...any) { audit.Error = fmt.Sprintf(format, args...); b.Fatal(audit.Error) }
					templateRoot := os.Getenv("COMPACTFS_ATTR_SEED_TEMPLATE_ROOT")
					manifest, seed, manifestSHA, err := attributesQueueReadSeed(templateRoot, kind)
					if err != nil {
						fail("baseline seed manifest: %v", err)
					}
					audit.SeedTemplateRoot, audit.SeedManifestSHA256, audit.SeedVolumeID = templateRoot, manifestSHA, seed.VolumeID
					benchRoot := os.Getenv("COMPACTFS_META_BENCH_ROOT")
					if benchRoot == "" {
						benchRoot = "/data1"
					}
					if !filepath.IsAbs(benchRoot) {
						fail("benchmark root must be absolute")
					}
					benchRoot = filepath.Clean(benchRoot)
					info, err := os.Stat(benchRoot)
					if err != nil || !info.IsDir() {
						fail("benchmark root must be an existing directory: %v", err)
					}
					owned, err := os.MkdirTemp(benchRoot, "cpfs-attr-queue-")
					if err != nil {
						fail("owned volume: %v", err)
					}
					audit.OwnedRoot = owned
					auditPath := os.Getenv("COMPACTFS_ATTR_BENCH_AUDIT")
					b.Cleanup(func() {
						closed := true
						for _, generation := range audit.Generations {
							if err := attributesQueueClose(generation); err != nil {
								closed = false
								b.Errorf("cleanup %s: %v", generation.Role, err)
							}
						}
						audit.AllGenerationsClosed = closed
						if closed {
							if err := os.RemoveAll(owned); err != nil {
								b.Errorf("owned cleanup: %v", err)
							}
							_, err := os.Lstat(owned)
							audit.OwnedRootRemoved = os.IsNotExist(err)
						}
						audit.Completed = audit.SeedVerifiedBefore && audit.SeedVerifiedAfter && audit.PreflightVerified && audit.RAMVerified && audit.ReopenVerified && audit.AllGenerationsClosed && audit.OwnedRootRemoved && len(audit.Generations) == 2 && audit.Attempted == b.N && audit.Succeeded == b.N && audit.Error == "" && !b.Failed() && (!heldView || (audit.HeldViewBefore && audit.HeldViewAfter && audit.HeldViewReleased))
						if err := attributesQueueWriteAudit(auditPath, audit); err != nil {
							b.Errorf("audit JSONL: %v", err)
						}
					})
					if auditPath != "" && (!filepath.IsAbs(auditPath) || filepath.Clean(auditPath) == owned || strings.HasPrefix(filepath.Clean(auditPath), owned+string(os.PathSeparator))) {
						fail("audit path must be absolute and outside the owned volume")
					}
					if err := attributesQueueCopySeed(templateRoot, kind, manifestSHA, seed, owned); err != nil {
						fail("copy baseline seed: %v", err)
					}
					audit.SeedFilesCopied, audit.SeedVerifiedBefore = len(seed.Files), true
					path := filepath.Join(owned, seed.MetadataRelative)
					audit.MetadataPath = path
					options := Options{Path: path, Engine: kind, SyncPolicy: SyncInterval}
					open := func(role string) *attributesQueueGeneration {
						engine, err := Open(options)
						if err != nil {
							fail("open %s: %v", role, err)
						}
						generation := &attributesQueueGeneration{Role: role, OpenedUTC: time.Now().UTC().Format(time.RFC3339Nano), engine: engine}
						audit.Generations = append(audit.Generations, generation)
						return generation
					}
					generation := open("measure-copied-seed")
					seedRoot := manifest.Root
					namespace, err := OpenNamespace(ctx, generation.engine)
					if err != nil {
						fail("OpenNamespace seed: %v", err)
					}
					if err := generation.engine.(Syncer).Sync(ctx); err != nil {
						fail("Sync initialized namespace: %v", err)
					}
					if err := attributesQueueVerify(namespace.Snapshot(), seedRoot, nil, nil, time.Time{}, time.Time{}); err != nil {
						fail("preflight: %v", err)
					}
					audit.PreflightVerified = true
					volumeID := namespace.VolumeID()
					if volumeID != seed.VolumeID {
						fail("copied namespace changed template volume ID")
					}
					visits := make([]int, attributesQueueFiles)
					changes := make([]time.Time, attributesQueueFiles)
					type workerResult struct {
						attempted, succeeded int
						err                  error
					}
					results := make([]workerResult, workers)
					start := make(chan struct{})
					var ready, done sync.WaitGroup
					ready.Add(workers)
					done.Add(workers)
					var began, apiEnd, syncEnd time.Time
					var syncErr error
					measure := func() {
						for worker := 0; worker < workers; worker++ {
							first, last := worker*shape.targets/workers, (worker+1)*shape.targets/workers
							operations := (worker+1)*b.N/workers - worker*b.N/workers
							width := last - first
							for target := first; target < last; target++ {
								if offset := target - first; operations > offset {
									visits[target] = 1 + (operations-1-offset)/width
								}
							}
							go func(worker, first, width, operations int) {
								defer done.Done()
								ready.Done()
								<-start
								for operation := 0; operation < operations; operation++ {
									target := first + operation%width
									mode := uint32(0600)
									if (operation/width)%2 != 0 {
										mode = 0644
									}
									results[worker].attempted++
									entry, err := namespace.UpdateAttributes(ctx, uint64(target+2), AttributeUpdate{Mode: &mode})
									if err != nil {
										results[worker].err = fmt.Errorf("worker%d operation%d: %w", worker, operation, err)
										return
									}
									results[worker].succeeded++
									changes[target] = entry.ChangeTime
								}
							}(worker, first, width, operations)
						}
						ready.Wait()
						b.ReportAllocs()
						b.ResetTimer()
						began = time.Now()
						close(start)
						done.Wait()
						apiEnd = time.Now()
						// No validation, stats call or full traversal between join and Sync.
						syncErr = generation.engine.(Syncer).Sync(ctx)
						syncEnd = time.Now()
						b.StopTimer()
					}
					if heldView {
						if err := generation.engine.View(ctx, func(view ReadTx) error {
							if err := attributesQueueVerifyHeld(ctx, view, seedRoot, volumeID); err != nil {
								return fmt.Errorf("held View before updates: %w", err)
							}
							audit.HeldViewBefore = true
							measure()
							if err := attributesQueueVerifyHeld(ctx, view, seedRoot, volumeID); err != nil {
								return fmt.Errorf("held View after Sync: %w", err)
							}
							audit.HeldViewAfter = true
							return nil
						}); err != nil {
							fail("held View: %v", err)
						}
						audit.HeldViewReleased = true
					} else {
						measure()
					}
					audit.APIStartedUTC, audit.APIFinishedUTC = began.UTC(), apiEnd.UTC()
					audit.WriteReturnNS, audit.TerminalSyncNS = apiEnd.Sub(began).Nanoseconds(), syncEnd.Sub(apiEnd).Nanoseconds()
					audit.TimedTotalNS = b.Elapsed().Nanoseconds()
					for worker, result := range results {
						audit.Attempted += result.attempted
						audit.Succeeded += result.succeeded
						if result.err != nil {
							audit.Error += fmt.Sprintf("worker%d: %v; ", worker, result.err)
						}
					}
					if syncErr != nil {
						audit.Error += "terminal Sync: " + syncErr.Error()
					}
					if audit.Error != "" {
						b.Fatal(audit.Error)
					}
					if audit.Attempted != b.N || audit.Succeeded != b.N {
						fail("count attempted=%d succeeded=%d expected=%d", audit.Attempted, audit.Succeeded, b.N)
					}
					b.ReportMetric(float64(audit.WriteReturnNS)/float64(b.N), "write-return-ns/op")
					b.ReportMetric(float64(audit.TerminalSyncNS)/float64(b.N), "terminal-sync-ns/op")
					b.ReportMetric(apiEnd.Sub(began).Seconds(), "api-seconds")
					if err := attributesQueueVerify(namespace.Snapshot(), seedRoot, visits, changes, began.UTC(), apiEnd.UTC()); err != nil {
						fail("RAM final: %v", err)
					}
					audit.RAMVerified = true
					if err := attributesQueueClose(generation); err != nil {
						fail("close measured engine: %v", err)
					}
					generation = open("fresh-verify")
					fresh, err := OpenNamespace(ctx, generation.engine)
					if err != nil {
						fail("fresh namespace: %v", err)
					}
					if fresh.VolumeID() != volumeID {
						fail("fresh namespace changed volume ID")
					}
					if err := attributesQueueVerify(fresh.Snapshot(), seedRoot, visits, changes, began.UTC(), apiEnd.UTC()); err != nil {
						fail("fresh final: %v", err)
					}
					audit.ReopenVerified = true
					if err := attributesQueueClose(generation); err != nil {
						fail("close fresh engine: %v", err)
					}
					if err := attributesQueueCheckSeed(templateRoot, kind, manifestSHA, seed); err != nil {
						fail("template changed after invocation: %v", err)
					}
					audit.SeedVerifiedAfter = true
					b.ReportMetric(float64(len(audit.Generations)), "open-generations")
				})
			}
		}
	}
}
