package meta

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Check every independently known seed field and the exact allocator increment.
// Root mtime/ctime have only an API-UTC-bound oracle, not an independently known
// last-writer timestamp. Fresh verification also requires the complete root to
// equal the RAM root; neither observed snapshot replaces the seed oracle.
func nativeOverwriteCycleVerify(got Snapshot, seedRoot Entry, cycles int, start, end time.Time, ramRoot *Entry) error {
	if got.NextInode != uint64(attributesQueueFiles+2)+uint64(cycles) {
		return fmt.Errorf("cycle allocator: got=%d want=%d", got.NextInode, uint64(attributesQueueFiles+2)+uint64(cycles))
	}
	root := got.Entries[1]
	for _, stamp := range []time.Time{root.ModTime, root.ChangeTime} {
		if stamp.IsZero() || stamp.Before(start) || stamp.After(end) {
			return fmt.Errorf("cycle root time outside API UTC bounds: %s not [%s,%s]", stamp, start, end)
		}
	}
	if ramRoot != nil && !reflect.DeepEqual(root, *ramRoot) {
		return fmt.Errorf("fresh cycle root differs from complete RAM root")
	}
	wantRoot := seedRoot
	wantRoot.ModTime, wantRoot.ChangeTime = root.ModTime, root.ChangeTime
	// The allocator was checked above. Normalize only this local struct field
	// so the shared verifier can check all 100k seed entries, dentries, chunks,
	// xattrs, root's other fields, absence of extra inodes, and zero orphans.
	got.NextInode = attributesQueueFiles + 2
	return attributesQueueVerify(got, wantRoot, nil, nil, time.Time{}, time.Time{})
}

// BenchmarkNamespaceCreateUnlinkQueueSync measures real public Namespace Create
// followed by Unlink, including normal asynchronous admission and immediate
// terminal Sync. It is a metadata component control, not FUSE or data I/O.
// Each iteration is ONE create-unlink cycle, hence two successful API operations.
// Standard ns/op, B/op, allocs/op, write-return-ns/op and terminal-sync-ns/op all
// use cycles (b.N), not individual APIs. The audit keeps Operations=b.N and
// explicitly records unit=create-unlink-cycle plus actual_api_operations=2*b.N.
//
// The same immutable 100k baseline seed/copy protocol as the attribute cells is
// used. Each worker has one precomputed, disjoint name outside the seed grammar
// and reuses that name only after its own successful unlink. No fmt, pathname
// construction, lookup, or mutation retry occurs inside the cycle. This control
// includes the real same-parent Namespace locks and create/delete fallback work.
// Full seed and allocator/root validation occur after immediate Sync; ordinary
// Close and a fresh same-volume OpenNamespace repeat all checks. Two generations
// are recorded per invocation, including the framework's b.N=1 probe.
func BenchmarkNamespaceCreateUnlinkQueueSync(b *testing.B) {
	for _, workers := range []int{1, 16} {
		b.Run(fmt.Sprintf("%s/P%d", EngineNative, workers), func(b *testing.B) {
			ctx := context.Background()
			audit := &attributesQueueAudit{Benchmark: b.Name(), PID: os.Getpid(), Engine: EngineNative,
				Shape: "create-unlink-cycle", Workers: workers, GOMAXPROCS: runtime.GOMAXPROCS(0),
				Operations: b.N, ProbeSized: b.N == 1, Unit: "create-unlink-cycle",
				RootTimeOracle: "API-bounded mtime/ctime; fresh complete-root equality; no independent last-writer timestamp"}
			fail := func(format string, args ...any) { audit.Error = fmt.Sprintf(format, args...); b.Fatal(audit.Error) }
			templateRoot := os.Getenv("COMPACTFS_ATTR_SEED_TEMPLATE_ROOT")
			manifest, seed, manifestSHA, err := attributesQueueReadSeed(templateRoot, EngineNative)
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
			owned, err := os.MkdirTemp(benchRoot, "cpfs-cycle-queue-")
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
				audit.Completed = audit.SeedVerifiedBefore && audit.SeedVerifiedAfter && audit.PreflightVerified && audit.RAMVerified && audit.ReopenVerified && audit.AllGenerationsClosed && audit.OwnedRootRemoved && len(audit.Generations) == 2 && audit.Attempted == b.N && audit.Succeeded == b.N && audit.CreateAttempted == b.N && audit.CreateSucceeded == b.N && audit.UnlinkAttempted == b.N && audit.UnlinkSucceeded == b.N && audit.ActualAPIOperations == 2*b.N && audit.Error == "" && !b.Failed()
				if err := attributesQueueWriteAudit(auditPath, audit); err != nil {
					b.Errorf("audit JSONL: %v", err)
				}
			})
			if auditPath != "" && (!filepath.IsAbs(auditPath) || filepath.Clean(auditPath) == owned || strings.HasPrefix(filepath.Clean(auditPath), owned+string(os.PathSeparator))) {
				fail("audit path must be absolute and outside the owned volume")
			}
			if err := attributesQueueCopySeed(templateRoot, EngineNative, manifestSHA, seed, owned); err != nil {
				fail("copy baseline seed: %v", err)
			}
			audit.SeedFilesCopied, audit.SeedVerifiedBefore = len(seed.Files), true
			audit.MetadataPath = filepath.Join(owned, seed.MetadataRelative)
			open := func(role string) *attributesQueueGeneration {
				engine, err := Open(Options{Path: audit.MetadataPath, Engine: EngineNative, SyncPolicy: SyncInterval})
				if err != nil {
					fail("open %s: %v", role, err)
				}
				generation := &attributesQueueGeneration{Role: role, OpenedUTC: time.Now().UTC().Format(time.RFC3339Nano), engine: engine}
				audit.Generations = append(audit.Generations, generation)
				return generation
			}
			generation := open("measure-copied-seed")
			namespace, err := OpenNamespace(ctx, generation.engine)
			if err != nil {
				fail("OpenNamespace seed: %v", err)
			}
			if err := generation.engine.(Syncer).Sync(ctx); err != nil {
				fail("Sync initialized namespace: %v", err)
			}
			if err := attributesQueueVerify(namespace.Snapshot(), manifest.Root, nil, nil, time.Time{}, time.Time{}); err != nil {
				fail("preflight: %v", err)
			}
			if namespace.VolumeID() != seed.VolumeID {
				fail("copied namespace changed template volume ID")
			}
			audit.PreflightVerified = true
			type workerResult struct {
				createAttempted, createSucceeded int
				unlinkAttempted, unlinkSucceeded int
				err                              error
			}
			results := make([]workerResult, workers)
			names := make([]string, workers)
			for worker := range names {
				names[worker] = fmt.Sprintf("cycle-worker-%02d", worker)
			}
			start := make(chan struct{})
			var ready, done sync.WaitGroup
			ready.Add(workers)
			done.Add(workers)
			for worker := 0; worker < workers; worker++ {
				cycles := (worker+1)*b.N/workers - worker*b.N/workers
				go func(worker, cycles int) {
					defer done.Done()
					ready.Done()
					<-start
					for cycle := 0; cycle < cycles; cycle++ {
						results[worker].createAttempted++
						created, err := namespace.Create(ctx, 1, names[worker], KindFile, 0600, 12001, 12002)
						if err != nil {
							results[worker].err = err
							return
						}
						results[worker].createSucceeded++
						results[worker].unlinkAttempted++
						removed, err := namespace.Unlink(ctx, 1, names[worker], UnlinkNonDirectory)
						if err != nil {
							results[worker].err = err
							return
						}
						results[worker].unlinkSucceeded++
						// Return identity must refer to this worker's just-created
						// single-link inode; no follow-up lookup is added to timing.
						if created.Inode == 0 || removed.Inode != created.Inode || created.Parent != 1 || removed.Parent != 1 || created.Name != names[worker] || removed.Name != names[worker] || created.Nlink != 1 || removed.Nlink != 0 || created.Kind != KindFile || removed.Kind != KindFile {
							results[worker].err = fmt.Errorf("create/unlink returned inconsistent identity")
							return
						}
					}
				}(worker, cycles)
			}
			ready.Wait()
			b.ReportAllocs()
			b.ResetTimer()
			began := time.Now()
			close(start)
			done.Wait()
			apiEnd := time.Now()
			// Immediate Sync follows join; no validation or observer intervenes.
			syncErr := generation.engine.(Syncer).Sync(ctx)
			syncEnd := time.Now()
			b.StopTimer()
			audit.APIStartedUTC, audit.APIFinishedUTC = began.UTC(), apiEnd.UTC()
			audit.WriteReturnNS, audit.TerminalSyncNS = apiEnd.Sub(began).Nanoseconds(), syncEnd.Sub(apiEnd).Nanoseconds()
			audit.TimedTotalNS = b.Elapsed().Nanoseconds()
			for worker, result := range results {
				audit.CreateAttempted += result.createAttempted
				audit.CreateSucceeded += result.createSucceeded
				audit.UnlinkAttempted += result.unlinkAttempted
				audit.UnlinkSucceeded += result.unlinkSucceeded
				if result.err != nil {
					audit.Error += fmt.Sprintf("worker%d: %v; ", worker, result.err)
				}
			}
			audit.Attempted, audit.Succeeded = audit.CreateAttempted, audit.UnlinkSucceeded
			audit.ActualAPIOperations = audit.CreateSucceeded + audit.UnlinkSucceeded
			if syncErr != nil {
				audit.Error += "terminal Sync: " + syncErr.Error()
			}
			if audit.Error != "" {
				b.Fatal(audit.Error)
			}
			if audit.CreateAttempted != b.N || audit.CreateSucceeded != b.N || audit.UnlinkAttempted != b.N || audit.UnlinkSucceeded != b.N {
				fail("cycle counts: create=%d/%d unlink=%d/%d expected=%d", audit.CreateSucceeded, audit.CreateAttempted, audit.UnlinkSucceeded, audit.UnlinkAttempted, b.N)
			}
			b.ReportMetric(2, "api-operations/op")
			b.ReportMetric(float64(audit.WriteReturnNS)/float64(b.N), "write-return-ns/op")
			b.ReportMetric(float64(audit.TerminalSyncNS)/float64(b.N), "terminal-sync-ns/op")
			b.ReportMetric(apiEnd.Sub(began).Seconds(), "api-seconds")
			ram := namespace.Snapshot()
			if err := nativeOverwriteCycleVerify(ram, manifest.Root, b.N, began.UTC(), apiEnd.UTC(), nil); err != nil {
				fail("RAM final: %v", err)
			}
			audit.RAMVerified = true
			ramRoot := ram.Entries[1]
			if err := attributesQueueClose(generation); err != nil {
				fail("close measured engine: %v", err)
			}
			generation = open("fresh-verify")
			fresh, err := OpenNamespace(ctx, generation.engine)
			if err != nil {
				fail("fresh namespace: %v", err)
			}
			if fresh.VolumeID() != seed.VolumeID {
				fail("fresh namespace changed volume ID")
			}
			if err := nativeOverwriteCycleVerify(fresh.Snapshot(), manifest.Root, b.N, began.UTC(), apiEnd.UTC(), &ramRoot); err != nil {
				fail("fresh final: %v", err)
			}
			audit.ReopenVerified = true
			if err := attributesQueueClose(generation); err != nil {
				fail("close fresh engine: %v", err)
			}
			if err := attributesQueueCheckSeed(templateRoot, EngineNative, manifestSHA, seed); err != nil {
				fail("template changed after invocation: %v", err)
			}
			audit.SeedVerifiedAfter = true
			b.ReportMetric(float64(len(audit.Generations)), "open-generations")
		})
	}
}
