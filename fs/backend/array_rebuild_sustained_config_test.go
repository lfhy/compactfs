package backend

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mapEnv(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestArrayRebuildSustainedConfigBoundsDurationAndOperations(t *testing.T) {
	defaults, err := loadSustainedBenchConfig(mapEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if defaults.writeMode != sustainedWriteCreate || defaults.objects != 1000 || defaults.writeDuration != 0 || defaults.layout != "both" {
		t.Fatalf("defaults=%+v", defaults)
	}

	for _, layout := range []string{"raid10", "ec"} {
		selected, err := loadSustainedBenchConfig(mapEnv(map[string]string{"CPFS_ARRAY_REBUILD_BENCH_LAYOUT": layout}))
		if err != nil || selected.layout != layout {
			t.Fatalf("layout %q config=%+v err=%v", layout, selected, err)
		}
	}

	duration, err := loadSustainedBenchConfig(mapEnv(map[string]string{
		"CPFS_ARRAY_REBUILD_BENCH_OBJECTS":        "10000",
		"CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION": "2h",
		"CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL": "40ms",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if duration.writeMode != sustainedWriteOverwrite || duration.writeDuration != 2*time.Hour || duration.writeInterval != 40*time.Millisecond {
		t.Fatalf("duration config=%+v", duration)
	}

	overwrite, err := loadSustainedBenchConfig(mapEnv(map[string]string{
		"CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE": "overwrite",
	}))
	if err != nil || overwrite.writeMode != sustainedWriteOverwrite || overwrite.writeDuration != 0 {
		t.Fatalf("overwrite config=%+v err=%v", overwrite, err)
	}

	for name, values := range map[string]map[string]string{
		"duration with create": {"CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION": "2h", "CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE": "create"},
		"duration too short":   {"CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION": "500ms"},
		"duration too long":    {"CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION": "5h"},
		"unknown write mode":   {"CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE": "replace"},
		"negative interval":    {"CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL": "-1ms"},
		"too many objects":     {"CPFS_ARRAY_REBUILD_BENCH_OBJECTS": "100001"},
		"unknown layout":       {"CPFS_ARRAY_REBUILD_BENCH_LAYOUT": "raid50"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadSustainedBenchConfig(mapEnv(values)); err == nil {
				t.Fatalf("accepted invalid config %+v", values)
			}
		})
	}
}

func TestSustainedOperationReservationStopsExactlyAtCeiling(t *testing.T) {
	var counter atomic.Uint64
	if !reserveSustainedOperation(&counter, 2) || !reserveSustainedOperation(&counter, 2) {
		t.Fatal("reservation refused an operation below the ceiling")
	}
	if reserveSustainedOperation(&counter, 2) {
		t.Fatal("reservation exceeded the ceiling")
	}
	if got := counter.Load(); got != 2 {
		t.Fatalf("counter=%d want=2", got)
	}
}

func TestSustainedOperationReservationIsAtomicUnderContention(t *testing.T) {
	const limit = 1000
	var counter atomic.Uint64
	var granted atomic.Uint64
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if reserveSustainedOperation(&counter, limit) {
					granted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if got := granted.Load(); got != limit {
		t.Fatalf("granted=%d want=%d", got, limit)
	}
	if got := counter.Load(); got != limit {
		t.Fatalf("counter=%d want=%d", got, limit)
	}
}

func TestSustainedCoverageRejectsCeilingOrShortDuration(t *testing.T) {
	if err := validateSustainedCoverage(sustainedWriteOverwrite, 2*time.Hour, true, true); err != nil {
		t.Fatalf("ceiling reached after rebuild completed: %v", err)
	}
	if err := validateSustainedCoverage(sustainedWriteOverwrite, 2*time.Hour, false, true); err != nil {
		t.Fatalf("duration covered rebuild: %v", err)
	}
	if err := validateSustainedCoverage(sustainedWriteOverwrite, 2*time.Hour, true, false); err == nil {
		t.Fatal("ceiling reached before rebuild completion was accepted as coverage")
	}
	if err := validateSustainedCoverage(sustainedWriteOverwrite, 2*time.Hour, false, false); err == nil {
		t.Fatal("short duration before rebuild completion was accepted as coverage")
	}
	if err := validateSustainedCoverage(sustainedWriteCreate, 0, false, false); err != nil {
		t.Fatalf("fixed create window rejected: %v", err)
	}
}
