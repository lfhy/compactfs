//go:build ignore

// SPDX-License-Identifier: MIT
package main

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestQueryPathsHotSubset(t *testing.T) {
	wide := queryPaths("/owned/fixture", 100000, 1)
	hot := queryPaths("/owned/fixture", 1024, 1)
	for i, path := range hot {
		if path != wide[i] {
			t.Fatalf("hot path %d differs: %q != %q", i, path, wide[i])
		}
	}
	spread := queryPaths("/owned/fixture", 6, 2)
	if spread[3] != "/owned/fixture/d000001/f000000000" {
		t.Fatalf("second directory: %q", spread[3])
	}
}

func TestRunQueriesCountsAndOptionalLatency(t *testing.T) {
	root := t.TempDir()
	paths := queryPaths(root, 7, 1)
	if err := os.Mkdir(filepath.Dir(paths[0]), 0755); err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"stat", "lookup"} {
		for _, sample := range []bool{false, true} {
			t.Run(action+"/latency="+strconv.FormatBool(sample), func(t *testing.T) {
				const operations = 103
				var latencies []int64
				if sample {
					latencies = make([]int64, operations)
				}
				result := runQueries(action, "random", paths, operations, 16, latencies)
				if result.operations != operations || result.failures != 0 || result.firstError != "" {
					t.Fatalf("successful queries: %+v", result)
				}
				for i, duration := range latencies {
					if duration <= 0 {
						t.Fatalf("latency slot %d not recorded: %d", i, duration)
					}
				}
			})
		}
		result := runQueries(action, "random", []string{filepath.Join(root, "missing")}, 11, 16, nil)
		if result.operations != 11 || result.failures != 11 || result.firstError == "" {
			t.Fatalf("failed queries not accounted for: %+v", result)
		}
	}
}

func TestRunQueriesSequentialCoverage(t *testing.T) {
	root := t.TempDir()
	paths := queryPaths(root, 6, 2)
	for i, path := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		// Missing entries expose which part of the real path set was visited.
		if i == 1 || i == 4 {
			continue
		}
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"stat", "lookup"} {
		for _, tc := range []struct {
			name                 string
			operations, parallel int
			failures             int64
		}{
			{name: "prefix before missing", operations: 1, parallel: 1},
			{name: "first missing", operations: 2, parallel: 1, failures: 1},
			{name: "before second directory missing", operations: 4, parallel: 1, failures: 1},
			{name: "complete path set", operations: 6, parallel: 1, failures: 2},
			{name: "wrap into second pass", operations: 8, parallel: 1, failures: 3},
			{name: "uneven worker partition and wrap", operations: 13, parallel: 4, failures: 4},
			{name: "more workers than operations", operations: 6, parallel: 16, failures: 2},
		} {
			t.Run(action+"/"+tc.name, func(t *testing.T) {
				latencies := make([]int64, tc.operations)
				result := runQueries(action, "sequential", paths, tc.operations, tc.parallel, latencies)
				if result.operations != int64(tc.operations) || result.failures != tc.failures {
					t.Fatalf("path coverage: %+v; want operations=%d failures=%d", result, tc.operations, tc.failures)
				}
				if tc.failures == 0 && result.firstError != "" {
					t.Fatalf("unexpected first error: %q", result.firstError)
				}
				if tc.parallel == 1 && tc.failures > 0 {
					if action == "stat" && !strings.Contains(result.firstError, paths[1]) {
						t.Fatalf("first missing path was not visited in order: %q", result.firstError)
					}
					if action == "lookup" && result.firstError != unix.ENOENT.Error() {
						t.Fatalf("missing O_PATH lookup error: %q", result.firstError)
					}
				}
				for i, duration := range latencies {
					if duration <= 0 {
						t.Fatalf("operation %d was not sampled: %d", i, duration)
					}
				}
			})
		}
	}
}

// Run the real CLI in a child so validation exits and JSON match normal use.
func TestMetadataToolProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_METADATA_TOOL_TEST") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
			flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
			main()
			os.Exit(0)
		}
	}
	os.Exit(3)
}

func runMetadataCLI(t *testing.T, args ...string) (report, string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestMetadataToolProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "COMPACTFS_METADATA_TOOL_TEST=1")
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("CLI deadline: %v; output %s", ctx.Err(), output)
	}
	code := 0
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			code = exit.ExitCode()
		} else {
			t.Fatal(err)
		}
	}
	var result report
	if code < 2 {
		if err := json.Unmarshal(output, &result); err != nil {
			t.Fatalf("JSON: %v; output %s", err, output)
		}
	}
	return result, string(output), code
}

func TestDirectoryRepeatedPassesAndValidation(t *testing.T) {
	root := t.TempDir()
	paths := queryPaths(root, 6, 2)
	for _, path := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"readdir", "readdir-stat"} {
		args := []string{"-root", root, "-files", "6", "-directories", "2", "-batch", "2", "-repeats", "3", "-action", action}
		result, output, code := runMetadataCLI(t, args...)
		if code != 0 || result.Operations != 18 || result.Repeats != 3 || result.Errors != 0 || result.FirstBatchNS <= 0 {
			t.Fatalf("complete repeated passes: code=%d %s", code, output)
		}
	}
	if err := os.Remove(paths[0]); err != nil {
		t.Fatal(err)
	}
	args := []string{"-root", root, "-files", "6", "-directories", "2", "-batch", "1", "-repeats", "3", "-action", "readdir"}
	result, output, code := runMetadataCLI(t, args...)
	if code != 1 || result.Operations != 15 || result.Errors != 3 || !strings.Contains(result.FirstError, "2 of 3 unique") {
		t.Fatalf("each pass must detect missing membership: code=%d %s", code, output)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(paths[0]), "unexpected"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	result, output, code = runMetadataCLI(t, args...)
	if code != 1 || result.Errors != 6 || !strings.Contains(result.FirstError, "unexpected directory item") {
		t.Fatalf("invalid names cannot replace missing members: code=%d %s", code, output)
	}
}

func TestMetadataCLIRejectsMisleadingParameters(t *testing.T) {
	for _, extra := range [][]string{
		{"-action", "readdir", "-concurrency", "2"},
		{"-action", "readdir-stat", "-concurrency", "2"},
		{"-action", "stat", "-repeats", "2"},
		{"-action", "lookup", "-repeats", "2"},
		{"-action", "seed", "-repeats", "2"},
		{"-action", "readdir", "-repeats", "0"},
		{"-action", "stat", "-query-pattern", "stride"},
		{"-action", "lookup", "-query-pattern", ""},
	} {
		_, output, code := runMetadataCLI(t, append([]string{"-root", t.TempDir()}, extra...)...)
		if code != 2 {
			t.Fatalf("expected usage error for %v: code=%d %s", extra, code, output)
		}
	}
}

func TestMetadataCLIStatReportsSampling(t *testing.T) {
	root := t.TempDir()
	path := queryPaths(root, 1, 1)[0]
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0644); err != nil {
		t.Fatal(err)
	}
	for _, sample := range []bool{false, true} {
		result, output, code := runMetadataCLI(t, "-root", root, "-files", "1", "-action", "stat", "-operations", "103", "-concurrency", "16", "-latency="+strconv.FormatBool(sample))
		if code != 0 || result.Operations != 103 || result.Errors != 0 || !result.PathsPrecomputed || result.QueryPattern != "random" || result.LatencySampled != sample || (result.P50NS > 0) != sample {
			t.Fatalf("sampling=%t report: code=%d %s", sample, code, output)
		}
	}
}

func TestMetadataCLISequentialQueryPattern(t *testing.T) {
	root := t.TempDir()
	paths := queryPaths(root, 6, 2)
	for i, path := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if i == 4 {
			continue
		}
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"stat", "lookup"} {
		result, output, code := runMetadataCLI(t, "-root", root, "-files", "6", "-directories", "2", "-action", action,
			"-operations", "13", "-concurrency", "4", "-query-pattern", "sequential", "-latency=false")
		if code != 1 || result.Operations != 13 || result.Errors != 2 || result.QueryPattern != "sequential" || !result.PathsPrecomputed || result.LatencySampled {
			t.Fatalf("sequential CLI did not cover and wrap the fixture: code=%d %s", code, output)
		}
	}
}

func TestLookupPathRetriesOnlyInterruptedOpen(t *testing.T) {
	for _, tc := range []struct {
		name     string
		openErrs []error
		closeErr error
		wantErr  error
		retries  int64
		closes   int
	}{
		{name: "consecutive interruptions then success", openErrs: []error{unix.EINTR, unix.EINTR, nil}, retries: 2, closes: 1},
		{name: "real IO error", openErrs: []error{unix.EIO}, wantErr: unix.EIO},
		{name: "interruption then IO error", openErrs: []error{unix.EINTR, unix.EIO}, wantErr: unix.EIO, retries: 1},
		{name: "close interruption is not retried", openErrs: []error{nil}, closeErr: unix.EINTR, wantErr: unix.EINTR, closes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const path, fd = "/owned/fixture/file", 42
			opens, closes := 0, 0
			retries, err := lookupPath(path, func(dirFD int, got string, flags int, mode uint32) (int, error) {
				if dirFD != unix.AT_FDCWD || got != path || flags != unix.O_PATH|unix.O_CLOEXEC || mode != 0 {
					t.Fatalf("open arguments: %d %q %#x %#o", dirFD, got, flags, mode)
				}
				// The finite injected sequence also bounds the regression if a
				// non-EINTR error is accidentally retried.
				if opens >= len(tc.openErrs) {
					t.Fatal("unexpected additional open")
				}
				openErr := tc.openErrs[opens]
				opens++
				if openErr != nil {
					return -1, openErr
				}
				return fd, nil
			}, func(got int) error {
				closes++
				if got != fd || closes > 1 {
					t.Fatalf("close ownership: fd=%d calls=%d", got, closes)
				}
				return tc.closeErr
			})
			if err != tc.wantErr || retries != tc.retries || opens != len(tc.openErrs) || closes != tc.closes {
				t.Fatalf("err=%v retries=%d opens=%d closes=%d; want %v %d %d %d", err, retries, opens, closes, tc.wantErr, tc.retries, len(tc.openErrs), tc.closes)
			}
		})
	}
}
