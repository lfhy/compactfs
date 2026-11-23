//go:build ignore

// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestNearestRankPercentilesUseEverySample(t *testing.T) {
	sorted := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	cases := []struct {
		fraction float64
		want     int64
	}{
		{0.50, 50},
		{0.95, 100},
		{0.99, 100},
	}
	for _, test := range cases {
		if got := percentile(sorted, test.fraction); got != test.want {
			t.Fatalf("percentile(%v)=%d, want %d", test.fraction, got, test.want)
		}
	}
	if got := percentile(nil, 0.5); got != 0 {
		t.Fatalf("empty percentile=%d, want 0", got)
	}
}

func TestPermutationStepVisitsEveryIndexExactlyOnce(t *testing.T) {
	for size := 1; size <= 257; size++ {
		step := permutationStep(size)
		seen := make([]bool, size)
		for n := 0; n < size; n++ {
			index := (n * step) % size
			if seen[index] {
				t.Fatalf("size=%d repeats index=%d", size, index)
			}
			seen[index] = true
		}
		for index, visited := range seen {
			if !visited {
				t.Fatalf("size=%d misses index=%d", size, index)
			}
		}
	}
}

func TestPermutationStepVisitsLargeBenchmarkSizesWithoutSequentialDegeneration(t *testing.T) {
	for _, size := range []int{1_000, 10_000, 100_000, 1_000_000} {
		step := permutationStep(size)
		if step <= 1 || step >= size {
			t.Fatalf("size=%d produced degenerate step=%d", size, step)
		}
		if gcd(step, size) != 1 {
			t.Fatalf("size=%d step=%d is not coprime", size, step)
		}
		seen := make([]bool, size)
		for n := 0; n < size; n++ {
			index := (n * step) % size
			if seen[index] {
				t.Fatalf("size=%d repeats index=%d with step=%d", size, index, step)
			}
			seen[index] = true
		}
		for index, visited := range seen {
			if !visited {
				t.Fatalf("size=%d misses index=%d with step=%d", size, index, step)
			}
		}
	}
}

func TestVerifyRangeUsesExactOperationPayload(t *testing.T) {
	const generation = 2000003
	full := rangePayload(4096+1024, generation)
	appended := rangePayload(1024, generation)
	if bytes.Equal(appended, full[4096:]) {
		t.Fatal("append payload must not be compared with the same stream's later suffix")
	}
	if !bytes.Equal(appended, full[:1024]) {
		t.Fatal("append payload must be the new operation stream prefix")
	}
	other := rangePayload(4096+1024, generation+1)
	if bytes.Equal(full, other) {
		t.Fatal("different generations produced identical payloads")
	}
}

func TestEmptyDirectoryReadErrorNormalizesOnlyEOF(t *testing.T) {
	if err := emptyDirectoryReadError(io.EOF, nil); err != nil {
		t.Fatalf("EOF from an empty directory became %v", err)
	}
	closeErr := errors.New("close failed")
	if err := emptyDirectoryReadError(io.EOF, closeErr); !errors.Is(err, closeErr) {
		t.Fatalf("close error was lost: %v", err)
	}
	readErr := fmt.Errorf("read failed: %w", io.ErrUnexpectedEOF)
	if err := emptyDirectoryReadError(readErr, nil); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("non-EOF read error was lost: %v", err)
	}
}

func TestReportPublicationNeverReplacesExistingFile(t *testing.T) {
	directory := t.TempDir()
	output := filepath.Join(directory, "report.json")
	if err := atomicJSONNoReplace(output, map[string]any{"first": true}); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicJSONNoReplace(output, map[string]any{"second": true}); err == nil {
		t.Fatal("second publication unexpectedly replaced the report")
	}
	second, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("existing report changed after no-replace failure")
	}
	matches, err := filepath.Glob(filepath.Join(directory, "*.part-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("temporary artifacts remain: %v", matches)
	}
}
