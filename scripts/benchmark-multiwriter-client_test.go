//go:build ignore

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func waitForTestPath(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func TestLatencySamplesAreOptInAndExact(t *testing.T) {
	hist := newLatencyHistogram()
	hist.add(1500 * time.Microsecond)
	if got := hist.exactSamples(); len(got) != 0 {
		t.Fatalf("disabled exact samples=%v, want none", got)
	}
	hist.keepSamples = true
	for _, value := range []time.Duration{9 * time.Millisecond, 1500 * time.Microsecond, 20 * time.Microsecond} {
		hist.add(value)
	}
	want := []int64{20, 1500, 9000}
	if got := hist.exactSamples(); !slices.Equal(got, want) {
		t.Fatalf("exact samples=%v, want %v", got, want)
	}
}

func TestLatencySamplesMergeAcrossConcurrentShards(t *testing.T) {
	owning := &worker{hist: newLatencyHistogram(), checks: make(map[string]string), dirCache: make(map[string]uint64)}
	owning.hist.keepSamples = true
	shard := &worker{hist: newLatencyHistogram(), checks: make(map[string]string), dirCache: make(map[string]uint64)}
	shard.hist.keepSamples = true
	shard.hist.add(700 * time.Microsecond)
	owning.mergeShard(shard)
	if got := owning.hist.exactSamples(); !slices.Equal(got, []int64{700}) {
		t.Fatalf("merged exact samples=%v, want [700]", got)
	}
}

func TestMutationNameKeepsFlatDatasetIdentity(t *testing.T) {
	cases := []struct {
		base, prefix string
		flat         bool
		want         string
		wantError    bool
	}{
		{"meta100000-f0000000000", "", true, "meta100000-f0000000000", false},
		{"mut100000-f0000000000", "f", true, "mut100000-f0000000000", false},
		{"mut100000-f0000000000", "r", true, "mut100000-r0000000000", false},
		{"mut100000-r0000000000", "", true, "mut100000-r0000000000", false},
		{"mut100000-r0000000000", "r", true, "mut100000-r0000000000", false},
		{"f0000000000", "r", false, "r0000000000", false},
		{"mut100000-other", "r", true, "", true},
	}
	for _, test := range cases {
		got, err := mutationName(test.base, test.prefix, test.flat)
		if test.wantError {
			if err == nil {
				t.Fatalf("mutationName(%q, %q, %v) unexpectedly succeeded with %q",
					test.base, test.prefix, test.flat, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("mutationName(%q, %q, %v): %v", test.base, test.prefix, test.flat, err)
		}
		if got != test.want {
			t.Fatalf("mutationName(%q, %q, %v)=%q, want %q",
				test.base, test.prefix, test.flat, got, test.want)
		}
	}
}

func TestSyncSetupBarrierWaitsForEveryWorker(t *testing.T) {
	barrier := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- syncSetupBarrier(ctx, barrier, 0, 2) }()
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-ready-0"))
	if _, err := os.Stat(filepath.Join(barrier, "sync-setup-go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worker 0 released timed sync before worker 1 setup: %v", err)
	}

	go func() { results <- syncSetupBarrier(ctx, barrier, 1, 2) }()
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-go"))
}

func TestSyncSetupBarrierPropagatesPeerSetupFailure(t *testing.T) {
	barrier := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- syncSetupBarrier(ctx, barrier, 0, 2) }()
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-ready-0"))
	if err := os.WriteFile(
		filepath.Join(barrier, "sync-setup-failed-1"),
		[]byte("injected setup failure\n"),
		0600,
	); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("barrier released after peer setup failure")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := os.Stat(filepath.Join(barrier, "sync-setup-go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("barrier published go after failure: %v", err)
	}
}

// Embedded interfaces make any unexpected SDK/file operation fail the test.
type fakeWholeFileClient struct {
	wholeFileClient
	capable         bool
	writes, reads   int
	expectedWrites  int
	bodies          map[string][]byte
	byInode         map[uint64][]byte
	worker          *worker
	firstReadFinish time.Time
	badRead         bool
	batchError      error
}

func (f *fakeWholeFileClient) HasWholeFileCloseBatch() bool { return f.capable }
func (f *fakeWholeFileClient) CreateDataWriteClose(_ context.Context, _ uint64, name string, body []byte) (clusterfs.WholeFileCloseResult, error) {
	f.writes++
	if f.bodies == nil {
		f.bodies = make(map[string][]byte)
	}
	f.bodies[name] = append([]byte(nil), body...)
	return clusterfs.WholeFileCloseResult{Closed: true, Path: clusterfs.WholeFileClosePathCombined, Outcome: clusterfs.WholeFileCloseDurableClosed}, nil
}
func (f *fakeWholeFileClient) CreateDataWriteCloseBatch(ctx context.Context, parent uint64, items []clusterfs.WholeFileWriteItem) ([]clusterfs.WholeFileCloseResult, error) {
	if f.batchError != nil {
		return nil, f.batchError
	}
	out := make([]clusterfs.WholeFileCloseResult, len(items))
	for i, item := range items {
		out[i], _ = f.CreateDataWriteClose(ctx, parent, item.Name, item.Body)
	}
	return out, nil
}
func (f *fakeWholeFileClient) Lookup(_ context.Context, _ uint64, name string) (meta.Entry, error) {
	if f.writes != f.expectedWrites {
		return meta.Entry{}, errors.New("readback began before all writes finished")
	}
	if f.worker.measureFinish.IsZero() {
		return meta.Entry{}, errors.New("readback began before the timed window ended")
	}
	if f.firstReadFinish.IsZero() {
		f.firstReadFinish = f.worker.measureFinish
	}
	if f.worker.measureFinish != f.firstReadFinish {
		return meta.Entry{}, errors.New("readback changed write measurement finish")
	}
	body, ok := f.bodies[name]
	if !ok {
		return meta.Entry{}, errors.New("readback name was not written")
	}
	if f.byInode == nil {
		f.byInode = make(map[uint64][]byte)
	}
	inode := uint64(len(f.byInode) + 2)
	f.byInode[inode] = body
	return meta.Entry{Inode: inode}, nil
}
func (f *fakeWholeFileClient) OpenData(_ context.Context, inode uint64) (core.DataFile, error) {
	f.reads++
	body := append([]byte(nil), f.byInode[inode]...)
	if f.badRead && len(body) > 0 {
		body[0] ^= 1
	}
	return &fakeReadbackFile{body: body}, nil
}

type fakeReadbackFile struct {
	core.DataFile
	body []byte
}

func (f *fakeReadbackFile) ReadAt(_ context.Context, p []byte, _ int64) (int, error) {
	return copy(p, f.body), nil
}
func (f *fakeReadbackFile) Close(context.Context) error { return nil }

func newWriteTestWorker(action string, count, k int) (*worker, *fakeWholeFileClient) {
	w := &worker{ctx: context.Background(), action: action, prefix: "readback", flat: true,
		count: count, batchK: k, payloadBytes: 64, salt: 7, sampleEvery: 1,
		hist: newLatencyHistogram(), checks: make(map[string]string), wholeFileClose: newWholeFileCloseStats()}
	f := &fakeWholeFileClient{capable: true, worker: w, expectedWrites: count}
	if action == "write_batch" {
		f.expectedWrites *= k
	}
	w.wholeClient = f
	return w, f
}

func TestFullReadbackRunsAfterAllWritesOutsideMeasurement(t *testing.T) {
	for _, action := range []string{"write", "write_batch"} {
		t.Run(action, func(t *testing.T) {
			w, f := newWriteTestWorker(action, 3, 8)
			w.fullReadback = action == "write"
			if err := w.execute(); err != nil {
				t.Fatal(err)
			}
			if f.reads != f.expectedWrites || int(w.verified) != f.expectedWrites || w.ops != f.expectedWrites {
				t.Fatalf("reads=%d verified=%d ops=%d expected=%d", f.reads, w.verified, w.ops, f.expectedWrites)
			}
			if w.measureFinish != f.firstReadFinish {
				t.Fatal("readback entered write measurement")
			}
			if w.timedBytes != int64(f.expectedWrites*w.payloadBytes) {
				t.Fatalf("timed bytes=%d", w.timedBytes)
			}
			var samples int64
			for _, b := range w.hist.buckets() {
				samples += b.Count
			}
			if samples != 3 {
				t.Fatalf("latency samples=%d, want 3 requests", samples)
			}
			if action == "write_batch" && (w.writeBatch.SuccessfulRequests != 3 || w.writeBatch.SuccessfulFiles != 24 || w.writeBatch.FailedRequests != 0) {
				t.Fatalf("batch counters=%+v", w.writeBatch)
			}
		})
	}
}

func TestWriteBatchRejectsMissingCapabilityBeforeMutation(t *testing.T) {
	w, f := newWriteTestWorker("write_batch", 2, 8)
	w.flat = false // A parent create would touch the intentionally nil concrete client.
	f.capable = false
	if err := w.execute(); err == nil {
		t.Fatal("accepted missing batch capability")
	}
	if f.writes != 0 || !w.measureStart.IsZero() || w.writeBatch.AttemptedRequests != 0 || w.writeBatch.CapabilityAvailable {
		t.Fatalf("mutation happened before refusal: %+v writes=%d", w.writeBatch, f.writes)
	}
}

func TestWriteBatchFailureCountersAndReadbackMismatch(t *testing.T) {
	w, f := newWriteTestWorker("write_batch", 2, 8)
	f.batchError = errors.New("unknown acknowledgement")
	if err := w.execute(); err == nil {
		t.Fatal("accepted request error")
	}
	if *w.writeBatch != (writeBatchStats{CapabilityAvailable: true, BatchK: 8, RequestedRequests: 2, RequestedFiles: 16,
		AttemptedRequests: 1, AttemptedFiles: 8, FailedRequests: 1, FailedFiles: 8}) {
		t.Fatalf("failed request counters=%+v", w.writeBatch)
	}
	w, f = newWriteTestWorker("write_batch", 2, 8)
	f.badRead = true
	if err := w.execute(); err == nil {
		t.Fatal("accepted corrupt complete readback")
	}
	if w.writeBatch.ReadbackFailures != 1 || w.writeBatch.SuccessfulFiles != 16 || w.writeBatch.SuccessfulRequests != 2 || w.verified != 0 {
		t.Fatalf("readback failure counters=%+v verified=%d", w.writeBatch, w.verified)
	}
}
