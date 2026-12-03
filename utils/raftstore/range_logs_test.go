package raftstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

func TestRangeLogsOwnsExactInclusiveInterval(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	entries := []*raft.Log{logEntry(1, 2, "outside"), logEntry(2, 2, "first"), logEntry(3, 3, "last")}
	if err := s.StoreLogs(entries); err != nil {
		t.Fatal(err)
	}
	var rawBytes uint64
	if err := s.DB().View(func(tx *bolt.Tx) error {
		for _, entry := range entries[1:] {
			rawBytes += 8 + uint64(len(tx.Bucket(logsBucket).Get(logKey(entry.Index))))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	exact := ObservationLimits{Records: 2, Bytes: rawBytes}
	before, err := s.RangeLogs(t.Context(), 2, 3, exact)
	if err != nil || len(before) != 2 || !reflect.DeepEqual(before[0], *entries[1]) || !reflect.DeepEqual(before[1], *entries[2]) {
		t.Fatalf("range=%+v err=%v", before, err)
	}
	before[0].Data[0], before[0].Extensions[0] = 'X', 'Y'
	after, err := s.RangeLogs(t.Context(), 2, 3, exact)
	if err != nil || string(after[0].Data) != "first" || string(after[0].Extensions) != "x" {
		t.Fatalf("borrowed output=%+v err=%v", after, err)
	}
	for _, limits := range []ObservationLimits{{}, {Records: 1, Bytes: rawBytes}, {Records: 2, Bytes: rawBytes - 1}, {Records: MaxObservationRecords + 1, Bytes: 1}, {Records: 1, Bytes: MaxObservationBytes + 1}} {
		got, err := s.RangeLogs(t.Context(), 2, 3, limits)
		if !errors.Is(err, ErrObservationLimit) || got != nil {
			t.Fatalf("bound=%+v partial=%+v err=%v", limits, got, err)
		}
	}
	if err := s.StoreLog(logEntry(math.MaxUint64, 9, "maximum")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.RangeLogs(t.Context(), math.MaxUint64, math.MaxUint64, testObservationLimits); err != nil || len(got) != 1 || got[0].Index != math.MaxUint64 {
		t.Fatalf("maximum index=%+v err=%v", got, err)
	}
	for _, interval := range [][2]uint64{{0, 1}, {3, 2}} {
		if got, err := s.RangeLogs(t.Context(), interval[0], interval[1], testObservationLimits); !errors.Is(err, ErrObservationState) || got != nil {
			t.Fatalf("interval=%v partial=%+v err=%v", interval, got, err)
		}
	}
	if got, err := s.RangeLogs(t.Context(), 1, math.MaxUint64, testObservationLimits); !errors.Is(err, ErrObservationLimit) || got != nil {
		t.Fatalf("overflow range=%+v err=%v", got, err)
	}
}

func TestRangeLogsRejectsMissingCorruptAndNestedTail(t *testing.T) {
	valid, err := json.Marshal(logEntry(2, 1, "tail"))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "missing"},
		{name: "nested"},
		{name: "bucket-missing"},
		{name: "malformed", raw: []byte("not-json")},
		{name: "unknown", raw: bytes.Replace(valid, []byte(`"Index":2`), []byte(`"Index":2,"Future":1`), 1)},
		{name: "duplicate", raw: bytes.Replace(valid, []byte(`"Index":2`), []byte(`"Index":2,"Index":2`), 1)},
		{name: "wrong-index", raw: bytes.Replace(valid, []byte(`"Index":2`), []byte(`"Index":3`), 1)},
		{name: "zero-term", raw: bytes.Replace(valid, []byte(`"Term":1`), []byte(`"Term":0`), 1)},
		{name: "null-term", raw: bytes.Replace(valid, []byte(`"Term":1`), []byte(`"Term":null`), 1)},
		{name: "unknown-type", raw: bytes.Replace(valid, []byte(`"Type":0`), []byte(`"Type":99`), 1)},
		{name: "trailing", raw: append(bytes.Clone(valid), []byte(` {}`)...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
			if err := s.StoreLog(logEntry(1, 1, "valid-prefix")); err != nil {
				t.Fatal(err)
			}
			if err := s.DB().Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(logsBucket)
				switch tc.name {
				case "missing":
					return nil
				case "bucket-missing":
					return tx.DeleteBucket(logsBucket)
				case "nested":
					_, err := b.CreateBucket(logKey(2))
					return err
				default:
					return b.Put(logKey(2), tc.raw)
				}
			}); err != nil {
				t.Fatal(err)
			}
			got, err := s.RangeLogs(t.Context(), 1, 2, testObservationLimits)
			want := ErrObservationState
			if tc.name == "missing" {
				want = raft.ErrLogNotFound
			}
			if !errors.Is(err, want) || got != nil {
				t.Fatalf("partial=%+v err=%v, want %v", got, err, want)
			}
			if s.DB().Stats().OpenTxN != 0 {
				t.Fatal("failed range retained read transaction")
			}
		})
	}
	t.Run("charge-before-decode", func(t *testing.T) {
		s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
		if err := s.DB().Update(func(tx *bolt.Tx) error {
			return tx.Bucket(logsBucket).Put(logKey(1), []byte(strings.Repeat("invalid", 64)))
		}); err != nil {
			t.Fatal(err)
		}
		if got, err := s.RangeLogs(t.Context(), 1, 1, ObservationLimits{Records: 1, Bytes: 8}); !errors.Is(err, ErrObservationLimit) || got != nil {
			t.Fatalf("decoded oversized record: %+v %v", got, err)
		}
	})
}

func TestRangeLogsCancelAndClosedReturnNil(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := s.StoreLog(logEntry(1, 1, "entry")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.RangeLogs(nil, 1, 1, testObservationLimits); err == nil || got != nil {
		t.Fatalf("nil context=%+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := s.RangeLogs(ctx, 1, 1, testObservationLimits); !errors.Is(err, context.Canceled) || got != nil {
		t.Fatalf("pre-cancel=%+v %v", got, err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	inside := &insideReadContext{Context: ctx, db: s.DB(), callback: cancel}
	if got, err := s.RangeLogs(inside, 1, 1, testObservationLimits); !errors.Is(err, context.Canceled) || got != nil || s.DB().Stats().OpenTxN != 0 {
		t.Fatalf("in-Tx cancel=%+v %v", got, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.RangeLogs(t.Context(), 1, 1, testObservationLimits); !errors.Is(err, errClosed) || got != nil {
		t.Fatalf("closed=%+v %v", got, err)
	}
	if got, err := (*Store)(nil).RangeLogs(t.Context(), 1, 1, testObservationLimits); !errors.Is(err, errClosed) || got != nil {
		t.Fatalf("nil store=%+v %v", got, err)
	}
}

func TestRangeLogsRetainsOneGenerationAcrossWriterCommit(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	// Reserve mmap/pages so this writer does not need to wait for a reader
	// merely to grow its mmap. The test requires a real overlapping commit.
	if err := s.Set([]byte("reserve"), make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().Update(func(tx *bolt.Tx) error { return tx.Bucket(stableBucket).Delete([]byte("reserve")) }); err != nil {
		t.Fatal(err)
	}
	write := func(value string) error {
		return s.StoreLogs([]*raft.Log{logEntry(1, 1, value), logEntry(2, 1, value)})
	}
	if err := write("old"); err != nil {
		t.Fatal(err)
	}
	start, done := make(chan struct{}), make(chan error, 1)
	go func() { <-start; done <- write("new") }()
	ctx := &insideReadContext{Context: t.Context(), db: s.DB(), callback: func() {
		close(start)
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("writer did not commit during range read")
		}
	}}
	before, err := s.RangeLogs(ctx, 1, 2, testObservationLimits)
	if err != nil || len(before) != 2 || string(before[0].Data) != "old" || string(before[1].Data) != "old" {
		t.Fatalf("mixed transaction generation=%+v %v", before, err)
	}
	after, err := s.RangeLogs(t.Context(), 1, 2, testObservationLimits)
	if err != nil || len(after) != 2 || string(after[0].Data) != "new" || string(after[1].Data) != "new" {
		t.Fatalf("writer commit absent=%+v %v", after, err)
	}
}
