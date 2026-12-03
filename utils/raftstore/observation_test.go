package raftstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

var testObservationLimits = ObservationLimits{Records: 1024, Bytes: 4 << 20}

func observeTest(t *testing.T, s *Store) Observation {
	t.Helper()
	out, err := s.Observe(t.Context(), testObservationLimits)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestObserveOwnsAllRecordsAndCanonicalContent(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := s.Set([]byte("vote"), []byte("candidate")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetUint64([]byte("CurrentTerm"), 7); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreLogs([]*raft.Log{logEntry(1, 7, "one"), logEntry(4, 7, "sparse")}); err != nil {
		t.Fatal(err)
	}
	before := observeTest(t, s)
	if before.Version != 1 || before.Records != 4 || len(before.Logs) != 2 || before.Logs[1].Index != 4 || len(before.SHA256) != 64 {
		t.Fatalf("observation=%+v", before)
	}
	if !reflect.DeepEqual(before, observeTest(t, s)) {
		t.Fatal("unchanged store observation changed")
	}
	before.Stable[0].Key[0] = 'X'
	before.Stable[0].Value[0] = 'Y'
	before.Uint64[0].Key[0] = 'Z'
	before.Logs[0].Data[0] = 'Q'
	before.Logs[0].Extensions[0] = 'R'
	got := observeTest(t, s)
	if string(got.Stable[0].Key) != "vote" || string(got.Stable[0].Value) != "candidate" || string(got.Uint64[0].Key) != "CurrentTerm" || string(got.Logs[0].Data) != "one" || string(got.Logs[0].Extensions) != "x" {
		t.Fatal("caller mutated durable records")
	}
	// Whitespace changes the raw byte counter, while the same logical Log
	// content keeps its canonical digest. It is intentionally not a file hash.
	if err := s.DB().Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(logsBucket)
		raw := b.Get(logKey(1))
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, raw, "", "  "); err != nil {
			return err
		}
		return b.Put(logKey(1), pretty.Bytes())
	}); err != nil {
		t.Fatal(err)
	}
	pretty := observeTest(t, s)
	if pretty.SHA256 != got.SHA256 || pretty.Bytes == got.Bytes {
		t.Fatalf("logical/raw distinction lost: before=%+v after=%+v", got, pretty)
	}
	if err := s.Set([]byte("vote"), []byte("different")); err != nil {
		t.Fatal(err)
	}
	if next := observeTest(t, s); next.SHA256 == got.SHA256 {
		t.Fatal("stable record not bound")
	}
}

func TestObserveLimitsCancelAndZeroResults(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	if err := s.StoreLog(logEntry(1, 1, "payload")); err != nil {
		t.Fatal(err)
	}
	full := observeTest(t, s)
	for _, limits := range []ObservationLimits{{}, {Records: MaxObservationRecords + 1, Bytes: 1}, {Records: 1, Bytes: MaxObservationBytes + 1}, {Records: 1, Bytes: full.Bytes - 1}} {
		out, err := s.Observe(t.Context(), limits)
		if !errors.Is(err, ErrObservationLimit) || !reflect.DeepEqual(out, Observation{}) {
			t.Fatalf("limits=%+v out=%+v err=%v", limits, out, err)
		}
	}
	if out, err := s.Observe(t.Context(), ObservationLimits{Records: 1, Bytes: full.Bytes}); err != nil || out.SHA256 != full.SHA256 {
		t.Fatalf("exact bound failed: %+v %v", out, err)
	}
	if err := s.Set([]byte("another"), []byte("record")); err != nil {
		t.Fatal(err)
	}
	if out, err := s.Observe(t.Context(), ObservationLimits{Records: 1, Bytes: 1024}); !errors.Is(err, ErrObservationLimit) || !reflect.DeepEqual(out, Observation{}) {
		t.Fatalf("record bound partial=%+v err=%v", out, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if out, err := s.Observe(ctx, testObservationLimits); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(out, Observation{}) {
		t.Fatalf("pre-cancel %+v %v", out, err)
	}
	if out, err := s.Observe(nil, testObservationLimits); err == nil || !reflect.DeepEqual(out, Observation{}) {
		t.Fatalf("nil ctx %+v %v", out, err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	inside := &insideReadContext{Context: ctx, db: s.DB(), callback: cancel}
	if out, err := s.Observe(inside, testObservationLimits); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(out, Observation{}) {
		t.Fatalf("in-Tx cancellation %+v %v", out, err)
	}
	if s.DB().Stats().OpenTxN != 0 {
		t.Fatal("cancellation retained read Tx")
	}
	if err := s.Set([]byte("after-cancel"), []byte("works")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if out, err := s.Observe(t.Context(), testObservationLimits); !errors.Is(err, errClosed) || !reflect.DeepEqual(out, Observation{}) {
		t.Fatalf("closed %+v %v", out, err)
	}
}

// A valid Context wrapper invokes its callback only while a real bbolt read
// transaction is open. This forces a writer/cancellation boundary without
// production hooks or counting implementation-specific Err calls.
type insideReadContext struct {
	context.Context
	db       *bolt.DB
	once     sync.Once
	callback func()
}

func (c *insideReadContext) Err() error {
	if c.db.Stats().OpenTxN > 0 {
		c.once.Do(c.callback)
	}
	return c.Context.Err()
}

func TestObserveKeepsStableAndLogsInOneTransactionDuringWriterCommit(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	// Reserve mmap and reusable pages before the forced overlap. Otherwise a
	// writer requiring mmap growth correctly waits for this reader to finish.
	if err := s.Set([]byte("reserve"), make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().Update(func(tx *bolt.Tx) error { return tx.Bucket(stableBucket).Delete([]byte("reserve")) }); err != nil {
		t.Fatal(err)
	}
	writeGeneration := func(generation uint64) error {
		return s.DB().Update(func(tx *bolt.Tx) error {
			var value [8]byte
			binary.BigEndian.PutUint64(value[:], generation)
			if err := tx.Bucket(u64Bucket).Put([]byte("generation"), value[:]); err != nil {
				return err
			}
			if err := tx.Bucket(stableBucket).Put([]byte("generation"), []byte(fmt.Sprint(generation))); err != nil {
				return err
			}
			return putLog(tx, logEntry(1, 1, fmt.Sprint(generation)))
		})
	}
	if err := writeGeneration(1); err != nil {
		t.Fatal(err)
	}
	before := observeTest(t, s)
	writerStarted := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() { <-writerStarted; writerDone <- writeGeneration(2) }()
	ctx := &insideReadContext{Context: t.Context(), db: s.DB(), callback: func() {
		close(writerStarted)
		select {
		case err := <-writerDone:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("writer could not commit while read transaction was open")
		}
	}}
	during, err := s.Observe(ctx, testObservationLimits)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(during, before) {
		t.Fatalf("mixed generation across buckets: before=%+v during=%+v", before, during)
	}
	after := observeTest(t, s)
	if string(after.Stable[0].Value) != "2" || after.Uint64[0].Value != 2 || string(after.Logs[0].Data) != "2" || after.SHA256 == before.SHA256 {
		t.Fatalf("new generation absent: %+v", after)
	}
}

func TestObserveRejectsCorruptRecordsWithoutPartialState(t *testing.T) {
	raw, err := json.Marshal(logEntry(1, 1, "valid"))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name               string
		bucket, key, value []byte
		nested, missing    bool
	}{
		{name: "missing-bucket", bucket: logsBucket, missing: true},
		{name: "unknown-top-bucket", bucket: []byte("future-state")},
		{name: "nested-stable", bucket: stableBucket, key: []byte("nested"), nested: true},
		{name: "nested-u64", bucket: u64Bucket, key: []byte("nested"), nested: true},
		{name: "nested-log", bucket: logsBucket, key: logKey(2), nested: true},
		{name: "short-u64", bucket: u64Bucket, key: []byte("term"), value: []byte{1}},
		{name: "short-key", bucket: logsBucket, key: []byte{1}, value: raw},
		{name: "zero-index", bucket: logsBucket, key: logKey(0), value: raw},
		{name: "wrong-index", bucket: logsBucket, key: logKey(2), value: raw},
		{name: "bad-json", bucket: logsBucket, key: logKey(1), value: []byte("bad")},
		{name: "duplicate", bucket: logsBucket, key: logKey(1), value: []byte(strings.Replace(string(raw), `"Index":1,`, `"Index":1,"Index":1,`, 1))},
		{name: "unknown", bucket: logsBucket, key: logKey(1), value: []byte(strings.Replace(string(raw), `"Index":1,`, `"Unknown":1,"Index":1,`, 1))},
		{name: "omitted", bucket: logsBucket, key: logKey(1), value: []byte(strings.Replace(string(raw), `"Type":0,`, "", 1))},
		{name: "trailing", bucket: logsBucket, key: logKey(1), value: append(bytes.Clone(raw), []byte(` {}`)...)},
	}
	for _, field := range []string{"Index", "Term", "Type", "AppendedAt"} {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		m[field] = json.RawMessage("null")
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		cases = append(cases, struct {
			name               string
			bucket, key, value []byte
			nested, missing    bool
		}{name: "null-" + field, bucket: logsBucket, key: logKey(1), value: b})
	}
	for _, change := range []struct{ name, old, new string }{{"zero-term", `"Term":1`, `"Term":0`}, {"unknown-type", `"Type":0`, `"Type":99`}} {
		cases = append(cases, struct {
			name               string
			bucket, key, value []byte
			nested, missing    bool
		}{name: change.name, bucket: logsBucket, key: logKey(1), value: []byte(strings.Replace(string(raw), change.old, change.new, 1))})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
			if err := s.Set([]byte("valid-first-bucket"), []byte("retained")); err != nil {
				t.Fatal(err)
			}
			if err := s.DB().Update(func(tx *bolt.Tx) error {
				if tc.name == "unknown-top-bucket" {
					_, err := tx.CreateBucket(tc.bucket)
					return err
				}
				if tc.missing {
					return tx.DeleteBucket(tc.bucket)
				}
				b := tx.Bucket(tc.bucket)
				if tc.nested {
					_, err := b.CreateBucket(tc.key)
					return err
				}
				return b.Put(tc.key, tc.value)
			}); err != nil {
				t.Fatal(err)
			}
			out, err := s.Observe(t.Context(), testObservationLimits)
			if !errors.Is(err, ErrObservationState) || !reflect.DeepEqual(out, Observation{}) {
				t.Fatalf("partial=%+v err=%v", out, err)
			}
			if s.DB().Stats().OpenTxN != 0 {
				t.Fatal("bad record retained Tx")
			}
			if err := s.Set([]byte("after-error"), []byte("written")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestObserveEmptyStoreAndOriginalNilPayloads(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "raft.db"))
	empty := observeTest(t, s)
	if empty.Records != 0 || len(empty.SHA256) != 64 {
		t.Fatalf("empty=%+v", empty)
	}
	if err := s.StoreLog(&raft.Log{Index: 1, Term: 1, Type: raft.LogBarrier}); err != nil {
		t.Fatal(err)
	}
	got := observeTest(t, s)
	if got.Logs[0].Data != nil || got.Logs[0].Extensions != nil || !got.Logs[0].AppendedAt.IsZero() {
		t.Fatal("original nil/zero emitted values rejected or changed")
	}
}
