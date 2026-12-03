package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

func hashicorpObservationLimits() raftstore.ObservationLimits {
	return raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}
}

func hashicorpObservationFixture(t *testing.T) *hashicorpBootstrapPrefixFixture {
	t.Helper()
	f := newHashicorpBootstrapPrefixFixture(t, nil)
	hashicorpReadWaitUntil(t, f.ctx, "real observation fixture activation", func() bool { return f.a.Status().Active })
	return f
}

func requireZeroHashiCorpObservation(t *testing.T, got HashiCorpObservation, err, want error) {
	t.Helper()
	if err == nil || (want != nil && !errors.Is(err, want)) || !reflect.DeepEqual(got, HashiCorpObservation{}) {
		t.Fatalf("observation=%+v error=%v, want completely zero and %v", got, err, want)
	}
}

func TestObserveHashiCorpOwnsStableApplicationAndLiveStore(t *testing.T) {
	f := hashicorpObservationFixture(t)
	empty, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil {
		t.Fatal(err)
	}
	if empty.Version != 1 || empty.Application.Last != 0 || empty.Head != nil || empty.NativeWatermarks["native-bootstrap"] != 0 || empty.FSM.Sequence != 0 || empty.FSMPresent || empty.FSMLogMatched {
		t.Fatalf("unexpected real empty runtime observation: %+v", empty)
	}
	if _, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("owned-payload")); err != nil {
		t.Fatal(err)
	}
	before := f.runtime.node.Status()
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil {
		t.Fatal(err)
	}
	if got.Application.Last != 1 || got.Application.Last != got.Application.Committed || got.Application.Applied != 1 || got.Application.DomainApplied["native-bootstrap"] != 1 || got.Head == nil || string(got.Head.Payload) != "owned-payload" || got.NativeWatermarks["native-bootstrap"] != 1 || got.FSM.Sequence != 1 || got.FSM.HeadHash != got.Application.HeadHash || !got.FSMPresent || !got.FSMLogMatched {
		t.Fatalf("application/native/FSM cut differs: %+v", got)
	}
	if got.Store.Identity != f.runtime.node.Identity() || got.RaftBefore.Term != got.RaftAfter.Term || got.RaftBefore.State != "Leader" || got.RaftAfter.State != "Leader" || got.RaftBefore.Last <= before.Last || got.Store.Store.Logs[len(got.Store.Store.Logs)-1].Index < got.RaftBefore.Commit {
		t.Fatalf("no genuine barrier/store/identity binding: %+v", got)
	}
	// A snapshot uses the retained index's original term, but its checksum is
	// over image bytes rather than log.Data. This comparator-only fixture does
	// not perform or qualify a snapshot restore/coverage check.
	snapshot := got
	snapshot.FSM.Kind = "snapshot"
	snapshot.FSM.PayloadSHA256 = strings.Repeat("0", 64)
	snapshot.FSMLogMatched = false
	if err := f.a.matchHashiCorpObservedFSM(&snapshot); err != nil || snapshot.FSMLogMatched {
		t.Fatalf("snapshot image was confused with log payload: %v", err)
	}
	snapshot.FSM.Term++
	if err := f.a.matchHashiCorpObservedFSM(&snapshot); !errors.Is(err, ErrRaftFSMWatermark) {
		t.Fatalf("contradictory same-index snapshot/log term accepted: %v", err)
	}
	wantSHA := got.SHA256
	got.SHA256 = ""
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(append([]byte("compactfs-authority-hashicorp-observation-v1\x00"), raw...))
	if wantSHA != hex.EncodeToString(sum[:]) {
		t.Fatal("whole-result digest does not bind the declared versioned encoding")
	}
	got.Application.DomainApplied["native-bootstrap"] = 91
	got.NativeWatermarks["native-bootstrap"] = 92
	got.Head.Payload[0] = 'X'
	for i := range got.Store.Store.Stable {
		if len(got.Store.Store.Stable[i].Value) != 0 {
			got.Store.Store.Stable[i].Value[0] ^= 1
		}
	}
	for i := range got.Store.Store.Logs {
		if len(got.Store.Store.Logs[i].Data) != 0 {
			got.Store.Store.Logs[i].Data[0] ^= 1
		}
	}
	again, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil || again.Application.DomainApplied["native-bootstrap"] != 1 || again.NativeWatermarks["native-bootstrap"] != 1 || string(again.Head.Payload) != "owned-payload" || !again.FSMLogMatched {
		t.Fatalf("caller mutation escaped to owned runtime: observation=%+v error=%v", again, err)
	}
	// One new durable barrier is charged on each observation. The next call
	// fits exactly one additional record; a subsequent call with that same
	// total record cap must reject rather than expose a partial result.
	limit := hashicorpObservationLimits()
	limit.Records = again.Records + 1
	exact, err := f.a.ObserveHashiCorp(f.ctx, limit)
	if err != nil || exact.Records != limit.Records {
		t.Fatalf("exact total record budget: records=%d cap=%d error=%v", exact.Records, limit.Records, err)
	}
	got, err = f.a.ObserveHashiCorp(f.ctx, limit)
	requireZeroHashiCorpObservation(t, got, err, raftstore.ErrObservationLimit)
}

func TestObserveHashiCorpRejectsInvalidBoundsAndContextsBeforeBarrier(t *testing.T) {
	f := hashicorpObservationFixture(t)
	before := f.runtime.node.Status().Last
	for _, limits := range []raftstore.ObservationLimits{{}, {Records: 1}, {Bytes: 1}, {Records: raftstore.MaxObservationRecords + 1, Bytes: 1}, {Records: 1, Bytes: raftstore.MaxObservationBytes + 1}} {
		got, err := f.a.ObserveHashiCorp(f.ctx, limits)
		requireZeroHashiCorpObservation(t, got, err, raftstore.ErrObservationLimit)
	}
	got, err := f.a.ObserveHashiCorp(nil, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, nil)
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	got, err = f.a.ObserveHashiCorp(ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, context.Canceled)
	if f.runtime.node.Status().Last != before {
		t.Fatal("invalid request appended a barrier")
	}
	got, err = f.a.ObserveHashiCorp(f.ctx, raftstore.ObservationLimits{Records: 1, Bytes: 1})
	requireZeroHashiCorpObservation(t, got, err, raftstore.ErrObservationLimit)
	// Failure releases the Authority gate, bbolt transaction and Apply lock.
	if _, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("after-limit")); err != nil {
		t.Fatal(err)
	}
}

func TestObserveHashiCorpRejectsNativeMismatchMissingReaderAndCancellation(t *testing.T) {
	f := hashicorpObservationFixture(t)
	if _, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("native-cut")); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Update(func(tx *bolt.Tx) error {
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], 2)
		return tx.Bucket([]byte("native")).Put([]byte("sequence"), value[:])
	}); err != nil {
		t.Fatal(err)
	}
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrDiverged)
	if err := f.db.Update(func(tx *bolt.Tx) error {
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], 1)
		return tx.Bucket([]byte("native")).Put([]byte("sequence"), value[:])
	}); err != nil {
		t.Fatal(err)
	}
	f.a.mu.Lock()
	reader := f.a.watermarks["native-bootstrap"]
	delete(f.a.watermarks, "native-bootstrap")
	f.a.mu.Unlock()
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrNotReady)
	f.a.mu.Lock()
	f.a.watermarks["native-bootstrap"] = reader
	f.a.state.Pending = true
	f.a.mu.Unlock()
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrDiverged)
	f.a.mu.Lock()
	f.a.state.Pending = false
	f.a.mu.Unlock()
	ctx, cancel := context.WithCancel(f.ctx)
	f.a.mu.Lock()
	f.a.watermarks["native-bootstrap"] = func(call context.Context) (uint64, error) {
		cancel()
		return reader(call)
	}
	f.a.mu.Unlock()
	got, err = f.a.ObserveHashiCorp(ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, context.Canceled)
	f.a.mu.Lock()
	f.a.watermarks["native-bootstrap"] = reader
	f.a.mu.Unlock()
	if _, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestObserveHashiCorpWaitsForActualFSMAndReturnsZeroOnCancel(t *testing.T) {
	f := newHashicorpBootstrapPrefixFixture(t, nil)
	previous := f.pauseCancelledFirst(t, "commit")
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	type result struct {
		observation HashiCorpObservation
		err         error
	}
	done := make(chan result, 1)
	f.callers.Add(1)
	go func() {
		defer f.callers.Done()
		got, err := f.a.ObserveHashiCorp(ctx, hashicorpObservationLimits())
		done <- result{got, err}
	}()
	hashicorpReadWaitUntil(t, f.ctx, "observation's real committed barrier behind paused journal/RAM publication", func() bool { return f.runtime.node.Status().Commit > previous })
	select {
	case got := <-done:
		t.Fatalf("observer escaped real unfinished FSM: %+v", got)
	default:
	}
	cancel()
	select {
	case got := <-done:
		requireZeroHashiCorpObservation(t, got.observation, got.err, context.Canceled)
	case <-f.ctx.Done():
		t.Fatal("cancelled observer did not return while FSM remains paused")
	}
	f.releaseJournal()
	hashicorpReadWaitUntil(t, f.ctx, "original native Apply and reactivation", func() bool { return f.calls.Load() == 1 && f.a.Status().Active })
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil || got.Application.Applied != 1 || got.NativeWatermarks["native-bootstrap"] != 1 || got.Head == nil || string(got.Head.Payload) != "first-payload" {
		t.Fatalf("observer did not join actual completed native prefix: got=%+v error=%v", got, err)
	}
}

func TestObserveHashiCorpCloseJoinsOwnedObservation(t *testing.T) {
	f := hashicorpObservationFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	f.a.mu.Lock()
	reader := f.a.watermarks["native-bootstrap"]
	f.a.watermarks["native-bootstrap"] = func(ctx context.Context) (uint64, error) {
		close(entered)
		select {
		case <-release:
			return reader(ctx)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	f.a.mu.Unlock()
	defer close(release)
	observeDone := f.call(func() error { _, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits()); return err })
	select {
	case <-entered:
	case err := <-observeDone:
		t.Fatalf("observation did not enter native reader: %v", err)
	case <-f.ctx.Done():
		t.Fatal("observation did not reach native reader")
	}
	closeStarted := make(chan struct{})
	closeDone := f.call(func() error { close(closeStarted); return f.a.Close() })
	<-closeStarted
	select {
	case err := <-closeDone:
		t.Fatalf("Close released databases still borrowed by observation: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	// Release exactly once, before the deferred fallback cleanup.
	release <- struct{}{}
	if err := hashicorpReadWaitResult(t, f.ctx, observeDone); err != nil {
		t.Fatal(err)
	}
	if err := hashicorpReadWaitResult(t, f.ctx, closeDone); err != nil {
		t.Fatal(err)
	}
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrClosed)
}

func TestObserveHashiCorpRejectsCorruptPersistedCutsAndHead(t *testing.T) {
	f := hashicorpObservationFixture(t)
	if _, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("durable-head")); err != nil {
		t.Fatal(err)
	}
	type corruption struct {
		name   string
		bucket []byte
		key    []byte
		change func([]byte) []byte
	}
	jsonChange := func(change func(map[string]json.RawMessage)) func([]byte) []byte {
		return func(raw []byte) []byte {
			var value map[string]json.RawMessage
			if err := json.Unmarshal(raw, &value); err != nil {
				t.Fatal(err)
			}
			change(value)
			return observedJSONInOriginalOrder(t, raw, value)
		}
	}
	cases := []corruption{
		{"state-missing", stateBucket, stateKey, func([]byte) []byte { return nil }},
		{"state-RAM-gap", stateBucket, stateKey, jsonChange(func(m map[string]json.RawMessage) { m["applied"] = json.RawMessage(`0`) })},
		{"state-duplicate", stateBucket, stateKey, func(raw []byte) []byte { return append([]byte(`{"version":1,`), raw[1:]...) }},
		{"state-null", stateBucket, stateKey, jsonChange(func(m map[string]json.RawMessage) { m["last"] = json.RawMessage(`null`) })},
		{"fsm-missing", fsmBucket, []byte(raftFSMWatermarkKey), func([]byte) []byte { return nil }},
		{"fsm-corrupt", fsmBucket, []byte(raftFSMWatermarkKey), func([]byte) []byte { return []byte(`broken`) }},
		{"fsm-cut", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) { m["sequence"] = json.RawMessage(`0`) })},
		{"fsm-unknown", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) { m["kind"] = json.RawMessage(`"invented"`) })},
		{"fsm-null-sequence", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) { m["sequence"] = json.RawMessage(`null`) })},
		{"fsm-omitted-term", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) { delete(m, "term") })},
		{"fsm-log-digest", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) {
			m["payload_sha256"] = json.RawMessage(`"` + strings.Repeat("0", 64) + `"`)
		})},
		{"fsm-log-term", fsmBucket, []byte(raftFSMWatermarkKey), jsonChange(func(m map[string]json.RawMessage) { m["term"] = json.RawMessage(`1`) })},
		{"fsm-duplicate", fsmBucket, []byte(raftFSMWatermarkKey), func(raw []byte) []byte { return append([]byte(`{"version":1,`), raw[1:]...) }},
		{"head-missing", entriesBucket, seqKey(1), func([]byte) []byte { return nil }},
		{"head-corrupt", entriesBucket, seqKey(1), jsonChange(func(m map[string]json.RawMessage) { m["payload"] = json.RawMessage(`"Y2hhbmdlZC1oZWFk"`) })},
		{"head-unknown", entriesBucket, seqKey(1), jsonChange(func(m map[string]json.RawMessage) { m["foreign"] = json.RawMessage(`true`) })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var original []byte
			if err := f.a.db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(tc.bucket)
				original = bytes.Clone(b.Get(tc.key))
				broken := tc.change(original)
				if bytes.Equal(original, broken) {
					t.Fatalf("corruption %s did not change stored bytes", tc.name)
				}
				if broken == nil {
					return b.Delete(tc.key)
				}
				return b.Put(tc.key, broken)
			}); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := f.a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(tc.bucket).Put(tc.key, original) }); err != nil {
					t.Error(err)
				}
			}()
			got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
			requireZeroHashiCorpObservation(t, got, err, nil)
		})
	}
	if _, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestObserveHashiCorpRejectsPoisonSuspensionAndForeignIdentity(t *testing.T) {
	f := hashicorpObservationFixture(t)
	for _, change := range []string{"suspended", "pending-fence", "identity"} {
		t.Run(change, func(t *testing.T) {
			switch change {
			case "suspended":
				f.runtime.suspended.Store(true)
				defer f.runtime.suspended.Store(false)
			case "pending-fence":
				f.a.migrationFencePending.Store(true)
				defer f.a.migrationFencePending.Store(false)
			case "identity":
				identity := f.runtime.node.Identity()
				identity.Generation++
				if err := f.a.validateHashiCorpObservationIdentity(identity); !errors.Is(err, ErrDiverged) {
					t.Fatalf("foreign immutable Node identity accepted: %v", err)
				}
				return
			}
			got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
			requireZeroHashiCorpObservation(t, got, err, nil)
		})
	}
	f.runtime.poison(errors.New("test durable FSM failure"))
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrNotReady)
	var missing *Authority
	got, err = missing.ObserveHashiCorp(context.Background(), hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrClosed)
}

// Preserve the production struct's field order so semantic corruptions are
// still canonical for that struct and cannot pass solely due to key reordering.
func observedJSONInOriginalOrder(t *testing.T, raw []byte, fields map[string]json.RawMessage) []byte {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	if _, err := d.Token(); err != nil {
		t.Fatal(err)
	}
	var names []string
	for d.More() {
		token, err := d.Token()
		if err != nil {
			t.Fatal(err)
		}
		name := token.(string)
		var discard json.RawMessage
		if err := d.Decode(&discard); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	var out bytes.Buffer
	out.WriteByte('{')
	first := true
	write := func(name string) {
		value, ok := fields[name]
		if !ok {
			return
		}
		if !first {
			out.WriteByte(',')
		}
		first = false
		key, _ := json.Marshal(name)
		out.Write(key)
		out.WriteByte(':')
		out.Write(value)
		delete(fields, name)
	}
	for _, name := range names {
		write(name)
	}
	for name := range fields {
		write(name)
	}
	out.WriteByte('}')
	return out.Bytes()
}

func TestObserveHashiCorpBindsRealClearControlRecord(t *testing.T) {
	f := hashicorpObservationFixture(t)
	fence := testMigrationFence()
	if err := f.a.InstallMigrationFence(f.ctx, fence); err != nil {
		t.Fatal(err)
	}
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrMigrationFenced)
	if err := f.a.ClearMigrationFence(f.ctx, fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	hashicorpReadWaitUntil(t, f.ctx, "reactivation after replicated clear", func() bool { return f.a.Status().Active })
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil || !got.FSMPresent || !got.FSMLogMatched || got.Control == nil || got.Control.Operation != migrationFenceCommandClear || got.Control.MigrationID != fence.MigrationID || got.Application.Applied != 0 {
		t.Fatalf("actual clear command was not bound to its unchanged application cut: got=%+v error=%v", got, err)
	}
	var original []byte
	if err := f.a.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(migrationControlBucket)
		original = bytes.Clone(b.Get(migrationControlKey))
		var record migrationFenceControlRecord
		if err := json.Unmarshal(original, &record); err != nil {
			return err
		}
		record.MigrationID = strings.Repeat("2", migrationIdentityLength)
		altered, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return b.Put(migrationControlKey, altered)
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(migrationControlBucket).Put(migrationControlKey, original) }); err != nil {
			t.Error(err)
		}
	}()
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrDiverged)
	var fsmOriginal []byte
	if err := f.a.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(migrationControlBucket).Put(migrationControlKey, original); err != nil {
			return err
		}
		b := tx.Bucket(fsmBucket)
		fsmOriginal = bytes.Clone(b.Get([]byte(raftFSMWatermarkKey)))
		return b.Delete([]byte(raftFSMWatermarkKey))
	}); err != nil {
		t.Fatal(err)
	}
	fsmRestoreRequired := true
	defer func() {
		if !fsmRestoreRequired {
			return
		}
		if err := f.a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), fsmOriginal) }); err != nil {
			t.Error(err)
		}
	}()
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	requireZeroHashiCorpObservation(t, got, err, ErrRaftFSMWatermark)
	if err := f.a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), fsmOriginal) }); err != nil {
		t.Fatal(err)
	}
	fsmRestoreRequired = false
	// A later real application command supersedes the clear FSM watermark.
	// The old local control record still cannot claim a future index/term;
	// this must fail outside the present-clear exact-record comparison.
	if _, err := f.a.Commit(f.ctx, "native-bootstrap", []byte("after-clear")); err != nil {
		t.Fatal(err)
	}
	got, err = f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil || got.Head == nil || got.Control == nil || got.FSM.Index <= got.Control.Index || !got.FSMLogMatched {
		t.Fatalf("later application did not supersede actual clear watermark: got=%+v error=%v", got, err)
	}
	for _, field := range []string{"future-index", "future-term"} {
		t.Run(field, func(t *testing.T) {
			if err := f.a.db.Update(func(tx *bolt.Tx) error {
				var record migrationFenceControlRecord
				if err := json.Unmarshal(original, &record); err != nil {
					return err
				}
				if field == "future-index" {
					record.Index = got.FSM.Index + 1000
				} else {
					record.Term = got.FSM.Term + 1
				}
				altered, err := json.Marshal(record)
				if err != nil {
					return err
				}
				return tx.Bucket(migrationControlBucket).Put(migrationControlKey, altered)
			}); err != nil {
				t.Fatal(err)
			}
			observed, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
			requireZeroHashiCorpObservation(t, observed, err, ErrDiverged)
		})
	}
}

func TestObserveHashiCorpAllowsRegisteredExplicitZeroWatermark(t *testing.T) {
	f := hashicorpObservationFixture(t)
	// This is a representation-compatibility fixture, not a snapshot restore:
	// persist the legal explicit zero spelling at an otherwise truly empty cut.
	if err := f.a.acquire(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.a.raftApplyMu.Lock()
	f.a.mu.Lock()
	f.a.state.DomainApplied = map[string]uint64{"native-bootstrap": 0}
	state := f.a.state
	f.a.mu.Unlock()
	err := f.a.db.Update(func(tx *bolt.Tx) error { return putState(tx, state) })
	f.a.raftApplyMu.Unlock()
	f.a.release()
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.a.ObserveHashiCorp(f.ctx, hashicorpObservationLimits())
	if err != nil || got.Application.Last != 0 || len(got.Application.DomainApplied) != 1 || got.Application.DomainApplied["native-bootstrap"] != 0 || got.NativeWatermarks["native-bootstrap"] != 0 {
		t.Fatalf("registered explicit zero watermark refused: got=%+v error=%v", got, err)
	}
}

func TestObserveHashiCorpRejectsUnstartedAndOtherEngine(t *testing.T) {
	for _, engine := range []string{"hashicorp", "weighted"} {
		t.Run(engine, func(t *testing.T) {
			cfg := hashicorpMarkerConfig(t, t.TempDir())
			if engine == "weighted" {
				cfg.Hashicorp = nil
				cfg.Weighted = true
				cfg.Engine = EngineWeightedRaft
			}
			a, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			got, err := a.ObserveHashiCorp(context.Background(), hashicorpObservationLimits())
			requireZeroHashiCorpObservation(t, got, err, ErrNotReady)
		})
	}
}
