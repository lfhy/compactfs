package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// arrayTombstoneLocalFault keeps real Local objects and only injects the
// selected member failures. No user paths, mounts or shared devices are used.
type arrayTombstoneLocalFault struct {
	*Local
	failRecordPut atomic.Bool
	failRecordGet atomic.Bool
	failedGets    atomic.Uint64
	down          atomic.Bool
}

func (b *arrayTombstoneLocalFault) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if b.down.Load() {
		return nil, errors.New("injected member read failure")
	}
	if b.failRecordGet.Load() && strings.HasPrefix(key, arrayPrefix+"objects/") {
		b.failedGets.Add(1)
		return nil, errors.New("injected commit-record read failure")
	}
	return b.Local.Get(ctx, key)
}

func (b *arrayTombstoneLocalFault) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if b.down.Load() || (b.failRecordPut.Load() && strings.HasPrefix(key, arrayPrefix+"objects/")) {
		return errors.New("injected member record publication failure")
	}
	return b.Local.Put(ctx, key, r, size)
}

type arrayTombstoneFixture struct {
	array   *Array
	members []*arrayTombstoneLocalFault
	key     string
	records map[string][]byte
}

func arrayTombstoneRawRecord(t *testing.T, b *Local, key string) []byte {
	t.Helper()
	r, err := b.Get(context.Background(), arrayRecordKey(key))
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatal(err)
	}
	return data
}

// The mixed state is built through ordinary Array calls with injected record
// replication failures: Delete succeeds; B reaches primary and member 1 but
// not member 2; C reaches primary but neither other member. Both recreations
// return an error. Local members hold all real on-disk records and parts.
func newArrayTombstoneFixture(t *testing.T) *arrayTombstoneFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	options := ArrayOptions{ID: "tombstone-order", Level: "raid1", TempDir: t.TempDir()}
	members := make([]*arrayTombstoneLocalFault, 3)
	for i := range members {
		local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		members[i] = &arrayTombstoneLocalFault{Local: local}
		options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("member-%d", i), Backend: members[i]})
	}
	a, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	const key = "chunks/tombstone-order"
	seed := []byte("durable seed before delete")
	if err := a.Put(ctx, key, bytes.NewReader(seed), int64(len(seed))); err != nil {
		t.Fatal(err)
	}
	if err := a.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	tombstone := arrayTombstoneRawRecord(t, members[2].Local, key)
	b := []byte("failed recreate B")
	members[2].failRecordPut.Store(true)
	if err := a.Put(ctx, key, bytes.NewReader(b), int64(len(b))); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("expected partially replicated B to fail: %v", err)
	}
	indices := a.members(key)
	recordB := arrayTombstoneRawRecord(t, members[indices[0]].Local, key)
	members[2].failRecordPut.Store(false)
	// Now B is live on two members and the older tombstone is only on the
	// third. CPFSAO01 has no generation, so a normal second recreation must
	// fail closed. Inject a complete historical C record directly on the B
	// primary to model the pre-upgrade split this fixture needs; the record is
	// produced by the real encoder and its checksum/parts are validated below.
	c := []byte("failed recreate C")
	input, err := a.spool(ctx, bytes.NewReader(c), int64(len(c)))
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	encodedC, parts, err := a.encode(ctx, key, input)
	if err != nil {
		t.Fatal(err)
	}
	defer closeArrayFiles(parts)
	recordC := encodedC.marshal()
	if err := members[indices[0]].Local.Put(ctx, arrayRecordKey(key), bytes.NewReader(recordC), int64(len(recordC))); err != nil {
		t.Fatal(err)
	}
	if err := members[indices[0]].Local.PutImmutable(ctx, encodedC.partKey(0), io.NewSectionReader(parts[0].File, 0, encodedC.partSize), encodedC.partSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(arrayTombstoneRawRecord(t, members[indices[1]].Local, key), recordB) ||
		!bytes.Equal(arrayTombstoneRawRecord(t, members[2].Local, key), tombstone) {
		t.Fatal("injected failures did not leave the expected C/B/tombstone state")
	}
	for name, data := range map[string][]byte{"C": recordC, "B": recordB, "T": tombstone} {
		record, err := a.parseRecord(data, key)
		if err != nil || record.deleted != (name == "T") {
			t.Fatalf("invalid %s fixture record: %v", name, err)
		}
	}
	if bytes.Equal(recordB, recordC) {
		t.Fatal("live fixture records unexpectedly match")
	}
	return &arrayTombstoneFixture{array: a, members: members, key: key,
		records: map[string][]byte{"C": recordC, "B": recordB, "T": tombstone}}
}

func (f *arrayTombstoneFixture) setRecords(t *testing.T, names ...string) {
	t.Helper()
	if len(names) != len(f.members) {
		t.Fatal("record/member count mismatch")
	}
	for i, name := range names {
		data := f.records[name]
		if err := f.members[i].Local.Put(context.Background(), arrayRecordKey(f.key), bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestArrayMixedLiveDivergenceFailsClosedInEveryMemberOrder(t *testing.T) {
	f := newArrayTombstoneFixture(t)
	ctx := context.Background()
	for _, order := range [][]string{
		{"C", "B", "T"}, {"C", "T", "B"}, {"B", "C", "T"},
		{"B", "T", "C"}, {"T", "C", "B"}, {"T", "B", "C"},
	} {
		t.Run(strings.Join(order, ""), func(t *testing.T) {
			f.setRecords(t, order...)
			assertUnchanged := func(stage string) {
				t.Helper()
				for i, member := range f.members {
					if got := arrayTombstoneRawRecord(t, member.Local, f.key); !bytes.Equal(got, f.records[order[i]]) {
						t.Fatalf("%s changed member %d", stage, i)
					}
				}
			}
			assertDivergence := func(stage string, err error) {
				t.Helper()
				if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
					t.Fatalf("%s must reject divergent live records: %v", stage, err)
				}
				assertUnchanged(stage)
			}
			reader, err := f.array.Get(ctx, f.key)
			if reader != nil {
				_ = reader.Close()
			}
			assertDivergence("Get", err)
			_, err = f.array.Stat(ctx, f.key)
			assertDivergence("Stat", err)
			_, err = f.array.List(ctx, "chunks/")
			assertDivergence("List", err)
			assertDivergence("Repair", f.array.Repair(ctx, f.key))

			// Simulate an explicit offline operator decision to authorize the
			// tombstone. Every member must receive that exact representation;
			// leaving one live record would remain ambiguous without a
			// generation and must stay fail closed. This is not automatic
			// authority selection and makes no recency claim.
			for i := range order {
				data := f.records["T"]
				if err := f.members[i].Local.Put(ctx, arrayRecordKey(f.key), bytes.NewReader(data), int64(len(data))); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Repair did not converge after offline tombstone authorization: %v", err)
			}
			for i, member := range f.members {
				if got := arrayTombstoneRawRecord(t, member.Local, f.key); !bytes.Equal(got, f.records["T"]) {
					t.Fatalf("member %d did not receive the exact tombstone", i)
				}
			}
		})
	}
}

func TestArrayTombstoneDivergenceAndMemberFailure(t *testing.T) {
	f := newArrayTombstoneFixture(t)
	ctx := context.Background()
	t.Run("live-divergence-still-fails-closed", func(t *testing.T) {
		f.setRecords(t, "C", "B", "C")
		_, err := f.array.Get(ctx, f.key)
		if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
			t.Fatalf("live divergence was accepted: %v", err)
		}
		for i, name := range []string{"C", "B", "C"} {
			if got := arrayTombstoneRawRecord(t, f.members[i].Local, f.key); !bytes.Equal(got, f.records[name]) {
				t.Fatalf("Get changed member %d", i)
			}
		}
	})
	t.Run("ambiguous-tombstone-and-live-fail-closed", func(t *testing.T) {
		f.setRecords(t, "C", "T", "B")
		reader, err := f.array.Get(ctx, f.key)
		if reader != nil {
			_ = reader.Close()
		}
		if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
			t.Fatalf("ambiguous tombstone/live state must fail closed: %v", err)
		}
		if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
			t.Fatalf("Repair must not choose an ambiguous authority: %v", err)
		}
		if got := arrayTombstoneRawRecord(t, f.members[2].Local, f.key); !bytes.Equal(got, f.records["B"]) {
			t.Fatal("Repair changed the live member")
		}
		for i, name := range []string{"C", "T", "B"} {
			if got := arrayTombstoneRawRecord(t, f.members[i].Local, f.key); !bytes.Equal(got, f.records[name]) {
				t.Fatalf("member %d unexpectedly changed", i)
			}
		}
	})
	t.Run("unreadable-member-does-not-hide-live-divergence", func(t *testing.T) {
		f.setRecords(t, "C", "B", "T")
		f.members[2].down.Store(true)
		defer f.members[2].down.Store(false)
		_, err := f.array.Get(ctx, f.key)
		if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
			t.Fatalf("unobserved tombstone must not hide live divergence: %v", err)
		}
	})
}

// arrayRollbackFixture starts with a completely acknowledged current record.
// Tests may replay an older record on explicitly chosen Local members to model
// a member restored from an older metadata snapshot; this is not a claim that
// a healthy Local backend spontaneously rolls back acknowledged writes.
type arrayRollbackFixture struct {
	array   *Array
	members []*arrayTombstoneLocalFault
	key     string
	old     []byte
	current []byte
	oldBody []byte
	newBody []byte
}

func newArrayRollbackFixture(t *testing.T, oldDeleted bool) *arrayRollbackFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	options := ArrayOptions{ID: "record-rollback", Level: "raid1", TempDir: t.TempDir()}
	members := make([]*arrayTombstoneLocalFault, 3)
	for i := range members {
		local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		members[i] = &arrayTombstoneLocalFault{Local: local}
		options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("member-%d", i), Backend: members[i]})
	}
	a, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	f := &arrayRollbackFixture{
		array: a, members: members, key: "chunks/rollback",
		oldBody: []byte("old acknowledged body"), newBody: []byte("new acknowledged body"),
	}
	if err := a.Put(ctx, f.key, bytes.NewReader(f.oldBody), int64(len(f.oldBody))); err != nil {
		t.Fatal(err)
	}
	if oldDeleted {
		if err := a.Delete(ctx, f.key); err != nil {
			t.Fatal(err)
		}
	}
	f.old = arrayTombstoneRawRecord(t, members[0].Local, f.key)
	for i, member := range members {
		if !bytes.Equal(arrayTombstoneRawRecord(t, member.Local, f.key), f.old) {
			t.Fatalf("old record was not acknowledged by member %d", i)
		}
	}
	if err := a.Put(ctx, f.key, bytes.NewReader(f.newBody), int64(len(f.newBody))); err != nil {
		t.Fatal(err)
	}
	f.current = arrayTombstoneRawRecord(t, members[0].Local, f.key)
	if bytes.Equal(f.current, f.old) {
		t.Fatal("replacement has the old record")
	}
	for i, member := range members {
		if !bytes.Equal(arrayTombstoneRawRecord(t, member.Local, f.key), f.current) {
			t.Fatalf("new record was not acknowledged by member %d", i)
		}
	}
	assertArrayBody(t, a, f.key, f.newBody)
	return f
}

func (f *arrayRollbackFixture) restoreOldRecord(t *testing.T, indices ...int) {
	t.Helper()
	for _, i := range indices {
		if err := f.members[i].Local.Put(context.Background(), arrayRecordKey(f.key), bytes.NewReader(f.old), int64(len(f.old))); err != nil {
			t.Fatal(err)
		}
	}
}

func assertArrayBody(t *testing.T, a *Array, key string, want []byte) {
	t.Helper()
	r, err := a.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got body %q, want %q", got, want)
	}
}

// A member restored from an older metadata snapshot may hold a tombstone while
// the other members hold an acknowledged recreation. CPFSAO01 has no generation
// to prove recency, so the mismatch must stay fail closed rather than selecting
// the tombstone and destroying the acknowledged live representation.
func TestArrayStaleTombstoneAfterAcknowledgedRecreationFailsClosed(t *testing.T) {
	f := newArrayRollbackFixture(t, true)
	ctx := context.Background()
	indices := f.array.members(f.key)
	f.restoreOldRecord(t, indices[2])
	for _, index := range indices[:2] {
		if got := arrayTombstoneRawRecord(t, f.members[index].Local, f.key); !bytes.Equal(got, f.current) {
			t.Fatalf("member %d lost the acknowledged record before Repair", index)
		}
	}
	if got := arrayTombstoneRawRecord(t, f.members[indices[2]].Local, f.key); !bytes.Equal(got, f.old) {
		t.Fatal("older tombstone was not restored")
	}
	if _, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
		t.Fatalf("Get returned %v, want fail-closed divergence", err)
	}
	if _, err := f.array.Stat(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
		t.Fatalf("Stat returned %v, want fail-closed divergence", err)
	}
	if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
		t.Fatalf("Repair returned %v, want fail-closed divergence", err)
	}
	current, err := f.array.parseRecord(f.current, f.key)
	if err != nil {
		t.Fatal(err)
	}
	for pos, index := range indices {
		want := f.current
		if index == indices[2] {
			want = f.old
		}
		if got := arrayTombstoneRawRecord(t, f.members[index].Local, f.key); !bytes.Equal(got, want) {
			t.Fatalf("member %d record changed", index)
		}
		if _, err := f.members[index].Local.Stat(ctx, current.partKey(pos)); err != nil {
			t.Fatalf("member %d acknowledged payload part did not remain on disk: %v", index, err)
		}
	}
}

// An ordinary failure to read one commit record may hide an acknowledged
// representation. Reads may still use agreeing visible copies, but every
// mutation must fail closed instead of publishing over the unread member. The
// older visible records are installed only in isolated Local directories to
// model snapshot rollback, not spontaneous Local corruption.
func TestArrayUnreadRecordBlocksMutation(t *testing.T) {
	for _, operation := range []string{"repair", "delete", "put", "put-immutable"} {
		t.Run(operation, func(t *testing.T) {
			f := newArrayRollbackFixture(t, operation == "put-immutable")
			ctx := context.Background()
			indices := f.array.members(f.key)
			f.restoreOldRecord(t, indices[0], indices[1])
			hidden := f.members[indices[2]]
			if got := arrayTombstoneRawRecord(t, hidden.Local, f.key); !bytes.Equal(got, f.current) {
				t.Fatal("hidden member did not retain the acknowledged record")
			}
			hidden.failRecordGet.Store(true)
			defer hidden.failRecordGet.Store(false)
			if operation == "put-immutable" {
				if _, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("current degraded tombstone read returned %v", err)
				}
			} else {
				assertArrayBody(t, f.array, f.key, f.oldBody)
			}
			before := hidden.failedGets.Load()
			replacement := []byte("new explicit replacement")
			var err error
			switch operation {
			case "repair":
				err = f.array.Repair(ctx, f.key)
			case "delete":
				err = f.array.Delete(ctx, f.key)
			case "put":
				err = f.array.Put(ctx, f.key, bytes.NewReader(replacement), int64(len(replacement)))
			case "put-immutable":
				err = f.array.PutImmutable(ctx, f.key, bytes.NewReader(replacement), int64(len(replacement)))
			}
			if !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("mutation did not fail closed: %v", err)
			}
			if hidden.failedGets.Load() <= before {
				t.Fatal("mutation did not encounter the injected commit-record read failure")
			}
			if got := arrayTombstoneRawRecord(t, hidden.Local, f.key); !bytes.Equal(got, f.current) {
				t.Fatal("mutation overwrote the unread acknowledged record")
			}
			for i, index := range indices[:2] {
				if got := arrayTombstoneRawRecord(t, f.members[index].Local, f.key); !bytes.Equal(got, f.old) {
					t.Fatalf("mutation changed visible member %d (slot %d)", index, i)
				}
			}
			hidden.failRecordGet.Store(false)
			// Even after the member becomes readable, the two observed
			// representations are still ambiguous and require an explicit
			// offline authority choice.
			switch operation {
			case "repair":
				if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrArrayRecordDivergence) {
					t.Fatalf("Repair after member recovery: %v", err)
				}
			case "delete":
				if _, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrArrayRecordDivergence) {
					t.Fatalf("after Delete: %v", err)
				}
			case "put", "put-immutable":
				if err := f.array.Put(ctx, f.key, bytes.NewReader(replacement), int64(len(replacement))); !errors.Is(err, ErrArrayRecordDivergence) {
					t.Fatalf("Put after member recovery: %v", err)
				}
			}
			if got := arrayTombstoneRawRecord(t, hidden.Local, f.key); !bytes.Equal(got, f.current) {
				t.Fatal("late mutation overwrote the recovered member")
			}
		})
	}
}

// A tombstone derived from the exact live record is the partial-Delete state,
// not ambiguous. Degraded Get reports not-found, while Repair refuses to write
// while the live member is unreadable and converges once it is available.
func TestArrayExactPartialTombstoneDegradedAndConverges(t *testing.T) {
	f := newArrayRollbackFixture(t, false)
	ctx := context.Background()
	indices := f.array.members(f.key)
	liveIndex := indices[2]
	f.members[liveIndex].failRecordPut.Store(true)
	if err := f.array.Delete(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) {
		t.Fatalf("expected partial tombstone replication: %v", err)
	}
	f.members[liveIndex].failRecordPut.Store(false)
	tombstone := arrayTombstoneRawRecord(t, f.members[indices[0]].Local, f.key)
	record, err := f.array.parseRecord(tombstone, f.key)
	if err != nil || !record.deleted {
		t.Fatalf("primary did not receive a tombstone: %v", err)
	}
	if got := arrayTombstoneRawRecord(t, f.members[liveIndex].Local, f.key); !bytes.Equal(got, f.current) {
		t.Fatal("third member did not retain the exact live record")
	}
	if _, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("exact partial tombstone must be authoritative: %v", err)
	}
	f.members[liveIndex].down.Store(true)
	if _, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reachable tombstone must support a degraded read: %v", err)
	}
	if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrArrayUnavailable) || errors.Is(err, ErrNotFound) {
		t.Fatalf("Repair must not claim convergence with an unreadable live member: %v", err)
	}
	if got := arrayTombstoneRawRecord(t, f.members[liveIndex].Local, f.key); !bytes.Equal(got, f.current) {
		t.Fatal("Repair changed the unreadable member")
	}
	f.members[liveIndex].down.Store(false)
	if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Repair did not converge the exact partial tombstone: %v", err)
	}
	for _, index := range indices {
		if got := arrayTombstoneRawRecord(t, f.members[index].Local, f.key); !bytes.Equal(got, tombstone) {
			t.Fatalf("member %d did not converge to the exact tombstone", index)
		}
	}
}
