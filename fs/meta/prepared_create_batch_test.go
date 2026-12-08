package meta

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type testCreateBatchAdmission struct {
	name     string
	rollback *[]string
	conserve *[]string
}

func (a *testCreateBatchAdmission) Rollback() { *a.rollback = append(*a.rollback, a.name) }
func (a *testCreateBatchAdmission) Conserve() { *a.conserve = append(*a.conserve, a.name) }

func TestPrepareCreateBatchAppliesOnePayloadAndPublishesAllAfterExactSequence(t *testing.T) {
	ns, engine, _ := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	items := []CreateBatchItem{
		{Name: "batch-a", Mode: 0o640, UID: 11, GID: 12, Size: 4096},
		{Name: "batch-b", Mode: 0o600, UID: 13, GID: 14, Size: 8192},
		{Name: "batch-c", Mode: 0o644, UID: 15, GID: 16, Size: 0},
	}
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, items, nil)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Len() != len(items) || len(batch.Payload()) == 0 {
		t.Fatalf("len=%d payload=%d", batch.Len(), len(batch.Payload()))
	}
	entries := batch.Entries()
	for index := 1; index < len(entries); index++ {
		if entries[index].Inode != entries[index-1].Inode+1 {
			t.Fatalf("inodes are not contiguous: %+v", entries)
		}
	}
	for _, item := range items {
		if _, err := ns.LookupAttr(1, item.Name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("prepare published %q: %v", item.Name, err)
		}
	}
	if err := batch.Publish(20); !errors.Is(err, ErrPreparedModificationUnbound) {
		t.Fatalf("publish before bind error=%v", err)
	}
	const sequence = uint64(20)
	if err := batch.Bind(sequence); err != nil {
		t.Fatal(err)
	}
	if got := batch.BoundSequence(); got != sequence {
		t.Fatalf("bound sequence=%d want=%d", got, sequence)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", sequence, batch.Payload()); err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if _, err := ns.LookupAttr(1, item.Name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("native apply published %q before Publish: %v", item.Name, err)
		}
	}
	if err := batch.Publish(sequence); err != nil {
		t.Fatal(err)
	}
	for index, item := range items {
		got, err := ns.LookupAttr(1, item.Name)
		if err != nil {
			t.Fatalf("lookup %q: %v", item.Name, err)
		}
		want := entries[index]
		if got.Inode != want.Inode || got.Size != item.Size || got.Mode != item.Mode || got.UID != item.UID || got.GID != item.GID {
			t.Fatalf("published %q=%+v want=%+v", item.Name, got, want)
		}
	}
	if got := ns.Snapshot().NextInode; got != entries[len(entries)-1].Inode+1 {
		t.Fatalf("next inode=%d", got)
	}
	if err := batch.Publish(sequence); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
	batch.Abort()

	reopened, err := OpenNamespace(t.Context(), engine.Engine)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if _, err := reopened.LookupAttr(1, item.Name); err != nil {
			t.Fatalf("reopen lookup %q: %v", item.Name, err)
		}
	}
}

func TestPrepareCreateBatchSequenceMismatchSkipsWholeRange(t *testing.T) {
	ns, engine, _ := newPreparedModificationFixture(t)
	before := ns.Snapshot().NextInode
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{
		{Name: "mismatch-a", Size: 1}, {Name: "mismatch-b", Size: 2},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Bind(31); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 31, batch.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Publish(32); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("mismatch error=%v", err)
	}
	for _, name := range []string{"mismatch-a", "mismatch-b"} {
		if _, err := ns.LookupAttr(1, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("mismatch published %q: %v", name, err)
		}
	}
	if got := ns.Snapshot().NextInode; got != before+2 {
		t.Fatalf("mismatch next inode=%d want=%d", got, before+2)
	}
	if _, err := ns.Create(t.Context(), 1, "after-batch-mismatch", KindFile, 0o600, 0, 0); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after mismatch error=%v", err)
	}
}

func TestPrepareCreateBatchRejectsInvalidGroupsBeforePayload(t *testing.T) {
	ns, _, file := newPreparedModificationFixture(t)
	cases := []struct {
		name    string
		parent  uint64
		items   []CreateBatchItem
		wantErr error
	}{
		{name: "duplicate", parent: 1, items: []CreateBatchItem{{Name: "dup"}, {Name: "dup"}}, wantErr: ErrExists},
		{name: "existing", parent: 1, items: []CreateBatchItem{{Name: "fresh"}, {Name: "file"}}, wantErr: ErrExists},
		{name: "not-directory", parent: file.Inode, items: []CreateBatchItem{{Name: "child"}}, wantErr: ErrNotDirectory},
		{name: "missing", parent: 999999, items: []CreateBatchItem{{Name: "child"}}, wantErr: ErrNotFound},
		{name: "invalid-size", parent: 1, items: []CreateBatchItem{{Name: "negative", Size: -1}}, wantErr: ErrInvalidEntry},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := ns.Snapshot().NextInode
			preparer, err := ns.BeginPreparedCreate(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if batch, err := preparer.PrepareSizedBatch(t.Context(), tc.parent, tc.items, nil); !errors.Is(err, tc.wantErr) || batch != nil {
				t.Fatalf("batch=%v error=%v want=%v", batch, err, tc.wantErr)
			}
			if got := ns.Snapshot().NextInode; got != before {
				t.Fatalf("refusal advanced allocator %d -> %d", before, got)
			}
			if _, err := ns.Create(t.Context(), 1, "after-"+tc.name, KindFile, 0o600, 0, 0); err != nil {
				t.Fatalf("mutation gate remained held: %v", err)
			}
		})
	}
	if _, err := ns.LookupAttr(1, "fresh"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected existing-name group published fresh: %v", err)
	}
}

func TestPrepareCreateBatchAdmissionFailureReleasesWholeReservation(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	refusal := errors.New("quota refused")
	var admitted []string
	var rolledBack, conserved []string
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	before := ns.Snapshot().NextInode
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{
		{Name: "admit-a"}, {Name: "admit-b"}, {Name: "admit-c"},
	}, func(entry Entry) (CreateBatchAdmission, error) {
		admitted = append(admitted, entry.Name)
		if entry.Name == "admit-b" {
			return nil, refusal
		}
		return &testCreateBatchAdmission{name: entry.Name, rollback: &rolledBack, conserve: &conserved}, nil
	})
	if !errors.Is(err, refusal) || batch != nil {
		t.Fatalf("batch=%v error=%v", batch, err)
	}
	if !reflect.DeepEqual(admitted, []string{"admit-a", "admit-b"}) {
		t.Fatalf("admitted=%v", admitted)
	}
	if !reflect.DeepEqual(rolledBack, []string{"admit-a"}) || len(conserved) != 0 {
		t.Fatalf("rollback=%v conserve=%v", rolledBack, conserved)
	}
	// The batch reserved its whole inode range before admission ran. A refusal
	// skips those numbers deliberately: a prospective inode that never reached
	// the durable image is not reused by this process, matching the existing
	// indeterminate-abandon policy and keeping the allocator monotonic.
	if got := ns.Snapshot().NextInode; got != before+3 {
		t.Fatalf("refusal allocator %d -> %d, want %d", before, got, before+3)
	}
	for _, name := range []string{"admit-a", "admit-b", "admit-c"} {
		if _, err := ns.LookupAttr(1, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("refused admission published %q: %v", name, err)
		}
	}
	if _, err := ns.Create(t.Context(), 1, "after-admission-refusal", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("mutation gate remained held: %v", err)
	}
}

func TestPrepareCreateBatchAdmissionTerminalOutcomes(t *testing.T) {
	t.Run("success transfers ownership", func(t *testing.T) {
		ns, engine, _ := newPreparedModificationFixture(t)
		var rolledBack, conserved []string
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "owned-a"}, {Name: "owned-b"}}, func(entry Entry) (CreateBatchAdmission, error) {
			return &testCreateBatchAdmission{name: entry.Name, rollback: &rolledBack, conserve: &conserved}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := batch.Bind(50); err != nil {
			t.Fatal(err)
		}
		if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 50, batch.Payload()); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(50); err != nil {
			t.Fatal(err)
		}
		batch.Abort()
		if len(rolledBack) != 0 || len(conserved) != 0 {
			t.Fatalf("published ownership was released: rollback=%v conserve=%v", rolledBack, conserved)
		}
	})

	t.Run("abort rolls back reverse order", func(t *testing.T) {
		ns, _, _ := newPreparedModificationFixture(t)
		var rolledBack, conserved []string
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "abort-own-a"}, {Name: "abort-own-b"}}, func(entry Entry) (CreateBatchAdmission, error) {
			return &testCreateBatchAdmission{name: entry.Name, rollback: &rolledBack, conserve: &conserved}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		batch.Abort()
		if !reflect.DeepEqual(rolledBack, []string{"abort-own-b", "abort-own-a"}) || len(conserved) != 0 {
			t.Fatalf("rollback=%v conserve=%v", rolledBack, conserved)
		}
	})

	t.Run("sequence mismatch conserves", func(t *testing.T) {
		ns, engine, _ := newPreparedModificationFixture(t)
		var rolledBack, conserved []string
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "mismatch-own-a"}, {Name: "mismatch-own-b"}}, func(entry Entry) (CreateBatchAdmission, error) {
			return &testCreateBatchAdmission{name: entry.Name, rollback: &rolledBack, conserve: &conserved}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := batch.Bind(60); err != nil {
			t.Fatal(err)
		}
		if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 60, batch.Payload()); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(61); !errors.Is(err, ErrPreparedModificationSequence) {
			t.Fatalf("mismatch error=%v", err)
		}
		if len(rolledBack) != 0 || !reflect.DeepEqual(conserved, []string{"mismatch-own-b", "mismatch-own-a"}) {
			t.Fatalf("rollback=%v conserve=%v", rolledBack, conserved)
		}
	})

	t.Run("fail closed releases unpublished gates", func(t *testing.T) {
		ns, _, _ := newPreparedModificationFixture(t)
		var rolledBack, conserved []string
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "closed-own-a"}, {Name: "closed-own-b"}}, func(entry Entry) (CreateBatchAdmission, error) {
			return &testCreateBatchAdmission{name: entry.Name, rollback: &rolledBack, conserve: &conserved}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		batch.FailClosed()
		batch.FailClosed()
		if len(rolledBack) != 0 || !reflect.DeepEqual(conserved, []string{"closed-own-b", "closed-own-a"}) {
			t.Fatalf("rollback=%v conserve=%v", rolledBack, conserved)
		}
		done := make(chan error, 1)
		go func() {
			_, err := ns.Create(context.Background(), 1, "after-fail-closed", KindFile, 0o600, 0, 0)
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, ErrNamespaceRecoveryRequired) {
				t.Fatalf("create after FailClosed error=%v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("FailClosed did not release namespace mutation gate")
		}
	})
}

func TestPrepareCreateBatchChangeJournalKeepsOnePublicationBoundary(t *testing.T) {
	t.Run("two members fit one record", func(t *testing.T) {
		ns, _, _ := newPreparedModificationFixture(t)
		start, err := ns.EnableChangeJournal(16)
		if err != nil {
			t.Fatal(err)
		}
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "journal-a"}, {Name: "journal-b"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := batch.Bind(70); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(70); err != nil {
			t.Fatal(err)
		}
		page, err := ns.ReadChanges(start, 8)
		if err != nil {
			t.Fatal(err)
		}
		if page.Reset || len(page.Batches) != 1 || len(page.Batches[0].Inodes) != 3 || len(page.Batches[0].Dentries) != 2 {
			t.Fatalf("journal page=%+v", page)
		}
	})

	t.Run("larger group resets rather than splitting transactions", func(t *testing.T) {
		ns, _, _ := newPreparedModificationFixture(t)
		start, err := ns.EnableChangeJournal(16)
		if err != nil {
			t.Fatal(err)
		}
		preparer, err := ns.BeginPreparedCreate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{
			{Name: "journal-c"}, {Name: "journal-d"}, {Name: "journal-e"},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := batch.Bind(71); err != nil {
			t.Fatal(err)
		}
		if err := batch.Publish(71); err != nil {
			t.Fatal(err)
		}
		page, err := ns.ReadChanges(start, 8)
		if err != nil {
			t.Fatal(err)
		}
		if !page.Reset || len(page.Batches) != 0 || page.Next.Generation != page.Head.Generation {
			t.Fatalf("journal page=%+v", page)
		}
	})
}

func TestPrepareCreateBatchBindAbortAndSingleUse(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "bind-a"}, {Name: "bind-b"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Bind(0); !errors.Is(err, ErrPreparedModificationUnbound) {
		t.Fatalf("Bind(0) error=%v", err)
	}
	if err := batch.Bind(40); err != nil {
		t.Fatal(err)
	}
	if err := batch.Bind(40); err != nil {
		t.Fatalf("idempotent Bind error=%v", err)
	}
	if err := batch.Bind(41); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("conflicting Bind error=%v", err)
	}
	if second, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "second"}}, nil); !errors.Is(err, ErrPreparedModificationConsumed) || second != nil {
		t.Fatalf("second batch=%v error=%v", second, err)
	}
	batch.Abort()
	batch.Abort()
	if err := batch.Publish(40); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("Publish after Abort error=%v", err)
	}
	for _, name := range []string{"bind-a", "bind-b"} {
		if _, err := ns.LookupAttr(1, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Abort published %q: %v", name, err)
		}
	}
	if _, err := ns.Create(t.Context(), 1, "after-batch-abort", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("batch Abort did not release mutation gate: %v", err)
	}
}

func TestPrepareCreateBatchIndeterminateSkipsEveryProspectiveInode(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	before := ns.Snapshot().NextInode
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{
		{Name: "unknown-a"}, {Name: "unknown-b"}, {Name: "unknown-c"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch.AbandonIndeterminate()
	batch.AbandonIndeterminate()
	for _, name := range []string{"unknown-a", "unknown-b", "unknown-c"} {
		if _, err := ns.LookupAttr(1, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("indeterminate published %q: %v", name, err)
		}
	}
	if got := ns.Snapshot().NextInode; got != before+3 {
		t.Fatalf("indeterminate next inode=%d want=%d", got, before+3)
	}
	if _, err := ns.Create(context.Background(), 1, "after-indeterminate", KindFile, 0o600, 0, 0); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after indeterminate error=%v", err)
	}
}

func TestPrepareCreateBatchSizeLimitAndGateContention(t *testing.T) {
	ns, _, file := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tooMany := make([]CreateBatchItem, MaxPreparedCreateBatch+1)
	for index := range tooMany {
		tooMany[index].Name = "bounded-" + string(rune('a'+index))
	}
	if batch, err := preparer.PrepareSizedBatch(t.Context(), 1, tooMany, nil); err == nil || batch != nil {
		t.Fatalf("oversize batch=%v error=%v", batch, err)
	}
	preparer, err = ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "held-a"}, {Name: "held-b"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Unrelated names proceed while the batch's ordered range is in flight; the
	// short directory lock is released after the batch reserves its names.
	if _, err := ns.Create(context.Background(), 1, "unrelated", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("unrelated create blocked by batch reservation: %v", err)
	}
	if _, err := ns.Create(context.Background(), 1, "held-a", KindFile, 0o600, 0, 0); !errors.Is(err, ErrExists) {
		t.Fatalf("create ignored reserved batch name: %v", err)
	}
	structural := make(chan error, 1)
	go func() {
		_, err := ns.Link(context.Background(), file.Inode, 1, "waits-for-batch")
		structural <- err
	}()
	select {
	case err := <-structural:
		t.Fatalf("structural mutation bypassed batch reservation: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	batch.Abort()
	select {
	case err := <-structural:
		if err != nil {
			t.Fatalf("structural mutation after batch abort: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("batch abort did not release the mutation gate")
	}
	if _, err := ns.Create(context.Background(), 1, "held-a", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("aborted batch name remained reserved: %v", err)
	}
}

func TestPrepareCreateBatchInvalidConcurrentCallCannotReleaseOwnerGate(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	resume := make(chan struct{})
	type result struct {
		batch *PreparedCreateBatch
		err   error
	}
	first := make(chan result, 1)
	go func() {
		batch, err := preparer.PrepareSizedBatch(t.Context(), 1, []CreateBatchItem{{Name: "owned-inflight"}}, func(Entry) (CreateBatchAdmission, error) {
			close(entered)
			<-resume
			return nil, nil
		})
		first <- result{batch: batch, err: err}
	}()
	<-entered
	tooMany := make([]CreateBatchItem, MaxPreparedCreateBatch+1)
	for index := range tooMany {
		tooMany[index].Name = "invalid-concurrent-" + string(rune('a'+index))
	}
	if batch, err := preparer.PrepareSizedBatch(t.Context(), 1, tooMany, nil); !errors.Is(err, ErrPreparedModificationConsumed) || batch != nil {
		t.Fatalf("concurrent invalid batch=%v error=%v", batch, err)
	}
	close(resume)
	got := <-first
	if got.err != nil || got.batch == nil {
		t.Fatalf("owner batch=%v error=%v", got.batch, got.err)
	}
	got.batch.Abort()
	if _, err := ns.Create(t.Context(), 1, "after-concurrent-invalid", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("owner batch did not release mutation gate: %v", err)
	}
}
