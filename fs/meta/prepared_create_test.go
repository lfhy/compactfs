package meta

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPrepareCreatePublishesOnlyAfterExactApply(t *testing.T) {
	ns, engine, _ := newPreparedModificationFixture(t)
	const sequence = uint64(11)
	const size = int64(4096)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := preparer.PrepareSized(t.Context(), 1, "prepared", 0o600, 0, 0, size, nil)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Inode() == 0 || len(plan.Payload()) == 0 {
		t.Fatalf("inode=%d payload=%d", plan.Inode(), len(plan.Payload()))
	}
	if _, err := ns.LookupAttr(1, "prepared"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("prepare published dentry: %v", err)
	}
	if err := plan.Publish(sequence); !errors.Is(err, ErrPreparedModificationUnbound) {
		t.Fatalf("publish before Bind error=%v", err)
	}
	if err := plan.Bind(sequence); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", sequence, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.LookupAttr(1, "prepared"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("native apply published RAM before Publish: %v", err)
	}
	if err := plan.Publish(sequence); err != nil {
		t.Fatal(err)
	}
	got, err := ns.LookupAttr(1, "prepared")
	if err != nil || got.Inode != plan.Inode() || got.Size != size {
		t.Fatalf("published entry=%+v err=%v", got, err)
	}
	if err := plan.Publish(sequence); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
	plan.Abort()
}

func TestPrepareCreateMismatchConsumesWithoutPublishing(t *testing.T) {
	ns, engine, _ := newPreparedModificationFixture(t)
	peer, err := ns.Create(t.Context(), 1, "peer", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	removable, err := ns.Create(t.Context(), 1, "removable", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	before := ns.Snapshot().NextInode
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := preparer.PrepareSized(t.Context(), 1, "mismatch", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(9); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 9, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := plan.Publish(8); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("mismatched sequence error=%v", err)
	}
	if _, err := ns.LookupAttr(1, "mismatch"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("sequence mismatch published RAM: %v", err)
	}
	if got := ns.Snapshot().NextInode; got != before+1 {
		t.Fatalf("sequence mismatch did not skip inode: got=%d want=%d", got, before+1)
	}
	if _, err := ns.Create(t.Context(), 1, "after-mismatch", KindFile, 0o600, 0, 0); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after sequence mismatch error=%v", err)
	}
	if _, err := ns.Link(t.Context(), peer.Inode, 1, "after-mismatch-link"); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("link after sequence mismatch error=%v", err)
	}
	if _, err := ns.RenameEntry(t.Context(), 1, "peer", 1, "after-mismatch-rename"); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("rename after sequence mismatch error=%v", err)
	}
	if _, err := ns.Unlink(t.Context(), 1, "removable", UnlinkAny); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("unlink after sequence mismatch error=%v", err)
	}
	if err := ns.Remove(t.Context(), removable.Inode); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("remove after sequence mismatch error=%v", err)
	}
}

func TestPrepareCreateRefusalAndAbortReleaseNamespaceGate(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	refusal := errors.New("quota refused")
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if plan, err := preparer.PrepareSized(t.Context(), 1, "refused", 0o600, 0, 0, 1, func(Entry) error { return refusal }); !errors.Is(err, refusal) || plan != nil {
		t.Fatalf("admission plan=%v err=%v", plan, err)
	}
	// A refusal releases the reservation; a normal create must not block.
	if _, err := ns.Create(t.Context(), 1, "after-refusal", KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	preparer, err = ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := preparer.PrepareSized(t.Context(), 1, "aborted", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan.Abort()
	done := make(chan struct{})
	go func() {
		_, _ = ns.Create(context.Background(), 1, "after-abort", KindFile, 0o600, 0, 0)
		close(done)
	}()
	select {
	case <-done:
	case <-t.Context().Done():
		t.Fatal("aborted create did not release mutation gate")
	}
	if _, err := ns.LookupAttr(1, "aborted"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("abort published dentry: %v", err)
	}
}

func TestPrepareCreatePreparerIsSingleUseAndAbortAfterSuccessIsInert(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := preparer.PrepareSized(t.Context(), 1, "one-shot", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := preparer.PrepareSized(t.Context(), 1, "second", 0o600, 0, 0, 1, nil); !errors.Is(err, ErrPreparedModificationConsumed) || second != nil {
		t.Fatalf("second PrepareSized plan=%v err=%v", second, err)
	}
	// The preparer no longer owns the lock after success. Its Abort must not
	// unlock the returned plan's reservation.
	preparer.Abort()
	if err := plan.Bind(3); err != nil {
		t.Fatal(err)
	}
	if err := plan.Publish(3); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.LookupAttr(1, "one-shot"); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareCreateConcurrentAbortWaitsForPreparation(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	admitted, release := make(chan struct{}), make(chan struct{})
	type outcome struct {
		plan *PreparedCreate
		err  error
	}
	prepared := make(chan outcome, 1)
	go func() {
		plan, err := preparer.PrepareSized(context.Background(), 1, "concurrent-abort-owner", 0o600, 0, 0, 1, func(Entry) error {
			close(admitted)
			<-release
			return nil
		})
		prepared <- outcome{plan, err}
	}()
	<-admitted
	aborted := make(chan struct{})
	go func() {
		preparer.Abort()
		close(aborted)
	}()
	select {
	case <-aborted:
		t.Fatal("Abort returned while PrepareSized still owned validation")
	case <-timeAfterTest(t):
	}
	if ns.mutationMu.TryLock() {
		ns.mutationMu.Unlock()
		t.Fatal("concurrent Abort released the namespace gate under its in-flight prepare")
	}
	close(release)
	result := <-prepared
	if result.err != nil || result.plan == nil {
		t.Fatalf("prepare plan=%v err=%v", result.plan, result.err)
	}
	select {
	case <-aborted:
	case <-timeAfterTest(t):
		t.Fatal("Abort did not finish after preparation transferred ownership")
	}
	if err := result.plan.Bind(7); err != nil {
		t.Fatal(err)
	}
	if err := result.plan.Publish(7); err != nil {
		t.Fatal(err)
	}
}

func timeAfterTest(t *testing.T) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	timer := time.AfterFunc(2*time.Second, func() { close(done) })
	t.Cleanup(func() { timer.Stop() })
	return done
}

func TestPrepareCreateIndeterminateSkipsInodeWithoutPublishingName(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	before := ns.Snapshot().NextInode
	preparer, err := ns.BeginPreparedCreate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := preparer.PrepareSized(t.Context(), 1, "uncertain", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan.Bind(19)
	plan.AbandonIndeterminate()
	if _, err := ns.LookupAttr(1, "uncertain"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("indeterminate published a dentry: %v", err)
	}
	if got := ns.Snapshot().NextInode; got != before+1 {
		t.Fatalf("indeterminate allocator=%d want=%d", got, before+1)
	}
	if created, err := ns.Create(t.Context(), 1, "after", KindFile, 0o600, 0, 0); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after indeterminate result=%+v err=%v", created, err)
	}
	// The poison covers non-create metadata mutations as well. A waiter which
	// entered an earlier admission cannot mutate the uncertain namespace.
	if _, err := ns.Link(t.Context(), 1, 1, "after-link"); !errors.Is(err, ErrNamespaceRecoveryRequired) {
		t.Fatalf("link after indeterminate error=%v", err)
	}
	if got := ns.Snapshot().NextInode; got != before+1 {
		t.Fatalf("recovery changed uncertain allocator high-water: got=%d want=%d", got, before+1)
	}
}

// TestNamespacePoisonRejectsMutationsAdmittedBeforeTheBarrier holds the
// namespace mutation gate while every topology operation is already queued.
// The poison installed before releasing that gate must be observed by each
// operation after it acquires the gate, not only by future RPC admission.
func TestNamespacePoisonRejectsMutationsAdmittedBeforeTheBarrier(t *testing.T) {
	ns, _, file := newPreparedModificationFixture(t)
	removable, err := ns.Create(t.Context(), 1, "removable", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	type mutation struct {
		name string
		run  func() error
	}
	mutations := []mutation{
		{"create", func() error {
			_, err := ns.Create(t.Context(), 1, "queued-create", KindFile, 0o600, 0, 0)
			return err
		}},
		{"link", func() error {
			_, err := ns.Link(t.Context(), file.Inode, 1, "queued-link")
			return err
		}},
		{"rename", func() error {
			_, err := ns.RenameEntry(t.Context(), 1, "file", 1, "queued-rename")
			return err
		}},
		{"unlink", func() error {
			_, err := ns.Unlink(t.Context(), 1, "removable", UnlinkAny)
			return err
		}},
		{"remove", func() error { return ns.Remove(t.Context(), removable.Inode) }},
	}

	ns.mutationMu.Lock()
	started := make(chan struct{}, len(mutations))
	done := make(chan error, len(mutations))
	for _, mutation := range mutations {
		mutation := mutation
		go func() {
			started <- struct{}{}
			done <- mutation.run()
		}()
	}
	for range mutations {
		<-started
	}
	ns.EnterRecovery()
	ns.mutationMu.Unlock()
	for range mutations {
		if err := <-done; !errors.Is(err, ErrNamespaceRecoveryRequired) {
			t.Fatalf("pre-admitted mutation escaped namespace poison: %v", err)
		}
	}
	if got, err := ns.LookupAttr(1, "file"); err != nil || got.Inode != file.Inode {
		t.Fatalf("poison changed original name: %+v err=%v", got, err)
	}
	if got, err := ns.LookupAttr(1, "removable"); err != nil || got.Inode != removable.Inode {
		t.Fatalf("poison changed unlink target: %+v err=%v", got, err)
	}
	for _, name := range []string{"queued-create", "queued-link", "queued-rename"} {
		if _, err := ns.LookupAttr(1, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("poisoned mutation published %q: %v", name, err)
		}
	}
}

// Prepared creates for different names must run their ordered Authority ranges
// concurrently: the name and inode are reserved under the short directory lock,
// then the shared mutation gate admits unrelated creates. Structural mutations
// still wait for every in-flight reservation, a duplicate prospective name is
// refused, and publishing out of sequence order must not move shared parent
// times backwards.
func TestPrepareCreateConcurrentNamesReserveInodesAndBlockStructures(t *testing.T) {
	ns, _, file := newPreparedModificationFixture(t)
	ctx := t.Context()
	firstPreparer, err := ns.BeginPreparedCreate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := firstPreparer.PrepareSized(ctx, 1, "left", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	secondPreparer, err := ns.BeginPreparedCreate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := secondPreparer.PrepareSized(ctx, 1, "right", 0o600, 0, 0, 1, nil)
	if err != nil {
		t.Fatalf("unrelated prepared create blocked: %v", err)
	}
	if first.Inode() == second.Inode() {
		t.Fatalf("concurrent prepares reused inode %d", first.Inode())
	}
	duplicatePreparer, err := ns.BeginPreparedCreate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := duplicatePreparer.PrepareSized(ctx, 1, "left", 0o600, 0, 0, 1, nil); !errors.Is(err, ErrExists) {
		t.Fatalf("duplicate prospective name error=%v", err)
	}
	// The failed prepare released its own gate without disturbing the two live
	// plans; this Begin would block if it had leaked the shared read gate.
	probe, err := ns.BeginPreparedCreate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	probe.Abort()
	if _, err := ns.Create(ctx, 1, "right", KindFile, 0o600, 0, 0); !errors.Is(err, ErrExists) {
		t.Fatalf("ordinary create ignored prospective name: %v", err)
	}
	if _, err := ns.Create(ctx, 1, "fresh", KindFile, 0o600, 0, 0); err != nil {
		t.Fatalf("unrelated ordinary create blocked: %v", err)
	}
	structural := make(chan error, 1)
	go func() { structural <- ns.Update(ctx, file) }()
	select {
	case err := <-structural:
		t.Fatalf("structural mutation bypassed in-flight prepared creates: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := second.Bind(2); err != nil {
		t.Fatal(err)
	}
	if err := second.Publish(2); err != nil {
		t.Fatal(err)
	}
	if err := first.Bind(1); err != nil {
		t.Fatal(err)
	}
	if err := first.Publish(1); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-structural:
		if err != nil {
			t.Fatalf("structural mutation after publish: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("structural mutation remained blocked after both publishes")
	}
	left, err := ns.LookupAttr(1, "left")
	if err != nil || left.Inode != first.Inode() {
		t.Fatalf("left=%+v err=%v", left, err)
	}
	right, err := ns.LookupAttr(1, "right")
	if err != nil || right.Inode != second.Inode() {
		t.Fatalf("right=%+v err=%v", right, err)
	}
	if next := ns.Snapshot().NextInode; next <= first.Inode() || next <= second.Inode() {
		t.Fatalf("next inode=%d did not advance past %d/%d", next, first.Inode(), second.Inode())
	}
}
