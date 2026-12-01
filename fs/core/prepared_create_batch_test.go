package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestPreparedCreateFileBatchPublishesQuotaAndHandlesAfterOneExactSequence(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	items := []CreateFileBatchItem{
		{Name: "core-batch-a", Size: 1024},
		{Name: "core-batch-b", Size: 2048},
		{Name: "core-batch-c", Size: 0},
	}
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, items)
	if err != nil {
		t.Fatal(err)
	}
	entries := plan.Entries()
	if plan.Len() != len(items) || len(entries) != len(items) || len(plan.Payload()) == 0 {
		t.Fatalf("len=%d entries=%d payload=%d", plan.Len(), len(entries), len(plan.Payload()))
	}
	for index := 1; index < len(entries); index++ {
		if entries[index].Inode != entries[index-1].Inode+1 {
			t.Fatalf("non-contiguous entries: %+v", entries)
		}
	}
	for _, item := range items {
		if _, err := fs.Lookup(t.Context(), 1, item.Name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("prepare published %q: %v", item.Name, err)
		}
	}
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("provisional quota=%d want=3072", got)
	}
	if err := plan.Bind(15); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 15, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if _, err := fs.Lookup(t.Context(), 1, item.Name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("native apply published %q before Publish: %v", item.Name, err)
		}
	}
	files, err := plan.Publish(15)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(items) {
		t.Fatalf("handles=%d want=%d", len(files), len(items))
	}
	for index, item := range items {
		entry, err := fs.Lookup(t.Context(), 1, item.Name)
		if err != nil || entry.Inode != entries[index].Inode || entry.Size != item.Size {
			t.Fatalf("lookup %q=%+v err=%v", item.Name, entry, err)
		}
		if files[index].Inode() != entry.Inode {
			t.Fatalf("handle %q inode=%d want=%d", item.Name, files[index].Inode(), entry.Inode)
		}
	}
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("published quota=%d want=3072", got)
	}
	if _, err := plan.Publish(15); !errors.Is(err, meta.ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
	plan.Abort()
	for _, file := range files {
		if err := file.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPreparedCreateFileBatchQuotaFailureRollsBackEveryMember(t *testing.T) {
	fs, _ := newPreparedCreateFixture(t)
	if err := fs.quota.SetLimit(10 * 1024); err != nil {
		t.Fatal(err)
	}
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "quota-batch-a", Size: 6 * 1024},
		{Name: "quota-batch-b", Size: 6 * 1024},
	})
	if err == nil || plan != nil {
		t.Fatalf("plan=%v error=%v", plan, err)
	}
	if got := fs.quota.UsageBytes(); got != 0 {
		t.Fatalf("failed batch retained quota=%d", got)
	}
	for _, name := range []string{"quota-batch-a", "quota-batch-b"} {
		if _, err := fs.Lookup(t.Context(), 1, name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("failed batch published %q: %v", name, err)
		}
	}
	if err := fs.quota.SetLimit(7 * 1024); err != nil {
		t.Fatal(err)
	}
	file, err := fs.CreateFile(t.Context(), 1, "after-batch-quota", 7*1024)
	if err != nil {
		t.Fatalf("quota or mutation gate remained held: %v", err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateFileBatchRejectsDuplicateBeforeAdmission(t *testing.T) {
	fs, _ := newPreparedCreateFixture(t)
	if err := fs.quota.SetLimit(8 * 1024); err != nil {
		t.Fatal(err)
	}
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "duplicate", Size: 1024},
		{Name: "duplicate", Size: 1024},
	})
	if !errors.Is(err, meta.ErrExists) || plan != nil {
		t.Fatalf("plan=%v error=%v", plan, err)
	}
	if got := fs.quota.UsageBytes(); got != 0 {
		t.Fatalf("duplicate batch admitted quota=%d", got)
	}
	file, err := fs.CreateFile(t.Context(), 1, "after-duplicate-batch", 8*1024)
	if err != nil {
		t.Fatalf("duplicate refusal left quota or gate held: %v", err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateFileBatchAbortReleasesQuotaAndGates(t *testing.T) {
	fs, _ := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "abort-batch-a", Size: 1024},
		{Name: "abort-batch-b", Size: 2048},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan.Abort()
	plan.Abort()
	if got := fs.quota.UsageBytes(); got != 0 {
		t.Fatalf("abort retained quota=%d", got)
	}
	for _, name := range []string{"abort-batch-a", "abort-batch-b"} {
		if _, err := fs.Lookup(t.Context(), 1, name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("abort published %q: %v", name, err)
		}
	}
	if _, err := plan.Publish(1); !errors.Is(err, meta.ErrPreparedModificationConsumed) {
		t.Fatalf("Publish after Abort error=%v", err)
	}
	file, err := fs.CreateFile(t.Context(), 1, "after-batch-abort", 512)
	if err != nil {
		t.Fatalf("abort left create gate held: %v", err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateFileBatchSequenceMismatchConservesQuota(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "mismatch-batch-a", Size: 1024},
		{Name: "mismatch-batch-b", Size: 2048},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(21); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 21, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if _, err := plan.Publish(22); !errors.Is(err, meta.ErrPreparedModificationSequence) {
		t.Fatalf("mismatch error=%v", err)
	}
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("mismatch did not conserve quota=%d", got)
	}
	for _, name := range []string{"mismatch-batch-a", "mismatch-batch-b"} {
		if _, err := fs.Lookup(t.Context(), 1, name); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("mismatch published %q: %v", name, err)
		}
	}
	if _, err := fs.CreateFile(context.Background(), 1, "after-batch-mismatch", 1); !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after mismatch error=%v", err)
	}
}

func TestPreparedCreateFileBatchFailClosedReleasesGatesConservatively(t *testing.T) {
	fs, _ := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "closed-batch-a", Size: 1024},
		{Name: "closed-batch-b", Size: 2048},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan.FailClosed()
	plan.FailClosed()
	if got := fs.quota.UsageBytes(); got != 3072 {
		t.Fatalf("FailClosed did not conserve quota=%d", got)
	}
	done := make(chan error, 1)
	go func() {
		_, err := fs.CreateFile(context.Background(), 1, "after-batch-fail-closed", 1)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
			t.Fatalf("create after FailClosed error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("FailClosed did not release create gates")
	}
}
