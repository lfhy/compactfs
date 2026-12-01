package placement

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPublishBatchWithPublishesDependencyOnlyAfterWholeRange(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "dependency", []byte("dependency"))
	var proposed []clustermeta.DomainPayload
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		var err error
		proposed, err = prepare(ctx, 1)
		return err
	})
	var publishes, aborts atomic.Int64
	records, err := s.PublishBatchWith(t.Context(), []Publication{p}, func(_ context.Context, got []Record, first uint64) (BatchDependency, error) {
		if len(got) != 1 || got[0].Descriptor != p.Prepared.Record.Descriptor {
			t.Fatalf("extender records=%+v", got)
		}
		if first != 2 {
			t.Fatalf("dependency sequence=%d", first)
		}
		return BatchDependency{
			Commands: []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			Publish:  func() error { publishes.Add(1); return nil },
			Abort:    func() { aborts.Add(1) },
		}, nil
	})
	if err != nil || len(records) != 1 || len(proposed) != 2 || proposed[0].Domain != "placement" || proposed[1].Domain != "namespace" || string(proposed[1].Payload) != "mapping" || publishes.Load() != 1 || aborts.Load() != 0 {
		t.Fatalf("records=%d proposed=%d publish=%d abort=%d err=%v", len(records), len(proposed), publishes.Load(), aborts.Load(), err)
	}
	assertPublicationLocksFree(t, s)
}

func TestPublishBatchWithAbortsDependencyOnProposalError(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "dependency-error", []byte("dependency-error"))
	var proposed atomic.Int64
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		if _, err := prepare(ctx, 1); err != nil {
			return err
		}
		proposed.Add(1)
		return errors.Join(clustermeta.ErrIndeterminate, errors.New("proposal unknown"))
	})
	var publishes, aborts atomic.Int64
	records, err := s.PublishBatchWith(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		return BatchDependency{
			Commands: []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			Publish:  func() error { publishes.Add(1); return nil },
			Abort:    func() { aborts.Add(1) },
		}, nil
	})
	if records != nil || !errors.Is(err, clustermeta.ErrIndeterminate) || proposed.Load() != 1 || publishes.Load() != 0 || aborts.Load() != 1 {
		t.Fatalf("records=%v err=%v proposed=%d publish=%d abort=%d", records, err, proposed.Load(), publishes.Load(), aborts.Load())
	}
	assertPublicationLocksFree(t, s)
}

func TestPublishBatchWithRejectsDependencyWithoutDomainOrPayload(t *testing.T) {
	for _, payload := range []clustermeta.DomainPayload{
		{Payload: []byte("missing-domain")},
		{Domain: "namespace"},
	} {
		top := newTopology(t, 3)
		s := openVolumeStore(t, top, 4, 1)
		p := preparePublication(t, s, top, "marker", []byte("marker"))
		var prepares atomic.Int64
		s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
			prepares.Add(1)
			_, err := prepare(ctx, 1)
			return err
		})
		var aborts atomic.Int64
		if _, err := s.PublishBatchWith(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
			return BatchDependency{Commands: []clustermeta.DomainPayload{payload}, Abort: func() { aborts.Add(1) }}, nil
		}); err == nil || prepares.Load() != 1 || aborts.Load() != 1 {
			t.Fatalf("payload=%+v err=%v prepares=%d aborts=%d", payload, err, prepares.Load(), aborts.Load())
		}
		assertPublicationLocksFree(t, s)
	}
}

func TestPublishBatchWithDependencyPublishErrorIsIndeterminate(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "dependency-publish", []byte("dependency-publish"))
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		_, err := prepare(ctx, 1)
		return err
	})
	var aborts atomic.Int64
	publishErr := errors.New("local publication failed")
	_, err := s.PublishBatchWith(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		return BatchDependency{
			Commands: []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			Publish:  func() error { return publishErr },
			Abort:    func() { aborts.Add(1) },
		}, nil
	})
	if !errors.Is(err, publishErr) || !errors.Is(err, clustermeta.ErrIndeterminate) || aborts.Load() != 1 {
		t.Fatalf("err=%v aborts=%d", err, aborts.Load())
	}
	assertPublicationLocksFree(t, s)
}
