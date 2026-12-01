package placement

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPublishBatchWithProofPassesExactTailAfterWholeRange(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "proof-success", []byte("proof-success"))
	proof := new(clustermeta.PostCommitProof)
	var legacyPublishes, proofPublishes, aborts atomic.Int64
	s.SetBatchCommitter(func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		t.Error("proof lane called the legacy batch committer")
		return errors.New("legacy batch committer selected")
	})
	s.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) (*clustermeta.PostCommitProof, error) {
		commands, err := prepare(ctx, 1)
		if err != nil {
			return nil, err
		}
		if len(commands) != 2 || commands[0].Domain != "placement" || commands[1].Domain != "namespace" {
			t.Fatalf("proof range commands=%+v", commands)
		}
		return proof, nil
	})
	records, gotProof, err := s.PublishBatchWithProof(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		return BatchDependency{
			Commands: []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			Publish:  func() error { legacyPublishes.Add(1); return nil },
			PublishWithProof: func(candidate *clustermeta.PostCommitProof) error {
				if candidate != proof {
					return errors.New("unexpected proof identity")
				}
				proofPublishes.Add(1)
				return nil
			},
			Abort: func() { aborts.Add(1) },
		}, nil
	})
	if err != nil || len(records) != 1 || gotProof != proof || legacyPublishes.Load() != 0 || proofPublishes.Load() != 1 || aborts.Load() != 0 {
		t.Fatalf("records=%d proof=%p err=%v legacy/proof/abort=%d/%d/%d",
			len(records), gotProof, err, legacyPublishes.Load(), proofPublishes.Load(), aborts.Load())
	}
	assertPublicationLocksFree(t, s)
}

func TestPublishBatchWithProofNilProofRunsFullDependencyPath(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "proof-nil", []byte("proof-nil"))
	s.SetBatchCommitter(func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		t.Error("proof lane called the legacy batch committer")
		return errors.New("legacy batch committer selected")
	})
	s.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) (*clustermeta.PostCommitProof, error) {
		_, err := prepare(ctx, 1)
		return nil, err
	})
	var publishes, proofPublishes atomic.Int64
	records, proof, err := s.PublishBatchWithProof(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		return BatchDependency{
			Commands: []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			Publish:  func() error { publishes.Add(1); return nil },
			PublishWithProof: func(candidate *clustermeta.PostCommitProof) error {
				if candidate != nil {
					return errors.New("nil proof lane fabricated a proof")
				}
				proofPublishes.Add(1)
				return nil
			},
		}, nil
	})
	if err != nil || len(records) != 1 || proof != nil || publishes.Load() != 0 || proofPublishes.Load() != 1 {
		t.Fatalf("records=%d proof=%t err=%v legacy/proof=%d/%d", len(records), proof != nil, err, publishes.Load(), proofPublishes.Load())
	}
	assertPublicationLocksFree(t, s)
}

func TestPublishBatchWithProofFailsClosedAndAbortsDependency(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "proof-error", []byte("proof-error"))
	proposalErr := errors.Join(clustermeta.ErrIndeterminate, errors.New("proof proposal unknown"))
	s.SetBatchCommitter(func(context.Context, func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		return errors.New("legacy batch committer selected")
	})
	s.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) (*clustermeta.PostCommitProof, error) {
		if _, err := prepare(ctx, 1); err != nil {
			return nil, err
		}
		return nil, proposalErr
	})
	var publishes, aborts atomic.Int64
	records, proof, err := s.PublishBatchWithProof(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		return BatchDependency{
			Commands:         []clustermeta.DomainPayload{{Domain: "namespace", Payload: []byte("mapping")}},
			PublishWithProof: func(*clustermeta.PostCommitProof) error { publishes.Add(1); return nil },
			Abort:            func() { aborts.Add(1) },
		}, nil
	})
	if records != nil || proof != nil || !errors.Is(err, proposalErr) || publishes.Load() != 0 || aborts.Load() != 1 {
		t.Fatalf("records=%v proof=%t err=%v publish=%d abort=%d", records, proof != nil, err, publishes.Load(), aborts.Load())
	}
	assertPublicationLocksFree(t, s)
}

func TestPublishBatchWithProofRemainsExplicitCapability(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "proof-unsupported", []byte("proof-unsupported"))
	records, proof, err := s.PublishBatchWithProof(t.Context(), []Publication{p}, func(context.Context, []Record, uint64) (BatchDependency, error) {
		t.Error("unsupported proof lane called extender")
		return BatchDependency{}, nil
	})
	if records != nil || proof != nil || !errors.Is(err, ErrPublishBatchUnsupported) {
		t.Fatalf("records=%v proof=%t err=%v", records, proof != nil, err)
	}
}
