package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

type localSnapshotTestDomain struct {
	mu          sync.Mutex
	marker      uint64
	value       string
	applies     []uint64
	restores    []SnapshotDomain
	block       chan struct{}
	entered     chan struct{}
	failRestore bool
}

type localSnapshotTestValue struct {
	Marker uint64 `json:"marker"`
	Value  string `json:"value"`
}

func (d *localSnapshotTestDomain) apply(_ context.Context, seq uint64, payload []byte) error {
	var value localSnapshotTestValue
	if err := json.Unmarshal(payload, &value); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if value.Marker != seq {
		return errors.New("local snapshot test marker mismatch")
	}
	d.marker, d.value = seq, value.Value
	d.applies = append(d.applies, seq)
	return nil
}

func (d *localSnapshotTestDomain) watermark(context.Context) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.marker, nil
}

func (d *localSnapshotTestDomain) participant() SnapshotParticipant {
	return SnapshotParticipant{
		Capture: func(ctx context.Context, cut SnapshotDomain) ([]byte, error) {
			d.mu.Lock()
			block, entered := d.block, d.entered
			d.mu.Unlock()
			if entered != nil {
				select {
				case entered <- struct{}{}:
				default:
				}
			}
			if block != nil {
				select {
				case <-block:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if cut.Applied != d.marker {
				return nil, errors.New("local snapshot test applied marker mismatch")
			}
			return json.Marshal(localSnapshotTestValue{Marker: d.marker, Value: d.value})
		},
		Restore: func(_ context.Context, image SnapshotDomain) error {
			var value localSnapshotTestValue
			if err := json.Unmarshal(image.Payload, &value); err != nil {
				return err
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.failRestore {
				return errors.New("injected restore failure")
			}
			if d.marker != 0 {
				return errors.New("local snapshot test restore requires fresh state")
			}
			if value.Marker != image.Applied {
				return errors.New("local snapshot test image marker mismatch")
			}
			d.marker, d.value = value.Marker, value.Value
			d.restores = append(d.restores, image)
			return nil
		},
	}
}

type localSnapshotTestNode struct {
	authority *Authority
	alpha     *localSnapshotTestDomain
	beta      *localSnapshotTestDomain
}

func localSnapshotAuthorityConfig(directory string) Config {
	return Config{
		Directory: filepath.Join(directory, "authority"), ClusterID: "authority-snapshot",
		NodeID: "meta", PeerNodeID: "raft:authority-snapshot", Incarnation: "generation",
		Epoch: 7, Role: Follower, Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
}

func localSnapshotRaftConfig(directory string) raft.Config {
	return raft.Config{
		Directory: filepath.Join(directory, "authority", "raft"), ClusterID: "authority-snapshot",
		NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		RPCTimeout: 100 * time.Millisecond,
	}
}

func openLocalSnapshotNode(t *testing.T, ctx context.Context, directory string, initialize bool, restore bool) *localSnapshotTestNode {
	t.Helper()
	a, err := Open(localSnapshotAuthorityConfig(directory))
	if err != nil {
		t.Fatal(err)
	}
	alpha, beta := &localSnapshotTestDomain{}, &localSnapshotTestDomain{}
	if err = a.Register("alpha", alpha.apply); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("alpha", alpha.watermark); err != nil {
		t.Fatal(err)
	}
	if err = a.Register("beta", beta.apply); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("beta", beta.watermark); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterSnapshotParticipant("alpha", alpha.participant()); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterSnapshotParticipant("beta", beta.participant()); err != nil {
		t.Fatal(err)
	}
	cfg := localSnapshotRaftConfig(directory)
	if restore {
		cfg.RestoreSnapshot = a.RestoreLocalSnapshot
	}
	if initialize {
		if err = raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
	}
	if err = a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitLocalSnapshotActive(t, ctx, a)
	return &localSnapshotTestNode{authority: a, alpha: alpha, beta: beta}
}

func waitLocalSnapshotActive(t *testing.T, ctx context.Context, a *Authority) {
	t.Helper()
	for {
		if a.Status().Active {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("authority never activated: authority=%+v raft=%+v", a.Status(), a.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func waitLocalSnapshotApplied(t *testing.T, ctx context.Context, a *Authority, applied uint64) {
	t.Helper()
	for {
		if status := a.Status(); status.Active && status.Applied == applied {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("authority never applied %d: authority=%+v raft=%+v", applied, a.Status(), a.RaftStatus())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func commitLocalSnapshotValue(t *testing.T, ctx context.Context, a *Authority, domain, value string) {
	t.Helper()
	status := a.Status()
	payload, err := json.Marshal(localSnapshotTestValue{Marker: status.Last + 1, Value: value})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.Commit(ctx, domain, payload); err != nil {
		t.Fatal(err)
	}
}

func TestAuthorityLocalSnapshotCaptureAndRestoreTail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	first := openLocalSnapshotNode(t, ctx, dir, true, false)
	commitLocalSnapshotValue(t, ctx, first.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, first.authority, "beta", "beta-1")
	commitLocalSnapshotValue(t, ctx, first.authority, "alpha", "alpha-2")
	waitLocalSnapshotApplied(t, ctx, first.authority, 3)
	imagePayload, err := first.authority.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := DecodeAuthoritySnapshotImage(imagePayload)
	if err != nil {
		t.Fatal(err)
	}
	if image.Applied != 3 || image.Last != 3 || image.Committed != 3 || image.HeadHash == "" {
		t.Fatalf("unexpected captured neutral image: %+v", image)
	}

	block, entered := make(chan struct{}), make(chan struct{}, 1)
	first.alpha.mu.Lock()
	first.alpha.block, first.alpha.entered = block, entered
	first.alpha.mu.Unlock()
	snapshotResult := make(chan struct {
		snapshot raft.Snapshot
		err      error
	}, 1)
	go func() {
		snapshot, err := first.authority.CreateLocalSnapshot(ctx)
		snapshotResult <- struct {
			snapshot raft.Snapshot
			err      error
		}{snapshot, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	blockedCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	payload, _ := json.Marshal(localSnapshotTestValue{Marker: 4, Value: "blocked"})
	_, blockedErr := first.authority.Commit(blockedCtx, "beta", payload)
	stop()
	if !errors.Is(blockedErr, context.DeadlineExceeded) {
		t.Fatalf("snapshot capture did not block a concurrent commit: %v", blockedErr)
	}
	close(block)
	result := <-snapshotResult
	if result.err != nil {
		t.Fatal(result.err)
	}
	header, domains, journal, err := decodeLocalSnapshot(result.snapshot.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if header.Authority.Applied != 3 || header.Authority.DomainApplied["alpha"] != 3 ||
		header.Authority.DomainApplied["beta"] != 2 || len(domains) != 2 ||
		domains[0].Domain != "alpha" || domains[0].Applied != 3 ||
		domains[1].Domain != "beta" || domains[1].Applied != 2 ||
		len(journal) != 3 || journal[0].Sequence != 1 || journal[2].Sequence != 3 ||
		journal[2].Hash != header.Authority.HeadHash || header.JournalEntries != int64(len(journal)) ||
		header.JournalBytes <= 0 || header.JournalChecksum == "" {
		t.Fatalf("unexpected local snapshot prefix: header=%+v domains=%+v journal=%+v", header, domains, journal)
	}
	if header.Authority.Active || header.Authority.Ready || header.Authority.Role != Follower ||
		header.Authority.Term != 0 || header.Authority.LeaderID != "" || header.Authority.Activation != 0 {
		t.Fatalf("dynamic authority state leaked into snapshot: %+v", header.Authority)
	}
	commitLocalSnapshotValue(t, ctx, first.authority, "beta", "beta-tail")
	waitLocalSnapshotApplied(t, ctx, first.authority, 4)
	if err := first.authority.Close(); err != nil {
		t.Fatal(err)
	}

	observer, err := Open(localSnapshotAuthorityConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	pending, err := observer.PendingWeightedSnapshot(ctx, localSnapshotRaftConfig(dir))
	if err != nil {
		_ = observer.Close()
		t.Fatal(err)
	}
	info, err := observer.InspectLocalSnapshot(ctx, *pending)
	err = errors.Join(err, observer.Close())
	if err != nil {
		t.Fatal(err)
	}
	if info.Authority.Applied != 3 || len(info.Domains) != 2 || info.Domains[0].Domain != "alpha" ||
		info.Domains[0].Applied != 3 || info.Domains[1].Domain != "beta" || info.Domains[1].Applied != 2 ||
		len(info.Journal) != 3 || info.Journal[2].Hash != header.Authority.HeadHash {
		t.Fatalf("pending local snapshot=%+v", info)
	}

	second := openLocalSnapshotNode(t, ctx, dir, false, true)
	defer second.authority.Close()
	waitLocalSnapshotApplied(t, ctx, second.authority, 4)
	if len(second.alpha.restores) != 1 || len(second.beta.restores) != 1 {
		t.Fatalf("participants not restored once: alpha=%d beta=%d", len(second.alpha.restores), len(second.beta.restores))
	}
	if second.alpha.marker != 3 || second.alpha.value != "alpha-2" {
		t.Fatalf("alpha snapshot state: marker=%d value=%q", second.alpha.marker, second.alpha.value)
	}
	if second.beta.marker != 4 || second.beta.value != "beta-tail" {
		t.Fatalf("beta restored/tail state: marker=%d value=%q", second.beta.marker, second.beta.value)
	}
	if len(second.alpha.applies) != 0 || len(second.beta.applies) != 1 || second.beta.applies[0] != 4 {
		t.Fatalf("tail was not applied exactly once: alpha=%v beta=%v", second.alpha.applies, second.beta.applies)
	}

	corrupt := append([]byte(nil), result.snapshot.Payload...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, _, _, err := decodeLocalSnapshot(corrupt); err == nil {
		t.Fatal("corrupt domain payload was accepted")
	}
	if _, _, _, err := decodeLocalSnapshot(result.snapshot.Payload[:len(result.snapshot.Payload)-1]); err == nil {
		t.Fatal("truncated authority snapshot was accepted")
	}
}

func TestAuthorityLocalSnapshotRequiresEveryParticipant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	a, err := Open(localSnapshotAuthorityConfig(directory))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var marker uint64
	if err = a.Register("alpha", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("alpha", func(context.Context) (uint64, error) { return marker, nil }); err != nil {
		t.Fatal(err)
	}
	cfg := raft.Config{
		Directory: filepath.Join(directory, "authority", "raft"), ClusterID: "authority-snapshot",
		NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 1}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
	}
	if err = raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitLocalSnapshotApplied(t, ctx, a, 0)
	payload, _ := json.Marshal(localSnapshotTestValue{Marker: 1, Value: "one"})
	if _, err = a.Commit(ctx, "alpha", payload); err != nil {
		t.Fatal(err)
	}
	waitLocalSnapshotApplied(t, ctx, a, 1)
	if _, err = a.CreateLocalSnapshot(ctx); err == nil {
		t.Fatal("partial snapshot participant set was accepted")
	}
}
