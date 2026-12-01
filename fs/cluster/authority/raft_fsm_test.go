package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

// raftFSMDomain is a deterministic native domain that ignores replays:
// applying a sequence at or below its marker is a no-op, which is the contract
// every registered Authority domain must honor.
type raftFSMDomain struct {
	mu           sync.Mutex
	marker       uint64
	value        string
	applies      int
	restores     int
	failRestore  bool
	captureCalls int
}

type raftFSMValue struct {
	Marker uint64 `json:"marker"`
	Value  string `json:"value"`
}

func (d *raftFSMDomain) apply(_ context.Context, seq uint64, payload []byte) error {
	var value raftFSMValue
	if err := json.Unmarshal(payload, &value); err != nil {
		return err
	}
	if value.Marker != seq {
		return errors.New("raft fsm test marker mismatch")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if seq <= d.marker {
		return nil
	}
	d.marker, d.value = seq, value.Value
	d.applies++
	return nil
}

func (d *raftFSMDomain) watermark(context.Context) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.marker, nil
}

func (d *raftFSMDomain) state() (uint64, string, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.marker, d.value, d.applies
}

func (d *raftFSMDomain) participant() SnapshotParticipant {
	return SnapshotParticipant{
		Capture: func(_ context.Context, cut SnapshotDomain) ([]byte, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.captureCalls++
			if cut.Applied != d.marker {
				return nil, errors.New("raft fsm test capture marker mismatch")
			}
			return json.Marshal(raftFSMValue{Marker: d.marker, Value: d.value})
		},
		Restore: func(_ context.Context, image SnapshotDomain) error {
			var value raftFSMValue
			if err := json.Unmarshal(image.Payload, &value); err != nil {
				return err
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.failRestore {
				return errors.New("injected raft fsm restore failure")
			}
			if value.Marker != image.Applied {
				return errors.New("raft fsm test restore marker mismatch")
			}
			d.marker, d.value = value.Marker, value.Value
			d.restores++
			return nil
		},
	}
}

func openRaftFSMNode(t *testing.T, directory string) (*Authority, *raftFSMDomain, *raftFSMDomain, hashicorpraft.Hooks) {
	t.Helper()
	a, err := Open(localSnapshotAuthorityConfig(directory))
	if err != nil {
		t.Fatal(err)
	}
	alpha, beta := &raftFSMDomain{}, &raftFSMDomain{}
	for name, domain := range map[string]*raftFSMDomain{"alpha": alpha, "beta": beta} {
		if err = a.Register(name, domain.apply); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterWatermark(name, domain.watermark); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterSnapshotParticipant(name, domain.participant()); err != nil {
			t.Fatal(err)
		}
	}
	hooks, err := a.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a, alpha, beta, hooks
}

func raftFSMCommandLog(t *testing.T, a *Authority, index, term uint64, domain, value string) *raft.Log {
	t.Helper()
	return raftFSMCommandChain(t, a, index, term, []raftFSMStep{{domain: domain, value: value}})[0]
}

type raftFSMStep struct {
	domain, value string
}

// raftFSMCommandChain builds a contiguous entry chain from the current applied
// cut without mutating the Authority. Tests that need several logs must use it
// so every entry carries the correct Sequence/Previous pair.
func raftFSMCommandChain(t *testing.T, a *Authority, index, term uint64, steps []raftFSMStep) []*raft.Log {
	t.Helper()
	status := a.Status()
	sequence, previous := status.Last, status.HeadHash
	logs := make([]*raft.Log, 0, len(steps))
	for offset, step := range steps {
		sequence++
		payload, err := json.Marshal(raftFSMValue{Marker: sequence, Value: step.value})
		if err != nil {
			t.Fatal(err)
		}
		entry := Entry{
			Sequence: sequence, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation,
			Domain: step.domain, Payload: payload, Previous: previous,
		}
		entry.Hash = entryHash(entry)
		previous = entry.Hash
		data, err := EncodeCommand(entry)
		if err != nil {
			t.Fatal(err)
		}
		logs = append(logs, &raft.Log{Index: index + uint64(offset), Term: term, Type: raft.LogCommand, Data: data})
	}
	return logs
}

func raftFSMApply(t *testing.T, hooks hashicorpraft.Hooks, log *raft.Log) (RaftApplyResult, error) {
	t.Helper()
	value := hooks.Apply(context.Background(), log)
	switch typed := value.(type) {
	case RaftApplyResult:
		return typed, nil
	case error:
		return RaftApplyResult{}, typed
	default:
		t.Fatalf("unexpected apply result %T %+v", value, value)
		return RaftApplyResult{}, errors.New("unreachable")
	}
}

func mustRaftFSMWatermark(t *testing.T, a *Authority) raftFSMWatermark {
	t.Helper()
	watermark, err := a.readRaftWatermark()
	if err != nil {
		t.Fatal(err)
	}
	return watermark
}

func TestRaftFSMAppliesDeterministically(t *testing.T) {
	root := t.TempDir()
	left, leftAlpha, leftBeta, leftHooks := openRaftFSMNode(t, filepath.Join(root, "left"))
	right, rightAlpha, rightBeta, rightHooks := openRaftFSMNode(t, filepath.Join(root, "right"))
	sequence := []struct {
		domain, value string
	}{
		{"alpha", "one"},
		{"beta", "two"},
		{"alpha", "three"},
	}
	for _, step := range sequence {
		leftLog := raftFSMCommandLog(t, left, left.Status().Last+1+100, 3, step.domain, step.value)
		rightLog := raftFSMCommandLog(t, right, right.Status().Last+1+100, 3, step.domain, step.value)
		leftResult, err := raftFSMApply(t, leftHooks, leftLog)
		if err != nil {
			t.Fatalf("left apply: %v", err)
		}
		rightResult, err := raftFSMApply(t, rightHooks, rightLog)
		if err != nil {
			t.Fatalf("right apply: %v", err)
		}
		if leftResult != rightResult {
			t.Fatalf("deterministic result mismatch: %+v vs %+v", leftResult, rightResult)
		}
	}
	leftImage, err := leftHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rightImage, err := rightHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(leftImage, rightImage) {
		t.Fatal("identical apply sequences produced different snapshot images")
	}
	for _, pair := range []struct {
		name string
		got  *raftFSMDomain
		want *raftFSMDomain
	}{{"alpha", leftAlpha, rightAlpha}, {"beta", leftBeta, rightBeta}} {
		gotMarker, gotValue, _ := pair.got.state()
		wantMarker, wantValue, _ := pair.want.state()
		if gotMarker != wantMarker || gotValue != wantValue {
			t.Fatalf("%s diverged: %d/%q vs %d/%q", pair.name, gotMarker, gotValue, wantMarker, wantValue)
		}
	}
	status := left.Status()
	if status.Last != 3 || status.Applied != 3 || status.Committed != 3 {
		t.Fatalf("unexpected applied prefix: %+v", status)
	}
	if watermark := mustRaftFSMWatermark(t, left); watermark.Sequence != 3 || watermark.Kind != "command" {
		t.Fatalf("unexpected watermark: %+v", watermark)
	}
}

func TestRaftFSMDuplicateAndIndexReuse(t *testing.T) {
	a, alpha, _, hooks := openRaftFSMNode(t, t.TempDir())
	log := raftFSMCommandLog(t, a, 9, 4, "alpha", "one")
	first, err := raftFSMApply(t, hooks, log)
	if err != nil {
		t.Fatal(err)
	}
	if first.Duplicate || first.Sequence != 1 {
		t.Fatalf("unexpected first result: %+v", first)
	}
	replayed, err := raftFSMApply(t, hooks, log)
	if err != nil {
		t.Fatal(err)
	}
	if !replayed.Duplicate || replayed.Index != 9 || replayed.Term != 4 || replayed.Sequence != 1 || replayed.HeadHash != first.HeadHash {
		t.Fatalf("unexpected duplicate result: %+v", replayed)
	}
	if marker, value, applies := alpha.state(); marker != 1 || value != "one" || applies != 1 {
		t.Fatalf("duplicate changed domain state: marker=%d value=%q applies=%d", marker, value, applies)
	}
	// Re-encode the same sequence with a different payload by mutating the
	// decoded entry: index reuse must fail even when the sequence is identical.
	entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
	if err != nil {
		t.Fatal(err)
	}
	entry.Payload = []byte(`{"marker":1,"value":"different"}`)
	entry.Hash = entryHash(entry)
	data, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	reused := &raft.Log{Index: 9, Term: 4, Type: raft.LogCommand, Data: data}
	if _, err = raftFSMApply(t, hooks, reused); !errors.Is(err, ErrRaftFSMReplay) {
		t.Fatalf("index reuse with a different payload = %v, want %v", err, ErrRaftFSMReplay)
	}
	if marker, value, applies := alpha.state(); marker != 1 || value != "one" || applies != 1 {
		t.Fatalf("rejected reuse changed domain state: marker=%d value=%q applies=%d", marker, value, applies)
	}
}

func TestRaftFSMRejectsStaleHashBeforeValidatedStore(t *testing.T) {
	a, _, _, hooks := openRaftFSMNode(t, t.TempDir())
	log := raftFSMCommandLog(t, a, 1, 1, "alpha", "one")
	entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
	if err != nil {
		t.Fatal(err)
	}
	entry.Payload = []byte(`{"marker":1,"value":"tampered"}`)
	log.Data, err = EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raftFSMApply(t, hooks, log); !errors.Is(err, ErrDiverged) {
		t.Fatalf("stale hash apply error = %v, want %v", err, ErrDiverged)
	}
	status := a.Status()
	if status.Last != 0 || status.Committed != 0 || status.Applied != 0 {
		t.Fatalf("stale hash changed authority state: %+v", status)
	}
}

func TestRaftFSMConfigurationLogAdvancesOnlyTheWatermark(t *testing.T) {
	a, alpha, _, hooks := openRaftFSMNode(t, t.TempDir())
	if _, err := raftFSMApply(t, hooks, raftFSMCommandLog(t, a, 10, 2, "alpha", "one")); err != nil {
		t.Fatal(err)
	}
	// Raft appends noop/configuration entries at their own indexes, so the next
	// command is not required to use index+1.
	config := &raft.Log{Index: 12, Term: 2, Type: raft.LogConfiguration, Data: []byte("static-group")}
	result, err := raftFSMApply(t, hooks, config)
	if err != nil {
		t.Fatal(err)
	}
	if result.Sequence != 1 {
		t.Fatalf("configuration log changed the application sequence: %+v", result)
	}
	if marker, _, applies := alpha.state(); marker != 1 || applies != 1 {
		t.Fatalf("configuration log applied a domain entry: marker=%d applies=%d", marker, applies)
	}
	if watermark := mustRaftFSMWatermark(t, a); watermark.Index != 12 || watermark.Kind != "configuration" {
		t.Fatalf("unexpected configuration watermark: %+v", watermark)
	}
	if _, err = raftFSMApply(t, hooks, raftFSMCommandLog(t, a, 13, 2, "alpha", "two")); err != nil {
		t.Fatal(err)
	}
	if marker, value, applies := alpha.state(); marker != 2 || value != "two" || applies != 2 {
		t.Fatalf("command after a configuration index failed: marker=%d value=%q applies=%d", marker, value, applies)
	}
	if watermark := mustRaftFSMWatermark(t, a); watermark.Index != 13 || watermark.Sequence != 2 {
		t.Fatalf("unexpected tail watermark: %+v", watermark)
	}
}

func TestRaftFSMRejectsUnsupportedLogTypes(t *testing.T) {
	_, _, _, hooks := openRaftFSMNode(t, t.TempDir())
	noop := &raft.Log{Index: 1, Term: 1, Type: raft.LogNoop}
	value := hooks.Apply(context.Background(), noop)
	err, ok := value.(error)
	if !ok || !errors.Is(err, ErrRaftFSMLogType) {
		t.Fatalf("noop log = %T %v, want %v", value, value, ErrRaftFSMLogType)
	}
}

func TestRaftFSMRestartReplayIsIdempotent(t *testing.T) {
	directory := t.TempDir()
	a, _, _, hooks := openRaftFSMNode(t, directory)
	logs := raftFSMCommandChain(t, a, 1, 1, []raftFSMStep{{"alpha", "one"}, {"alpha", "two"}})
	second := logs[1]
	for _, log := range logs {
		if _, err := raftFSMApply(t, hooks, log); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, reopenedAlpha, _, reopenedHooks := openRaftFSMNode(t, directory)
	if status := reopened.Status(); status.Last != 2 || status.Applied != 2 {
		t.Fatalf("restart lost the applied prefix: %+v", status)
	}
	if marker, value, applies := reopenedAlpha.state(); marker != 0 || value != "" || applies != 0 {
		t.Fatalf("a fresh native domain must start empty: marker=%d value=%q applies=%d", marker, value, applies)
	}
	result, err := raftFSMApply(t, reopenedHooks, second)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Duplicate || result.Sequence != 2 {
		t.Fatalf("restart replay was not idempotent: %+v", result)
	}
	if marker, _, applies := reopenedAlpha.state(); marker != 0 || applies != 0 {
		t.Fatalf("replayed duplicate reached the domain after restart: marker=%d applies=%d", marker, applies)
	}
	third := raftFSMCommandLog(t, reopened, 3, 1, "alpha", "three")
	if _, err = raftFSMApply(t, reopenedHooks, third); err != nil {
		t.Fatal(err)
	}
	if marker, value, _ := reopenedAlpha.state(); marker != 3 || value != "three" {
		t.Fatalf("unexpected post-restart apply: marker=%d value=%q", marker, value)
	}
}

func TestRaftFSMRestoreRoundTrip(t *testing.T) {
	root := t.TempDir()
	source, sourceAlpha, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source"))
	for index, value := range []string{"one", "two", "three"} {
		log := raftFSMCommandLog(t, source, uint64(index+1+20), 5, "alpha", value)
		if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
			t.Fatal(err)
		}
	}
	payload, err := sourceHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	meta := hashicorpraft.SnapshotMeta{AppliedIndex: 23, AppliedTerm: 5}
	destination, destinationAlpha, _, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination"))
	if err = destinationHooks.Restore(context.Background(), meta, payload); err != nil {
		t.Fatal(err)
	}
	status := destination.Status()
	if status.Last != 3 || status.Applied != 3 || status.Committed != 3 || status.Ready || status.Active {
		t.Fatalf("unexpected restored status: %+v", status)
	}
	if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "three" {
		t.Fatalf("native domain was not restored: marker=%d value=%q", marker, value)
	}
	if sourceMarker, sourceValue, _ := sourceAlpha.state(); sourceMarker != 3 || sourceValue != "three" {
		t.Fatalf("source changed during restore: marker=%d value=%q", sourceMarker, sourceValue)
	}
	restoredPayload, err := destinationHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, restoredPayload) {
		t.Fatal("restored cut is not byte-identical to the source image")
	}
	if watermark := mustRaftFSMWatermark(t, destination); watermark.Index != 23 || watermark.Kind != "snapshot" {
		t.Fatalf("unexpected restored watermark: %+v", watermark)
	}
	// A restored follower must accept the leader's tail with the next sequence.
	tail := raftFSMCommandLog(t, destination, 24, 5, "alpha", "four")
	if _, err = raftFSMApply(t, destinationHooks, tail); err != nil {
		t.Fatal(err)
	}
	if marker, value, _ := destinationAlpha.state(); marker != 4 || value != "four" {
		t.Fatalf("tail after restore failed: marker=%d value=%q", marker, value)
	}
}

func TestRaftFSMRestoreRejectsOlderIndex(t *testing.T) {
	root := t.TempDir()
	source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source"))
	for index, step := range []raftFSMStep{{"alpha", "one"}, {"beta", "two"}} {
		if _, err := raftFSMApply(t, sourceHooks, raftFSMCommandLog(t, source, uint64(index+1), 1, step.domain, step.value)); err != nil {
			t.Fatal(err)
		}
	}
	payload, err := sourceHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	destination, destinationAlpha, destinationBeta, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination"))
	for index, step := range []raftFSMStep{{"alpha", "own-one"}, {"beta", "own-two"}, {"alpha", "own-three"}} {
		log := raftFSMCommandLog(t, destination, uint64(index+1+40), 2, step.domain, step.value)
		if _, err = raftFSMApply(t, destinationHooks, log); err != nil {
			t.Fatal(err)
		}
	}
	before := destination.Status()
	err = destinationHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 1, AppliedTerm: 1}, payload)
	if !errors.Is(err, ErrRaftFSMRestoreOrder) {
		t.Fatalf("restore of an older index = %v, want %v", err, ErrRaftFSMRestoreOrder)
	}
	after := destination.Status()
	if after.Last != before.Last || after.Applied != before.Applied || after.Committed != before.Committed || after.HeadHash != before.HeadHash {
		t.Fatalf("rejected restore changed the cut: before=%+v after=%+v", before, after)
	}
	if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "own-three" {
		t.Fatalf("rejected restore changed native state: marker=%d value=%q", marker, value)
	}
	if marker, value, _ := destinationBeta.state(); marker != 2 || value != "own-two" {
		t.Fatalf("rejected restore changed beta: marker=%d value=%q", marker, value)
	}
	// A higher Raft index does not authorize rolling the application journal
	// backward. Such a snapshot is internally inconsistent with this node's
	// already-applied cut and must fail before any participant restore.
	err = destinationHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 100, AppliedTerm: 2}, payload)
	if !errors.Is(err, ErrRaftFSMRestoreOrder) {
		t.Fatalf("forward-index/backward-cut restore = %v, want %v", err, ErrRaftFSMRestoreOrder)
	}
	if after := destination.Status(); after.Last != before.Last || after.HeadHash != before.HeadHash {
		t.Fatalf("forward-index/backward-cut restore changed the cut: before=%+v after=%+v", before, after)
	}
	if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "own-three" {
		t.Fatalf("forward-index/backward-cut restore changed native state: marker=%d value=%q", marker, value)
	}
	if marker, value, _ := destinationBeta.state(); marker != 2 || value != "own-two" {
		t.Fatalf("forward-index/backward-cut restore changed beta: marker=%d value=%q", marker, value)
	}
	// A newer Raft index does not make a same-length but divergent application
	// cut valid. The entire application cut, not just image.Last, must match.
	sourceFork, _, _, sourceForkHooks := openRaftFSMNode(t, filepath.Join(root, "source-fork"))
	for index, step := range []raftFSMStep{{"alpha", "source-one"}, {"beta", "two"}} {
		if _, err = raftFSMApply(t, sourceForkHooks, raftFSMCommandLog(t, sourceFork, uint64(index+1), 1, step.domain, step.value)); err != nil {
			t.Fatal(err)
		}
	}
	forkPayload, err := sourceForkHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	destinationFork, forkAlpha, _, destinationForkHooks := openRaftFSMNode(t, filepath.Join(root, "destination-fork"))
	for index, step := range []raftFSMStep{{"alpha", "local-one"}, {"beta", "two"}} {
		if _, err = raftFSMApply(t, destinationForkHooks, raftFSMCommandLog(t, destinationFork, uint64(index+1+60), 2, step.domain, step.value)); err != nil {
			t.Fatal(err)
		}
	}
	forkBefore := destinationFork.Status()
	err = destinationForkHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 100, AppliedTerm: 2}, forkPayload)
	if !errors.Is(err, ErrRaftFSMRestoreOrder) {
		t.Fatalf("same-length divergent restore = %v, want %v", err, ErrRaftFSMRestoreOrder)
	}
	if marker, value, _ := forkAlpha.state(); marker != 1 || value != "local-one" {
		t.Fatalf("same-length divergent restore changed native state: marker=%d value=%q", marker, value)
	}
	if after := destinationFork.Status(); after.Last != forkBefore.Last || after.HeadHash != forkBefore.HeadHash {
		t.Fatalf("same-length divergent restore changed the cut: before=%+v after=%+v", forkBefore, after)
	}
}

func markRaftFSMStartupReplay(t *testing.T, a *Authority) {
	t.Helper()
	runtime := &authorityHashiCorpRaft{}
	runtime.replaying.Store(true)
	a.mu.Lock()
	a.hashicorp = runtime
	a.mu.Unlock()
	t.Cleanup(func() {
		a.mu.Lock()
		if a.hashicorp == runtime {
			a.hashicorp = nil
		}
		a.mu.Unlock()
	})
}

func TestRaftFSMStartupReplayAcceptsOnlyVerifiedOlderPrefix(t *testing.T) {
	root := t.TempDir()

	t.Run("exact-prefix-and-tail", func(t *testing.T) {
		source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source-ok"))
		prefix := raftFSMCommandChain(t, source, 101, 7, []raftFSMStep{{"alpha", "one"}, {"beta", "two"}})
		for _, log := range prefix {
			if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		payload, err := sourceHooks.Capture(context.Background())
		if err != nil {
			t.Fatal(err)
		}

		destination, destinationAlpha, destinationBeta, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination-ok"))
		for _, log := range prefix {
			if _, err = raftFSMApply(t, destinationHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		tail := raftFSMCommandLog(t, destination, 103, 7, "alpha", "three")
		if _, err = raftFSMApply(t, destinationHooks, tail); err != nil {
			t.Fatal(err)
		}
		markRaftFSMStartupReplay(t, destination)
		if err = destinationHooks.Restore(context.Background(),
			hashicorpraft.SnapshotMeta{AppliedIndex: 102, AppliedTerm: 7}, payload); err != nil {
			t.Fatalf("startup replay rejected an exact older prefix: %v", err)
		}
		if status := destination.Status(); status.Last != 2 || status.Applied != 2 || status.Committed != 2 {
			t.Fatalf("startup restore did not rewind to the verified prefix: %+v", status)
		}
		if watermark := mustRaftFSMWatermark(t, destination); watermark.Index != 102 || watermark.Sequence != 2 {
			t.Fatalf("startup restore published the wrong watermark: %+v", watermark)
		}
		tail = raftFSMCommandLog(t, destination, 103, 7, "alpha", "three")
		if _, err = raftFSMApply(t, destinationHooks, tail); err != nil {
			t.Fatalf("replay tail after startup restore: %v", err)
		}
		if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "three" {
			t.Fatalf("tail replay diverged: marker=%d value=%q", marker, value)
		}
		if marker, value, _ := destinationBeta.state(); marker != 2 || value != "two" {
			t.Fatalf("prefix domain diverged: marker=%d value=%q", marker, value)
		}
	})

	t.Run("different-prefix", func(t *testing.T) {
		source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source-fork"))
		for index, step := range []raftFSMStep{{"alpha", "source-one"}, {"beta", "two"}} {
			log := raftFSMCommandLog(t, source, uint64(201+index), 8, step.domain, step.value)
			if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		payload, err := sourceHooks.Capture(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		destination, destinationAlpha, destinationBeta, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination-fork"))
		for index, step := range []raftFSMStep{{"alpha", "local-one"}, {"beta", "two"}, {"alpha", "three"}} {
			log := raftFSMCommandLog(t, destination, uint64(201+index), 8, step.domain, step.value)
			if _, err = raftFSMApply(t, destinationHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		before := destination.Status()
		markRaftFSMStartupReplay(t, destination)
		err = destinationHooks.Restore(context.Background(),
			hashicorpraft.SnapshotMeta{AppliedIndex: 202, AppliedTerm: 8}, payload)
		if !errors.Is(err, ErrRaftFSMRestoreOrder) {
			t.Fatalf("startup restore of a divergent prefix = %v, want %v", err, ErrRaftFSMRestoreOrder)
		}
		if after := destination.Status(); after.Last != before.Last || after.HeadHash != before.HeadHash {
			t.Fatalf("divergent startup restore changed the cut: before=%+v after=%+v", before, after)
		}
		if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "three" {
			t.Fatalf("divergent startup restore changed alpha: marker=%d value=%q", marker, value)
		}
		if marker, value, _ := destinationBeta.state(); marker != 2 || value != "two" {
			t.Fatalf("divergent startup restore changed beta: marker=%d value=%q", marker, value)
		}
	})

	t.Run("ahead-of-durable-journal", func(t *testing.T) {
		source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source-ahead"))
		for index, value := range []string{"one", "two", "three", "four"} {
			log := raftFSMCommandLog(t, source, uint64(301+index), 9, "alpha", value)
			if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		payload, err := sourceHooks.Capture(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		destination, destinationAlpha, _, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination-ahead"))
		for index, value := range []string{"one", "two", "three"} {
			log := raftFSMCommandLog(t, destination, uint64(301+index), 9, "alpha", value)
			if _, err = raftFSMApply(t, destinationHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		before := destination.Status()
		markRaftFSMStartupReplay(t, destination)
		err = destinationHooks.Restore(context.Background(),
			hashicorpraft.SnapshotMeta{AppliedIndex: 302, AppliedTerm: 9}, payload)
		if !errors.Is(err, ErrRaftFSMRestoreOrder) {
			t.Fatalf("startup restore ahead of the local journal = %v, want %v", err, ErrRaftFSMRestoreOrder)
		}
		if after := destination.Status(); after.Last != before.Last || after.HeadHash != before.HeadHash {
			t.Fatalf("ahead startup restore changed the cut: before=%+v after=%+v", before, after)
		}
		if marker, value, _ := destinationAlpha.state(); marker != 3 || value != "three" {
			t.Fatalf("ahead startup restore changed alpha: marker=%d value=%q", marker, value)
		}
	})

	t.Run("decision-mismatch", func(t *testing.T) {
		source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source-decision"))
		prefix := raftFSMCommandChain(t, source, 401, 10, []raftFSMStep{{"alpha", "one"}, {"beta", "two"}})
		for _, log := range prefix {
			if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		payload, err := sourceHooks.Capture(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		image, err := DecodeAuthoritySnapshotImage(payload)
		if err != nil {
			t.Fatal(err)
		}
		if len(image.Journal) != 2 || image.Journal[0].Decision != "commit" {
			t.Fatalf("unexpected captured decisions: %+v", image.Journal)
		}
		// entryHash deliberately excludes Decision, so sequence/head validation
		// alone cannot distinguish an abort from the local commit.
		image.Journal[0].Decision = "abort"
		image.DomainApplied["alpha"] = 0
		for index := range image.Domains {
			if image.Domains[index].Domain == "alpha" {
				image.Domains[index].Applied = 0
			}
		}
		payload, err = EncodeAuthoritySnapshotImage(image)
		if err != nil {
			t.Fatal(err)
		}
		destination, destinationAlpha, destinationBeta, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination-decision"))
		for _, log := range prefix {
			if _, err = raftFSMApply(t, destinationHooks, log); err != nil {
				t.Fatal(err)
			}
		}
		before := destination.Status()
		markRaftFSMStartupReplay(t, destination)
		err = destinationHooks.Restore(context.Background(),
			hashicorpraft.SnapshotMeta{AppliedIndex: 402, AppliedTerm: 10}, payload)
		if !errors.Is(err, ErrRaftFSMRestoreOrder) {
			t.Fatalf("startup restore with a different decision = %v, want %v", err, ErrRaftFSMRestoreOrder)
		}
		if after := destination.Status(); after.Last != before.Last || after.HeadHash != before.HeadHash {
			t.Fatalf("decision-mismatch restore changed the cut: before=%+v after=%+v", before, after)
		}
		if marker, value, _ := destinationAlpha.state(); marker != 1 || value != "one" {
			t.Fatalf("decision-mismatch restore changed alpha: marker=%d value=%q", marker, value)
		}
		if marker, value, _ := destinationBeta.state(); marker != 2 || value != "two" {
			t.Fatalf("decision-mismatch restore changed beta: marker=%d value=%q", marker, value)
		}
	})
}

func TestRaftFSMRestoreDomainFailureLeavesCutUntouched(t *testing.T) {
	root := t.TempDir()
	source, _, _, sourceHooks := openRaftFSMNode(t, filepath.Join(root, "source"))
	for index, value := range []string{"one", "two"} {
		log := raftFSMCommandLog(t, source, uint64(index+1+60), 3, "alpha", value)
		if _, err := raftFSMApply(t, sourceHooks, log); err != nil {
			t.Fatal(err)
		}
	}
	payload, err := sourceHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	destination, destinationAlpha, destinationBeta, destinationHooks := openRaftFSMNode(t, filepath.Join(root, "destination"))
	destinationAlpha.mu.Lock()
	destinationAlpha.failRestore = true
	destinationAlpha.mu.Unlock()
	before := destination.Status()
	err = destinationHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 61, AppliedTerm: 3}, payload)
	if err == nil {
		t.Fatal("restore with a failing native domain must fail")
	}
	if after := destination.Status(); after.Last != before.Last || after.Applied != before.Applied ||
		after.Committed != before.Committed || after.HeadHash != before.HeadHash {
		t.Fatalf("failed restore changed the cut: before=%+v after=%+v", before, after)
	}
	if _, readErr := destination.readRaftWatermark(); readErr != nil {
		t.Fatalf("failed restore corrupted the watermark: %v", readErr)
	}
	if watermark := mustRaftFSMWatermark(t, destination); watermark.Index != 0 {
		t.Fatalf("failed restore advanced the watermark: %+v", watermark)
	}
	destinationAlpha.mu.Lock()
	destinationAlpha.failRestore = false
	destinationAlpha.mu.Unlock()
	if err = destinationHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 61, AppliedTerm: 3}, payload); err != nil {
		t.Fatal(err)
	}
	if marker, value, _ := destinationAlpha.state(); marker != 2 || value != "two" {
		t.Fatalf("retried restore failed: marker=%d value=%q", marker, value)
	}
	_ = destinationBeta
}

func TestRaftFSMCorruptWatermarkFailsClosed(t *testing.T) {
	a, _, _, hooks := openRaftFSMNode(t, t.TempDir())
	if err := a.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(fsmBucket).Put([]byte(raftFSMWatermarkKey), []byte(`{"format":"wrong"}`))
	}); err != nil {
		t.Fatal(err)
	}
	value := hooks.Apply(context.Background(), raftFSMCommandLog(t, a, 1, 1, "alpha", "one"))
	err, ok := value.(error)
	if !ok || !errors.Is(err, ErrRaftFSMWatermark) {
		t.Fatalf("corrupt watermark apply = %T %v, want %v", value, value, ErrRaftFSMWatermark)
	}
}

func TestRaftFSMConcurrentDuplicateApplies(t *testing.T) {
	a, alpha, _, hooks := openRaftFSMNode(t, t.TempDir())
	logs := raftFSMCommandChain(t, a, 1, 1, []raftFSMStep{{"alpha", "one"}, {"alpha", "two"}, {"alpha", "three"}})
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for step := 0; step < len(logs); step++ {
				log := logs[(step+offset)%len(logs)]
				_ = hooks.Apply(context.Background(), log)
			}
		}(worker)
	}
	wg.Wait()
	// Out-of-order goroutines fail closed with ErrSequence; drain in order so
	// the final state is deterministic, then verify exactly-once effects.
	for _, log := range logs {
		if _, err := raftFSMApply(t, hooks, log); err != nil {
			t.Fatal(err)
		}
	}
	if status := a.Status(); status.Applied != 3 || status.Last != 3 {
		t.Fatalf("concurrent duplicate applies diverged: %+v", status)
	}
	if marker, value, applies := alpha.state(); marker != 3 || value != "three" || applies != 3 {
		t.Fatalf("concurrent applies executed more than once: marker=%d value=%q applies=%d", marker, value, applies)
	}
	if watermark := mustRaftFSMWatermark(t, a); watermark.Index != 3 || watermark.Sequence != 3 {
		t.Fatalf("unexpected concurrent watermark: %+v", watermark)
	}
}

func TestRaftFSMSnapshotCarriesDurableMigrationFence(t *testing.T) {
	a, _, _, hooks := openRaftFSMNode(t, t.TempDir())
	log := raftFSMCommandLog(t, a, 7, 2, "alpha", "one")
	if _, err := raftFSMApply(t, hooks, log); err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	fence := testMigrationFence()
	fence.Destination = MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}
	fence.Source = MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: status.ClusterID, NodeID: status.NodeID,
		Incarnation: status.Incarnation, Epoch: status.Epoch,
		Last: status.Last, Committed: status.Committed, Applied: status.Applied,
		HeadHash: status.HeadHash,
	}
	data, err := encodeMigrationFenceCommand(migrationFenceCommand{
		Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raftFSMApply(t, hooks, &raft.Log{Index: 8, Term: 2, Type: raft.LogCommand, Data: data}); err != nil {
		t.Fatal(err)
	}
	payload, err := hooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if image.Fence == nil || image.FenceControl == nil || *image.Fence != fence {
		t.Fatalf("captured fence metadata=%+v control=%+v want=%+v", image.Fence, image.FenceControl, fence)
	}
	if image.FenceControl.Index != 8 || image.FenceControl.Term != 2 ||
		image.FenceControl.PayloadSHA256 != migrationFencePayloadDigest(data) {
		t.Fatalf("captured fence control=%+v", image.FenceControl)
	}
	target, _, _, targetHooks := openRaftFSMNode(t, t.TempDir())
	if err := targetHooks.Restore(context.Background(), hashicorpraft.SnapshotMeta{AppliedIndex: 8, AppliedTerm: 2}, payload); err != nil {
		t.Fatal(err)
	}
	if got, ok := target.MigrationFence(); !ok || got != fence {
		t.Fatalf("restored fence=%+v present=%t want=%+v", got, ok, fence)
	}
}
