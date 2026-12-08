package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	weightedraft "github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func testDeletionFence() DeletionFence {
	return DeletionFence{
		Format: deletionFenceFormat, Version: deletionFenceVersion,
		Epoch: 1, ID: "0123456789abcdef0123456789abcdef", OwnerActivation: 7,
		MinAge: time.Hour, Started: time.Now().UTC().Truncate(time.Millisecond),
	}
}

func TestDeletionFenceCommandCodecIsCanonicalAndStrict(t *testing.T) {
	fence := testDeletionFence()
	begin := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &fence}
	raw, err := encodeDeletionFenceCommand(begin)
	if err != nil {
		t.Fatal(err)
	}
	decoded, recognized, err := decodeDeletionFenceCommand(raw)
	if err != nil || !recognized || decoded.Operation != deletionFenceCommandBegin || decoded.Fence == nil || *decoded.Fence != fence {
		t.Fatalf("decode begin recognized=%t command=%+v err=%v", recognized, decoded, err)
	}
	end := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandEnd, ID: fence.ID, Epoch: fence.Epoch}
	endRaw, err := encodeDeletionFenceCommand(end)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, recognized, err := decodeDeletionFenceCommand(endRaw); err != nil || !recognized ||
		decoded.Operation != deletionFenceCommandEnd || decoded.ID != fence.ID || decoded.Epoch != fence.Epoch {
		t.Fatalf("decode end recognized=%t command=%+v err=%v", recognized, decoded, err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["unknown"] = json.RawMessage(`true`)
	unknown, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if _, recognized, err := decodeDeletionFenceCommand(unknown); !recognized || err == nil {
		t.Fatalf("unknown field accepted recognized=%t err=%v", recognized, err)
	}
	if _, recognized, err := decodeDeletionFenceCommand(append(endRaw, []byte(" ")...)); !recognized || err == nil {
		t.Fatalf("noncanonical trailing whitespace accepted recognized=%t err=%v", recognized, err)
	}
	if _, _, err := decodeDeletionFenceCommand(bytes.Replace(endRaw,
		[]byte(`"operation":"end"`), []byte(`"operation":"end","operation":"end"`), 1)); err == nil {
		t.Fatal("duplicate operation accepted")
	}
	// A begin without a fence and an end that carries one must both fail.
	bad := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion, Operation: deletionFenceCommandBegin}
	if _, err := encodeDeletionFenceCommand(bad); err == nil {
		t.Fatal("begin without a fence accepted")
	}
	bad = end
	bad.Fence = &fence
	if _, err := encodeDeletionFenceCommand(bad); err == nil {
		t.Fatal("end carrying a fence accepted")
	}
	badFence := fence
	badFence.MinAge = maxDeletionFenceMinAge + time.Second
	if _, err := encodeDeletionFenceCommand(deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &badFence}); err == nil {
		t.Fatal("out-of-range minimum age accepted")
	}
	badFence = fence
	badFence.Started = fence.Started.In(time.FixedZone("plus8", 8*3600))
	if _, err := encodeDeletionFenceCommand(deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &badFence}); err == nil {
		t.Fatal("non-UTC start accepted")
	}
	badFence = fence
	badFence.Epoch = 0
	if _, err := encodeDeletionFenceCommand(deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &badFence}); err == nil {
		t.Fatal("zero epoch accepted")
	}
}

func deletionFenceApplyFixture(t *testing.T) (*Authority, Config, string) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := hashicorpMarkerConfig(t, directory)
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a, cfg, directory
}

func applyTestDeletionFence(t *testing.T, a *Authority, command deletionFenceCommand, index uint64) error {
	t.Helper()
	raw, err := encodeDeletionFenceCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	return a.applyDeletionFenceCommand(context.Background(), command,
		deletionFenceControlMetadata{Index: index, Term: 1, PayloadSHA256: migrationFencePayloadDigest(raw)}, nil)
}

func TestDeletionFenceApplyStateMachine(t *testing.T) {
	a, cfg, directory := deletionFenceApplyFixture(t)
	fence := testDeletionFence()
	begin := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &fence}
	if err := applyTestDeletionFence(t, a, begin, 1); err != nil {
		t.Fatal(err)
	}
	current, ok := a.DeletionFenceState()
	if !ok || current != fence {
		t.Fatalf("unexpected applied fence %+v ok=%t", current, ok)
	}
	// Replaying the exact same begin is an idempotent no-op.
	if err := applyTestDeletionFence(t, a, begin, 2); err != nil {
		t.Fatalf("idempotent begin replay: %v", err)
	}
	// A distinct active fence must never preempt the current one.
	other := fence
	other.ID = "fedcba9876543210fedcba9876543210"
	other.Epoch = 2
	if err := applyTestDeletionFence(t, a, deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &other}, 3); !errors.Is(err, ErrDeletionFenced) {
		t.Fatalf("second fence error = %v", err)
	}
	// End must name the exact active identity.
	wrong := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandEnd, ID: other.ID, Epoch: other.Epoch}
	if err := applyTestDeletionFence(t, a, wrong, 4); !errors.Is(err, ErrDeletionFenceMismatch) {
		t.Fatalf("mismatched end error = %v", err)
	}
	end := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandEnd, ID: fence.ID, Epoch: fence.Epoch}
	if err := applyTestDeletionFence(t, a, end, 5); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("fence remained active after end")
	}
	// Ending again with the same identity is idempotent; a stale identity is not.
	if err := applyTestDeletionFence(t, a, end, 6); err != nil {
		t.Fatalf("idempotent end replay: %v", err)
	}
	stale := end
	stale.ID = "fedcba9876543210fedcba9876543210"
	if err := applyTestDeletionFence(t, a, stale, 7); !errors.Is(err, ErrDeletionFenceNotFound) {
		t.Fatalf("stale end error = %v", err)
	}
	// The next begin must advance the epoch across a cleared fence.
	next := fence
	next.ID = "1234567890abcdef1234567890abcdef"
	next.Epoch = 2
	if err := applyTestDeletionFence(t, a, deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &next}, 8); err != nil {
		t.Fatal(err)
	}
	if epoch, err := a.lastDeletionFenceEpoch(); err != nil || epoch != 2 {
		t.Fatalf("last epoch = %d err=%v", epoch, err)
	}
	// The fence is durable: a fresh Open of the same directory sees it.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	loaded, ok := reopened.DeletionFenceState()
	if !ok || loaded != next {
		t.Fatalf("reopened fence %+v ok=%t, directory %s", loaded, ok, directory)
	}
}

func TestDeletionFenceCorruptDurableRecordFailsClosed(t *testing.T) {
	a, _, _ := deletionFenceApplyFixture(t)
	fence := testDeletionFence()
	begin := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &fence}
	if err := applyTestDeletionFence(t, a, begin, 1); err != nil {
		t.Fatal(err)
	}
	if err := a.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(deletionFenceBucket).Put(deletionFenceCurrentKey, []byte(`{"format":"compactfs-authority-deletion-fence-record"}`))
	}); err != nil {
		t.Fatal(err)
	}
	var loadErr error
	if err := a.db.View(func(tx *bolt.Tx) error {
		_, loadErr = loadDeletionFence(tx.Bucket(deletionFenceBucket))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if loadErr == nil {
		t.Fatal("truncated durable fence record accepted")
	}
}

// TestDeletionFenceReplayRunsDurableHook pins the HashiCorp contract: an
// idempotent duplicate begin/end still writes the caller's Raft watermark in
// the same bbolt transaction. Skipping it would leave a committed Raft index
// without its durable application proof.
func TestDeletionFenceReplayRunsDurableHook(t *testing.T) {
	a, _, _ := deletionFenceApplyFixture(t)
	fence := testDeletionFence()
	calls := 0
	apply := func(command deletionFenceCommand, index uint64) error {
		raw, err := encodeDeletionFenceCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		return a.applyDeletionFenceCommand(context.Background(), command,
			deletionFenceControlMetadata{Index: index, Term: 1, PayloadSHA256: migrationFencePayloadDigest(raw)},
			func(tx *bolt.Tx) error { calls++; return nil })
	}
	begin := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandBegin, Fence: &fence}
	if err := apply(begin, 1); err != nil || calls != 1 {
		t.Fatalf("begin calls=%d err=%v", calls, err)
	}
	if err := apply(begin, 2); err != nil || calls != 2 {
		t.Fatalf("duplicate begin calls=%d err=%v", calls, err)
	}
	end := deletionFenceCommand{Format: deletionFenceFormat, Version: deletionFenceVersion,
		Operation: deletionFenceCommandEnd, ID: fence.ID, Epoch: fence.Epoch}
	if err := apply(end, 3); err != nil || calls != 3 {
		t.Fatalf("end calls=%d err=%v", calls, err)
	}
	if err := apply(end, 4); err != nil || calls != 4 {
		t.Fatalf("duplicate end calls=%d err=%v", calls, err)
	}
}

// TestDeletionFenceWeightedBatchDispatch pins the production-default weighted
// dispatcher: the control record is recognized before an ordinary journal
// entry is decoded, so it never consumes an application sequence.
func TestDeletionFenceWeightedBatchDispatch(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	fence := testDeletionFence()
	raw, err := encodeDeletionFenceCommand(deletionFenceCommand{Format: deletionFenceFormat,
		Version: deletionFenceVersion, Operation: deletionFenceCommandBegin, Fence: &fence})
	if err != nil {
		t.Fatal(err)
	}
	done, err := a.applyWeightedBatch(context.Background(), []weightedraft.Entry{{Index: 1, Term: 1, Data: raw}})
	if err != nil || done != 1 {
		t.Fatalf("weighted dispatch done=%d err=%v", done, err)
	}
	current, ok := a.DeletionFenceState()
	if !ok || current != fence {
		t.Fatalf("weighted dispatch fence %+v ok=%t", current, ok)
	}
	if status := a.Status(); status.Last != 0 || status.Applied != 0 {
		t.Fatalf("control record consumed an application sequence: %+v", status)
	}
	end, err := encodeDeletionFenceCommand(deletionFenceCommand{Format: deletionFenceFormat,
		Version: deletionFenceVersion, Operation: deletionFenceCommandEnd, ID: fence.ID, Epoch: fence.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	if done, err = a.applyWeightedBatch(context.Background(), []weightedraft.Entry{{Index: 2, Term: 1, Data: end}}); err != nil || done != 1 {
		t.Fatalf("weighted end done=%d err=%v", done, err)
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("weighted end left the fence active")
	}
}

// TestDeletionFenceWeightedSnapshotBaseInstall captures a real CPFSAUS1 v5
// snapshot from an active weighted node, checks the fence is in the image, and
// installs it as a fresh Authority base. The reopened Authority must see the
// same fence from the durable bucket, not from process memory.
func TestDeletionFenceWeightedSnapshotBaseInstall(t *testing.T) {
	ctx := context.Background()
	source := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer source.authority.Close()
	commitLocalSnapshotValue(t, ctx, source.authority, "alpha", "one")
	fence, err := source.authority.BeginDeletionFence(ctx, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header, image, err := decodeLocalSnapshotImage(snapshot.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotDeletionFenceVersion || image.DeletionFence == nil || *image.DeletionFence != fence {
		t.Fatalf("weighted snapshot version=%d fence=%+v", header.Version, image.DeletionFence)
	}
	destination := localSnapshotAuthorityConfig(t.TempDir())
	if _, err := InstallSnapshotBase(ctx, destination, snapshot); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, ok := reopened.DeletionFenceState()
	if !ok || got != fence {
		t.Fatalf("installed base fence %+v ok=%t", got, ok)
	}
	// A diverging snapshot fence must never replace an active local fence.
	other := fence
	other.ID = "fedcba9876543210fedcba9876543210"
	other.Epoch = fence.Epoch + 1
	if err := reopened.persistSnapshotDeletionFence(&other); !errors.Is(err, ErrDeletionFenceMismatch) {
		t.Fatalf("diverging snapshot fence error = %v", err)
	}
}

// TestDeletionFenceSnapshotVersionBinding proves the field cannot be smuggled
// into an older header: the checksummed body is rewritten and then rejected by
// the version rule, not merely by the checksum.
func TestDeletionFenceSnapshotVersionBinding(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	headerLength := binary.BigEndian.Uint32(payload[8:12])
	var header snapshotImageHeader
	if err := json.Unmarshal(payload[12:12+headerLength], &header); err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotImageLegacyVersion || header.DeletionFence != nil {
		t.Fatalf("unexpected base header version=%d fence=%+v", header.Version, header.DeletionFence)
	}
	fence := testDeletionFence()
	header.DeletionFence = &fence
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	forged := make([]byte, 0, 12+len(body)+len(payload)-12-int(headerLength))
	forged = append(forged, payload[:8]...)
	forged = binary.BigEndian.AppendUint32(forged, uint32(len(body)))
	forged = append(forged, body...)
	forged = append(forged, payload[12+int(headerLength):]...)
	if _, err := DecodeAuthoritySnapshotImage(forged); err == nil || !bytes.Contains([]byte(err.Error()), []byte("carries unsupported deletion fence")) {
		t.Fatalf("forged v1 deletion fence error = %v", err)
	}
}

// TestDeletionFenceHashiCorpConsensusLifecycle runs the real single-node
// HashiCorp engine path: propose, apply, admit refusal on snapshot capture,
// then end.
func TestDeletionFenceHashiCorpConsensusLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a real HashiCorp Raft node")
	}
	directory := filepath.Join(t.TempDir(), "authority")
	a := migrationFenceFixture(t, directory)
	defer a.Close()
	ctx := context.Background()
	if _, err := a.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) {
		return []byte("applied"), nil
	}); err != nil {
		t.Fatal(err)
	}
	fence, err := a.BeginDeletionFence(ctx, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if fence.Epoch != 1 || fence.OwnerActivation == 0 || fence.MinAge != 30*time.Minute {
		t.Fatalf("unexpected applied fence %+v", fence)
	}
	if _, err := a.BeginDeletionFence(ctx, time.Minute); !errors.Is(err, ErrDeletionFenced) {
		t.Fatalf("second begin error = %v", err)
	}
	payload, err := a.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatalf("snapshot with a versioned deletion fence: %v", err)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil || image.DeletionFence == nil || *image.DeletionFence != fence {
		t.Fatalf("snapshot image fence=%+v err=%v", image.DeletionFence, err)
	}
	if err := a.EndDeletionFence(ctx, fence.ID, fence.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("fence remained active after end")
	}
	if err := a.EndDeletionFence(ctx, fence.ID, fence.Epoch); err != nil {
		t.Fatalf("idempotent end: %v", err)
	}
	next, err := a.BeginDeletionFence(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if next.Epoch != fence.Epoch+1 {
		t.Fatalf("epoch did not advance: %+v", next)
	}
	if err := a.EndDeletionFence(ctx, next.ID, next.Epoch); err != nil {
		t.Fatal(err)
	}
	payload, err = a.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatalf("snapshot after clearing the fence: %v", err)
	}
	if image, err := DecodeAuthoritySnapshotImage(payload); err != nil || image.DeletionFence != nil {
		t.Fatalf("cleared snapshot still carries a fence: %+v err=%v", image.DeletionFence, err)
	}
}
