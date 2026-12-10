package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	weightedraft "github.com/lfhy/compactfs/utils/raft"
)

func testServingDrain(node, id string, epoch uint64) ServingDrain {
	return ServingDrain{
		Format: servingDrainFormat, Version: servingDrainVersion, Phase: servingDrainPhaseServing,
		Epoch: epoch, ID: id, NodeID: node, Started: time.Now().UTC().Truncate(time.Millisecond),
		Incarnation: "incarnation-" + node, ConsensusEpoch: 3, Term: 4, Activation: 5,
		Applied: 9, HeadHash: strings.Repeat("a", 64),
	}
}

func TestServingDrainCommandCodecIsCanonicalAndStrict(t *testing.T) {
	drain := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	begin := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &drain}
	raw, err := encodeServingDrainCommand(begin)
	if err != nil {
		t.Fatal(err)
	}
	decoded, recognized, err := decodeServingDrainCommand(raw)
	if err != nil || !recognized || decoded.Operation != servingDrainCommandBegin || decoded.Drain == nil || !reflect.DeepEqual(*decoded.Drain, drain) {
		t.Fatalf("decode begin recognized=%t command=%+v err=%v", recognized, decoded, err)
	}
	end := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandEnd, NodeID: drain.NodeID, ID: drain.ID, Epoch: drain.Epoch}
	endRaw, err := encodeServingDrainCommand(end)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, recognized, err := decodeServingDrainCommand(endRaw); err != nil || !recognized ||
		decoded.Operation != servingDrainCommandEnd || decoded.NodeID != drain.NodeID || decoded.ID != drain.ID {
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
	if _, recognized, err := decodeServingDrainCommand(unknown); !recognized || err == nil {
		t.Fatalf("unknown field accepted recognized=%t err=%v", recognized, err)
	}
	if _, recognized, err := decodeServingDrainCommand(append(endRaw, []byte(" ")...)); !recognized || err == nil {
		t.Fatalf("noncanonical trailing whitespace accepted recognized=%t err=%v", recognized, err)
	}
	if _, _, err := decodeServingDrainCommand(bytes.Replace(endRaw,
		[]byte(`"operation":"end"`), []byte(`"operation":"end","operation":"end"`), 1)); err == nil {
		t.Fatal("duplicate operation accepted")
	}
	bad := begin
	bad.Drain = nil
	if _, err := encodeServingDrainCommand(bad); err == nil {
		t.Fatal("begin without a drain accepted")
	}
	bad = end
	bad.Drain = &drain
	if _, err := encodeServingDrainCommand(bad); err == nil {
		t.Fatal("end carrying a drain accepted")
	}
	badDrain := drain
	badDrain.Epoch = 0
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &badDrain}); err == nil {
		t.Fatal("zero epoch accepted")
	}
	badDrain = drain
	badDrain.Activation = 0
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &badDrain}); err == nil {
		t.Fatal("zero activation accepted")
	}
	badDrain = drain
	badDrain.NodeID = "meta\x00one"
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &badDrain}); err == nil {
		t.Fatal("control character in node id accepted")
	}
	badDrain = drain
	badDrain.Started = drain.Started.In(time.FixedZone("plus8", 8*3600))
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &badDrain}); err == nil {
		t.Fatal("non-UTC start accepted")
	}
	badDrain = drain
	badDrain.Evidence = json.RawMessage(` { "b": 1, "a": 2 } `)
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &badDrain}); err == nil {
		t.Fatal("noncanonical evidence accepted")
	}
	legacy := drain
	legacy.Version = servingDrainVersionV1
	legacy.Phase = ""
	legacyRaw, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersionV1,
		Operation: servingDrainCommandBegin, Drain: &legacy})
	if err != nil {
		t.Fatalf("version 1 compatibility encode: %v", err)
	}
	if decoded, recognized, err := decodeServingDrainCommand(legacyRaw); err != nil || !recognized || decoded.Drain == nil || !reflect.DeepEqual(*decoded.Drain, legacy) {
		t.Fatalf("version 1 compatibility decode recognized=%t command=%+v err=%v", recognized, decoded, err)
	}
	badLegacy := legacy
	badLegacy.Phase = servingDrainPhaseServing
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersionV1,
		Operation: servingDrainCommandBegin, Drain: &badLegacy}); err == nil {
		t.Fatal("version 1 drain with a phase was accepted")
	}
	preserving := drain
	preserving.Phase = servingDrainPhasePreserving
	preserving.Activation = 0
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &preserving}); err != nil {
		t.Fatalf("preserving drain encode: %v", err)
	}
	if _, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersionV1,
		Operation: servingDrainCommandBegin, Drain: &preserving}); err == nil {
		t.Fatal("command/drain version mismatch was accepted")
	}
}

func applyTestServingDrain(t *testing.T, a *Authority, command servingDrainCommand, index uint64) error {
	t.Helper()
	raw, err := encodeServingDrainCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	return a.applyServingDrainCommand(context.Background(), command,
		servingDrainControlMetadata{Index: index, Term: 1, PayloadSHA256: migrationFencePayloadDigest(raw)}, nil)
}

func TestServingDrainApplyStateMachineIsPerNode(t *testing.T) {
	a, cfg, directory := deletionFenceApplyFixture(t)
	first := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	begin := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &first}
	if err := applyTestServingDrain(t, a, begin, 1); err != nil {
		t.Fatal(err)
	}
	current, ok := a.ServingDrain("meta-1")
	if !ok || !reflect.DeepEqual(current, first) {
		t.Fatalf("unexpected applied drain %+v ok=%t", current, ok)
	}
	// The exact same begin is idempotent.
	if err := applyTestServingDrain(t, a, begin, 2); err != nil {
		t.Fatalf("idempotent begin replay: %v", err)
	}
	other := first
	other.ID = "fedcba9876543210fedcba9876543210"
	other.Epoch = 2
	if err := applyTestServingDrain(t, a, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &other}, 3); !errors.Is(err, ErrServingDrained) {
		t.Fatalf("second drain for one node error = %v", err)
	}
	// A different node may drain independently. The follower pre-serving
	// record uses version 2 with phase=preserving and no serving activation.
	second := testServingDrain("meta-2", "11111111111111111111111111111111", 1)
	second.Phase = servingDrainPhasePreserving
	second.Activation = 0
	if err := applyTestServingDrain(t, a, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &second}, 4); err != nil {
		t.Fatalf("independent node drain: %v", err)
	}
	if drains := a.ServingDrains(); len(drains) != 2 || drains["meta-2"].ID != second.ID || drains["meta-2"].Phase != servingDrainPhasePreserving {
		t.Fatalf("independent drains = %+v", drains)
	}
	// A wrong end must not clear or advance anything.
	wrong := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandEnd, NodeID: "meta-1", ID: first.ID, Epoch: first.Epoch + 1}
	if err := applyTestServingDrain(t, a, wrong, 5); !errors.Is(err, ErrServingDrainMismatch) {
		t.Fatalf("mismatched end error = %v", err)
	}
	if current, ok := a.ServingDrain("meta-1"); !ok || current.ID != first.ID {
		t.Fatalf("mismatched end changed state: %+v ok=%t", current, ok)
	}
	end := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandEnd, NodeID: "meta-1", ID: first.ID, Epoch: first.Epoch}
	if err := applyTestServingDrain(t, a, end, 6); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.ServingDrain("meta-1"); ok {
		t.Fatal("exact end did not clear the drain")
	}
	if err := applyTestServingDrain(t, a, end, 7); err != nil {
		t.Fatalf("idempotent exact end: %v", err)
	}
	// A retained begin log below the FSM watermark must remain provable after
	// an exact end removed the active record. The end marker retains the full
	// drain identity, so a changed begin with the same id/epoch still fails.
	if err := a.replayOlderServingDrainCommand(begin); err != nil {
		t.Fatalf("replay older ended begin: %v", err)
	}
	tampered := begin
	changed := first
	changed.HeadHash = strings.Repeat("b", 64)
	tampered.Drain = &changed
	if err := a.replayOlderServingDrainCommand(tampered); !errors.Is(err, ErrRaftFSMReplay) {
		t.Fatalf("tampered older begin error = %v", err)
	}
	// A new begin must advance beyond the durable last epoch.
	reused := first
	reused.Epoch = first.Epoch
	if err := applyTestServingDrain(t, a, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &reused}, 8); err == nil {
		t.Fatal("reused drain epoch accepted")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopening keeps both the per-node state and its monotonic floor.
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if _, ok := reopened.ServingDrain("meta-1"); ok {
		t.Fatal("reopened cleared drain still active")
	}
	if current, ok := reopened.ServingDrain("meta-2"); !ok || current.ID != second.ID || current.Phase != servingDrainPhasePreserving {
		t.Fatalf("reopened independent drain = %+v ok=%t", current, ok)
	}
	next := first
	next.ID = "22222222222222222222222222222222"
	next.Epoch = first.Epoch + 1
	if err := applyTestServingDrain(t, reopened, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &next}, 9); err != nil {
		t.Fatalf("post-restart begin: %v", err)
	}
	if _, err := os.Stat(directory); err != nil {
		t.Fatal(err)
	}
}

func TestServingDrainReplayRetainsExactEndAcrossLaterCycles(t *testing.T) {
	a, cfg, _ := deletionFenceApplyFixture(t)
	first := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	beginFirst := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &first}
	endFirst := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandEnd, NodeID: first.NodeID, ID: first.ID, Epoch: first.Epoch}
	if err := applyTestServingDrain(t, a, beginFirst, 1); err != nil {
		t.Fatal(err)
	}
	if err := applyTestServingDrain(t, a, endFirst, 2); err != nil {
		t.Fatal(err)
	}
	second := first
	second.ID = "22222222222222222222222222222222"
	second.Epoch = 2
	beginSecond := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &second}
	if err := applyTestServingDrain(t, a, beginSecond, 3); err != nil {
		t.Fatal(err)
	}
	// A later active begin is not evidence that the earlier exact end was
	// skipped. The retained end command history must validate it independently.
	if err := a.replayOlderServingDrainCommand(endFirst); err != nil {
		t.Fatalf("replay first end while the next cycle is active: %v", err)
	}
	if err := a.replayOlderServingDrainCommand(beginFirst); err != nil {
		t.Fatalf("replay first begin while the next cycle is active: %v", err)
	}
	tampered := endFirst
	tampered.ID = "fedcba9876543210fedcba9876543210"
	if err := a.replayOlderServingDrainCommand(tampered); !errors.Is(err, ErrRaftFSMReplay) {
		t.Fatalf("tampered older end error=%v, want ErrRaftFSMReplay", err)
	}
	endSecond := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandEnd, NodeID: second.NodeID, ID: second.ID, Epoch: second.Epoch}
	if err := applyTestServingDrain(t, a, endSecond, 4); err != nil {
		t.Fatal(err)
	}
	if err := a.replayOlderServingDrainCommand(endFirst); err != nil {
		t.Fatalf("replay first end after the second end: %v", err)
	}
	if err := a.replayOlderServingDrainCommand(endSecond); err != nil {
		t.Fatalf("replay second end: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if err := reopened.replayOlderServingDrainCommand(endFirst); err != nil {
		t.Fatalf("replay first end after reopen: %v", err)
	}
	if err := reopened.replayOlderServingDrainCommand(endSecond); err != nil {
		t.Fatalf("replay second end after reopen: %v", err)
	}
	if err := applyTestServingDrain(t, reopened, servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersion,
		Operation: servingDrainCommandBegin, Drain: &second}, 5); err == nil {
		t.Fatal("reused second drain epoch was accepted after reopen")
	}
}

func servingDrainSnapshotImage(a *Authority) AuthoritySnapshotImage {
	entry := Entry{Sequence: 1, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: "native", Payload: []byte("state")}
	entry.Hash = entryHash(entry)
	entry.Decision = "commit"
	return AuthoritySnapshotImage{
		AuthorityVersion: Version, ClusterID: a.cfg.ClusterID, SourceNodeID: a.cfg.NodeID,
		SourceIncarnation: a.cfg.Incarnation, SourceEpoch: a.cfg.Epoch,
		Last: 1, Committed: 1, Applied: 1, HeadHash: entry.Hash,
		DomainApplied: map[string]uint64{"native": 1},
		Journal:       []Entry{entry},
		Domains:       []SnapshotDomain{{Version: SnapshotDomainVersion, Domain: "native", Applied: 1, Payload: []byte("state")}},
		ServingDrains: map[string]*ServingDrain{
			"meta-1": func() *ServingDrain {
				d := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 2)
				return &d
			}(),
		},
	}
}

func TestServingDrainSnapshotImageRoundTripsAndVersions(t *testing.T) {
	a, _, _ := deletionFenceApplyFixture(t)
	image := servingDrainSnapshotImage(a)
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.ServingDrains) != 1 || decoded.ServingDrains["meta-1"].ID != image.ServingDrains["meta-1"].ID {
		t.Fatalf("decoded drains = %+v", decoded.ServingDrains)
	}
	without := image
	without.ServingDrains = nil
	legacy, err := EncodeAuthoritySnapshotImage(without)
	if err != nil {
		t.Fatal(err)
	}
	// The legacy image without a deletion fence is v3 (owner evidence absent),
	// and must reject a serving-drain field if one is spliced into its header.
	if _, err := DecodeAuthoritySnapshotImage(legacy); err != nil {
		t.Fatalf("legacy image without drains: %v", err)
	}
	// A v5 header that drops its serving-drain field must fail closed.
	var header snapshotImageHeader
	headerLength := int(payload[8])<<24 | int(payload[9])<<16 | int(payload[10])<<8 | int(payload[11])
	if err := json.Unmarshal(payload[12:12+headerLength], &header); err != nil {
		t.Fatal(err)
	}
	if header.Version != SnapshotImageVersion {
		t.Fatalf("expected v5 image, got %d", header.Version)
	}
	header.ServingDrains = nil
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	forged := append([]byte(nil), payload[:12]...)
	binary.BigEndian.PutUint32(forged[8:12], uint32(len(body)))
	forged = append(forged, body...)
	forged = append(forged, payload[12+headerLength:]...)
	if _, err := DecodeAuthoritySnapshotImage(forged); err == nil || !strings.Contains(err.Error(), "lacks serving drain") {
		t.Fatalf("v5 missing drain field error = %v", err)
	}
}

func TestServingDrainSnapshotPreservingPhaseRoundTrips(t *testing.T) {
	a, _, _ := deletionFenceApplyFixture(t)
	image := servingDrainSnapshotImage(a)
	drain := image.ServingDrains["meta-1"]
	drain.Version = servingDrainVersion
	drain.Phase = servingDrainPhasePreserving
	drain.Activation = 0
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatalf("validate preserving snapshot: %v", err)
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.ServingDrains["meta-1"]
	if got == nil || got.Phase != servingDrainPhasePreserving || got.Activation != 0 || got.ID != drain.ID {
		t.Fatalf("decoded preserving drain = %+v", got)
	}
}

func TestServingDrainEqualityBindsPhase(t *testing.T) {
	serving := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	preserving := serving
	preserving.Phase = servingDrainPhasePreserving
	preserving.Activation = 0
	if sameServingDrain(serving, preserving) {
		t.Fatal("serving and preserving drains compared equal")
	}
	clone := serving
	if !sameServingDrain(serving, clone) {
		t.Fatal("identical serving drains compared unequal")
	}
}

func TestServingDrainWeightedBatchDispatch(t *testing.T) {
	a := openApplyTestAuthority(t, t.TempDir())
	drain := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	raw, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat,
		Version: servingDrainVersion, Operation: servingDrainCommandBegin, Drain: &drain})
	if err != nil {
		t.Fatal(err)
	}
	done, err := a.applyWeightedBatch(context.Background(), []weightedraft.Entry{{Index: 1, Term: 1, Data: raw}})
	if err != nil || done != 1 {
		t.Fatalf("weighted dispatch done=%d err=%v", done, err)
	}
	current, ok := a.ServingDrain("meta-1")
	if !ok || current.ID != drain.ID {
		t.Fatalf("weighted dispatch drain %+v ok=%t", current, ok)
	}
	if status := a.Status(); status.Last != 0 || status.Applied != 0 {
		t.Fatalf("control record consumed an application sequence: %+v", status)
	}
	end, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat,
		Version: servingDrainVersion, Operation: servingDrainCommandEnd, NodeID: drain.NodeID, ID: drain.ID, Epoch: drain.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	if done, err = a.applyWeightedBatch(context.Background(), []weightedraft.Entry{{Index: 2, Term: 1, Data: end}}); err != nil || done != 1 {
		t.Fatalf("weighted end done=%d err=%v", done, err)
	}
	if _, ok := a.ServingDrain("meta-1"); ok {
		t.Fatal("weighted end left the drain active")
	}
}

// TestServingDrainWeightedSnapshotBaseInstall captures a real active weighted
// node with one drain, installs the image as a fresh Authority base, and
// requires the reopened process to read the same drain from its durable bucket.
func TestServingDrainWeightedSnapshotBaseInstall(t *testing.T) {
	ctx := context.Background()
	source := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer source.authority.Close()
	commitLocalSnapshotValue(t, ctx, source.authority, "alpha", "one")
	drain, err := source.authority.BeginServingDrain(ctx, nil)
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
	if header.Version != localSnapshotServingDrainVersion || len(image.ServingDrains) != 1 || image.ServingDrains[drain.NodeID] == nil {
		t.Fatalf("weighted snapshot version=%d drains=%+v", header.Version, image.ServingDrains)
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
	got, ok := reopened.ServingDrain(drain.NodeID)
	if !ok || got.ID != drain.ID || got.Epoch != drain.Epoch {
		t.Fatalf("installed base drain %+v ok=%t", got, ok)
	}
}

func TestServingDrainSnapshotRejectsOlderVersionField(t *testing.T) {
	a, _, _ := deletionFenceApplyFixture(t)
	image := servingDrainSnapshotImage(a)
	image.ServingDrains = nil
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	var header snapshotImageHeader
	headerLength := int(payload[8])<<24 | int(payload[9])<<16 | int(payload[10])<<8 | int(payload[11])
	if err := json.Unmarshal(payload[12:12+headerLength], &header); err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotImageLegacyVersion {
		t.Fatalf("expected v1 base image, got %d", header.Version)
	}
	drain := testServingDrain("meta-1", "0123456789abcdef0123456789abcdef", 1)
	header.ServingDrains = map[string]*ServingDrain{"meta-1": &drain}
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	forged := append([]byte(nil), payload[:12]...)
	binary.BigEndian.PutUint32(forged[8:12], uint32(len(body)))
	forged = append(forged, body...)
	forged = append(forged, payload[12+headerLength:]...)
	if _, err := DecodeAuthoritySnapshotImage(forged); err == nil || !strings.Contains(err.Error(), "below v5") {
		t.Fatalf("v3 drain field error = %v", err)
	}
}

// TestServingDrainEndReleasesInactiveSelfLeader reproduces the failover shape
// found by the three-process product drain test: after the drained member wins
// a new election, its Files generation cannot activate while its own drain is
// applied, so Authority reports Role=leader with Active=false. The contacted
// leader must still be able to release exactly its own record, while ending
// any other member's record keeps requiring a real activation.
func TestServingDrainEndReleasesInactiveSelfLeader(t *testing.T) {
	ctx := context.Background()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	a := node.authority
	drain, err := a.BeginServingDrain(ctx, nil)
	if err != nil {
		t.Fatalf("begin self drain: %v", err)
	}
	foreign := testServingDrain("meta-2", "fedcba9876543210fedcba9876543210", 1)
	raw, err := encodeServingDrainCommand(servingDrainCommand{Format: servingDrainFormat,
		Version: servingDrainVersion, Operation: servingDrainCommandBegin, Drain: &foreign})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := a.weightedRuntime()
	if err != nil {
		t.Fatal(err)
	}
	engineStatus := runtime.engine.Status()
	if done, err := a.applyWeightedBatch(ctx, []weightedraft.Entry{{Index: engineStatus.Last + 1, Term: engineStatus.Term, Data: raw}}); err != nil || done != 1 {
		t.Fatalf("apply foreign drain done=%d err=%v", done, err)
	}
	// A new leadership term whose activation hook keeps failing because this
	// member's own drain blocks Files publication. This is Active=false with a
	// live, stable Raft leader, exactly the state the product process reports.
	runtime.activeTerm.Store(engineStatus.Term + 1)
	if status := a.Status(); status.Role != Leader || status.Active || !status.Ready {
		t.Fatalf("fixture is not an unactivated drained leader: %+v", status)
	}
	if err := a.EndServingDrain(ctx, foreign.NodeID, foreign.ID, foreign.Epoch); !errors.Is(err, ErrNotReady) {
		t.Fatalf("foreign drain end without activation err=%v", err)
	}
	if _, ok := a.ServingDrain(foreign.NodeID); !ok {
		t.Fatal("refused foreign end changed the applied record")
	}
	if err := a.EndServingDrain(ctx, drain.NodeID, drain.ID, drain.Epoch); err != nil {
		t.Fatalf("self drain end without activation: %v", err)
	}
	if _, ok := a.ServingDrain(drain.NodeID); ok {
		t.Fatal("self end left the drain active")
	}
	if current, ok := a.ServingDrain(foreign.NodeID); !ok || current.ID != foreign.ID {
		t.Fatalf("self end disturbed the foreign record: %+v ok=%t", current, ok)
	}
}

func TestServingDrainEndPreservesLegacyCommandVersion(t *testing.T) {
	ctx := context.Background()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	a := node.authority

	legacy := testServingDrain("meta-2", "fedcba9876543210fedcba9876543210", 1)
	legacy.Version = servingDrainVersionV1
	legacy.Phase = ""
	begin := servingDrainCommand{Format: servingDrainFormat, Version: servingDrainVersionV1,
		Operation: servingDrainCommandBegin, Drain: &legacy}
	status := a.Status()
	if err := a.proposeServingDrainCommand(ctx, begin, status.Applied, status.HeadHash); err != nil {
		t.Fatalf("begin legacy drain: %v", err)
	}
	if current, ok := a.ServingDrain(legacy.NodeID); !ok || current.Version != servingDrainVersionV1 {
		t.Fatalf("legacy drain was not applied: %+v ok=%t", current, ok)
	}
	if err := a.EndServingDrain(ctx, legacy.NodeID, legacy.ID, legacy.Epoch); err != nil {
		t.Fatalf("end legacy drain: %v", err)
	}
	last, err := a.lastServingDrainRecord(legacy.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if last.Version != servingDrainVersionV1 || last.Operation != servingDrainCommandEnd ||
		last.NodeID != legacy.NodeID || last.ID != legacy.ID || last.Epoch != legacy.Epoch {
		t.Fatalf("legacy end did not preserve its command version: %+v", last)
	}
}
