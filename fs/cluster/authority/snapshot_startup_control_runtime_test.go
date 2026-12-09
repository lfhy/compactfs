package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// This fixture's counter participant tests the Authority/control owner. It is
// deliberately not native-content qualification; the real namespace,
// placement and writerlease cold-open test covers those independent consumers.
type startupControlRuntimeDomain struct {
	base       *hashicorpStartupPoisonDomain
	applyCalls atomic.Int32
	scopes     atomic.Int32
	context    context.Context // guarded by base.mu
	image      SnapshotDomain  // guarded by base.mu
}

func registerStartupControlRuntimeDomain(t *testing.T, a *Authority, applied uint64) *startupControlRuntimeDomain {
	t.Helper()
	d := &startupControlRuntimeDomain{base: &hashicorpStartupPoisonDomain{applied: applied}}
	if err := a.Register("domain", func(ctx context.Context, sequence uint64, payload []byte) error {
		d.applyCalls.Add(1)
		return d.base.apply(ctx, sequence, payload)
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("domain", d.base.watermark); err != nil {
		t.Fatal(err)
	}
	ordinary := d.base.participant()
	if err := a.RegisterSnapshotParticipant("domain", SnapshotParticipant{
		Capture: ordinary.Capture,
		Restore: func(ctx context.Context, image SnapshotDomain) error {
			proof, scoped, err := SnapshotStartupReplay(ctx, image)
			if err != nil {
				return err
			}
			if !scoped {
				return ordinary.Restore(ctx, image)
			}
			d.base.mu.Lock()
			d.base.restoreCalls++
			current := d.base.applied
			d.base.mu.Unlock()
			if proof.Version != 1 || proof.Applied != current || proof.Applied < image.Applied || string(image.Payload) != "startup-poison-domain" {
				return fmt.Errorf("unexpected real startup proof: current=%d cut=%d proof=%+v", current, image.Applied, proof)
			}
			previous := image.Applied
			for _, entry := range proof.Entries {
				if entry.Sequence <= previous || entry.Sequence > proof.Applied || entry.Domain != image.Domain || entry.Decision != "commit" {
					return errors.New("invalid owned control-runtime domain tail")
				}
				previous = entry.Sequence
			}
			if previous != proof.Applied {
				return errors.New("incomplete owned control-runtime domain tail")
			}
			var original []byte
			if len(proof.Entries) != 0 {
				original = append([]byte(nil), proof.Entries[0].Payload...)
				if len(original) == 0 {
					return errors.New("empty actual domain tail")
				}
				proof.Entries[0].Payload[0] ^= 0xff
			}
			again, present, err := SnapshotStartupReplay(ctx, image)
			if err != nil || !present || (len(original) != 0 && !bytes.Equal(again.Entries[0].Payload, original)) {
				return errors.New("startup proof payload aliases its owner")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			d.base.mu.Lock()
			d.base.restores++
			d.context = ctx
			d.image = image
			d.image.Payload = append([]byte(nil), image.Payload...)
			d.base.mu.Unlock()
			d.scopes.Add(1)
			// Keep the independently supplied current counter, never image.Applied.
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	return d
}

type startupControlRuntimeFixture struct {
	cfg         Config
	authority   *Authority
	domain      *startupControlRuntimeDomain
	listener    net.Listener
	address     string
	install     migrationFenceControlRecord
	clear       migrationFenceControlRecord
	status      Status
	snapshot    string
	snapshotRaw []byte
	closed      bool
}

func (f *startupControlRuntimeFixture) close(t *testing.T) {
	t.Helper()
	if !f.closed {
		f.closed = true
		if err := f.authority.Close(); err != nil {
			t.Errorf("close real control runtime: %v", err)
		}
	}
}

func waitStartupControlRuntimeActive(t *testing.T, ctx context.Context, a *Authority) Status {
	t.Helper()
	for {
		s := a.Status()
		if s.Active && s.Ready && s.Role == Leader && !s.Pending && s.Last == s.Committed && s.Committed == s.Applied {
			return s
		}
		select {
		case <-ctx.Done():
			t.Fatalf("actual control runtime did not activate: %+v / %+v: %v", s, a.RaftStatus(), ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func readStartupControlRuntimeMarker(t *testing.T, a *Authority) migrationFenceControlRecord {
	t.Helper()
	var record migrationFenceControlRecord
	if err := a.db.View(func(tx *bolt.Tx) error {
		return decodeDurableMigrationFenceControl(tx.Bucket(migrationControlBucket).Get(migrationControlKey), &record)
	}); err != nil {
		t.Fatal(err)
	}
	return record
}

func newStartupControlRuntimeFixture(t *testing.T, ctx context.Context, clearFence bool) *startupControlRuntimeFixture {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &startupControlRuntimeFixture{listener: listener, address: listener.Addr().String()}
	t.Cleanup(func() { _ = f.listener.Close() })
	f.cfg = hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
	f.cfg.ReplicationTimeout = 3 * time.Second
	f.cfg.Hashicorp.Bind, f.cfg.Hashicorp.Advertise, f.cfg.Hashicorp.Members[0].Address = f.address, f.address, f.address
	f.cfg.Hashicorp.Heartbeat, f.cfg.Hashicorp.Election, f.cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	f.cfg.Hashicorp.SnapshotThreshold, f.cfg.Hashicorp.SnapshotInterval = 1<<20, time.Hour
	f.cfg.Hashicorp.TrailingLogs = 1024
	f.cfg.Hashicorp.Transport.Listen = func(network, address string) (net.Listener, error) {
		if network != "tcp" || address != f.address {
			return nil, errors.New("unexpected control-runtime bind")
		}
		return f.listener, nil
	}
	f.authority, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.close(t) })
	f.domain = registerStartupControlRuntimeDomain(t, f.authority, 0)
	if err = f.authority.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitStartupControlRuntimeActive(t, ctx, f.authority)
	if _, err = f.authority.Commit(ctx, "domain", []byte("before-snapshot")); err != nil {
		t.Fatal(err)
	}
	if err = f.authority.CreateHashiCorpSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	snapshots := filepath.Join(f.cfg.Directory, "hashicorp", "snapshots", "snapshots")
	entries, err := os.ReadDir(snapshots)
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("real snapshot directory entries=%v err=%v", entries, err)
	}
	f.snapshot = filepath.Join(snapshots, entries[0].Name(), "state.bin")
	f.snapshotRaw, err = os.ReadFile(f.snapshot)
	if err != nil {
		t.Fatal(err)
	}
	s := f.authority.Status()
	fence := testMigrationFence()
	fence.Source = MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: s.ClusterID, NodeID: s.NodeID, Incarnation: s.Incarnation, Epoch: s.Epoch,
		Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash}
	if err = f.authority.InstallMigrationFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	f.install = readStartupControlRuntimeMarker(t, f.authority)
	if clearFence {
		if err = f.authority.ClearMigrationFence(ctx, fence.MigrationID); err != nil {
			t.Fatal(err)
		}
		f.clear = readStartupControlRuntimeMarker(t, f.authority)
		waitStartupControlRuntimeActive(t, ctx, f.authority)
		if _, err = f.authority.Commit(ctx, "domain", []byte("after-clear")); err != nil {
			t.Fatal(err)
		}
		f.status = waitStartupControlRuntimeActive(t, ctx, f.authority)
	} else {
		f.status = f.authority.Status()
	}
	wm, err := f.authority.readRaftWatermark()
	if err != nil || f.install.Operation != migrationFenceCommandInstall ||
		(clearFence && (f.status.Last != 2 || f.clear.Operation != migrationFenceCommandClear || f.install.Index >= f.clear.Index || f.clear.Index >= wm.Index)) ||
		(!clearFence && (f.clear.Operation != "" || f.status.Last != 1 || f.status.Active || f.install.Index > wm.Index)) || wm.Sequence != f.status.Last {
		t.Fatalf("fixture did not persist actual snapshot→install→clear→ordinary tail: status=%+v install=%+v clear=%+v wm=%+v err=%v", f.status, f.install, f.clear, wm, err)
	}
	f.close(t)
	return f
}

func (f *startupControlRuntimeFixture) reopen(t *testing.T) (*Authority, *startupControlRuntimeDomain) {
	t.Helper()
	listener, err := net.Listen("tcp", f.address)
	if err != nil {
		t.Fatalf("old control runtime did not release its port: %v", err)
	}
	f.listener = listener
	a, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("close reopened control runtime: %v", err)
		}
	})
	return a, registerStartupControlRuntimeDomain(t, a, f.status.DomainApplied["domain"])
}

func startupControlRuntimeDurableBytes(t *testing.T, a *Authority) map[string]map[string][]byte {
	t.Helper()
	result := make(map[string]map[string][]byte)
	if err := a.db.View(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{stateBucket, fsmBucket, entriesBucket, migrationFenceBucket, migrationControlBucket} {
			bucket := tx.Bucket(name)
			if bucket == nil {
				continue
			}
			values := make(map[string][]byte)
			if err := bucket.ForEach(func(key, value []byte) error {
				values[string(key)] = append([]byte(nil), value...)
				return nil
			}); err != nil {
				return err
			}
			result[string(name)] = values
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestSnapshotStartupControlRuntimeColdOpenRetainsVerifiedClear(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newStartupControlRuntimeFixture(t, ctx, true)
	a, domain := f.reopen(t)
	before := startupControlRuntimeDurableBytes(t, a)
	if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("cold startup rejected the real verified control chain: %v", err)
	}
	s := waitStartupControlRuntimeActive(t, ctx, a)
	a.raftApplyMu.Lock()
	permitRemains := a.startupControlReplay != nil
	a.raftApplyMu.Unlock()
	if permitRemains {
		t.Fatal("startup control replay permission survived its original durable frontier")
	}
	if !equalHashiCorpApplicationCuts(hashicorpApplicationCut(s), hashicorpApplicationCut(f.status)) {
		t.Fatalf("cold control replay rewound application cut: before=%+v after=%+v", f.status, s)
	}
	if after := startupControlRuntimeDurableBytes(t, a); !reflect.DeepEqual(before, after) {
		t.Fatal("cold control replay changed original journal/FSM/head/fence/control bytes")
	}
	if _, fenced := a.MigrationFence(); fenced || !reflect.DeepEqual(readStartupControlRuntimeMarker(t, a), f.clear) {
		t.Fatal("cold control replay resurrected the old install or changed durable clear")
	}
	domain.base.mu.Lock()
	scopedCtx, image, current := domain.context, domain.image, domain.base.applied
	domain.base.mu.Unlock()
	if domain.scopes.Load() != 1 || current != f.status.DomainApplied["domain"] || scopedCtx == nil {
		t.Fatalf("real startup callback did not consume the owned tail without rewinding: scopes=%d current=%d", domain.scopes.Load(), current)
	}
	if proof, present, err := SnapshotStartupReplay(scopedCtx, image); err != nil || present || !reflect.DeepEqual(proof, SnapshotStartupReplayProof{}) {
		t.Fatalf("real startup callback capability survived Restore: proof=%+v present=%v err=%v", proof, present, err)
	}
	if raw, err := os.ReadFile(f.snapshot); err != nil || !bytes.Equal(raw, f.snapshotRaw) {
		t.Fatalf("cold control replay replaced the original snapshot: %v", err)
	}
	result, err := a.Commit(ctx, "domain", []byte("after-cold-control-open"))
	if err != nil || result.Sequence != f.status.Last+1 {
		t.Fatalf("cold control runtime cannot extend original journal: result=%+v err=%v", result, err)
	}
}

func TestSnapshotStartupControlRuntimeRetainsActiveFenceFromStaleSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newStartupControlRuntimeFixture(t, ctx, false)
	a, domain := f.reopen(t)
	before := startupControlRuntimeDurableBytes(t, a)
	if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("cold startup rejected a stale snapshot followed by an active fence install: %v", err)
	}
	s := a.Status()
	fence, fenced := a.MigrationFence()
	if !fenced || s.Active || !equalHashiCorpApplicationCuts(hashicorpApplicationCut(s), hashicorpApplicationCut(f.status)) ||
		fence.MigrationID != f.install.MigrationID || fence.Source.Last != f.status.Last {
		t.Fatalf("cold startup did not retain the active fenced cut: status=%+v fence=%+v fenced=%v want=%+v", s, fence, fenced, f.status)
	}
	if after := startupControlRuntimeDurableBytes(t, a); !reflect.DeepEqual(before, after) {
		t.Fatal("cold active-fence replay changed original journal/FSM/head/fence/control bytes")
	}
	if domain.scopes.Load() != 1 {
		t.Fatalf("stale snapshot did not use the owned retained-tail proof: scopes=%d", domain.scopes.Load())
	}
	if _, err := a.Commit(ctx, "domain", []byte("must-stay-fenced")); err == nil {
		t.Fatal("restarted active fence authorized a new application commit")
	}
}

// TestSnapshotStartupControlOnlyAcceptsNewerRaftIndexAtSameApplicationCut
// covers the operator-snapshot × started-rollback combination found by the
// real three-process product lifecycle. HashiCorp's snapshot index includes
// leader no-op/configuration indexes above the last application command, so a
// control-only copy can restore a snapshot newer than its FSM watermark while
// the durable application cut is unchanged. The narrower acceptance must not
// rewrite the stopped root and must retain the exact fence/control record.
func TestSnapshotStartupControlOnlyAcceptsNewerRaftIndexAtSameApplicationCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newStartupControlRuntimeFixture(t, ctx, false)
	normal, _ := f.reopen(t)
	if err := normal.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("restart fenced runtime for operator snapshot: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		v := normal.RaftStatus()
		if v.Role == "leader" && v.Ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fenced runtime did not regain leadership: %+v", v)
		}
		time.Sleep(5 * time.Millisecond)
	}
	info, err := normal.CreateHashiCorpSnapshotInfo(ctx)
	if err != nil {
		t.Fatalf("create operator snapshot after fence: %v", err)
	}
	if info.LastIncludedIndex == 0 || info.LastIncludedTerm == 0 || info.SHA256 == "" {
		t.Fatalf("operator snapshot did not return a durable cut: %+v", info)
	}
	wantFence, wantHeld := normal.MigrationFence()
	if !wantHeld {
		t.Fatal("fixture lost its active fence before the operator snapshot")
	}
	sections, err := normal.captureAppliedImage(ctx, normal.Status())
	if err != nil {
		t.Fatalf("capture control-only startup image: %v", err)
	}
	payload, err := EncodeAuthoritySnapshotImage(sections.Image)
	if err != nil {
		t.Fatal(err)
	}
	before := startupControlRuntimeDurableBytes(t, normal)
	if err := normal.Close(); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", f.address)
	if err != nil {
		t.Fatalf("reopen control-only listener: %v", err)
	}
	f.listener = listener
	cfg := f.cfg
	cfg.ControlOnly = true
	control, err := Open(cfg)
	if err != nil {
		t.Fatalf("open control-only copy with newer operator snapshot: %v", err)
	}
	t.Cleanup(func() {
		if err := control.Close(); err != nil {
			t.Errorf("close control-only copy: %v", err)
		}
	})
	// Model HashiCorp's leader no-op/configuration gap: the snapshot index is
	// above the last Authority command watermark while the captured application
	// cut is exactly the durable one. The real three-process product lifecycle
	// creates this same shape with an operator snapshot and restores it through
	// StartHashiCorpRaft itself.
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := control.validateNewerSnapshotWithoutApplicationProgress(image, control.Status()); err != nil {
		t.Fatalf("control-only validation rejected the application-equivalent newer snapshot: %v", err)
	}
	contradictory := image
	contradictory.Last++
	if err := control.validateNewerSnapshotWithoutApplicationProgress(contradictory, control.Status()); !errors.Is(err, ErrRaftFSMRestoreOrder) {
		t.Fatalf("control-only validation accepted an advanced application cut: %v", err)
	}
	status := control.Status()
	cut := f.status
	if !equalHashiCorpApplicationCuts(hashicorpApplicationCut(status), hashicorpApplicationCut(cut)) {
		t.Fatalf("control-only newer snapshot changed the application cut: before=%+v after=%+v", cut, status)
	}
	fence, held := control.MigrationFence()
	if !held || fence != wantFence {
		t.Fatalf("control-only newer snapshot lost the exact fence: %+v/%v", fence, held)
	}
	if after := startupControlRuntimeDurableBytes(t, control); !reflect.DeepEqual(before, after) {
		t.Fatal("control-only newer snapshot rewrote stopped authority bytes")
	}
}

func TestSnapshotStartupFullRuntimeAcceptsNewerRaftIndexAtSameApplicationCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newStartupControlRuntimeFixture(t, ctx, false)
	normal, _ := f.reopen(t)
	if err := normal.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("restart fenced runtime for operator snapshot: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		v := normal.RaftStatus()
		if v.Role == "leader" && v.Ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fenced runtime did not regain leadership: %+v", v)
		}
		time.Sleep(5 * time.Millisecond)
	}
	info, err := normal.CreateHashiCorpSnapshotInfo(ctx)
	if err != nil || info.LastIncludedIndex == 0 || info.LastIncludedTerm == 0 {
		t.Fatalf("operator snapshot did not return a durable cut: %+v err=%v", info, err)
	}
	wantFence, held := normal.MigrationFence()
	if !held {
		t.Fatal("fixture lost its active fence before the operator snapshot")
	}
	if err := normal.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", f.address)
	if err != nil {
		t.Fatalf("reopen full-runtime listener: %v", err)
	}
	f.listener = listener
	full, err := Open(f.cfg)
	if err != nil {
		t.Fatalf("open full runtime with newer operator snapshot: %v", err)
	}
	t.Cleanup(func() {
		if err := full.Close(); err != nil {
			t.Errorf("close full runtime: %v", err)
		}
	})
	domain := &hashicorpStartupPoisonDomain{}
	if err := full.Register("domain", domain.apply); err != nil {
		t.Fatal(err)
	}
	if err := full.RegisterWatermark("domain", domain.watermark); err != nil {
		t.Fatal(err)
	}
	participant := domain.participant()
	participant.Restore = func(context.Context, SnapshotDomain) error {
		domain.mu.Lock()
		defer domain.mu.Unlock()
		if domain.applied != 0 {
			return errors.New("full-runtime restore targeted a non-fresh state machine")
		}
		return nil
	}
	if err := full.RegisterSnapshotParticipant("domain", participant); err != nil {
		t.Fatal(err)
	}
	if err := full.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatalf("full-runtime cold startup rejected an application-equivalent newer snapshot: %v", err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		v := full.RaftStatus()
		if v.Role == "leader" && v.Ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fenced full runtime did not regain leadership: %+v", v)
		}
		time.Sleep(5 * time.Millisecond)
	}
	status := full.Status()
	if !equalHashiCorpApplicationCuts(hashicorpApplicationCut(status), hashicorpApplicationCut(f.status)) {
		t.Fatalf("full-runtime newer snapshot changed the application cut: before=%+v after=%+v", f.status, status)
	}
	if status.Active {
		t.Fatalf("fenced full runtime became Active before exact clear: %+v", status)
	}
	domain.mu.Lock()
	applied, restores := domain.applied, domain.restores
	domain.mu.Unlock()
	if applied != f.status.DomainApplied["domain"] || restores != 0 {
		t.Fatalf("full-runtime reconciliation/restore mismatch: applied=%d restores=%d want=%d",
			applied, restores, f.status.DomainApplied["domain"])
	}
	watermark, err := full.readRaftWatermark()
	if err != nil || watermark.Index != info.LastIncludedIndex || watermark.Term != info.LastIncludedTerm {
		t.Fatalf("full-runtime newer snapshot watermark drift: %+v err=%v want index=%d term=%d", watermark, err, info.LastIncludedIndex, info.LastIncludedTerm)
	}
	if watermark.Sequence != f.status.Last || watermark.HeadHash != f.status.HeadHash {
		t.Fatalf("full-runtime newer snapshot watermark changed the application cut: %+v", watermark)
	}
	fence, stillHeld := full.MigrationFence()
	if !stillHeld || fence != wantFence {
		t.Fatalf("full-runtime newer snapshot lost the exact fence: %+v/%v", fence, stillHeld)
	}
	if err := full.ClearMigrationFence(ctx, wantFence.MigrationID); err != nil {
		t.Fatalf("full-runtime exact clear after newer snapshot: %v", err)
	}
	active := waitStartupControlRuntimeActive(t, ctx, full)
	if _, err := full.Commit(ctx, "domain", []byte("after-newer-noop")); err != nil {
		t.Fatalf("full runtime cannot extend journal after newer-snapshot restart: %+v err=%v", active, err)
	}
}

func TestSnapshotStartupControlRuntimeRejectsContradictoryDurableEvidence(t *testing.T) {
	for _, name := range []string{"marker-index", "marker-term", "marker-payload", "marker-migration", "missing-install-log", "clear-as-noop", "foreign-install-log", "foreign-clear-log"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newStartupControlRuntimeFixture(t, ctx, true)
			if strings.HasPrefix(name, "marker-") {
				db, err := bolt.Open(filepath.Join(f.cfg.Directory, filename), 0o600, &bolt.Options{Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				record := f.clear
				switch name {
				case "marker-index":
					record.Index++
				case "marker-term":
					record.Term++
				case "marker-payload":
					record.PayloadSHA256 = strings.Repeat("0", 64)
				case "marker-migration":
					record.MigrationID = strings.Repeat("4", 32)
				}
				raw, err := json.Marshal(record)
				if err != nil {
					_ = db.Close()
					t.Fatal(err)
				}
				if err = decodeDurableMigrationFenceControl(raw, &record); err != nil {
					_ = db.Close()
					t.Fatalf("negative marker is not canonical valid schema: %v", err)
				}
				err = db.Update(func(tx *bolt.Tx) error { return tx.Bucket(migrationControlBucket).Put(migrationControlKey, raw) })
				if err = errors.Join(err, db.Close()); err != nil {
					t.Fatal(err)
				}
			} else {
				store, err := raftstore.Open(filepath.Join(f.cfg.Directory, "hashicorp", "raft.db"))
				if err != nil {
					t.Fatal(err)
				}
				index := f.install.Index
				if name == "foreign-clear-log" || name == "clear-as-noop" {
					index = f.clear.Index
				}
				var log raft.Log
				if err = store.GetLog(index, &log); err != nil {
					_ = store.Close()
					t.Fatal(err)
				}
				if name == "missing-install-log" {
					err = store.DeleteRange(index, index+1)
					if err == nil {
						var removed raft.Log
						if readErr := store.GetLog(index, &removed); !errors.Is(readErr, raft.ErrLogNotFound) {
							t.Fatalf("missing-log fixture retained original record: %+v / %v", removed, readErr)
						}
					}
				} else if name == "clear-as-noop" {
					log.Type, log.Data = raft.LogNoop, nil
					err = store.StoreLog(&log)
				} else {
					command, present, decodeErr := decodeMigrationFenceCommand(log.Data)
					if decodeErr != nil || !present {
						_ = store.Close()
						t.Fatalf("actual control log was not canonical: %v", decodeErr)
					}
					if command.Fence != nil {
						command.Fence.MigrationID = strings.Repeat("4", 32)
					} else {
						command.MigrationID = strings.Repeat("4", 32)
					}
					log.Data, err = encodeMigrationFenceCommand(command)
					if err == nil {
						err = store.StoreLog(&log)
					}
				}
				if err = errors.Join(err, store.Close()); err != nil {
					t.Fatal(err)
				}
			}
			a, domain := f.reopen(t)
			before := startupControlRuntimeDurableBytes(t, a)
			err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil })
			if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("contradictory control evidence did not fail locally: %v", err)
			}
			a.raftApplyMu.Lock()
			permitRemains := a.startupControlReplay != nil
			a.raftApplyMu.Unlock()
			if permitRemains {
				t.Fatal("failed startup retained control replay permission")
			}
			if after := startupControlRuntimeDurableBytes(t, a); !reflect.DeepEqual(before, after) {
				t.Fatal("rejected control tail rewound journal/FSM/head/fence/control bytes")
			}
			domain.base.mu.Lock()
			restoreCalls, current := domain.base.restoreCalls, domain.base.applied
			domain.base.mu.Unlock()
			if restoreCalls != 0 || domain.applyCalls.Load() != 0 || domain.scopes.Load() != 0 || current != f.status.DomainApplied["domain"] || a.Status().Active {
				t.Fatalf("owner rejection reached native Restore/Apply or rewound state: restore=%d apply=%d scopes=%d current=%d status=%+v", restoreCalls, domain.applyCalls.Load(), domain.scopes.Load(), current, a.Status())
			}
			if raw, readErr := os.ReadFile(f.snapshot); readErr != nil || !bytes.Equal(raw, f.snapshotRaw) {
				t.Fatalf("rejected control tail replaced original snapshot: %v", readErr)
			}
			t.Logf("actual cold control contradiction %s rejected before native Restore/Apply: %v", name, err)
		})
	}
}
