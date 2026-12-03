//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc64"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func requireZeroDurableVerification(t *testing.T, got HashiCorpDurableStateVerification, err error) {
	t.Helper()
	if err == nil || !reflect.DeepEqual(got, HashiCorpDurableStateVerification{}) {
		t.Fatalf("want error and zero durable verification, got %+v / %v", got, err)
	}
}

func TestVerifyHashiCorpDurableStateRequiresActualLeaderQuorum(t *testing.T) {
	f, leader, source := newNativeVerificationFixture(t, 3)
	limits := hashicorpObservationLimits()
	if _, err := leader.VerifyHashiCorpDurableState(f.ctx, source, limits); err != nil {
		t.Fatalf("actual three-voter leader: %v", err)
	}
	for _, a := range f.nodes {
		if a == leader {
			continue
		}
		got, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
		requireZeroDurableVerification(t, got, err)
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("follower did not reject before capture: %v", err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(f.ctx, 250*time.Millisecond)
	defer cancel()
	got, err := leader.VerifyHashiCorpDurableState(ctx, source, limits)
	requireZeroDurableVerification(t, got, err)
}

func TestVerifyHashiCorpDurableStateRealSnapshotsAndCompaction(t *testing.T) {
	f, a, source := newNativeVerificationFixtureWithConfig(t, 1, func(c *Config) {
		c.Hashicorp.TrailingLogs, c.Hashicorp.RetainSnapshots = 1, 3
	})
	limits := hashicorpObservationLimits()
	first, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	if err != nil || first.Version != 1 || len(first.Snapshots) != 0 || first.Native.Application.Last != 1 || first.CoveredThrough != first.Native.RaftBefore.Applied || first.BaseID != "" {
		t.Fatalf("no-snapshot complete chain=%+v %v", first, err)
	}
	if err := a.CreateHashiCorpSnapshot(f.ctx); err != nil {
		t.Fatal(err)
	}
	r, _ := a.hashicorpRuntime()
	stored, err := r.node.ObserveDurableState(f.ctx, limits)
	if err != nil || len(stored.Snapshots) != 1 || stored.Snapshots[0].Meta.Index <= first.Native.FSM.Index {
		t.Fatalf("actual barrier snapshot must exceed callback WM: %+v %v", stored.Snapshots, err)
	}
	for _, domain := range []string{"alpha", "beta"} {
		if _, err := a.Commit(f.ctx, domain, []byte(`{"key":"after-snapshot","value":"tail"}`)); err != nil {
			t.Fatal(err)
		}
	}
	withTail, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	if err != nil || len(withTail.Snapshots) != 1 || withTail.Native.Application.Last != 3 {
		t.Fatalf("real snapshot+suffix=%+v %v", withTail, err)
	}
	for _, d := range withTail.Snapshots[0].Domains {
		if d.Entries != 1 {
			t.Fatalf("snapshot tail differs: %+v", d)
		}
	}
	if err := a.CreateHashiCorpSnapshot(f.ctx); err != nil {
		t.Fatal(err)
	}
	current, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	if err != nil || len(current.Snapshots) != 2 || current.BaseID == withTail.BaseID {
		t.Fatalf("older retained snapshot and compacted suffix=%+v %v", current, err)
	}
	stored, err = r.node.ObserveDurableState(f.ctx, limits)
	oldestIndex := ^uint64(0)
	for _, snapshot := range stored.Snapshots {
		if snapshot.Meta.Index < oldestIndex {
			oldestIndex = snapshot.Meta.Index
		}
	}
	if err != nil || len(stored.Store.Store.Logs) == 0 || stored.Store.Store.Logs[0].Index <= oldestIndex {
		t.Fatalf("fixture did not actually compact old prefix: %+v %v", stored.Store.Store.Logs, err)
	}
	selected := 0
	for _, s := range current.Snapshots {
		if s.RecoveryBase {
			selected++
			if s.ID != current.BaseID {
				t.Fatal("recovery base digest not selected snapshot")
			}
		}
	}
	if selected != 1 || current.Records <= current.Native.Records || current.Bytes <= current.Native.Bytes || current.Records > limits.Records || current.Bytes > limits.Bytes {
		t.Fatalf("incomplete summary or shared bounds: %+v", current)
	}
	t.Logf("actual snapshot count=%d selected=%s covered=%d callback=%d first-retained=%d records=%d bytes=%d digest=%s", len(current.Snapshots), current.BaseID, current.CoveredThrough, current.Native.FSM.Index, stored.Store.Store.Logs[0].Index, current.Records, current.Bytes, current.SHA256)
	digest := current.SHA256
	current.SHA256 = ""
	raw, _ := json.Marshal(current)
	if nativeVerificationSHA(raw) != digest {
		t.Fatal("durable digest does not bind complete returned summary")
	}
	// Limits include every snapshot and its raw metadata, before decoding.
	tooSmall := raftstore.ObservationLimits{Records: current.Native.Records + 1, Bytes: limits.Bytes}
	got, err := a.VerifyHashiCorpDurableState(f.ctx, source, tooSmall)
	requireZeroDurableVerification(t, got, err)
	if !errors.Is(err, raftstore.ErrObservationLimit) {
		t.Fatalf("shared record cap not enforced: %v", err)
	}
	// A same-term barrier from an untrusted native callback must invalidate
	// the entire joined result, even though it changes no application data.
	f.mu.Lock()
	f.hook = func(ctx context.Context, _ SnapshotDomain, _ NativeSnapshotReplay) error {
		return r.node.ReadBarrier(ctx)
	}
	f.mu.Unlock()
	got, err = a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	requireZeroDurableVerification(t, got, err)
}

func TestVerifyHashiCorpDurableStateRejectsSnapshotNativeCorruption(t *testing.T) {
	f, a, source := newNativeVerificationFixture(t, 1)
	d := f.domains[0]["alpha"]
	d.mu.Lock()
	beforeValue := d.values["base"]
	d.mu.Unlock()
	setValue := func(value string) {
		t.Helper()
		d.mu.Lock()
		defer d.mu.Unlock()
		d.values["base"] = value
		if err := d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values}); err != nil {
			t.Fatal(err)
		}
	}
	// Capture a real published snapshot while only the test-native contents
	// drift at the same marker; then restore the owned live test contents.
	setValue("corrupted snapshot")
	if err := a.CreateHashiCorpSnapshot(f.ctx); err != nil {
		t.Fatal(err)
	}
	r, _ := a.hashicorpRuntime()
	limits := hashicorpObservationLimits()
	stored, err := r.node.ObserveDurableState(f.ctx, limits)
	if err != nil || len(stored.Snapshots) != 1 {
		t.Fatalf("actual snapshot missing: %+v %v", stored, err)
	}
	before, err := os.ReadFile(filepath.Join(a.cfg.Directory, "authority.db"))
	if err != nil {
		t.Fatal(err)
	}
	setValue(beforeValue)

	// Every CRC, envelope and image checksum is valid; even a complete
	// source-to-live native check cannot detect corruption confined to disk.
	if _, err := r.node.ObserveDurableState(f.ctx, limits); err != nil {
		t.Fatalf("fixture structural checks do not pass: %v", err)
	}
	if _, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits); err != nil {
		t.Fatalf("original source/live verifier changed: %v", err)
	}
	got, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	requireZeroDurableVerification(t, got, err)
	t.Logf("structurally valid snapshot rejected against complete native contents: %v", err)
	after, err := os.ReadFile(filepath.Join(a.cfg.Directory, "authority.db"))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("failed verification modified live Authority: %v", err)
	}
}

func TestDurableRecoveryRejectsKnownContradictionsAndAcceptsHeadRetry(t *testing.T) {
	a, image, journal, logs, wm := startupJournalFixture(t)
	cut := startupReplayCut{Status: a.journalStatus(), watermark: wm}
	status := hashicorpraft.Status{Term: wm.Term, Last: wm.Index, Commit: wm.Index, Applied: wm.Index}
	if err := a.verifyDurableRetainedLogs(t.Context(), logs, journal, cut, status); err != nil {
		t.Fatal(err)
	}
	// An actual supported retry can repeat the current application head at
	// a new Raft index. Coverage must preserve that wire compatibility.
	retry := logs[len(logs)-1]
	retry.Index++
	logs = append(logs, retry)
	wm.Index, status.Last, status.Commit, status.Applied = retry.Index, retry.Index, retry.Index, retry.Index
	cut.watermark = wm
	if _, err := a.verifyDurableRecoveryTail(t.Context(), image, 1, 2, logs, journal, cut, status); err != nil {
		t.Fatalf("valid current-head retry rejected: %v", err)
	}
	bad := append([]raft.Log(nil), logs...)
	bad[len(bad)-1].Data = append([]byte(nil), bad[len(bad)-1].Data...)
	bad[len(bad)-1].Data[len(bad[len(bad)-1].Data)-2] ^= 1
	if err := a.verifyDurableRetainedLogs(t.Context(), bad, journal, cut, status); err == nil {
		t.Fatal("retained contradictory command accepted")
	}
	if _, err := a.verifyDurableRecoveryTail(t.Context(), image, 1, 2, logs[2:], journal, cut, status); err == nil {
		t.Fatal("uncovered log gap accepted")
	}
}

// A checksum-valid older retained snapshot can contradict the completed FSM
// even after its own Raft log anchor has legitimately been compacted away.
func TestVerifyHashiCorpDurableStateRejectsCompactedSnapshotTermRegression(t *testing.T) {
	f, a, source := newNativeVerificationFixtureWithConfig(t, 1, func(c *Config) { c.Hashicorp.TrailingLogs = 1; c.Hashicorp.RetainSnapshots = 3 })
	limits := hashicorpObservationLimits()
	var before HashiCorpDurableStateVerification
	for i := 0; i < 2; i++ {
		var err error
		before, err = a.VerifyHashiCorpDurableState(f.ctx, source, limits)
		if err != nil {
			t.Fatal(err)
		}
		runtime, _ := a.hashicorpRuntime()
		for j := 0; j < 3; j++ {
			if err := runtime.node.ReadBarrier(f.ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.CreateHashiCorpSnapshot(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	r, _ := a.hashicorpRuntime()
	observed, err := r.node.ObserveDurableState(f.ctx, limits)
	if err != nil || len(observed.Snapshots) != 2 {
		t.Fatalf("need two actual snapshots: %v", err)
	}
	older := observed.Snapshots[0]
	for _, s := range observed.Snapshots {
		if s.Meta.Index < older.Meta.Index {
			older = s
		}
	}
	if older.Meta.Index <= before.Native.FSM.Index || older.Meta.Term <= 1 || durableLogAt(observed.Store.Store.Logs, older.Meta.Index) != nil {
		t.Fatalf("fixture did not remove the covered anchor: snapshot %d/%d, WM %d/%d", older.Meta.Index, older.Meta.Term, before.Native.FSM.Index, before.Native.FSM.Term)
	}
	directory := filepath.Join(a.cfg.Directory, "hashicorp", "snapshots", "snapshots", older.ID)
	statePath, metaPath := filepath.Join(directory, "state.bin"), filepath.Join(directory, "meta.json")
	state, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	replace := func(raw, old, new []byte) []byte {
		t.Helper()
		if bytes.Count(raw, old) != 1 {
			t.Fatalf("fixture field not unique: %q", old)
		}
		return bytes.Replace(raw, old, new, 1)
	}
	length := binary.BigEndian.Uint64(state[:8])
	header := bytes.Clone(state[8 : 8+length])
	header = replace(header, []byte(`"applied_term":`+strconv.FormatUint(older.Meta.Term, 10)+`,`), []byte(`"applied_term":1,`))
	changed := make([]byte, 8+len(header)+len(state)-8-int(length))
	binary.BigEndian.PutUint64(changed[:8], uint64(len(header)))
	copy(changed[8:], header)
	copy(changed[8+len(header):], state[8+length:])
	meta = replace(meta, []byte(`"Term":`+strconv.FormatUint(older.Meta.Term, 10)+`,`), []byte(`"Term":1,`))
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(meta, &fields); err != nil {
		t.Fatal(err)
	}
	crc := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = crc.Write(changed)
	encodedCRC, _ := json.Marshal(crc.Sum(nil))
	meta = replace(meta, append([]byte(`"CRC":`), fields["CRC"]...), append([]byte(`"CRC":`), encodedCRC...))
	meta = replace(meta, []byte(`"Size":`+strconv.Itoa(len(state))+`,`), []byte(`"Size":`+strconv.Itoa(len(changed))+`,`))
	if err := os.WriteFile(statePath, changed, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, meta, 0600); err != nil {
		t.Fatal(err)
	}
	// Preserve both positive prerequisites: all actual file/envelope checks,
	// and complete original-source/live-native checks still succeed.
	if _, err := r.node.ObserveDurableState(f.ctx, limits); err != nil {
		t.Fatalf("structural fixture failed first: %v", err)
	}
	if _, err := a.VerifyHashiCorpNativeState(f.ctx, source, limits); err != nil {
		t.Fatalf("source/native fixture failed first: %v", err)
	}
	got, err := a.VerifyHashiCorpDurableState(f.ctx, source, limits)
	requireZeroDurableVerification(t, got, err)
	if !errors.Is(err, ErrRaftFSMWatermark) {
		t.Fatalf("did not reject inconsistent completed-history anchor: %v", err)
	}
	t.Logf("rejected checksum-valid compacted snapshot index=%d term=1 against completed FSM %d/%d", older.Meta.Index, before.Native.FSM.Index, before.Native.FSM.Term)
}
