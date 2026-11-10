package clustermeta

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/utils/raft"
)

type restoreLocalPeer struct{ authority *Authority }

func (p restoreLocalPeer) Call(ctx context.Context, request Request) (Response, error) {
	return p.authority.Exchange(ctx, request)
}

type restoreNative struct {
	values  map[string]map[string]string
	markers map[string]uint64
	fail    string
}

func newRestoreNative() *restoreNative {
	return &restoreNative{values: map[string]map[string]string{"namespace": {}, "placement": {}}, markers: map[string]uint64{}}
}
func (n *restoreNative) register(t *testing.T, a *Authority) {
	t.Helper()
	for _, domain := range []string{"namespace", "placement"} {
		if err := a.Register(domain, func(_ context.Context, seq uint64, payload []byte) error {
			if string(payload) == n.fail {
				return errors.New("injected native apply interruption")
			}
			if seq <= n.markers[domain] {
				return nil
			}
			key, value, ok := strings.Cut(string(payload), "=")
			if !ok {
				return errors.New("bad determined mutation")
			}
			n.values[domain][key] = value
			n.markers[domain] = seq
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark(domain, func(context.Context) (uint64, error) { return n.markers[domain], nil }); err != nil {
			t.Fatal(err)
		}
	}
}
func (n *restoreNative) clone() *restoreNative {
	other := newRestoreNative()
	for domain, values := range n.values {
		for key, value := range values {
			other.values[domain][key] = value
		}
		other.markers[domain] = n.markers[domain]
	}
	return other
}

func TestOfflineRestoreAppendRetainsHistoryResumesAndRebuildsFreshStandby(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cfg := Config{Directory: filepath.Join(root, "source-a"), ClusterID: "cluster", NodeID: "a", PeerNodeID: "b", Epoch: 1, Incarnation: "initial", Role: Leader}
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bCfg := cfg
	bCfg.Directory = filepath.Join(root, "source-b")
	bCfg.NodeID, bCfg.PeerNodeID, bCfg.Role = "b", "a", Follower
	b, err := Open(bCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	na, nb := newRestoreNative(), newRestoreNative()
	na.register(t, a)
	nb.register(t, b)
	if err := a.SetPeer(restoreLocalPeer{b}); err != nil {
		t.Fatal(err)
	}
	if err := b.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Activate(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []DomainMutation{{"namespace", []byte("tenant-a=latest-a")}, {"placement", []byte("tenant-a=latest-placement-a")}, {"namespace", []byte("tenant-b=latest-b")}, {"placement", []byte("tenant-b=latest-placement-b")}} {
		if _, err := a.Commit(ctx, mutation.Domain, mutation.Payload); err != nil {
			t.Fatal(err)
		}
	}
	var snapshot bytes.Buffer
	if err := a.ViewBarrier(ctx, func(Status) error { return a.Export(&snapshot) }); err != nil {
		t.Fatal(err)
	}
	newCfg := cfg
	newCfg.Directory = filepath.Join(root, "restored")
	newCfg.Epoch = 2
	newCfg.Incarnation = "restored"
	if _, err := RestoreRecord(bytes.NewReader(snapshot.Bytes()), newCfg.Directory, RestoreOptions{NodeID: "a", PeerNodeID: "b", Epoch: 2, Incarnation: "restored", Role: Leader, AppendRecords: true}); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(newCfg)
	if err != nil {
		t.Fatal(err)
	}
	native := na.clone()
	native.fail = "tenant-a=restored-placement-a"
	native.register(t, restored)
	if err := restored.Recover(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unsealed restore recovered: %v", err)
	}
	mutations := []DomainMutation{{"namespace", []byte("tenant-a=older-a")}, {"placement", []byte(native.fail)}}
	if err := restored.AppendRestoreRecords(ctx, mutations); !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("interrupted restore: %v", err)
	}
	if s := restored.Status(); s.Active || s.Ready || s.Last != 6 || s.Applied != 5 || s.Committed != 6 {
		t.Fatal(s)
	}
	if native.values["namespace"]["tenant-b"] != "latest-b" {
		t.Fatal("unrelated tenant changed")
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err = Open(newCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	native.fail = ""
	native.register(t, restored)
	wrong := []DomainMutation{{"namespace", []byte("tenant-a=different")}, mutations[1]}
	if err := restored.AppendRestoreRecords(ctx, wrong); !errors.Is(err, ErrDiverged) {
		t.Fatalf("different resume batch accepted: %v", err)
	}
	if err := restored.AppendRestoreRecords(ctx, mutations); err != nil {
		t.Fatal(err)
	}
	if err := restored.AppendRestoreRecords(ctx, mutations); err != nil {
		t.Fatal("idempotent seal", err)
	}
	if s := restored.Status(); s.Active || s.Ready || s.Last != 6 || s.Applied != 6 || s.Committed != 6 {
		t.Fatal(s)
	}
	for seq := uint64(1); seq <= 4; seq++ {
		old, _ := a.getEntry(seq)
		current, err := restored.getEntry(seq)
		if err != nil || old.Hash != current.Hash {
			t.Fatalf("history %d replaced: %v", seq, err)
		}
	}
	var exported bytes.Buffer
	if err := restored.Export(&exported); err != nil {
		t.Fatal(err)
	}
	if status, err := InspectRecord(bytes.NewReader(exported.Bytes())); err != nil || status.Applied != 6 {
		t.Fatal(status, err)
	}
	// A newly provisioned empty standby reconstructs both current tenants from
	// the retained old prefix plus the selective restore suffix.
	freshCfg := bCfg
	freshCfg.Directory = filepath.Join(root, "fresh-b")
	freshCfg.Epoch = 2
	freshCfg.Incarnation = "restored"
	fresh, err := Open(freshCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	freshNative := newRestoreNative()
	freshNative.register(t, fresh)
	if err := fresh.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restored.SetPeer(restoreLocalPeer{fresh}); err != nil {
		t.Fatal(err)
	}
	if err := restored.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restored.Activate(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for _, domain := range []string{"namespace", "placement"} {
		for tenant, want := range native.values[domain] {
			if got := freshNative.values[domain][tenant]; got != want {
				t.Fatalf("fresh standby %s/%s=%q want %q", domain, tenant, got, want)
			}
		}
	}
}

func TestOfflineAppendRejectsOrdinaryInactiveLeader(t *testing.T) {
	cfg := Config{Directory: filepath.Join(t.TempDir(), "normal"), ClusterID: "cluster", NodeID: "a", PeerNodeID: "b", Epoch: 1, Incarnation: "normal", Role: Leader}
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	newRestoreNative().register(t, a)
	if err := a.AppendRestoreRecords(context.Background(), []DomainMutation{{"namespace", []byte("tenant=bad")}}); err == nil {
		t.Fatal("ordinary inactive leader bypassed two-sided commit")
	}
	if a.Status().Last != 0 {
		t.Fatal("unauthorized offline append changed WAL")
	}
}

func TestWeightedOfflineAppendMustSealBeforeStartingRaft(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Directory: filepath.Join(t.TempDir(), "source"), ClusterID: "cluster", NodeID: "a", PeerNodeID: "raft:old", Epoch: 1, Incarnation: "old", Role: Follower, Weighted: true}
	source, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	err = source.Export(&image)
	closeErr := source.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	cfg.Directory = filepath.Join(t.TempDir(), "restored")
	cfg.Epoch, cfg.Incarnation, cfg.Role = 2, "restored", Leader
	if _, err = RestoreRecord(bytes.NewReader(image.Bytes()), cfg.Directory, RestoreOptions{NodeID: cfg.NodeID, PeerNodeID: cfg.PeerNodeID, Epoch: cfg.Epoch, Incarnation: cfg.Incarnation, Role: cfg.Role, AppendRecords: true}); err != nil {
		t.Fatal(err)
	}
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	native := newRestoreNative()
	native.register(t, a)
	if err = a.StartWeightedRaft(ctx, raft.Config{ClusterID: "new-group", NodeID: "a"}, func(context.Context, Status) error { return nil }); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unsealed restore started consensus: %v", err)
	}
	if err = a.AppendRestoreRecords(ctx, []DomainMutation{{"namespace", []byte("tenant=recovered")}}); err != nil {
		t.Fatal(err)
	}
	image.Reset()
	if err = a.Export(&image); err != nil {
		t.Fatal(err)
	}
	status, err := InspectRecord(bytes.NewReader(image.Bytes()))
	if err != nil || status.Consensus != "weighted-raft" || status.Applied != 1 || status.Active || status.Ready || native.values["namespace"]["tenant"] != "recovered" {
		t.Fatalf("sealed weighted restore: %+v / %v", status, err)
	}
}
