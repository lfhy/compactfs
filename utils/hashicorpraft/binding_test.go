package hashicorpraft

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func TestConfigurationDigestIsCanonicalAndBindsEveryStaticField(t *testing.T) {
	first := raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "node-a", Address: "127.0.0.1:1001"},
		{Suffrage: raft.Voter, ID: "node-b", Address: "127.0.0.1:1002"},
	}}
	reordered := raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "node-b", Address: "127.0.0.1:1002"},
		{Suffrage: raft.Voter, ID: "node-a", Address: "127.0.0.1:1001"},
	}}
	firstDigest, err := configurationDigest(first)
	if err != nil {
		t.Fatal(err)
	}
	reorderedDigest, err := configurationDigest(reordered)
	if err != nil {
		t.Fatal(err)
	}
	if firstDigest == "" || firstDigest != reorderedDigest {
		t.Fatalf("digest is not order independent: first=%q reordered=%q", firstDigest, reorderedDigest)
	}

	mutations := []struct {
		name   string
		mutate func(*raft.Configuration)
	}{
		{"id", func(configuration *raft.Configuration) { configuration.Servers[0].ID = "node-c" }},
		{"address", func(configuration *raft.Configuration) { configuration.Servers[0].Address = "127.0.0.1:2001" }},
		{"suffrage", func(configuration *raft.Configuration) { configuration.Servers[0].Suffrage = raft.Nonvoter }},
		{"remove", func(configuration *raft.Configuration) { configuration.Servers = configuration.Servers[:1] }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			configuration := first
			configuration.Servers = append([]raft.Server(nil), first.Servers...)
			tc.mutate(&configuration)
			digest, err := configurationDigest(configuration)
			if tc.name == "suffrage" {
				if err == nil {
					t.Fatalf("non-voter configuration digest=%q, want rejection", digest)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if digest == firstDigest {
				t.Fatalf("mutating %s did not change digest", tc.name)
			}
		})
	}

	duplicateID := raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "node-a", Address: "127.0.0.1:1001"},
		{Suffrage: raft.Voter, ID: "node-a", Address: "127.0.0.1:1002"},
	}}
	if _, err := configurationDigest(duplicateID); err == nil {
		t.Fatal("duplicate server id produced a digest")
	}
	duplicateAddress := raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "node-a", Address: "127.0.0.1:1001"},
		{Suffrage: raft.Voter, ID: "node-b", Address: "127.0.0.1:1001"},
	}}
	if _, err := configurationDigest(duplicateAddress); err == nil {
		t.Fatal("duplicate server address produced a digest")
	}
}

func TestStaticConfigurationLogStoreAcceptsOnlyBoundVoters(t *testing.T) {
	store, err := raftstore.Open(filepath.Join(t.TempDir(), "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	identity := snapshotTestIdentity("node-1")
	bound := newStaticConfigurationLogStore(store, identity, nil, nil)
	good := raftConfiguration([]Member{{ID: "node-1", Address: "local"}})
	wrong := raftConfiguration([]Member{{ID: "node-1", Address: "127.0.0.1:54321"}})

	if err := bound.StoreLog(&raft.Log{
		Index: 1, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(good),
	}); err != nil {
		t.Fatalf("store bound configuration: %v", err)
	}
	if last, err := bound.LastIndex(); err != nil || last != 1 {
		t.Fatalf("last=%d err=%v", last, err)
	}

	if err := bound.StoreLog(&raft.Log{
		Index: 2, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(wrong),
	}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("wrong configuration err=%v", err)
	}
	if last, err := bound.LastIndex(); err != nil || last != 1 {
		t.Fatalf("wrong configuration persisted: last=%d err=%v", last, err)
	}

	if err := bound.StoreLog(&raft.Log{
		Index: 2, Term: 1, Type: raft.LogAddPeerDeprecated, Data: []byte("legacy"),
	}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("deprecated membership err=%v", err)
	}
	if last, err := bound.LastIndex(); err != nil || last != 1 {
		t.Fatalf("deprecated membership persisted: last=%d err=%v", last, err)
	}

	// StoreLogs is the AppendEntries batch path. A rejected configuration must
	// prevent earlier entries in the same batch from being partially stored.
	if err := bound.StoreLogs([]*raft.Log{
		{Index: 2, Term: 1, Type: raft.LogCommand, Data: []byte("must-not-persist")},
		{Index: 3, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(wrong)},
	}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("batch wrong configuration err=%v", err)
	}
	if last, err := bound.LastIndex(); err != nil || last != 1 {
		t.Fatalf("batch partially persisted: last=%d err=%v", last, err)
	}

	if err := bound.StoreLog(&raft.Log{
		Index: 2, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(good),
	}); err != nil {
		t.Fatalf("store reordered equivalent configuration: %v", err)
	}
	if err := bound.StoreLog(&raft.Log{
		Index: 3, Term: 1, Type: raft.LogConfiguration, Data: []byte{0xff, 0x00},
	}); err == nil {
		t.Fatal("malformed configuration was accepted")
	}
}

func TestStaticConfigurationValidationScansHistoricalReads(t *testing.T) {
	store, err := raftstore.Open(filepath.Join(t.TempDir(), "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	identity := snapshotTestIdentity("node-1")
	wrong := raftConfiguration([]Member{{ID: "node-1", Address: "127.0.0.1:54321"}})
	good := raftConfiguration([]Member{{ID: "node-1", Address: "local"}})
	for index, configuration := range []raft.Configuration{good, wrong, good} {
		if err := store.StoreLog(&raft.Log{
			Index: uint64(index + 1), Term: 1, Type: raft.LogConfiguration,
			Data: raft.EncodeConfiguration(configuration),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := validateDurableConfigurations(store, identity, 0, nil, nil); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("historical wrong configuration err=%v", err)
	}
}

func TestDecodeStaticConfigurationRejectsMalformedAndNonCanonicalData(t *testing.T) {
	configuration := raftConfiguration([]Member{{ID: "node-1", Address: "local"}})
	canonical := raft.EncodeConfiguration(configuration)
	got, err := decodeStaticConfiguration(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if !sameConfiguration(got, configuration) {
		t.Fatalf("configuration=%+v", got)
	}

	for name, raw := range map[string][]byte{
		"malformed":             {0xff, 0x00},
		"trailing":              append(append([]byte(nil), canonical...), 0),
		"empty":                 nil,
		"non-canonical-array":   {0x91, 0x80},
		"non-canonical-map-key": append([]byte{0x81, 0xa1, 0x78, 0xc0}, canonical[1:]...),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeStaticConfiguration(raw); err == nil {
				t.Fatalf("malformed configuration %x was accepted", raw)
			}
		})
	}
}

func TestDurableConfigurationCoverageUsesActualIndices(t *testing.T) {
	const maximum = ^uint64(0)
	for _, tc := range []struct {
		name    string
		logs    []uint64
		cut     uint64
		missing bool
	}{
		{"prefix-covered", []uint64{6}, 5, false},
		{"prefix-missing-above-cut", []uint64{7}, 5, true},
		{"middle-covered", []uint64{1, 6}, 5, false},
		{"middle-missing-above-cut", []uint64{1, 7}, 5, true},
		{"largest-covered-gap", []uint64{1, maximum}, maximum - 1, false},
		{"adjacent-at-maximum", []uint64{maximum - 1, maximum}, maximum - 2, false},
		{"snapshot-only", nil, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := raftstore.Open(filepath.Join(t.TempDir(), "raft.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			for _, index := range tc.logs {
				if err := store.StoreLog(&raft.Log{Index: index, Term: 1, Type: raft.LogCommand}); err != nil {
					t.Fatal(err)
				}
			}
			err = validateDurableConfigurations(store, snapshotTestIdentity("node-1"), tc.cut, nil, nil)
			if tc.missing {
				if !errors.Is(err, ErrConfiguration) || !errors.Is(err, raft.ErrLogNotFound) {
					t.Fatalf("uncovered gap err=%v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDurableConfigurationScanPreservesNonMissingStoreError(t *testing.T) {
	store, err := raftstore.Open(filepath.Join(t.TempDir(), "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	err = validateDurableConfigurations(store, snapshotTestIdentity("node-1"), ^uint64(0), nil, nil)
	if !errors.Is(err, ErrConfiguration) || errors.Is(err, raft.ErrLogNotFound) || err == nil {
		t.Fatalf("closed store was hidden by cut: %v", err)
	}
}
