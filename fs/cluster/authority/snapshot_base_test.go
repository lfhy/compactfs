package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

type snapshotBaseTestMutation struct {
	Domain   string
	Decision string
	Value    string
}

type snapshotBaseCancelAfter struct {
	context.Context
	remaining int
}

func (c *snapshotBaseCancelAfter) Err() error {
	if c.remaining <= 0 {
		return context.Canceled
	}
	c.remaining--
	return c.Context.Err()
}

func snapshotBaseTestConfig(root, node string) Config {
	cfg := localSnapshotAuthorityConfig(root)
	cfg.NodeID = node
	return cfg
}

func snapshotBaseTestPayload(t *testing.T, cfg Config, sourceNode string, entries []snapshotBaseTestMutation, domains []string) []byte {
	t.Helper()
	if len(entries) == 0 {
		t.Fatal("snapshot base test requires entries")
	}
	journal := make([]Entry, 0, len(entries))
	watermarks := make(map[string]uint64, len(domains))
	previous := ""
	for index, mutation := range entries {
		entry := Entry{
			Sequence: uint64(index + 1), Epoch: cfg.Epoch, Incarnation: cfg.Incarnation,
			Domain: mutation.Domain, Payload: []byte(mutation.Value), Previous: previous,
		}
		entry.Hash = entryHash(entry)
		entry.Decision = mutation.Decision
		if mutation.Decision != "commit" && mutation.Decision != "abort" {
			t.Fatalf("invalid decision %q", mutation.Decision)
		}
		if mutation.Decision == "commit" {
			if _, exists := watermarks[mutation.Domain]; !exists {
				watermarks[mutation.Domain] = 0
			}
			watermarks[mutation.Domain] = entry.Sequence
		}
		previous = entry.Hash
		journal = append(journal, entry)
	}
	domains = append([]string(nil), domains...)
	for domain := range watermarks {
		found := false
		for _, candidate := range domains {
			if candidate == domain {
				found = true
				break
			}
		}
		if !found {
			domains = append(domains, domain)
		}
	}
	sort.Strings(domains)
	var stream bytes.Buffer
	var payloads []byte
	var headers []localSnapshotDomainHeader
	for _, domain := range domains {
		body := []byte(fmt.Sprintf(`{"domain":%q,"applied":%d}`, domain, watermarks[domain]))
		headers = append(headers, localSnapshotDomainHeader{
			Domain: domain, Applied: watermarks[domain], Length: int64(len(body)), Checksum: payloadChecksum(body),
		})
		payloads = append(payloads, body...)
	}
	for _, entry := range journal {
		stream.Write(snapshotJournalFrame(t, entry))
	}
	header := localSnapshotHeader{
		Format: localSnapshotFormat, Version: localSnapshotVersion,
		ClusterID: cfg.ClusterID, NodeID: sourceNode, PeerNodeID: cfg.PeerNodeID,
		Incarnation: cfg.Incarnation, Epoch: cfg.Epoch, Consensus: "weighted-raft",
		RaftGeneration: 9, LastIncludedIndex: uint64(len(journal)), LastIncludedTerm: 4,
		RaftCommit: uint64(len(journal)) + 2, RaftApplied: uint64(len(journal)),
		JournalEntries: int64(len(journal)), JournalBytes: int64(stream.Len()), JournalChecksum: payloadChecksum(stream.Bytes()),
		Domains: headers, DomainBytes: int64(len(payloads)),
		Authority: Status{
			Version: Version, ClusterID: cfg.ClusterID, NodeID: sourceNode, PeerNodeID: cfg.PeerNodeID,
			Incarnation: cfg.Incarnation, Epoch: cfg.Epoch, Role: Follower, Consensus: "weighted-raft",
			Last: uint64(len(journal)), Committed: uint64(len(journal)), Applied: uint64(len(journal)),
			HeadHash: previous, DomainApplied: watermarks,
		},
	}
	return encodeSyntheticSnapshot(t, header, stream.Bytes(), payloads)
}

func snapshotBaseTestSnapshot(t *testing.T, payload []byte) raft.Snapshot {
	t.Helper()
	header, _, _, err := decodeLocalSnapshot(payload)
	if err != nil {
		t.Fatal(err)
	}
	return raft.Snapshot{
		Generation: header.RaftGeneration, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.RaftCommit,
		Applied: header.RaftApplied, Payload: payload,
	}
}

func snapshotBaseTestMutations(count int) []snapshotBaseTestMutation {
	domains := []string{"alpha", "beta"}
	entries := make([]snapshotBaseTestMutation, 0, count)
	for index := 0; index < count; index++ {
		decision := "commit"
		if index%97 == 0 {
			decision = "abort"
		}
		entries = append(entries, snapshotBaseTestMutation{
			Domain: domains[index%len(domains)], Decision: decision, Value: fmt.Sprintf("value-%04d", index+1),
		})
	}
	return entries
}

func snapshotBaseTestPayloadParts(t *testing.T, payload []byte) (localSnapshotHeader, []byte, []byte) {
	t.Helper()
	header, _, _, err := decodeLocalSnapshot(payload)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	journalStart := 12 + len(body)
	journalEnd := journalStart + int(header.JournalBytes)
	return header, payload[journalStart:journalEnd], payload[journalEnd:]
}

func TestInstallSnapshotBaseFromCapturedAuthorityAndRetainBackup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sourceNode := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	commitLocalSnapshotValue(t, ctx, sourceNode.authority, "alpha", "one")
	commitLocalSnapshotValue(t, ctx, sourceNode.authority, "beta", "two")
	waitLocalSnapshotApplied(t, ctx, sourceNode.authority, 2)
	first, err := sourceNode.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	commitLocalSnapshotValue(t, ctx, sourceNode.authority, "alpha", "three")
	commitLocalSnapshotValue(t, ctx, sourceNode.authority, "beta", "four")
	waitLocalSnapshotApplied(t, ctx, sourceNode.authority, 4)
	second, err := sourceNode.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = sourceNode.authority.Close(); err != nil {
		t.Fatal(err)
	}

	destination := snapshotBaseTestConfig(t.TempDir(), "different-source-node")
	destination.Directory = filepath.Join(filepath.Dir(destination.Directory), "restored", "authority")
	restored, err := OpenWithSnapshot(ctx, destination, &first)
	if err != nil {
		t.Fatal(err)
	}
	if err = restored.Close(); err != nil {
		t.Fatal(err)
	}
	if sourceNode.authority.cfg.NodeID == destination.NodeID {
		t.Fatal("fixture requires different source and destination NodeIDs")
	}
	target := filepath.Join(destination.Directory, filename)
	status, err := inspectSnapshotFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if status.NodeID != destination.NodeID || status.PeerNodeID != destination.PeerNodeID ||
		status.Last != 2 || status.Committed != 2 || status.Applied != 2 || status.Active || status.Ready || status.Pending {
		t.Fatalf("unexpected installed base: %+v", status)
	}
	oldTarget, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := InstallSnapshotBase(ctx, destination, second)
	if err != nil {
		t.Fatal(err)
	}
	if backup == "" {
		t.Fatal("replacing a behind authority base did not retain a backup")
	}
	if err = validateBackupName(target, backup, "backup"); err != nil {
		t.Fatal(err)
	}
	newTarget, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	backupInfo, err := os.Stat(backup)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(oldTarget, newTarget) {
		t.Fatal("authority target was not atomically replaced")
	}
	if !os.SameFile(oldTarget, backupInfo) {
		t.Fatal("backup is not a hard link to the previous authority inode")
	}
	backupStatus, err := inspectSnapshotFile(backup)
	if err != nil {
		t.Fatal(err)
	}
	if backupStatus.Last != 2 || backupStatus.NodeID != destination.NodeID {
		t.Fatalf("backup changed the old base: %+v", backupStatus)
	}

	reopened, err := Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	status = reopened.Status()
	if status.Last != 4 || status.Committed != 4 || status.Applied != 4 || status.NodeID != destination.NodeID {
		t.Fatalf("reopened installed base=%+v", status)
	}
	for sequence, want := range []string{"one", "two", "three", "four"} {
		entry, err := reopened.getEntry(uint64(sequence + 1))
		if err != nil {
			t.Fatal(err)
		}
		var value localSnapshotTestValue
		if err = json.Unmarshal(entry.Payload, &value); err != nil {
			t.Fatal(err)
		}
		if value.Marker != uint64(sequence+1) || value.Value != want {
			t.Fatalf("entry %d value=%+v want=%q", sequence+1, value, want)
		}
	}
	if err = reopened.Close(); err != nil {
		t.Fatal(err)
	}
	backup, err = InstallSnapshotBase(ctx, destination, second)
	if err != nil {
		t.Fatal(err)
	}
	if backup != "" {
		t.Fatalf("idempotent exact-cut install created backup %q", backup)
	}
	unchanged, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(newTarget, unchanged) {
		t.Fatal("idempotent exact-cut install replaced the target")
	}
}

func TestInstallSnapshotBaseRejectsAheadDivergedAndUntrustedPrefixes(t *testing.T) {
	ctx := context.Background()
	cfg := snapshotBaseTestConfig(t.TempDir(), "installer")
	sourceNode := "snapshot-source"
	entries := snapshotBaseTestMutations(4)
	firstPayload := snapshotBaseTestPayload(t, cfg, sourceNode, entries[:2], []string{"alpha", "beta"})
	first := snapshotBaseTestSnapshot(t, firstPayload)
	secondPayload := snapshotBaseTestPayload(t, cfg, sourceNode, entries, []string{"alpha", "beta"})
	second := snapshotBaseTestSnapshot(t, secondPayload)

	t.Run("ahead target", func(t *testing.T) {
		directory := t.TempDir()
		local := cfg
		local.Directory = directory
		if _, err := InstallSnapshotBase(ctx, local, second); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(directory, filename)
		before, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := InstallSnapshotBase(ctx, local, first); err == nil || !strings.Contains(err.Error(), "ahead") {
			t.Fatalf("ahead snapshot error=%v", err)
		}
		after, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("ahead snapshot changed the target")
		}
	})

	t.Run("divergent retained prefix", func(t *testing.T) {
		directory := t.TempDir()
		local := cfg
		local.Directory = directory
		if _, err := InstallSnapshotBase(ctx, local, first); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(directory, filename)
		before, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		divergentEntries := append([]snapshotBaseTestMutation(nil), entries...)
		divergentEntries[0].Value = "different-first-entry"
		divergentPayload := snapshotBaseTestPayload(t, local, sourceNode, divergentEntries, []string{"alpha", "beta"})
		divergent := snapshotBaseTestSnapshot(t, divergentPayload)
		if _, err := InstallSnapshotBase(ctx, local, divergent); err == nil || !strings.Contains(err.Error(), "entry 1 differs") {
			t.Fatalf("divergent prefix error=%v", err)
		}
		after, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("divergent snapshot changed the target")
		}
		entries, err := os.ReadDir(directory)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.Contains(entry.Name(), ".backup-") {
				t.Fatalf("divergent prefix created backup %q", entry.Name())
			}
		}
	})
}

func TestInstallSnapshotBaseRejectsUntrustedImagesWithoutPublishing(t *testing.T) {
	cfg := snapshotBaseTestConfig(t.TempDir(), "installer")
	const sourceNode = "snapshot-source"
	basePayload := snapshotBaseTestPayload(t, cfg, sourceNode, snapshotBaseTestMutations(3), []string{"alpha", "beta"})
	base := snapshotBaseTestSnapshot(t, basePayload)
	header, journal, domains := snapshotBaseTestPayloadParts(t, basePayload)
	reencode := func(header localSnapshotHeader) []byte {
		return encodeSyntheticSnapshot(t, header, journal, domains)
	}
	badDomainWatermark := header
	badDomainWatermark.Domains = append([]localSnapshotDomainHeader(nil), header.Domains...)
	badDomainWatermark.Domains[0].Applied++
	activeSource := header
	activeSource.Authority.Active = true
	missingSource := header
	missingSource.Authority.NodeID = ""
	corrupt := append([]byte(nil), basePayload...)
	corrupt[len(corrupt)-1] ^= 0xff
	wrongRaftIndex := base
	wrongRaftIndex.LastIncludedIndex++

	cases := []struct {
		name     string
		cfg      Config
		snapshot raft.Snapshot
	}{
		{name: "corrupt domain bytes", cfg: cfg, snapshot: raft.Snapshot{Generation: base.Generation, LastIncludedIndex: base.LastIncludedIndex, LastIncludedTerm: base.LastIncludedTerm, Commit: base.Commit, Applied: base.Applied, Payload: corrupt}},
		{name: "wrong raft prefix", cfg: cfg, snapshot: wrongRaftIndex},
		{name: "wrong cluster", cfg: func() Config { value := cfg; value.ClusterID = "other"; return value }(), snapshot: base},
		{name: "wrong incarnation", cfg: func() Config { value := cfg; value.Incarnation = "other"; return value }(), snapshot: base},
		{name: "wrong epoch", cfg: func() Config { value := cfg; value.Epoch++; return value }(), snapshot: base},
		{name: "wrong domain watermark", cfg: cfg, snapshot: raft.Snapshot{Generation: base.Generation, LastIncludedIndex: base.LastIncludedIndex, LastIncludedTerm: base.LastIncludedTerm, Commit: base.Commit, Applied: base.Applied, Payload: reencode(badDomainWatermark)}},
		{name: "dynamic source state", cfg: cfg, snapshot: raft.Snapshot{Generation: base.Generation, LastIncludedIndex: base.LastIncludedIndex, LastIncludedTerm: base.LastIncludedTerm, Commit: base.Commit, Applied: base.Applied, Payload: reencode(activeSource)}},
		{name: "empty source authority", cfg: cfg, snapshot: raft.Snapshot{Generation: base.Generation, LastIncludedIndex: base.LastIncludedIndex, LastIncludedTerm: base.LastIncludedTerm, Commit: base.Commit, Applied: base.Applied, Payload: reencode(missingSource)}},
		{name: "legacy snapshot", cfg: cfg, snapshot: raft.Snapshot{Generation: 4, LastIncludedIndex: 2, LastIncludedTerm: 2, Commit: 7, Applied: 2, Payload: syntheticSnapshotPayload(t, localSnapshotLegacyVersion, false)}},
	}
	for _, testcase := range cases {
		t.Run(testcase.name, func(t *testing.T) {
			directory := t.TempDir()
			local := testcase.cfg
			local.Directory = directory
			if _, err := InstallSnapshotBase(context.Background(), local, testcase.snapshot); err == nil {
				t.Fatal("untrusted snapshot was installed")
			}
			if _, err := os.Lstat(filepath.Join(directory, filename)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("untrusted snapshot left a target: %v", err)
			}
		})
	}
}

func TestInstallSnapshotBaseLargeJournalWithAbortAndCancellation(t *testing.T) {
	const count = 1025
	cfg := snapshotBaseTestConfig(t.TempDir(), "installer")
	payload := snapshotBaseTestPayload(t, cfg, "snapshot-source", snapshotBaseTestMutations(count), []string{"alpha", "beta"})
	snapshot := snapshotBaseTestSnapshot(t, payload)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	directory := t.TempDir()
	local := cfg
	local.Directory = directory
	if _, err := InstallSnapshotBase(cancelled, local, snapshot); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled install error=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(directory, filename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled install published a target: %v", err)
	}

	midCancel := &snapshotBaseCancelAfter{Context: context.Background(), remaining: 2}
	if _, err := InstallSnapshotBase(midCancel, local, snapshot); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-install cancellation error=%v", err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != authorityEngineFile {
		t.Fatalf("mid-install cancellation left unexpected artifacts: %v", entries)
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil || !exists || identity != engineIdentityFor(weightedConsensusEngine) {
		t.Fatalf("mid-install marker=%+v exists=%t err=%v", identity, exists, err)
	}

	if _, err := InstallSnapshotBase(context.Background(), local, snapshot); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(local)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	status := restored.Status()
	if status.Last != count || status.Committed != count || status.Applied != count {
		t.Fatalf("large installed status=%+v", status)
	}
	aborts := 0
	for sequence := uint64(1); sequence <= count; sequence++ {
		entry, err := restored.getEntry(sequence)
		if err != nil {
			t.Fatal(err)
		}
		if entry.Decision == "abort" {
			aborts++
		}
	}
	if aborts == 0 {
		t.Fatal("large journal fixture has no abort decisions")
	}
}
