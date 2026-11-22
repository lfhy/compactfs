package authority

import (
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
)

func snapshotJournalFrame(t *testing.T, entry Entry) []byte {
	t.Helper()
	body, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	var frame [localSnapshotEntryFrameMax]byte
	binary.BigEndian.PutUint32(frame[:], uint32(len(body)))
	return append(frame[:], body...)
}

func syntheticSnapshotPayload(t *testing.T, version int, withJournal bool) []byte {
	t.Helper()
	domainBody := []byte(`{"synthetic":true}`)
	first := Entry{Sequence: 1, Epoch: 7, Incarnation: "generation", Domain: "alpha", Payload: []byte("one")}
	first.Hash = entryHash(first)
	first.Decision = "commit"
	second := Entry{Sequence: 2, Epoch: 7, Incarnation: "generation", Domain: "alpha", Payload: []byte("two"), Previous: first.Hash}
	second.Hash = entryHash(second)
	second.Decision = "commit"
	journal := append(snapshotJournalFrame(t, first), snapshotJournalFrame(t, second)...)
	header := localSnapshotHeader{
		Format: localSnapshotFormat, Version: version,
		ClusterID: "cluster", NodeID: "meta-1", PeerNodeID: "raft:group", Incarnation: "generation", Epoch: 7,
		Consensus: "weighted-raft", RaftGeneration: 4, LastIncludedIndex: 6, LastIncludedTerm: 2,
		RaftCommit: 7, RaftApplied: 6,
		Authority: Status{
			Version: Version, ClusterID: "cluster", NodeID: "meta-1", PeerNodeID: "raft:group",
			Incarnation: "generation", Epoch: 7, Consensus: "weighted-raft",
			Last: 2, Committed: 2, Applied: 2, HeadHash: second.Hash,
			DomainApplied: map[string]uint64{"alpha": 2},
		},
		Domains:     []localSnapshotDomainHeader{{Domain: "alpha", Applied: 2, Length: int64(len(domainBody)), Checksum: payloadChecksum(domainBody)}},
		DomainBytes: int64(len(domainBody)),
	}
	if withJournal {
		header.JournalEntries = 2
		header.JournalBytes = int64(len(journal))
		header.JournalChecksum = payloadChecksum(journal)
	} else {
		journal = nil
	}
	return encodeSyntheticSnapshot(t, header, journal, domainBody)
}

func encodeSyntheticSnapshot(t *testing.T, header localSnapshotHeader, journal, domains []byte) []byte {
	t.Helper()
	header.Checksum = localSnapshotChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	result := make([]byte, 12+len(body)+len(journal)+len(domains))
	copy(result[:8], localSnapshotMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], journal)
	copy(result[12+len(body)+len(journal):], domains)
	return result
}

func TestLocalSnapshotJournalRoundTripAndLegacyVersion(t *testing.T) {
	current := syntheticSnapshotPayload(t, localSnapshotVersion, true)
	header, domains, journal, err := decodeLocalSnapshot(current)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotVersion || header.JournalEntries != 2 || header.JournalBytes <= 0 ||
		len(journal) != 2 || journal[0].Sequence != 1 || journal[1].Previous != journal[0].Hash ||
		journal[1].Decision != "commit" || len(domains) != 1 || domains[0].Domain != "alpha" {
		t.Fatalf("decoded v2 header=%+v domains=%+v journal=%+v", header, domains, journal)
	}

	legacy := syntheticSnapshotPayload(t, localSnapshotLegacyVersion, false)
	header, domains, journal, err = decodeLocalSnapshot(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotLegacyVersion || header.JournalEntries != 0 || header.JournalBytes != 0 ||
		header.JournalChecksum != "" || journal != nil || len(domains) != 1 || domains[0].Domain != "alpha" {
		t.Fatalf("decoded v1 header=%+v domains=%+v journal=%+v", header, domains, journal)
	}
}

func TestLocalSnapshotJournalRejectsCorruption(t *testing.T) {
	payload := syntheticSnapshotPayload(t, localSnapshotVersion, true)
	header, _, _, err := decodeLocalSnapshot(payload)
	if err != nil {
		t.Fatal(err)
	}
	journalOffset := 12
	headerBody, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	journalOffset += len(headerBody)
	domainOffset := journalOffset + int(header.JournalBytes)

	for name, testcase := range map[string]struct {
		header  localSnapshotHeader
		journal []byte
		domains []byte
	}{
		"journal checksum": {
			header: header, journal: append([]byte(nil), payload[journalOffset:domainOffset]...),
			domains: payload[domainOffset:],
		},
		"truncated journal": {
			header: header, journal: append([]byte(nil), payload[journalOffset:domainOffset-1]...),
			domains: payload[domainOffset:],
		},
		"trailing journal data": {
			header: header, journal: append(append([]byte(nil), payload[journalOffset:domainOffset]...), 0),
			domains: payload[domainOffset:],
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := testcase.header
			if name == "journal checksum" {
				candidate.JournalChecksum = strings.Repeat("0", 32)
			}
			if name == "trailing journal data" {
				candidate.JournalBytes++
				candidate.JournalChecksum = payloadChecksum(testcase.journal)
			}
			if _, _, _, err := decodeLocalSnapshot(encodeSyntheticSnapshot(t, candidate, testcase.journal, testcase.domains)); err == nil {
				t.Fatal("corrupt journal was accepted")
			}
		})
	}

	t.Run("missing journal fields", func(t *testing.T) {
		candidate := header
		candidate.JournalEntries, candidate.JournalBytes, candidate.JournalChecksum = 0, 0, ""
		if _, _, _, err := decodeLocalSnapshot(encodeSyntheticSnapshot(t, candidate, payload[journalOffset:domainOffset], payload[domainOffset:])); err == nil {
			t.Fatal("v2 snapshot without journal fields was accepted")
		}
	})
	t.Run("legacy journal fields", func(t *testing.T) {
		legacy := syntheticSnapshotPayload(t, localSnapshotLegacyVersion, false)
		legacyHeader, _, _, err := decodeLocalSnapshot(legacy)
		if err != nil {
			t.Fatal(err)
		}
		legacyHeader.JournalEntries = 1
		if _, _, _, err := decodeLocalSnapshot(encodeSyntheticSnapshot(t, legacyHeader, nil, []byte(`{"synthetic":true}`))); err == nil {
			t.Fatal("legacy snapshot with journal fields was accepted")
		}
	})
	t.Run("count mismatch", func(t *testing.T) {
		candidate := header
		candidate.JournalEntries++
		if _, _, _, err := decodeLocalSnapshot(encodeSyntheticSnapshot(t, candidate, payload[journalOffset:domainOffset], payload[domainOffset:])); err == nil {
			t.Fatal("journal count mismatch was accepted")
		}
	})
	t.Run("head mismatch", func(t *testing.T) {
		candidate := header
		candidate.Authority.HeadHash = strings.Repeat("f", 32)
		if _, _, _, err := decodeLocalSnapshot(encodeSyntheticSnapshot(t, candidate, payload[journalOffset:domainOffset], payload[domainOffset:])); err == nil {
			t.Fatal("journal head mismatch was accepted")
		}
	})
	t.Run("empty magic", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		copy(candidate[:8], "BADMAGIC")
		if _, _, _, err := decodeLocalSnapshot(candidate); err == nil {
			t.Fatal("bad magic was accepted")
		}
	})
}

func TestLocalSnapshotJournalFrameBounds(t *testing.T) {
	entry := Entry{Sequence: 1, Epoch: 1, Incarnation: "i", Domain: "d"}
	entry.Hash = entryHash(entry)
	entry.Decision = "commit"
	stream := snapshotJournalFrame(t, entry)
	if _, err := decodeSnapshotJournal(stream, 1, int64(len(stream))); err != nil {
		t.Fatal(err)
	}
	for name, testcase := range map[string]struct {
		stream []byte
		count  int64
		size   int64
	}{
		"short frame":       {stream: stream[:3], count: 1, size: 3},
		"zero entry length": {stream: []byte{0, 0, 0, 0}, count: 1, size: 4},
		"trailing bytes":    {stream: append(append([]byte(nil), stream...), 0), count: 1, size: int64(len(stream) + 1)},
		"wrong count":       {stream: stream, count: 2, size: int64(len(stream))},
		"negative count":    {stream: stream, count: -1, size: int64(len(stream))},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeSnapshotJournal(testcase.stream, testcase.count, testcase.size); err == nil {
				t.Fatal("invalid journal frame was accepted")
			}
		})
	}
}
