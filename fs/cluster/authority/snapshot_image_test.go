package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func neutralSnapshotImageFixture(t *testing.T) AuthoritySnapshotImage {
	t.Helper()
	_, image, err := decodeLocalSnapshotImage(readWeightedSnapshotGolden(t))
	if err != nil {
		t.Fatal(err)
	}
	return image
}

func cloneAuthoritySnapshotImage(image AuthoritySnapshotImage) AuthoritySnapshotImage {
	image.DomainApplied = cloneDomainApplied(image.DomainApplied)
	image.Journal = cloneSnapshotEntries(image.Journal)
	image.Domains = cloneSnapshotDomains(image.Domains)
	image.Fence = cloneMigrationFence(image.Fence)
	image.FenceControl = cloneSnapshotFenceControl(image.FenceControl)
	return image
}

func encodeNeutralImageForTest(t *testing.T, image AuthoritySnapshotImage) []byte {
	t.Helper()
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func neutralSectionOffsets(t *testing.T, payload []byte) (snapshotImageHeader, int, int) {
	t.Helper()
	if len(payload) < 12 || string(payload[:8]) != snapshotImageMagic {
		t.Fatal("neutral image fixture has invalid magic")
	}
	headerLength := int(binary.BigEndian.Uint32(payload[8:12]))
	if headerLength <= 0 || 12+headerLength > len(payload) {
		t.Fatal("neutral image fixture has invalid header length")
	}
	header, err := decodeSnapshotImageHeader(payload[12 : 12+headerLength])
	if err != nil {
		t.Fatal(err)
	}
	journalOffset := 12 + headerLength
	journalEnd := journalOffset + int(header.JournalBytes)
	if journalEnd > len(payload) {
		t.Fatal("neutral image fixture has invalid journal length")
	}
	return header, journalOffset, journalEnd
}

func rebuildNeutralImage(t *testing.T, header snapshotImageHeader, journal, domains []byte) []byte {
	t.Helper()
	header.JournalBytes = int64(len(journal))
	header.JournalChecksum = payloadChecksum(journal)
	header.DomainBytes = int64(len(domains))
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	return packNeutralImage(t, body, journal, domains)
}

func packNeutralImage(t *testing.T, body, journal, domains []byte) []byte {
	t.Helper()
	result := make([]byte, 12+len(body)+len(journal)+len(domains))
	copy(result[:8], snapshotImageMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], journal)
	copy(result[12+len(body)+len(journal):], domains)
	return result
}

func rewriteNeutralHeader(t *testing.T, payload []byte, mutate func(*snapshotImageHeader)) []byte {
	t.Helper()
	header, journalOffset, journalEnd := neutralSectionOffsets(t, payload)
	mutate(&header)
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	result := make([]byte, 12+len(body)+len(payload)-journalOffset)
	copy(result[:8], snapshotImageMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], payload[journalOffset:journalEnd])
	copy(result[12+len(body)+journalEnd-journalOffset:], payload[journalEnd:])
	return result
}

func expectNeutralImageDecodeError(t *testing.T, payload []byte) {
	t.Helper()
	if image, err := DecodeAuthoritySnapshotImage(payload); err == nil {
		t.Fatalf("invalid neutral image was accepted: %+v", image)
	}
}

func TestAuthoritySnapshotImageAllowsZeroAppliedDomainImage(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	image.Domains = append(image.Domains, SnapshotDomain{
		Version: SnapshotDomainVersion, Domain: "zeta", Applied: 0, Payload: []byte("empty-domain-state"),
	})
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatal(err)
	}
	payload := encodeNeutralImageForTest(t, image)
	decoded, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Domains) != 3 || decoded.Domains[2].Domain != "zeta" || decoded.Domains[2].Applied != 0 {
		t.Fatalf("zero-applied domain image did not round-trip: %+v", decoded.Domains)
	}
}

func TestAuthoritySnapshotImageDomainCountBoundary(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	for index := len(image.Domains); index < snapshotImageMaxDomains; index++ {
		image.Domains = append(image.Domains, SnapshotDomain{
			Version: SnapshotDomainVersion, Domain: fmt.Sprintf("zero-%02d", index), Applied: 0,
		})
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatalf("64-domain image rejected: %v", err)
	}
	image.Domains = append(image.Domains, SnapshotDomain{
		Version: SnapshotDomainVersion, Domain: "zero-overflow", Applied: 0,
	})
	if err := ValidateAuthoritySnapshotImage(image); err == nil {
		t.Fatal("65-domain image was accepted")
	}
}

func TestAuthoritySnapshotImageRejectsIllegalCuts(t *testing.T) {
	base := neutralSnapshotImageFixture(t)
	tests := map[string]func(*AuthoritySnapshotImage){
		"authority version": func(image *AuthoritySnapshotImage) { image.AuthorityVersion++ },
		"cluster identity":  func(image *AuthoritySnapshotImage) { image.ClusterID = "" },
		"source node":       func(image *AuthoritySnapshotImage) { image.SourceNodeID = "" },
		"source epoch":      func(image *AuthoritySnapshotImage) { image.SourceEpoch = 0 },
		"unstable last":     func(image *AuthoritySnapshotImage) { image.Last-- },
		"unstable commit":   func(image *AuthoritySnapshotImage) { image.Committed-- },
		"empty head":        func(image *AuthoritySnapshotImage) { image.HeadHash = "" },
		"empty journal":     func(image *AuthoritySnapshotImage) { image.Journal = nil },
		"journal count":     func(image *AuthoritySnapshotImage) { image.Journal = image.Journal[:2] },
		"journal sequence":  func(image *AuthoritySnapshotImage) { image.Journal[1].Sequence = 4 },
		"journal previous":  func(image *AuthoritySnapshotImage) { image.Journal[2].Previous = strings.Repeat("f", 32) },
		"journal epoch":     func(image *AuthoritySnapshotImage) { image.Journal[0].Epoch = base.SourceEpoch + 1 },
		"journal decision":  func(image *AuthoritySnapshotImage) { image.Journal[2].Decision = "unknown" },
		"journal head":      func(image *AuthoritySnapshotImage) { image.HeadHash = strings.Repeat("f", 32) },
		"journal watermark": func(image *AuthoritySnapshotImage) { image.DomainApplied["alpha"] = 2 },
		"future watermark":  func(image *AuthoritySnapshotImage) { image.DomainApplied["future"] = 2 },
		"missing domain": func(image *AuthoritySnapshotImage) {
			image.Domains = image.Domains[:1]
		},
		"domain watermark": func(image *AuthoritySnapshotImage) { image.Domains[1].Applied = 1 },
		"domain order": func(image *AuthoritySnapshotImage) {
			image.Domains[0], image.Domains[1] = image.Domains[1], image.Domains[0]
		},
		"duplicate domain": func(image *AuthoritySnapshotImage) {
			image.Domains[1].Domain = image.Domains[0].Domain
		},
		"empty domain":   func(image *AuthoritySnapshotImage) { image.Domains[0].Domain = "" },
		"domain version": func(image *AuthoritySnapshotImage) { image.Domains[0].Version++ },
		"empty domain set": func(image *AuthoritySnapshotImage) {
			image.Domains = nil
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			image := cloneAuthoritySnapshotImage(base)
			mutate(&image)
			if err := ValidateAuthoritySnapshotImage(image); err == nil {
				t.Fatal("invalid image passed neutral validation")
			}
			if _, err := EncodeAuthoritySnapshotImage(image); err == nil {
				t.Fatal("invalid image passed neutral encoding")
			}
		})
	}
}

func TestAuthoritySnapshotImageCodecRejectsFramingAndCorruption(t *testing.T) {
	payload := readSnapshotTestdata(t, "neutral-cpfsaim1-v1.golden")
	header, journalOffset, journalEnd := neutralSectionOffsets(t, payload)
	domainOffset := journalEnd
	if journalOffset >= journalEnd || domainOffset >= len(payload) {
		t.Fatal("neutral golden has empty journal or domain sections")
	}

	t.Run("magic", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		copy(candidate[:8], "BADMAGIC")
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("zero header length", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		binary.BigEndian.PutUint32(candidate[8:12], 0)
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("oversized header length", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		binary.BigEndian.PutUint32(candidate[8:12], uint32(snapshotImageHeaderMax+1))
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("truncated header", func(t *testing.T) {
		expectNeutralImageDecodeError(t, payload[:journalOffset-1])
	})
	t.Run("header checksum", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		index := bytes.Index(candidate[12:journalOffset], []byte(`"source_node_id":"meta"`))
		if index < 0 {
			t.Fatal("source node field not found")
		}
		candidate[12+index+len(`"source_node_id":"m`)] ^= 1
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("unknown header format", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.Format = "unknown"
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("unknown image version", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.Version++
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("unknown authority version", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.AuthorityVersion++
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("zero source epoch", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.SourceEpoch = 0
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("unstable cut", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.Committed--
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("journal checksum", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		candidate[journalOffset+5] ^= 1
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("journal count", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.JournalEntries--
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("journal size", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.JournalBytes--
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("journal frame length", func(t *testing.T) {
		journal := append([]byte(nil), payload[journalOffset:journalEnd]...)
		binary.BigEndian.PutUint32(journal[:4], 0)
		candidate := rebuildNeutralImage(t, header, journal, payload[domainOffset:])
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("domain checksum", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		candidate[domainOffset] ^= 1
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("domain bytes", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.DomainBytes--
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("domain watermark map", func(t *testing.T) {
		candidate := rewriteNeutralHeader(t, payload, func(header *snapshotImageHeader) {
			header.DomainApplied["beta"] = 1
		})
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("trailing byte", func(t *testing.T) {
		candidate := append(append([]byte(nil), payload...), 0)
		expectNeutralImageDecodeError(t, candidate)
	})
	t.Run("truncated domains", func(t *testing.T) {
		expectNeutralImageDecodeError(t, payload[:len(payload)-1])
	})
}

func TestSnapshotJournalAcceptsOnlyCanonicalRawEntryJSON(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	entry := image.Journal[0]
	raw, err := encodeLegacyCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	frame := func(body []byte) []byte {
		result := make([]byte, 4+len(body))
		binary.BigEndian.PutUint32(result[:4], uint32(len(body)))
		copy(result[4:], body)
		return result
	}
	rawFrame := frame(raw)
	decoded, err := decodeSnapshotJournal(rawFrame, 1, int64(len(rawFrame)))
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 1 || decoded[0].Hash != entry.Hash {
		t.Fatalf("raw entry frame decoded incorrectly: %+v", decoded)
	}

	envelope, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	envelopeFrame := frame(envelope)
	if _, err = decodeSnapshotJournal(envelopeFrame, 1, int64(len(envelopeFrame))); err == nil {
		t.Fatal("versioned command envelope was accepted in a snapshot journal")
	}

	noncanonical := append(append([]byte(nil), raw...), ' ')
	noncanonicalFrame := frame(noncanonical)
	if _, err = decodeSnapshotJournal(noncanonicalFrame, 1, int64(len(noncanonicalFrame))); err == nil {
		t.Fatal("noncanonical raw Entry JSON was accepted in a snapshot journal")
	}
	if _, err = decodeSnapshotJournal(rawFrame, int64(len(rawFrame))/(snapshotImageEntryFrameMax+1)+1, int64(len(rawFrame))); err == nil {
		t.Fatal("impossible journal record count was accepted before scanning")
	}
}

func TestWeightedSnapshotJournalRejectsCommandEnvelope(t *testing.T) {
	golden := readWeightedSnapshotGolden(t)
	header, image, err := decodeLocalSnapshotImage(golden)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := EncodeCommand(image.Journal[0])
	if err != nil {
		t.Fatal(err)
	}
	journal := make([]byte, 4+len(envelope))
	binary.BigEndian.PutUint32(journal[:4], uint32(len(envelope)))
	copy(journal[4:], envelope)

	headerBody, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	journalOffset := 12 + len(headerBody)
	domainOffset := journalOffset + int(header.JournalBytes)
	header.JournalEntries = 1
	header.JournalBytes = int64(len(journal))
	header.JournalChecksum = payloadChecksum(journal)
	header.Checksum = localSnapshotChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	result := make([]byte, 12+len(body)+len(journal)+len(golden[domainOffset:]))
	copy(result[:8], localSnapshotMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], journal)
	copy(result[12+len(body)+len(journal):], golden[domainOffset:])
	if _, _, _, err = decodeLocalSnapshot(result); err == nil {
		t.Fatal("CPFSAUS1 accepted a versioned command envelope as a journal record")
	}
}

func TestWeightedSnapshotImageRetainsStrictDomainWatermarkSet(t *testing.T) {
	golden := readWeightedSnapshotGolden(t)
	header, image, err := decodeLocalSnapshotImage(golden)
	if err != nil {
		t.Fatal(err)
	}
	headerBody, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	journalOffset := 12 + len(headerBody)
	domainOffset := journalOffset + int(header.JournalBytes)
	journal := golden[journalOffset:domainOffset]
	domains := golden[domainOffset:]

	image.DomainApplied["zeta"] = 0
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		t.Fatalf("neutral image rejected an extra zero-applied watermark: %v", err)
	}
	if _, err := encodeWeightedLocalSnapshot(image, weightedMetadataFromLocal(header)); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("weighted encoder did not retain strict domain set: %v", err)
	}

	header.Authority.DomainApplied["zeta"] = 0
	header.Checksum = localSnapshotChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	candidate := make([]byte, 12+len(body)+len(journal)+len(domains))
	copy(candidate[:8], localSnapshotMagic)
	binary.BigEndian.PutUint32(candidate[8:12], uint32(len(body)))
	copy(candidate[12:], body)
	copy(candidate[12+len(body):], journal)
	copy(candidate[12+len(body)+len(journal):], domains)
	if _, _, _, err := decodeLocalSnapshot(candidate); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("CPFSAUS1 v2 low-level decode did not retain strict domain set: %v", err)
	}
	if _, _, err := decodeLocalSnapshotImage(candidate); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("weighted image decode did not retain strict domain set: %v", err)
	}
}

func TestWeightedSnapshotProductionEntriesRejectLooseDomainSet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	node := openLocalSnapshotNode(t, ctx, directory, true, false)
	defer node.authority.Close()
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-2")
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)
	snapshot, err := node.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header, journal, domains := snapshotBaseTestPayloadParts(t, snapshot.Payload)
	header.Authority.DomainApplied["zeta"] = 0
	candidate := encodeSyntheticSnapshot(t, header, journal, domains)
	if _, _, _, err := decodeLocalSnapshot(candidate); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("low-level CPFSAUS1 v2 decode accepted an extra zero watermark: %v", err)
	}

	snapshot.Payload = candidate
	cfg := localSnapshotAuthorityConfig(t.TempDir())
	if _, err := node.authority.InspectLocalSnapshot(ctx, snapshot); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("local production inspection accepted an extra zero watermark: %v", err)
	}
	if _, err := InspectSnapshotForConfig(ctx, cfg, snapshot); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("source-independent inspection accepted an extra zero watermark: %v", err)
	}
	if _, err := InstallSnapshotBase(ctx, cfg, snapshot); !errors.Is(err, errWeightedSnapshotDomainApplied) {
		t.Fatalf("base installation accepted an extra zero watermark: %v", err)
	}
}

func TestSnapshotJournalAccumulatorBoundsBeforeAppend(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	first, err := encodeLegacyCommand(image.Journal[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := encodeLegacyCommand(image.Journal[1])
	if err != nil {
		t.Fatal(err)
	}
	firstLimit := int64(4 + len(first))
	secondLimit := int64(4+len(first)) + int64(4+len(second))
	for name, limit := range map[string]int64{
		"first frame":  firstLimit - 1,
		"second frame": secondLimit - 1,
	} {
		t.Run(name, func(t *testing.T) {
			accumulator := snapshotJournalAccumulator{limit: limit}
			for index, entry := range image.Journal[:2] {
				_, err := accumulator.add(entry)
				if index == 0 && limit < firstLimit {
					if err == nil {
						t.Fatal("journal accumulator accepted a frame over its byte limit")
					}
					continue
				}
				if index == 0 {
					if err != nil {
						t.Fatal(err)
					}
					continue
				}
				if err == nil {
					t.Fatal("journal accumulator exceeded its byte limit")
				}
			}
			if accumulator.bytes > limit {
				t.Fatalf("journal accumulator retained data after limit failure: bytes=%d limit=%d", accumulator.bytes, limit)
			}
		})
	}
}

func TestAuthoritySnapshotImageRejectsNoncanonicalJSON(t *testing.T) {
	payload := readSnapshotTestdata(t, "neutral-cpfsaim1-v1.golden")
	header, journalOffset, journalEnd := neutralSectionOffsets(t, payload)
	headerBody := append([]byte(nil), payload[12:journalOffset]...)
	journal := payload[journalOffset:journalEnd]
	domains := payload[journalEnd:]
	image := neutralSnapshotImageFixture(t)

	t.Run("duplicate header field", func(t *testing.T) {
		headerJSON := strings.Replace(string(headerBody), `"version":1`, `"version":1,"version":1`, 1)
		if headerJSON == string(headerBody) {
			t.Fatal("header fixture did not contain a version field")
		}
		expectNeutralImageDecodeError(t, packNeutralImage(t, []byte(headerJSON), journal, domains))
	})
	t.Run("noncanonical header", func(t *testing.T) {
		headerJSON := strings.Replace(string(headerBody), `"format":`, `"format" :`, 1)
		if headerJSON == string(headerBody) {
			t.Fatal("header fixture did not contain a format field")
		}
		expectNeutralImageDecodeError(t, packNeutralImage(t, []byte(headerJSON), journal, domains))
	})
	t.Run("trailing header value", func(t *testing.T) {
		headerJSON := append(append([]byte(nil), headerBody...), ' ', 'n', 'u', 'l', 'l')
		expectNeutralImageDecodeError(t, packNeutralImage(t, headerJSON, journal, domains))
	})
	t.Run("duplicate journal entry field", func(t *testing.T) {
		raw, err := encodeLegacyCommand(image.Journal[0])
		if err != nil {
			t.Fatal(err)
		}
		duplicate := strings.Replace(string(raw), `"sequence":1`, `"sequence":1,"sequence":1`, 1)
		if duplicate == string(raw) {
			t.Fatal("journal fixture did not contain a sequence field")
		}
		frame := make([]byte, 4+len(duplicate))
		binary.BigEndian.PutUint32(frame[:4], uint32(len(duplicate)))
		copy(frame[4:], duplicate)
		expectNeutralImageDecodeError(t, rebuildNeutralImage(t, header, frame, domains))
	})
	t.Run("trailing journal JSON", func(t *testing.T) {
		raw, err := encodeLegacyCommand(image.Journal[0])
		if err != nil {
			t.Fatal(err)
		}
		noncanonical := append(append([]byte(nil), raw...), ' ')
		frame := make([]byte, 4+len(noncanonical))
		binary.BigEndian.PutUint32(frame[:4], uint32(len(noncanonical)))
		copy(frame[4:], noncanonical)
		expectNeutralImageDecodeError(t, rebuildNeutralImage(t, header, frame, domains))
	})
}

func TestSnapshotJournalScanRejectsFrameLimitBeforeAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-2")
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)
	if _, _, _, err := node.authority.snapshotJournalSections(ctx, 3, 64); err == nil {
		t.Fatal("real journal stream did not fail at the accumulated frame limit")
	}
	if _, err := node.authority.snapshotJournalEntriesLimited(ctx, 3, 64); err == nil {
		t.Fatal("real journal scan did not fail at the accumulated frame limit")
	}
	journal, err := node.authority.snapshotJournalEntries(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(journal) != 3 {
		t.Fatalf("unlimited journal scan entries=%d", len(journal))
	}
	entries, count, stream, err := node.authority.snapshotJournalSections(ctx, 3, MaxSnapshotBytes)
	if err != nil {
		t.Fatal(err)
	}
	wantEntries, wantStream, err := encodeSnapshotJournal(journal)
	if err != nil {
		t.Fatal(err)
	}
	if count != wantEntries || len(entries) != len(journal) || !bytes.Equal(stream, wantStream) {
		t.Fatalf("single-pass journal stream differs: entries=%d want=%d bytes=%d want=%d",
			count, wantEntries, len(stream), len(wantStream))
	}
}

func TestLegacyCPFSAUS1V1RemainsReadable(t *testing.T) {
	payload := syntheticSnapshotPayload(t, localSnapshotLegacyVersion, false)
	header, domains, journal, err := decodeLocalSnapshot(payload)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotLegacyVersion || len(domains) != 1 || domains[0].Domain != "alpha" ||
		journal != nil || header.JournalEntries != 0 || header.JournalBytes != 0 || header.JournalChecksum != "" {
		t.Fatalf("legacy CPFSAUS1 v1 changed: header=%+v domains=%+v journal=%+v", header, domains, journal)
	}
	if _, _, err := decodeLocalSnapshotImage(payload); err == nil {
		t.Fatal("v1 CPFSAUS1 was treated as a complete neutral image")
	}

	t.Run("bad magic", func(t *testing.T) {
		candidate := append([]byte(nil), payload...)
		copy(candidate[:8], "BADMAGIC")
		if _, _, _, err := decodeLocalSnapshot(candidate); err == nil {
			t.Fatal("v1 snapshot with bad magic was accepted")
		}
	})
	t.Run("unknown version", func(t *testing.T) {
		if _, _, _, err := decodeLocalSnapshot(syntheticSnapshotPayload(t, localSnapshotFenceVersion+1, false)); err == nil {
			t.Fatal("unknown CPFSAUS1 version was accepted")
		}
	})
	t.Run("trailing byte", func(t *testing.T) {
		candidate := append(append([]byte(nil), payload...), 0)
		if _, _, _, err := decodeLocalSnapshot(candidate); err == nil {
			t.Fatal("v1 snapshot with trailing bytes was accepted")
		}
	})
	t.Run("domain checksum", func(t *testing.T) {
		headerBody, err := json.Marshal(header)
		if err != nil {
			t.Fatal(err)
		}
		candidate := append([]byte(nil), payload...)
		offset := 12 + len(headerBody)
		if offset >= len(candidate) {
			t.Fatal("v1 snapshot has no domain payload")
		}
		candidate[offset] ^= 1
		if _, _, _, err := decodeLocalSnapshot(candidate); err == nil {
			t.Fatal("v1 snapshot with a corrupt domain payload was accepted")
		}
	})
}

func TestAuthoritySnapshotImageDigestDetectsDifferentImage(t *testing.T) {
	payload := readSnapshotTestdata(t, "neutral-cpfsaim1-v1.golden")
	image := neutralSnapshotImageFixture(t)
	digest := AuthoritySnapshotImageSHA256(payload)
	image.Domains[0].Payload = append(image.Domains[0].Payload, ' ')
	other := encodeNeutralImageForTest(t, image)
	if bytes.Equal(other, payload) {
		t.Fatal("domain payload mutation did not change image bytes")
	}
	if _, err := VerifyAuthoritySnapshotImageSHA256(other, digest); !errors.Is(err, ErrSnapshotImageDigestMismatch) {
		t.Fatalf("same-cut divergent image was not rejected by digest: %v", err)
	}
	if _, err := VerifyAuthoritySnapshotImageSHA256(other, AuthoritySnapshotImageSHA256(other)); err != nil {
		t.Fatalf("matching alternate image digest was rejected: %v", err)
	}
}

func TestAuthoritySnapshotFenceMetadataRoundTripAndVersionBinding(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	fence := testMigrationFence()
	fence.Source = MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: image.ClusterID, NodeID: image.SourceNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch,
		Last: image.Last, Committed: image.Committed, Applied: image.Applied,
		HeadHash: image.HeadHash,
	}
	digest, err := migrationFenceDigest(fence)
	if err != nil {
		t.Fatal(err)
	}
	control := &SnapshotFenceControl{
		Format: migrationControlFormat, Version: migrationControlVersion,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		Operation: migrationFenceCommandInstall, MigrationID: fence.MigrationID,
		FenceSHA256: digest, Index: 9, Term: 3,
		PayloadSHA256: strings.Repeat("a", 64),
	}
	image.Fence = &fence
	image.FenceControl = control
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	header, err := decodeSnapshotImageHeader(payload[12 : 12+int(binary.BigEndian.Uint32(payload[8:12]))])
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotImageFenceVersion {
		t.Fatalf("fenced neutral snapshot version=%d want=%d", header.Version, snapshotImageFenceVersion)
	}
	decoded, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Fence == nil || decoded.FenceControl == nil || *decoded.Fence != fence || !snapshotFenceControlEqual(decoded.FenceControl, control) {
		t.Fatalf("fence metadata did not round-trip: fence=%+v control=%+v", decoded.Fence, decoded.FenceControl)
	}

	image.FenceControl = nil
	if _, err := EncodeAuthoritySnapshotImage(image); err == nil {
		t.Fatal("fenced neutral snapshot without control marker was accepted")
	}
	image.FenceControl = control
	image.Fence.Source.HeadHash = strings.Repeat("f", 32)
	if _, err := EncodeAuthoritySnapshotImage(image); err == nil {
		t.Fatal("fenced neutral snapshot with a mismatched source cut was accepted")
	}

	// A hold that also retained the canonical owner evidence moves the image
	// to v3; v2 remains reserved for holds without evidence.
	image.Fence.Source.HeadHash = image.HeadHash
	image.Fence.OperationToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	digest, err = migrationFenceDigest(*image.Fence)
	if err != nil {
		t.Fatal(err)
	}
	control.FenceSHA256 = digest
	control.Version = migrationControlEvidenceVersion
	control.Evidence = json.RawMessage(`{"owner":"meta","version":1}`)
	payload, err = EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	header, err = decodeSnapshotImageHeader(payload[12 : 12+int(binary.BigEndian.Uint32(payload[8:12]))])
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotImageEvidenceVersion {
		t.Fatalf("evidence-bearing neutral snapshot version=%d want=%d", header.Version, snapshotImageEvidenceVersion)
	}
	decoded, err = DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !snapshotFenceControlEqual(decoded.FenceControl, control) {
		t.Fatalf("owner evidence did not round-trip: %+v", decoded.FenceControl)
	}
	control.Evidence = json.RawMessage(`{"owner": "meta","version":1}`)
	if _, err := EncodeAuthoritySnapshotImage(image); err == nil {
		t.Fatal("noncanonical owner evidence was accepted in a snapshot")
	}
}

func TestWeightedSnapshotFenceUsesCPFSAUS1V3(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	fence := testMigrationFence()
	fence.Destination = MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}
	fence.Source = MigrationCut{
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		ClusterID: image.ClusterID, NodeID: image.SourceNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch,
		Last: image.Last, Committed: image.Committed, Applied: image.Applied,
		HeadHash: image.HeadHash,
	}
	digest, err := migrationFenceDigest(fence)
	if err != nil {
		t.Fatal(err)
	}
	image.Fence = &fence
	image.FenceControl = &SnapshotFenceControl{
		Format: migrationControlFormat, Version: migrationControlVersion,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
		Operation: migrationFenceCommandInstall, MigrationID: fence.MigrationID,
		FenceSHA256: digest, Index: 9, Term: 3,
		PayloadSHA256: strings.Repeat("b", 64),
	}
	payload, err := encodeWeightedLocalSnapshot(image, weightedSnapshotMetadata{
		NodeID: image.SourceNodeID, PeerNodeID: "raft:" + image.ClusterID,
		Role: Follower, Consensus: "weighted-raft", Generation: 2,
		LastIncludedIndex: 4, LastIncludedTerm: 2, Commit: 4, Applied: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	header, decoded, err := decodeLocalSnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != localSnapshotFenceVersion || decoded.Fence == nil || decoded.FenceControl == nil {
		t.Fatalf("fenced weighted snapshot version=%d fence=%v control=%v", header.Version, decoded.Fence, decoded.FenceControl)
	}
}
