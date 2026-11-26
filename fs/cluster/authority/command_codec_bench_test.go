package authority

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// Use a fixed iteration count, for example -benchtime=10000x -count=3.
// This is a codec microbenchmark; it does not measure quorum or durable ACK.
func BenchmarkAuthorityCommandInspection(b *testing.B) {
	for _, size := range []int{128, 4 << 10} {
		entry := codecTestEntry()
		entry.Payload = bytes.Repeat([]byte{0xa5}, size)
		entry.Hash = entryHash(entry)
		for _, form := range []struct {
			name   string
			encode func(Entry) ([]byte, error)
		}{
			{"legacy", encodeLegacyCommand},
			{"versioned", EncodeCommand},
		} {
			for _, implementation := range []struct {
				name   string
				decode func([]byte, int) (Entry, error)
			}{
				{"before", decodeCommandBeforeInspectionReuse},
				{"final", DecodeCommand},
			} {
				b.Run(fmt.Sprintf("%s/%dB/%s", form.name, size, implementation.name), func(b *testing.B) {
					data, err := form.encode(entry)
					if err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					b.SetBytes(int64(len(data)))
					b.ResetTimer()
					var got Entry
					for i := 0; i < b.N; i++ {
						got, err = implementation.decode(data, MaxCommandPayloadBytes)
						if err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					if got.Hash != entry.Hash || !bytes.Equal(got.Payload, entry.Payload) {
						b.Fatal("decoded entry differs")
					}
				})
			}
		}
	}
}

// These four reference functions are the dcdfbae production decoder functions
// with only private names changed. Shared JSON inspection and field predicates
// are unchanged; the before path includes both complete legacy inspections.
func decodeCommandBeforeInspectionReuse(data []byte, maxPayload int) (Entry, error) {
	if maxPayload < 1 || maxPayload > MaxCommandPayloadBytes {
		return Entry{}, fmt.Errorf("%w: invalid payload limit %d", ErrCommandEncoding, maxPayload)
	}
	entry, err := decodeCommandEntryBeforeInspectionReuse(data)
	if err != nil {
		return Entry{}, err
	}
	if len(entry.Payload) > maxPayload {
		return Entry{}, fmt.Errorf("%w: %d > %d", ErrCommandTooLarge, len(entry.Payload), maxPayload)
	}
	return entry, nil
}

func decodeCommandEntryBeforeInspectionReuse(data []byte) (Entry, error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	envelope := false
	for _, key := range [...]string{"format", "version", "entry"} {
		_, present := fields[key]
		envelope = envelope || present
	}
	if envelope {
		return decodeCommandEnvelopeBeforeInspectionReuse(data, fields)
	}
	return decodeLegacyCommandEntryBeforeInspectionReuse(data)
}

func decodeCommandEnvelopeBeforeInspectionReuse(data []byte, fields map[string]struct{}) (Entry, error) {
	const envelopeFields = 3
	for _, key := range [...]string{"format", "version", "entry"} {
		if _, ok := fields[key]; !ok {
			return Entry{}, fmt.Errorf("%w: envelope is missing %q", ErrCommandEncoding, key)
		}
	}
	if len(fields) != envelopeFields {
		return Entry{}, fmt.Errorf("%w: envelope contains unknown fields", ErrCommandEncoding)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return Entry{}, fmt.Errorf("%w: decode envelope: %v", ErrCommandEncoding, err)
	}
	var format string
	if err := json.Unmarshal(raw["format"], &format); err != nil {
		return Entry{}, fmt.Errorf("%w: decode format: %v", ErrCommandEncoding, err)
	}
	if format != CommandFormat {
		return Entry{}, fmt.Errorf("%w: %q", ErrCommandFormat, format)
	}
	var version uint32
	if err := json.Unmarshal(raw["version"], &version); err != nil {
		return Entry{}, fmt.Errorf("%w: decode version: %v", ErrCommandEncoding, err)
	}
	if version != CommandVersion {
		return Entry{}, fmt.Errorf("%w: %d", ErrCommandVersion, version)
	}
	entry, err := decodeLegacyCommandEntryBeforeInspectionReuse(raw["entry"])
	if err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func decodeLegacyCommandEntryBeforeInspectionReuse(data []byte) (Entry, error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	for key := range fields {
		if !isEntryJSONField(key) {
			return Entry{}, fmt.Errorf("%w: unknown entry field %q", ErrCommandEncoding, key)
		}
	}
	var entry Entry
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entry); err != nil {
		return Entry{}, fmt.Errorf("%w: decode entry: %v", ErrCommandEncoding, err)
	}
	return entry, nil
}
