package authority

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func codecTestEntry() Entry {
	entry := Entry{
		Sequence:    9,
		Epoch:       7,
		Incarnation: "legacy-generation",
		Domain:      "namespace",
		Payload:     []byte("legacy-payload"),
		Previous:    "00112233445566778899aabbccddeeff",
	}
	entry.Hash = entryHash(entry)
	return entry
}

func TestAuthorityCommandCodecVersionedRoundTripIsDeterministic(t *testing.T) {
	entry := codecTestEntry()
	first, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	second, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("versioned encoding is not deterministic")
	}
	want := `{"format":"compactfs-authority-command","version":1,"entry":{"sequence":9,"epoch":7,"incarnation":"legacy-generation","domain":"namespace","payload":"bGVnYWN5LXBheWxvYWQ=","previous":"00112233445566778899aabbccddeeff","hash":"1705501752afdfab83a4a699db8fa79a"}}`
	if string(first) != want {
		t.Fatalf("versioned command\n got=%s\nwant=%s", first, want)
	}
	decoded, err := DecodeCommand(first, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, entry) {
		t.Fatalf("roundtrip\n got=%+v\nwant=%+v", decoded, entry)
	}
}

func TestAuthorityCommandCodecLegacyGolden(t *testing.T) {
	const golden = `{"sequence":9,"epoch":7,"incarnation":"legacy-generation","domain":"namespace","payload":"bGVnYWN5LXBheWxvYWQ=","previous":"00112233445566778899aabbccddeeff","hash":"1705501752afdfab83a4a699db8fa79a"}`
	var want Entry
	want.Sequence = 9
	want.Epoch = 7
	want.Incarnation = "legacy-generation"
	want.Domain = "namespace"
	want.Payload = []byte("legacy-payload")
	want.Previous = "00112233445566778899aabbccddeeff"
	want.Hash = entryHash(want)
	got, err := DecodeCommand([]byte(golden), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("legacy decode\n got=%+v\nwant=%+v", got, want)
	}
	legacy, err := encodeLegacyCommand(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(legacy) != golden {
		t.Fatalf("legacy encoding\n got=%s\nwant=%s", legacy, golden)
	}
}

func TestAuthorityCommandCodecRejectsInvalidAndAmbiguousForms(t *testing.T) {
	entry := codecTestEntry()
	legacy := authorityLegacyGolden(t, entry)
	envelope := `{"format":"compactfs-authority-command","version":1,"entry":` + legacy + `}`
	tests := []struct {
		name    string
		payload string
		limit   int
		wantErr error
	}{
		{name: "wrong format", payload: strings.Replace(envelope, CommandFormat, "compactfs-authority-command-v2", 1), limit: 1024, wantErr: ErrCommandFormat},
		{name: "wrong version", payload: strings.Replace(envelope, `"version":1`, `"version":2`, 1), limit: 1024, wantErr: ErrCommandVersion},
		{name: "trailing JSON", payload: envelope + ` {}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "trailing legacy JSON", payload: legacy + `{}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "trailing garbage", payload: envelope + `x`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "truncated JSON", payload: envelope[:len(envelope)-1], limit: 1024, wantErr: ErrCommandEncoding},
		{name: "duplicate envelope field", payload: `{"format":"compactfs-authority-command","format":"compactfs-authority-command","version":1,"entry":` + legacy + `}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "duplicate entry field", payload: strings.Replace(envelope, `"sequence":9`, `"sequence":9,"sequence":9`, 1), limit: 1024, wantErr: ErrCommandEncoding},
		{name: "unknown envelope field", payload: `{"format":"compactfs-authority-command","version":1,"entry":` + legacy + `,"extra":true}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "missing entry", payload: `{"format":"compactfs-authority-command","version":1}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "null entry", payload: `{"format":"compactfs-authority-command","version":1,"entry":null}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "mixed envelope and legacy", payload: `{"format":"compactfs-authority-command","sequence":9,"epoch":7,"incarnation":"legacy-generation","domain":"namespace","payload":"bGVnYWN5LXBheWxvYWQ=","previous":"00112233445566778899aabbccddeeff","hash":"x"}`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "unknown legacy field", payload: strings.Replace(legacy, `"sequence":9`, `"sequence":9,"extra":true`, 1), limit: 1024, wantErr: ErrCommandEncoding},
		{name: "non-object", payload: `[]`, limit: 1024, wantErr: ErrCommandEncoding},
		{name: "oversize versioned payload", payload: envelope, limit: len(entry.Payload) - 1, wantErr: ErrCommandTooLarge},
		{name: "oversize legacy payload", payload: legacy, limit: len(entry.Payload) - 1, wantErr: ErrCommandTooLarge},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := DecodeCommand([]byte(test.payload), test.limit)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error=%v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestApplyWeightedAcceptsVersionedAndLegacyCommands(t *testing.T) {
	entry := codecTestEntry()
	entry.Sequence = 1
	entry.Previous = ""
	entry.Hash = entryHash(entry)
	for _, test := range []struct {
		name   string
		encode func(Entry) ([]byte, error)
	}{
		{name: "versioned", encode: EncodeCommand},
		{name: "legacy", encode: encodeLegacyCommand},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, err := Open(Config{
				Directory: filepath.Join(t.TempDir(), "authority"), ClusterID: "cluster",
				NodeID: "a", PeerNodeID: "b", Incarnation: entry.Incarnation,
				Epoch: entry.Epoch, Role: Follower, Weighted: true, MaxEntryBytes: 1024,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			var applied []byte
			if err = a.Register(entry.Domain, func(_ context.Context, sequence uint64, payload []byte) error {
				if sequence != entry.Sequence {
					t.Fatalf("applied sequence=%d, want %d", sequence, entry.Sequence)
				}
				applied = append([]byte(nil), payload...)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			payload, err := test.encode(entry)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.applyWeighted(context.Background(), 1, 1, payload); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(applied, entry.Payload) {
				t.Fatalf("applied payload=%q, want %q", applied, entry.Payload)
			}
			status := a.Status()
			if status.Last != entry.Sequence || status.Applied != entry.Sequence || status.HeadHash != entry.Hash {
				t.Fatalf("status after apply: %+v", status)
			}
		})
	}
}

func authorityLegacyGolden(t *testing.T, entry Entry) string {
	t.Helper()
	encoded, err := encodeLegacyCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
