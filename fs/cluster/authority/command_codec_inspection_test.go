package authority

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestAuthorityCommandCodecInspectionBoundaries(t *testing.T) {
	entry := codecTestEntry()
	legacy := authorityLegacyGolden(t, entry)
	for _, test := range []struct {
		name string
		data string
		want string
	}{
		{"duplicate same value", strings.Replace(legacy, `"sequence":9`, `"sequence":9,"sequence":9`, 1), `duplicate JSON field "sequence"`},
		{"duplicate different value", strings.Replace(legacy, `"sequence":9`, `"sequence":8,"sequence":9`, 1), `duplicate JSON field "sequence"`},
		{"escaped duplicate", strings.Replace(legacy, `"sequence":9`, `"sequence":9,"\u0073equence":9`, 1), `duplicate JSON field "sequence"`},
		{"case variant", strings.Replace(legacy, `"sequence":9`, `"Sequence":9`, 1), `unknown entry field "Sequence"`},
		{"unknown field", strings.Replace(legacy, `"sequence":9`, `"sequence":9,"extra":true`, 1), `unknown entry field "extra"`},
		{"nested duplicate", strings.Replace(legacy, `"epoch":7`, `"epoch":{"a":[{"x":1,"x":2}]}`, 1), `duplicate JSON field "x"`},
		{"invalid entry type", strings.Replace(legacy, `"epoch":7`, `"epoch":[]`, 1), "decode entry:"},
		{"invalid base64", strings.Replace(legacy, `"payload":"bGVnYWN5LXBheWxvYWQ="`, `"payload":"%%%"`, 1), "decode entry:"},
		{"negative sequence", strings.Replace(legacy, `"sequence":9`, `"sequence":-1`, 1), "decode entry:"},
		{"fractional sequence", strings.Replace(legacy, `"sequence":9`, `"sequence":9.5`, 1), "decode entry:"},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, form := range []struct {
				name   string
				data   string
				decode func([]byte) (Entry, error)
			}{
				{"raw command", test.data, func(data []byte) (Entry, error) { return DecodeCommand(data, 1024) }},
				{"standalone legacy", test.data, decodeLegacyCommandEntry},
				{"versioned command", `{"format":"compactfs-authority-command","version":1,"entry":` + test.data + `}`, func(data []byte) (Entry, error) { return DecodeCommand(data, 1024) }},
			} {
				t.Run(form.name, func(t *testing.T) {
					got, err := form.decode([]byte(form.data))
					if !errors.Is(err, ErrCommandEncoding) || !strings.Contains(err.Error(), test.want) {
						t.Fatalf("decode error=%v, want ErrCommandEncoding containing %q", err, test.want)
					}
					if !reflect.DeepEqual(got, Entry{}) {
						t.Fatalf("failed decode returned entry: %+v", got)
					}
				})
			}
		})
	}
}

func TestAuthorityCommandCodecLegacyInspectionCompatibility(t *testing.T) {
	entry := codecTestEntry()
	legacy := authorityLegacyGolden(t, entry)
	for _, test := range []struct {
		name string
		data string
		want bool
	}{
		{"canonical", legacy, true},
		{"whitespace", " \n\t" + legacy + "\r\n ", true},
		{"escaped field", strings.Replace(legacy, `"sequence":9`, `"\u0073equence":9`, 1), true},
		{"trailing object", legacy + `{}`, false},
		{"trailing scalar", legacy + ` 1`, false},
		{"trailing garbage", legacy + ` x`, false},
		{"truncated", legacy[:len(legacy)-1], false},
		{"array", `[]`, false},
		{"null", `null`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := DecodeCommand([]byte(test.data), 1024)
			standalone, standaloneErr := decodeLegacyCommandEntry([]byte(test.data))
			if test.want {
				if err != nil || standaloneErr != nil || !reflect.DeepEqual(got, entry) || !reflect.DeepEqual(standalone, entry) {
					t.Fatalf("legacy compatibility: got=%+v err=%v standalone=%+v err=%v", got, err, standalone, standaloneErr)
				}
				return
			}
			if !errors.Is(err, ErrCommandEncoding) || !errors.Is(standaloneErr, ErrCommandEncoding) || err.Error() != standaloneErr.Error() {
				t.Fatalf("legacy rejection changed: command=%v standalone=%v", err, standaloneErr)
			}
		})
	}

	for _, encode := range []func(Entry) ([]byte, error){encodeLegacyCommand, EncodeCommand} {
		data, err := encode(entry)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeCommand(data, len(entry.Payload))
		if err != nil || !bytes.Equal(got.Payload, entry.Payload) {
			t.Fatalf("exact payload limit: got=%+v err=%v", got, err)
		}
		if _, err := DecodeCommand(data, len(entry.Payload)-1); !errors.Is(err, ErrCommandTooLarge) {
			t.Fatalf("over payload limit: %v", err)
		}
	}
}

func TestAuthorityCommandCodecRejectsDeepJSON(t *testing.T) {
	// encoding/json rejects objects beyond its nesting limit. Keep this bound
	// even though the command classifier walks values before decoding Entry.
	deep := `{"epoch":` + strings.Repeat("[", 10001) + "0" + strings.Repeat("]", 10001) + `}`
	for _, data := range []string{deep, `{"format":"compactfs-authority-command","version":1,"entry":` + deep + `}`} {
		if _, err := DecodeCommand([]byte(data), 1024); !errors.Is(err, ErrCommandEncoding) {
			t.Fatalf("deep JSON error=%v, want ErrCommandEncoding", err)
		}
	}
}

func TestAuthorityCommandCodecPayloadDoesNotAliasInput(t *testing.T) {
	entry := codecTestEntry()
	for _, encode := range []func(Entry) ([]byte, error){encodeLegacyCommand, EncodeCommand} {
		data, err := encode(entry)
		if err != nil {
			t.Fatal(err)
		}
		original := append([]byte(nil), data...)
		got, err := DecodeCommand(data, len(entry.Payload))
		if err != nil {
			t.Fatal(err)
		}
		got.Payload[0] ^= 0xff
		if !bytes.Equal(data, original) {
			t.Fatal("decoded payload changed command input")
		}
		got.Payload[0] ^= 0xff
		for i := range data {
			data[i] = 0
		}
		if !reflect.DeepEqual(got, entry) {
			t.Fatalf("input reuse changed decoded entry: %+v", got)
		}
	}
}
