package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

// The strictB188 functions below are frozen from b1887d4's command_codec.go
// (SHA256 e3a89e61b3d06eb8ad3b563cd48ddae8068151e894bcaa813a786d8cf4d2871e), with only private names changed
// and the existing format/version/64 MiB constants made literal. They do not
// call any production decoder or inspection helper, so a decoder regression
// cannot silently change this oracle. Entry and the public error sentinels are
// shared unchanged types; this test introduces no wire format.
func strictB188DecodeCommand(data []byte, maxPayload int) (Entry, error) {
	if maxPayload < 1 || maxPayload > (64<<20) {
		return Entry{}, fmt.Errorf("%w: invalid payload limit %d", ErrCommandEncoding, maxPayload)
	}
	entry, err := strictB188DecodeCommandEntry(data)
	if err != nil {
		return Entry{}, err
	}
	if len(entry.Payload) > maxPayload {
		return Entry{}, fmt.Errorf("%w: %d > %d", ErrCommandTooLarge, len(entry.Payload), maxPayload)
	}
	return entry, nil
}

func strictB188DecodeCommandEntry(data []byte) (Entry, error) {
	fields, err := strictB188InspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	envelope := false
	for _, key := range [...]string{"format", "version", "entry"} {
		_, present := fields[key]
		envelope = envelope || present
	}
	if envelope {
		return strictB188DecodeCommandEnvelope(data, fields)
	}
	return strictB188DecodeInspectedLegacyCommandEntry(data, fields)
}

func strictB188DecodeCommandEnvelope(data []byte, fields map[string]struct{}) (Entry, error) {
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
	if format != "compactfs-authority-command" {
		return Entry{}, fmt.Errorf("%w: %q", ErrCommandFormat, format)
	}
	var version uint32
	if err := json.Unmarshal(raw["version"], &version); err != nil {
		return Entry{}, fmt.Errorf("%w: decode version: %v", ErrCommandEncoding, err)
	}
	if version != uint32(1) {
		return Entry{}, fmt.Errorf("%w: %d", ErrCommandVersion, version)
	}
	entry, err := strictB188DecodeLegacyCommandEntry(raw["entry"])
	if err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func strictB188DecodeLegacyCommandEntry(data []byte) (Entry, error) {
	fields, err := strictB188InspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	return strictB188DecodeInspectedLegacyCommandEntry(data, fields)
}

// strictB188DecodeInspectedLegacyCommandEntry only accepts fields from a successful
// strictB188InspectCommandJSONObject of the same data. Keep the inspection in the
// standalone legacy decoder, whose callers have not classified the command.
func strictB188DecodeInspectedLegacyCommandEntry(data []byte, fields map[string]struct{}) (Entry, error) {
	for key := range fields {
		if !strictB188IsEntryJSONField(key) {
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

func strictB188IsEntryJSONField(key string) bool {
	switch key {
	case "sequence", "epoch", "incarnation", "domain", "payload", "previous", "hash", "decision":
		return true
	default:
		return false
	}
}

// strictB188InspectCommandJSONObject verifies exactly one top-level object, rejects
// duplicate keys at every object depth, and rejects trailing JSON or garbage.
// encoding/json otherwise accepts duplicate fields and the former decoder
// accepted trailing values, both of which make the intended command ambiguous.
func strictB188InspectCommandJSONObject(data []byte) (map[string]struct{}, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCommandEncoding, err)
	}
	delim, ok := token.(json.Delim)
	if !ok || delim != '{' {
		return nil, fmt.Errorf("%w: command must be a JSON object", ErrCommandEncoding)
	}
	fields := make(map[string]struct{})
	if err := strictB188InspectJSONObjectBody(decoder, fields); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCommandEncoding, err)
	}
	token, err = decoder.Token()
	switch {
	case errors.Is(err, io.EOF):
		return fields, nil
	case err != nil:
		return nil, fmt.Errorf("%w: trailing data: %v", ErrCommandEncoding, err)
	default:
		return nil, fmt.Errorf("%w: trailing JSON value %v", ErrCommandEncoding, token)
	}
}

func strictB188InspectJSONObjectBody(decoder *json.Decoder, rootKeys map[string]struct{}) error {
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("JSON object key is not a string")
		}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("duplicate JSON field %q", key)
		}
		seen[key] = struct{}{}
		if rootKeys != nil {
			rootKeys[key] = struct{}{}
		}
		if err := strictB188InspectJSONValue(decoder); err != nil {
			return err
		}
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '}' {
		return errors.New("unterminated JSON object")
	}
	return nil
}

func strictB188InspectJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		return strictB188InspectJSONObjectBody(decoder, nil)
	case '[':
		for decoder.More() {
			if err := strictB188InspectJSONValue(decoder); err != nil {
				return err
			}
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if end, ok := token.(json.Delim); !ok || end != ']' {
			return errors.New("unterminated JSON array")
		}
		return nil
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}

func compareFlatCommandWithB188(t testing.TB, data []byte, limit int) Entry {
	t.Helper()
	want, wantErr := strictB188DecodeCommand(data, limit)
	got, gotErr := DecodeCommand(data, limit)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("entry differs from b1887d4: input=%q limit=%d\ngot=%+v\nwant=%+v", abbreviateFlatInput(data), limit, got, want)
	}
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("acceptance differs from b1887d4: input=%q limit=%d got=%v want=%v", abbreviateFlatInput(data), limit, gotErr, wantErr)
	}
	if wantErr == nil {
		return got
	}
	for _, sentinel := range []error{ErrCommandEncoding, ErrCommandFormat, ErrCommandVersion, ErrCommandTooLarge} {
		if errors.Is(gotErr, sentinel) != errors.Is(wantErr, sentinel) {
			t.Fatalf("error class differs from b1887d4: input=%q limit=%d got=%v want=%v", abbreviateFlatInput(data), limit, gotErr, wantErr)
		}
	}
	// The old unknown-field loop ranges over a map. When more than one unknown
	// key exists, which key it names is deliberately unspecified. Preserve its
	// error category/priority without inventing a deterministic map order.
	normalize := func(err error) string {
		const prefix = "invalid authority command encoding: unknown entry field "
		if strings.HasPrefix(err.Error(), prefix) {
			return prefix
		}
		return err.Error()
	}
	if normalize(gotErr) != normalize(wantErr) {
		t.Fatalf("error priority/text differs from b1887d4: input=%q limit=%d got=%v want=%v", abbreviateFlatInput(data), limit, gotErr, wantErr)
	}
	if !reflect.DeepEqual(got, Entry{}) {
		t.Fatalf("failed decode retained a partial entry: %+v", got)
	}
	return got
}

func abbreviateFlatInput(data []byte) []byte {
	if len(data) > 512 {
		return data[:512]
	}
	return data
}

func flatVersionedEntry(data string) string {
	return `{"format":"compactfs-authority-command","version":1,"entry":` + data + `}`
}

func TestAuthorityCommandLegacyCompatibilityFixedDifferential(t *testing.T) {
	cases := []struct{ name, data string }{
		{"empty", ""}, {"whitespace", " \r\n\t"}, {"empty object", `{}`},
		{"null root", `null`}, {"array root", `[]`}, {"boolean root", `true`},
		{"number root", `0`}, {"string root", `"entry"`}, {"spaced object", " \n\t{}\r\n "},
		{"unknown", `{"extra":true}`}, {"multiple unknown", `{"x":1,"y":2}`},
		{"case variant", `{"Sequence":1}`}, {"key null suffix", `{"sequence\u0000":1}`},
		{"escaped known", `{"\u0073equence":1,"\u0065poch":2,"\u0070ayload":"AAE="}`},
		{"duplicate", `{"sequence":1,"sequence":2}`},
		{"escaped duplicate", `{"sequence":1,"\u0073equence":2}`},
		{"nested duplicate after invalid type", `{"sequence":-1,"epoch":{"a":[{"x":1,"x":2}]}}`},
		{"nested escaped duplicate", `{"payload":[{"x":1,"\u0078":2}]}`},
		{"unknown nested duplicate", `{"extra":{"x":1,"x":2}}`},
		{"duplicate before later invalid", `{"sequence":1,"sequence":2,"payload":%%%}`},
		{"bad type before trailing", `{"sequence":true} {}`},
		{"trailing object", `{} {}`}, {"trailing scalar", `{} true`},
		{"trailing null", `{} null`}, {"trailing garbage", `{}x`},
		{"malformed key", `{sequence:1}`}, {"trailing comma", `{"sequence":1,}`},
		{"invalid UTF8 value", "{\"domain\":\"\xff\xfe\"}"},
		{"invalid UTF8 key", "{\"\xff\":1}"},
		{"unpaired surrogate", `{"domain":"\ud800","incarnation":"\udfff"}`},
		{"escaped slashes and HTML", `{"domain":"a\/b<>&","incarnation":"\u0000\n\"\\"}`},
	}
	for _, field := range []string{"sequence", "epoch"} {
		for _, value := range []string{"0", "1", "18446744073709551615", "18446744073709551616", "-1", "-0", "1.0", "1e0", "1.5", `"1"`, "null", "true", "{}", "[]"} {
			cases = append(cases, struct{ name, data string }{field + "=" + value, `{"` + field + `":` + value + `}`})
		}
	}
	for _, field := range []string{"incarnation", "domain", "previous", "hash", "decision"} {
		for _, value := range []string{`""`, `"text"`, "null", "true", "0", "[]", `{"x":1}`} {
			cases = append(cases, struct{ name, data string }{field + "=" + value, `{"` + field + `":` + value + `}`})
		}
	}
	for _, value := range []string{`""`, "null", "[]", "[0]", "[0,1,255]", "[-1]", "[256]", "[1.0]", "[null]", "[true]", `["1"]`, "{}", "true", "17", `"AQID"`, `"AQ\r\nID"`, `"AQ\u000d\u000aID"`, `"AQ=bad"`, `"%%%"`, `"A"`, `"/wA="`, `"AQID\t"`} {
		cases = append(cases, struct{ name, data string }{"payload=" + value, `{"payload":` + value + `}`})
	}
	legacy := `{"sequence":9,"epoch":7,"incarnation":"generation","domain":"writerlease","payload":"AAECA/8=","previous":"p","hash":"h","decision":"commit"}`
	for end := 0; end < len(legacy); end++ {
		cases = append(cases, struct{ name, data string }{fmt.Sprintf("truncated/%d", end), legacy[:end]})
	}
	for _, item := range cases {
		t.Run(item.name, func(t *testing.T) {
			for _, form := range []string{item.data, flatVersionedEntry(item.data)} {
				compareFlatCommandWithB188(t, []byte(form), 1024)
			}
		})
	}
	// In addition to the differential result, spell out valid edge semantics:
	// null integer/string fields retain their zero value, nil differs from [].
	got := compareFlatCommandWithB188(t, []byte(`{"sequence":null,"epoch":18446744073709551615,"domain":null,"payload":null}`), 1)
	if got.Sequence != 0 || got.Epoch != ^uint64(0) || got.Domain != "" || got.Payload != nil {
		t.Fatalf("null/uint64 boundary semantics changed: %+v", got)
	}
	got = compareFlatCommandWithB188(t, []byte(`{"payload":[]}`), 1)
	if got.Payload == nil || len(got.Payload) != 0 {
		t.Fatalf("empty byte array must remain a non-nil empty slice: %#v", got.Payload)
	}
}

func TestAuthorityCommandLegacyCompatibilityEnvelopeLimitsAndDeepDifferential(t *testing.T) {
	for _, data := range []string{
		`{"format":"compactfs-authority-command","version":1,"entry":{}}`,
		`{"\u0066ormat":"compactfs-authority-command","version":1,"entry":{}}`,
		`{"format":"wrong","version":1,"entry":{}}`,
		`{"format":null,"version":1,"entry":{}}`,
		`{"format":7,"version":1,"entry":{}}`,
		`{"format":"compactfs-authority-command","version":null,"entry":{}}`,
		`{"format":"compactfs-authority-command","version":2,"entry":{}}`,
		`{"format":"compactfs-authority-command","version":4294967296,"entry":{}}`,
		`{"format":"compactfs-authority-command","version":1.0,"entry":{}}`,
		`{"format":"compactfs-authority-command","version":1,"entry":null}`,
		`{"format":"compactfs-authority-command","version":1,"entry":[]}`,
		`{"format":"compactfs-authority-command","version":1}`,
		`{"format":"compactfs-authority-command","version":1,"entry":{},"extra":0}`,
		`{"format":"compactfs-authority-command","version":1,"entry":{},"entry":{}}`,
		`{"format":"compactfs-authority-command","version":1,"entry":{"sequence":1,"sequence":2}}`,
		`{"format":"compactfs-authority-command","version":1,"entry":{},"payload":null}`,
		`{"version":1}`, `{"entry":{}}`, `{"format":"wrong","version":2,"entry":{"x":1,"x":2}}`,
	} {
		for _, limit := range []int{-1, 0, 1, 1024, 64 << 20, (64 << 20) + 1} {
			compareFlatCommandWithB188(t, []byte(data), limit)
		}
	}
	for _, raw := range []string{`{"payload":"AAECAw=="}`, `{"payload":[0,1,2,3]}`} {
		for _, data := range []string{raw, flatVersionedEntry(raw)} {
			for _, limit := range []int{-1, 0, 1, 3, 4, 5, 64 << 20, (64 << 20) + 1} {
				compareFlatCommandWithB188(t, []byte(data), limit)
			}
		}
	}
	for _, depth := range []int{1, 32, 100, 10000, 10001} {
		raw := `{"epoch":` + strings.Repeat("[", depth) + "0" + strings.Repeat("]", depth) + `}`
		for _, data := range []string{raw, flatVersionedEntry(raw)} {
			compareFlatCommandWithB188(t, []byte(data), 1024)
		}
	}
}

func TestAuthorityCommandLegacyCompatibilityGeneratedDifferential(t *testing.T) {
	random := rand.New(rand.NewSource(1887))
	words := []string{"", "plain", "a\x00b", "a/b<>&", "\"\\\r\n\t", "世界", "\U0001f680", "\ufffd"}
	for sample := 0; sample < 256; sample++ {
		entry := Entry{Sequence: random.Uint64(), Epoch: random.Uint64(), Incarnation: words[random.Intn(len(words))], Domain: words[random.Intn(len(words))], Previous: words[random.Intn(len(words))], Hash: words[random.Intn(len(words))], Decision: words[random.Intn(len(words))]}
		entry.Payload = make([]byte, random.Intn(257))
		if _, err := random.Read(entry.Payload); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(encoded, &fields); err != nil {
			t.Fatal(err)
		}
		if sample%2 == 0 {
			integers := make([]int, len(entry.Payload))
			for i, value := range entry.Payload {
				integers[i] = int(value)
			}
			fields["payload"], err = json.Marshal(integers)
			if err != nil {
				t.Fatal(err)
			}
		}
		keys := []string{"sequence", "epoch", "incarnation", "domain", "payload", "previous", "hash"}
		if _, ok := fields["decision"]; ok {
			keys = append(keys, "decision")
		}
		random.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		parts := make([]string, len(keys))
		for i, key := range keys {
			if sample%3 == 0 {
				key = fmt.Sprintf(`\u%04x%s`, key[0], key[1:])
			}
			parts[i] = `"` + key + `":` + string(fields[keys[i]])
		}
		raw := " { \n" + strings.Join(parts, " ,\t") + " } \r\n"
		for _, data := range []string{raw, flatVersionedEntry(raw), raw + `{}`, raw[:len(raw)/2], `{"sequence":0,` + strings.TrimSpace(raw)[1:], `{"unexpected":null,` + strings.TrimSpace(raw)[1:]} {
			compareFlatCommandWithB188(t, []byte(data), 1024)
		}
		got := compareFlatCommandWithB188(t, []byte(raw), 1024)
		if !reflect.DeepEqual(got, entry) {
			t.Fatalf("generated valid sample %d changed entry: got=%+v want=%+v", sample, got, entry)
		}
	}
}

func TestAuthorityCommandLegacyCompatibilityLargeEncodedPayload(t *testing.T) {
	entry := Entry{Sequence: ^uint64(0), Epoch: 1, Domain: "large", Payload: bytes.Repeat([]byte{0xa5}, (6<<20)+1)}
	for _, encode := range []func(Entry) ([]byte, error){encodeLegacyCommand, EncodeCommand} {
		data, err := encode(entry)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) <= 8<<20 {
			t.Fatalf("large encoded fixture must exceed 8 MiB: %d", len(data))
		}
		for _, limit := range []int{16 << 20, 64 << 20} {
			got := compareFlatCommandWithB188(t, data, limit)
			if !reflect.DeepEqual(got, entry) {
				t.Fatalf("valid %d-byte command rejected or altered under %d-byte payload limit", len(data), limit)
			}
		}
		compareFlatCommandWithB188(t, data, len(entry.Payload)-1)
	}
}

func TestAuthorityCommandLegacyCompatibilityReturnedEntryOwnsInput(t *testing.T) {
	for _, raw := range []string{
		`{"sequence":18446744073709551615,"epoch":1,"incarnation":"generation","domain":"writerlease","payload":"AAECA/8=","previous":"previous","hash":"hash","decision":"commit"}`,
		`{"sequence":1,"incarnation":"\u0067eneration","domain":"a\u0000b","payload":[0,1,2,3,255],"previous":"previous","hash":"hash"}`,
	} {
		for _, form := range []string{raw, flatVersionedEntry(raw)} {
			data := []byte(form)
			original := append([]byte(nil), data...)
			want, err := strictB188DecodeCommand(original, 1024)
			if err != nil {
				t.Fatal(err)
			}
			got := compareFlatCommandWithB188(t, data, 1024)
			if !bytes.Equal(data, original) {
				t.Fatal("decoding mutated its caller's input")
			}
			got.Payload[0] ^= 0xff
			if !bytes.Equal(data, original) {
				t.Fatal("returned payload aliases its caller's input")
			}
			got.Payload[0] ^= 0xff
			for i := range data {
				data[i] = 0
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("input reuse changed returned Entry: got=%+v want=%+v", got, want)
			}
		}
	}
}

func FuzzAuthorityCommandLegacyCompatibility(f *testing.F) {
	for _, data := range []string{`{}`, `{"sequence":null}`, `{"sequence":18446744073709551615}`, `{"payload":[0,1,255]}`, `{"payload":"AQ\r\nID"}`, `{"sequence":1,"\u0073equence":2}`, `{"sequence":-1,"payload":{"x":1,"x":2}}`, `{"domain":"\ud800"}`, "{\"domain\":\"\xff\"}", flatVersionedEntry(`{"payload":null}`), `{} true`, `{"sequence":`} {
		f.Add([]byte(data), uint8(3))
	}
	f.Fuzz(func(t *testing.T, data []byte, choice uint8) {
		// Bound each differential input and allocations. The accompanying
		// artifact command uses an explicit 10000x run budget, below 1M.
		if len(data) > 4096 {
			t.Skip()
		}
		limits := [...]int{-1, 0, 1, 1024, 16 << 20, 64 << 20, (64 << 20) + 1}
		compareFlatCommandWithB188(t, data, limits[int(choice)%len(limits)])
	})
}
