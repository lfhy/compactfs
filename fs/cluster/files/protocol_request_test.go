package files

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRequestMetadataCursorWire(t *testing.T) {
	for _, test := range []struct {
		name string
		q    request
	}{
		{"volume", request{Session: "wire-session"}},
		{"getattr", request{Session: "wire-session", Inode: 42}},
		{"lookup", request{Session: "wire-session", Parent: 1, Name: "entry"}},
		{"readdir", request{Session: "wire-session", Parent: 1, Cursor: "previous", Limit: 64}},
		{"initial-feed", request{Session: "wire-session", ChangesAfter: meta.ChangeCursor{}}},
		{"feed-incarnation", request{Session: "wire-session", ChangesAfter: meta.ChangeCursor{Incarnation: [16]byte{1}}}},
		{"feed-generation", request{Session: "wire-session", ChangesAfter: meta.ChangeCursor{Generation: 7}}},
		{"feed-sequence", request{Session: "wire-session", ChangesAfter: meta.ChangeCursor{Sequence: 9}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			body, err := json.Marshal(test.q)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatal(err)
			}
			_, present := fields["changes_after"]
			if present != (test.q.ChangesAfter != (meta.ChangeCursor{})) {
				t.Fatalf("zero cursor omission/nonzero cursor preservation: %s", body)
			}
			decoded, err := decodeRequest(body)
			if err != nil || !reflect.DeepEqual(decoded, test.q) {
				t.Fatalf("wire round trip: got=%+v want=%+v err=%v", decoded, test.q, err)
			}

			// The outer field uses the previous tag and shadows only the
			// embedded request's cursor, retaining all other real wire fields.
			before, err := json.Marshal(struct {
				ChangesAfter meta.ChangeCursor `json:"changes_after,omitempty"`
				*request
			}{test.q.ChangesAfter, &test.q})
			if err != nil {
				t.Fatal(err)
			}
			beforeDecoded, err := decodeRequest(before)
			if err != nil || !reflect.DeepEqual(beforeDecoded, decoded) {
				t.Fatal("omission changed request semantics", err)
			}
			if test.q.ChangesAfter == (meta.ChangeCursor{}) {
				if len(before) <= len(body) {
					t.Fatalf("ordinary request did not shrink: before=%s after=%s", before, body)
				}
			} else if string(before) != string(body) {
				t.Fatalf("nonzero subscription cursor wire changed: before=%s after=%s", before, body)
			}
			t.Logf("cursor-wire before_bytes=%d after_bytes=%d saved_bytes=%d before=%s after=%s", len(before), len(body), len(before)-len(body), before, body)
		})
	}
}
