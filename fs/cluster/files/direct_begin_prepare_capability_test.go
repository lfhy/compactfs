package files

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lfhy/compactfs/fs/core"
)

type beginPrepareHistoryAccess struct {
	core.Access
	enabled bool
}

func (a beginPrepareHistoryAccess) HistoryEnabled() bool { return a.enabled }

func TestDirectBeginPrepareRequiresKnownDisabledHistory(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	if !f.client.info.BeginPrepare || f.core.HistoryEnabled() {
		t.Fatal("real fixed/raw core did not advertise disabled-history capability")
	}
	for _, test := range []struct {
		name string
		fs   core.Access
		want bool
	}{
		{"real-core", f.core, true},
		{"unknown-wrapper", struct{ core.Access }{f.core}, false},
		{"enabled-history", beginPrepareHistoryAccess{f.core, true}, false},
		{"disabled-history", beginPrepareHistoryAccess{f.core, false}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := &Server{cfg: ServerConfig{FileSystem: test.fs, Store: f.server.cfg.Store, Encoder: "raw"}}
			if got := s.beginPrepareEnabled(); got != test.want {
				t.Fatalf("advertised=%t want=%t", got, test.want)
			}
			s.cfg.Encoder = "gzip"
			if s.beginPrepareEnabled() {
				t.Fatal("compressed encoder advertised raw combination")
			}
		})
	}
	cdc := newDirectFixture(t, true, "raw")
	if cdc.client.info.BeginPrepare {
		t.Fatal("CDC advertised fixed-window combination")
	}
}

func TestDirectBeginPrepareMalformedResultDoesNotUploadOrReplay(t *testing.T) {
	for _, mutate := range []string{"missing-object", "wrong-hash", "partial-plan"} {
		t.Run(mutate, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			client, calls := newBeginPrepareClient(t, f, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
				result, err := next()
				if method == "direct.begin_prepare" && err == nil {
					r := result.(reply)
					switch mutate {
					case "missing-object":
						r.Object = nil
					case "wrong-hash":
						r.Object.Ref.Hash = "00000000000000000000000000000000"
					case "partial-plan":
						r.Direct.Size = 1 << 20
					}
					result = r
				}
				return result, err
			})
			file := publishCommitFile(t, client, "invalid-combination")
			calls.reset()
			before := f.calls.Load()
			if n, err := file.WriteAt(t.Context(), []byte("complete body"), 0); n != 0 || err == nil {
				t.Fatalf("malformed response n=%d err=%v", n, err)
			}
			calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1, "direct.abort": 1})
			if f.calls.Load() != before {
				t.Fatal("malformed response uploaded bytes")
			}
			f.server.mu.Lock()
			remaining := len(f.server.leases)
			f.server.mu.Unlock()
			if remaining != 0 {
				t.Fatalf("malformed response retained %d plans", remaining)
			}
		})
	}
}
