package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestCreateDataWithLeaseBatchStrictWireRejectsDuplicatesAndCaseAliases(t *testing.T) {
	for name, body := range map[string]string{
		"request-duplicate-root":      `{"session":"s","items":[{"name":"a","size":1}],"session":"t"}`,
		"request-duplicate-item":      `{"session":"s","items":[{"name":"a","name":"b","size":1}]}`,
		"request-escaped-duplicate":   `{"session":"s","items":[{"name":"a","\u006eame":"b","size":1}]}`,
		"request-case-alias-root":     `{"Session":"s","items":[{"name":"a","size":1}]}`,
		"request-case-alias-item":     `{"session":"s","items":[{"Name":"a","size":1}]}`,
		"reply-duplicate-root":        `{"create_batch_status":"fallback","create_batch_status":"ok"}`,
		"reply-case-alias-root":       `{"Create_Batch_Status":"fallback"}`,
		"reply-duplicate-entry":       `{"create_batch_status":"fallback","entry":{"Inode":1,"Inode":2}}`,
		"reply-duplicate-nested-item": `{"create_batch_sequence":1,"create_batch":[{"handle":"h","sequence":2,"sequence":3}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			if name[:7] == "request" {
				_, err = decodeBatchRequest(json.RawMessage(body))
			} else {
				_, err = decodeCreateWithLeaseBatchReply(json.RawMessage(body))
			}
			if err == nil || !strings.Contains(err.Error(), "duplicate") && !strings.Contains(err.Error(), "exactly match") {
				t.Fatalf("strict wire accepted ambiguous body: %v", err)
			}
		})
	}
}

func TestCreateDataWithLeaseBatchRequestRejectsAliasedFields(t *testing.T) {
	fields := map[string]string{
		"handle":       `"old-handle"`,
		"lease":        `"old-lease"`,
		"descriptor":   `{"hash":"content"}`,
		"publications": `[]`,
		"read_only":    `true`,
		"contents":     `[]`,
		"offset":       `1`,
	}
	for name, field := range fields {
		t.Run(name, func(t *testing.T) {
			raw := json.RawMessage(fmt.Sprintf(`{"session":"s","parent":1,"items":[{"name":"a","size":1}],"grant_format":2,%q:%s}`, name, field))
			if _, err := decodeBatchRequest(raw); err == nil {
				t.Fatalf("create batch request accepted method-irrelevant field %q", name)
			}
		})
	}
	valid := json.RawMessage(`{"session":"s","parent":1,"items":[{"name":"a","size":1}],"grant_format":2}`)
	q, err := decodeBatchRequest(valid)
	if err != nil || q.Session != "s" || q.Parent != 1 || len(q.Items) != 1 || q.Items[0] != (CreateBatchItem{Name: "a", Size: 1}) || q.GrantFormat != directGrantFormat {
		t.Fatalf("valid strict batch request=%+v err=%v", q, err)
	}
	if offset := q.Offset; offset != 0 {
		t.Fatalf("strict batch request retained offset %d", offset)
	}
	if _, err := decodeBatchRequest(json.RawMessage(`{"session":"s","items":[{"name":"a","size":1}]} {}`)); err == nil {
		t.Fatal("create batch request accepted trailing JSON")
	}
}

func TestCreateDataWithLeaseBatchReplyStrictWireDecode(t *testing.T) {
	for name, body := range map[string]string{
		"unknown-top-level":   `{"create_batch_status":"fallback","mystery":true}`,
		"shared-reply-field":  `{"create_batch_status":"fallback","objects":[]}`,
		"unknown-plan":        `{"create_batch_sequence":1,"create_batch":[{"handle":"h","entry":{},"direct":{"grant_format":2,"id":"l","mystery":true},"sequence":2}]}`,
		"unknown-entry-field": `{"create_batch_status":"fallback","entry":{"mystery":1}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeCreateWithLeaseBatchReply(json.RawMessage(body)); err == nil {
				t.Fatal("strict batch reply accepted an unknown field")
			}
		})
	}
	if _, err := decodeCreateWithLeaseBatchReply(json.RawMessage(`{"create_batch_status":"fallback"} {}`)); err == nil {
		t.Fatal("strict batch reply accepted trailing JSON")
	}
	r, err := decodeCreateWithLeaseBatchReply(json.RawMessage(`{"create_batch_status":"fallback"}`))
	if err != nil || !validCreateBatchFallbackReply(r) {
		t.Fatalf("valid fallback decode=%+v err=%v", r, err)
	}
	if _, err := decodeCreateWithLeaseBatchReply(json.RawMessage(`{
		"create_batch_sequence":1,
		"create_batch":[{"handle":"h","entry":{},"direct":{"grant_format":2,"id":"l","leaves":{"leaf":[{}]}},"sequence":2}]
	}`)); err == nil {
		t.Fatal("strict batch reply accepted non-empty first-window leaves")
	}
}

func TestCreateDataWithLeaseBatchReplyRejectsContradictoryEnvelope(t *testing.T) {
	fallbackBodies := []string{
		`{"create_batch_status":"fallback","create_lease_status":"fallback"}`,
		`{"create_batch_status":"fallback","create_batch_sequence":1}`,
		`{"create_batch_status":"fallback","handle":"h"}`,
		`{"create_batch_status":"fallback","entry":{"Inode":2}}`,
		`{"create_batch_status":"fallback","direct":{"grant_format":2,"id":"l"}}`,
	}
	for index, body := range fallbackBodies {
		r, err := decodeCreateWithLeaseBatchReply(json.RawMessage(body))
		if err != nil {
			t.Fatalf("fallback contradiction %d did not decode: %v", index, err)
		}
		if validCreateBatchFallbackReply(r) {
			t.Fatalf("fallback contradiction %d was accepted: %+v", index, r)
		}
	}
	success, err := decodeCreateWithLeaseBatchReply(json.RawMessage(`{
		"create_batch_sequence":1,
		"create_batch":[],
		"create_lease_status":"fallback"
	}`))
	if err != nil || validCreateBatchSuccessReply(success, 0) {
		t.Fatalf("contradictory success status decoded=%+v err=%v", success, err)
	}
}

func TestCreateDataWithLeaseBatchReplyRejectsLeaseContentAndSequenceAbuse(t *testing.T) {
	items := []CreateBatchItem{{Name: "a", Size: 4096}, {Name: "b", Size: 4096}}
	valid := validCreateBatchProtocolReply()
	if files, err := parseCreateBatchWireReply(nil, 1, 1, items, valid); err != nil || len(files) != len(items) {
		t.Fatalf("valid protocol reply files=%d err=%v", len(files), err)
	}
	for name, edit := range map[string]func(*reply){
		"duplicate-lease": func(r *reply) { r.CreateBatch[1].Direct.ID = r.CreateBatch[0].Direct.ID },
		"ref-raw-size":    func(r *reply) { r.CreateBatch[1].Direct.Ref.RawSize = 1 },
		"ref-manifest":    func(r *reply) { r.CreateBatch[1].Direct.Ref.Manifest = []byte("manifest") },
		"leaves":          func(r *reply) { r.CreateBatch[1].Direct.Leaves = map[string][]dataGrant{"leaf": nil} },
		"entry-kind":      func(r *reply) { r.CreateBatch[1].Entry.Kind = meta.KindDirectory },
		"entry-chunks":    func(r *reply) { r.CreateBatch[1].Entry.Chunks = []chunk.Ref{{Hash: "synthetic"}} },
		"zero-sequence":   func(r *reply) { r.CreateBatchSequence = 0 },
		"overflow-sequence": func(r *reply) {
			r.CreateBatchSequence = ^uint64(0)
			r.CreateBatch[0].Sequence = 0
			r.CreateBatch[1].Sequence = 1
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := valid
			candidate.CreateBatch = append([]createBatchItemReply(nil), valid.CreateBatch...)
			edit(&candidate)
			if files, err := parseCreateBatchWireReply(nil, 1, 1, items, candidate); err == nil || files != nil {
				t.Fatalf("abusive batch reply files=%v err=%v", files, err)
			}
		})
	}
}

func validCreateBatchProtocolReply() reply {
	expires := time.Now().Add(time.Minute)
	entryA := meta.Entry{Inode: 11, Parent: 1, Name: "a", Kind: meta.KindFile, Size: 4096}
	entryB := meta.Entry{Inode: 12, Parent: 1, Name: "b", Kind: meta.KindFile, Size: 4096}
	makePlan := func(entry meta.Entry, id string, epoch uint64) directPlan {
		return directPlan{
			GrantFormat: directGrantFormat,
			ID:          id,
			LeaseEpoch:  epoch,
			LeaseFence:  1,
			Version:     core.ExternalVersion(entry),
			Size:        4096,
			Expires:     expires,
			RenewAfter:  expires.Add(-30 * time.Second),
		}
	}
	return reply{
		CreateBatchSequence: 10,
		CreateBatch: []createBatchItemReply{
			{Handle: "h1", Entry: entryA, Direct: makePlan(entryA, "l1", 1), Sequence: 11},
			{Handle: "h2", Entry: entryB, Direct: makePlan(entryB, "l2", 2), Sequence: 12},
		},
	}
}

func TestCreateDataWithLeaseBatchFallbackStopsUnknownOutcome(t *testing.T) {
	items := []CreateBatchItem{{Name: "a", Size: 1}, {Name: "b", Size: 1}, {Name: "c", Size: 1}}
	for name, stopErr := range map[string]error{
		"indeterminate": errors.Join(cm.ErrIndeterminate, errors.New("unknown commit")),
		"stale":         syscall.ESTALE,
		"canceled":      context.Canceled,
		"deadline":      context.DeadlineExceeded,
		"unavailable":   errors.Join(cluster.Error(cluster.CodeUnavailable, "transport unknown"), syscall.EIO),
		// These errnos are also returned after a durable namespace create
		// (session close rotation, first-window mismatch, invalid core image),
		// so they cannot advance a fallback to the next name.
		"ebadf":  syscall.EBADF,
		"eagain": syscall.EAGAIN,
		"eacces": syscall.EACCES,
		"einval": syscall.EINVAL,
	} {
		t.Run(name, func(t *testing.T) {
			var calls []int
			files, err := runCreateBatchFallback(items, func(index int, _ CreateBatchItem) (core.DataFile, error) {
				calls = append(calls, index)
				if index == 1 {
					return nil, stopErr
				}
				return nil, nil
			})
			if !errors.Is(err, stopErr) || len(files) != len(items) || len(calls) != 2 || calls[0] != 0 || calls[1] != 1 {
				t.Fatalf("unknown fallback files=%d calls=%v err=%v", len(files), calls, err)
			}
		})
	}
}

func TestCreateDataWithLeaseBatchFallbackRetainsExplicitExistenceError(t *testing.T) {
	items := []CreateBatchItem{{Name: "occupied", Size: 1}, {Name: "fresh-a", Size: 1}, {Name: "fresh-b", Size: 1}}
	offline := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.CreateWithLease = true
		volume.CreateWithLeaseBatch = false
	})
	var names []string
	offline.handler = func(_ context.Context, method string, raw json.RawMessage) (any, error) {
		if method != "create_data_with_lease" {
			return reply{}, errors.New("unexpected fallback method " + method)
		}
		var q request
		if err := json.Unmarshal(raw, &q); err != nil {
			t.Fatal(err)
		}
		names = append(names, q.Name)
		if q.Name == "occupied" {
			return reply{Errno: uint32(syscall.EEXIST), Message: "occupied"}, nil
		}
		entry := meta.Entry{Inode: uint64(2 + len(names)), Parent: 1, Name: q.Name, Kind: meta.KindFile, Size: q.Size}
		expires := time.Now().Add(time.Minute)
		plan := directPlan{
			GrantFormat: directGrantFormat,
			ID:          "lease-" + q.Name,
			LeaseEpoch:  1,
			LeaseFence:  1,
			Version:     core.ExternalVersion(entry),
			Size:        q.Size,
			Expires:     expires,
			RenewAfter:  expires.Add(-30 * time.Second),
		}
		return reply{Handle: "handle-" + q.Name, Entry: entry, Direct: &plan}, nil
	}
	files, err := offline.client.CreateDataWithLeaseBatch(t.Context(), 1, items)
	if err == nil || !errors.Is(err, meta.ErrExists) || len(files) != len(items) ||
		files[0] != nil || files[1] == nil || files[2] == nil {
		t.Fatalf("explicit fallback files=%v err=%v", files, err)
	}
	if len(names) != len(items) || names[0] != "occupied" || names[1] != "fresh-a" || names[2] != "fresh-b" {
		t.Fatalf("explicit fallback creation order=%v", names)
	}
}

func TestCreateDataWithLeaseBatchFallbackStopsUnknownTransportBeforeNextItem(t *testing.T) {
	items := []CreateBatchItem{{Name: "a", Size: 1}, {Name: "b", Size: 1}, {Name: "c", Size: 1}}
	offline := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.CreateWithLease = true
		volume.CreateWithLeaseBatch = false
	})
	var calls int
	offline.handler = func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		if method != "create_data_with_lease" {
			return reply{}, errors.New("unexpected fallback method " + method)
		}
		calls++
		return nil, cluster.Error(cluster.CodeUnavailable, "transport outcome unknown")
	}
	files, err := offline.client.CreateDataWithLeaseBatch(t.Context(), 1, items)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable || len(files) != len(items) || calls != 1 {
		t.Fatalf("unknown fallback files=%d calls=%d err=%v", len(files), calls, err)
	}
}
