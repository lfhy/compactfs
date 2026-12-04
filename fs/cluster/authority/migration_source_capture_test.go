package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
)

const sourceCaptureTestClusterID = "source-product-cluster"
const sourceCaptureTestGroup = "different-source-raft-group"
const sourceCaptureTestSecret = "source-capture-test-secret-0123456789"

type sourceCaptureTestPeer struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

// Real authenticated TCP/WebSocket Raft, three independent synchronous
// Authority databases and synthetic application domains. The quiesce JSON is
// an explicit local fixture; these tests do not qualify a product owner drain,
// source process shutdown, cross-host transfer, power loss or operator rollout.
type sourceCaptureTestCluster struct {
	ctx        context.Context
	nodes      map[string]*Authority
	domains    map[string]*localSnapshotTestDomain
	servers    map[string]*httptest.Server
	rpc        map[string]*cluster.RPCServer
	peers      map[string]*sourceCaptureTestPeer
	dropLeader atomic.Bool
}

func newSourceCaptureTestCluster(t *testing.T) *sourceCaptureTestCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	f := &sourceCaptureTestCluster{ctx: ctx, nodes: map[string]*Authority{}, domains: map[string]*localSnapshotTestDomain{},
		servers: map[string]*httptest.Server{}, rpc: map[string]*cluster.RPCServer{}, peers: map[string]*sourceCaptureTestPeer{}}
	t.Cleanup(func() {
		cancel()
		for _, a := range f.nodes {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, p := range f.peers {
			p.mu.Lock()
			if p.client != nil {
				_ = p.client.Close()
			}
			p.mu.Unlock()
		}
		for id, rpc := range f.rpc {
			stop, done := context.WithTimeout(context.Background(), time.Second)
			_ = rpc.Close(stop)
			done()
			f.servers[id].Close()
		}
	})
	root := t.TempDir()
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1, Priority: 1}, {ID: "c", Weight: 1, Priority: 1}}
	keys := map[string]cluster.Identity{}
	for _, member := range members {
		keys[member.ID+"-ak"] = cluster.Identity{Principal: member.ID, SecretAccessKey: sourceCaptureTestSecret + member.ID, Roles: []string{"meta"}}
	}
	for _, member := range members {
		id := member.ID
		a, err := Open(Config{Directory: filepath.Join(root, id), ClusterID: sourceCaptureTestClusterID, NodeID: id,
			PeerNodeID: "raft:" + sourceCaptureTestGroup, Incarnation: "source-capture-generation", Epoch: 3, Role: Follower,
			Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		f.nodes[id] = a
		domain := &localSnapshotTestDomain{}
		f.domains[id] = domain
		if err := a.Register("source-native", domain.apply); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark("source-native", domain.watermark); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterSnapshotParticipant("source-native", domain.participant()); err != nil {
			t.Fatal(err)
		}
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: sourceCaptureTestClusterID, NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
				return a.HandleRPC(ctx, principal, method, raw)
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id], f.servers[id] = rpc, httptest.NewServer(rpc)
		for _, peer := range members {
			if peer.ID != id {
				f.peers[id+":"+peer.ID] = &sourceCaptureTestPeer{}
			}
		}
	}
	for _, member := range members {
		id := member.ID
		cfg := raft.Config{Directory: filepath.Join(root, id, "raft"), ClusterID: sourceCaptureTestGroup, NodeID: id, Members: members,
			ElectionTimeout: 180 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 150 * time.Millisecond,
			Call: func(ctx context.Context, target string, request raft.Request) (raft.Response, error) {
				if f.dropLeader.Load() && (id == "a" || target == "a") {
					return raft.Response{}, errors.New("source capture test partition")
				}
				peer := f.peers[id+":"+target]
				peer.mu.Lock()
				defer peer.mu.Unlock()
				if peer.client == nil {
					client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: sourceCaptureTestClusterID, NodeID: "meta", AccessKeyID: id + "-ak", SecretAccessKey: sourceCaptureTestSecret + id})
					if err != nil {
						return raft.Response{}, err
					}
					peer.client = client
				}
				var response raft.Response
				err := peer.client.Call(ctx, "authority.raft", request, &response)
				if err != nil {
					_ = peer.client.Close()
					peer.client = nil
				}
				return response, err
			}}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	waitLocalSnapshotActive(t, ctx, f.nodes["a"])
	commitLocalSnapshotValue(t, ctx, f.nodes["a"], "source-native", "initial-source-value")
	return f
}

func sourceCaptureTestRequest() MigrationSourceCaptureRequest {
	return MigrationSourceCaptureRequest{Version: MigrationSourceCaptureVersion, AuthorityService: "meta", SourceFenceID: strings.Repeat("a", 32),
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}, CreatedAt: "2026-12-04T01:02:03Z", MaxImageBytes: SourceCaptureMaxImageBytes}
}

func sourceCaptureTestQuiesce(ctx context.Context, callback func() error) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := callback(); err != nil {
		return nil, err
	}
	return json.RawMessage(`{"fixture":"local-quiesce-only","production_owner_drain":false}`), nil
}

func sourceCaptureTestFence(capture MigrationSourceCapture) MigrationFence {
	return MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: capture.SourceFenceID, AuthorityMigrationID: capture.Authority.MigrationID, NativeMigrationID: strings.Repeat("b", 32),
		Destination: capture.Authority.Destination, Source: capture.Authority.Source}
}

func TestMigrationSourceCaptureThreeVoterWriteInvalidatesOldCut(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a := f.nodes["a"]
	request := sourceCaptureTestRequest()
	before := a.Status()
	old, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	if old.Membership.FormatVersion != weightedSourceMembershipEvidenceGroupVersion || old.Membership.RaftGroupID != sourceCaptureTestGroup || old.Membership.ClusterID != sourceCaptureTestClusterID || old.Membership.RaftGroupID == old.Membership.ClusterID || len(old.Membership.Members) != 3 {
		t.Fatalf("missing independent product/group identity: %+v", old.Membership)
	}
	if !reflect.DeepEqual(before, a.Status()) {
		t.Fatal("read-only capture changed the live application/generation")
	}
	if old.Authority.CreatedAt != request.CreatedAt || old.Membership.CreatedAt != request.CreatedAt {
		t.Fatal("capture refreshed the fixed operator timestamp")
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("capture installed a fence")
	}
	commitLocalSnapshotValue(t, f.ctx, a, "source-native", "business-after-capture")
	if err := a.InstallMigrationFence(f.ctx, sourceCaptureTestFence(old)); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("old captured cut fence accepted: %v", err)
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("rejected old cut installed a fence")
	}
	if !a.Status().Active {
		t.Fatal("definite old-cut refusal retired the source")
	}
	request.SourceFenceID = strings.Repeat("c", 32)
	newCapture, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	if newCapture.Authority.Source == old.Authority.Source || bytes.Equal(newCapture.SourceImage, old.SourceImage) {
		t.Fatal("new independent capture did not bind the business write")
	}
	fence := sourceCaptureTestFence(newCapture)
	membershipPath := filepath.Join(t.TempDir(), "source-membership-v2.json")
	if err := PublishWeightedSourceMembershipEvidence(membershipPath, newCapture.Authority, newCapture.Membership); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadWeightedSourceMembershipEvidence(membershipPath, newCapture.Authority)
	if err != nil || !reflect.DeepEqual(loaded, newCapture.Membership) {
		t.Fatalf("v2 membership round trip: %v", err)
	}
	if err := a.InstallMigrationFence(f.ctx, fence); err != nil {
		t.Fatalf("new exact cut fence: %v", err)
	}
	if _, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced source recaptured: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	created, _ := time.Parse(time.RFC3339, request.CreatedAt)
	planned, err := PlanAuthorityMigrationTo(a.cfg.Directory, EngineHashiCorpRaft, created)
	if err != nil {
		t.Fatal(err)
	}
	if planned != newCapture.Authority {
		t.Fatal("offline planner and live pure manifest constructor disagree")
	}
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(a.cfg.Directory, planned, newCapture.Membership); err != nil {
		t.Fatalf("different-group durable membership/fence failed: %v", err)
	}
	for _, edit := range []func(*WeightedSourceMembershipEvidence){
		func(v *WeightedSourceMembershipEvidence) {
			v.RaftGroupID = "changed-group"
			v.ConfigHash = raft.ConfigHashForMembers(v.RaftGroupID, v.Members)
		},
		func(v *WeightedSourceMembershipEvidence) { v.ConfigHash = strings.Repeat("0", 32) },
		func(v *WeightedSourceMembershipEvidence) { v.FormatVersion = 3 },
	} {
		bad := newCapture.Membership
		edit(&bad)
		if err := ValidateWeightedSourceMembershipEvidenceAtSource(a.cfg.Directory, planned, bad); err == nil {
			t.Fatal("changed group/hash/version accepted at durable source")
		}
	}
	readFence, err := ReadMigrationFence(a.cfg.Directory, fence.MigrationID)
	if err != nil || readFence != fence {
		t.Fatalf("cold durable source fence differs: %+v %v", readFence, err)
	}
}

func TestValidateMigrationSourceCaptureAtSourceBindsNativePlanAndFence(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a := f.nodes["a"]
	capture, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	fence := sourceCaptureTestFence(capture)
	if err := a.InstallMigrationFence(f.ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	nativeID := fence.NativeMigrationID
	if err := ValidateMigrationSourceCaptureAtSource(a.cfg.Directory, capture, capture.Authority, nativeID); err != nil {
		t.Fatalf("valid source capture rejected: %v", err)
	}
	if err := ValidateMigrationSourceCaptureAtSource(a.cfg.Directory, capture, capture.Authority, strings.Repeat("c", 32)); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("wrong native migration plan accepted: %v", err)
	}
	changed := capture.Authority
	changed.CreatedAt = "2026-12-04T01:02:04Z"
	if err := ValidateMigrationSourceCaptureAtSource(a.cfg.Directory, capture, changed, nativeID); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("changed offline Authority manifest accepted: %v", err)
	}
}

func TestMigrationSourceCaptureOwnedAndStrictCodecs(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a, request := f.nodes["a"], sourceCaptureTestRequest()
	capture, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "source-capture.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadMigrationSourceCapture(path)
	if err != nil || !reflect.DeepEqual(loaded, capture) {
		t.Fatalf("published source capture load differs: %v", err)
	}
	decoded, err := DecodeMigrationSourceCapture(raw)
	if err != nil || !reflect.DeepEqual(decoded, capture) {
		t.Fatalf("capture round trip differs: %v", err)
	}
	requestRaw, err := MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeMigrationSourceCaptureRequest(requestRaw); err != nil || got != request {
		t.Fatalf("request round trip: %+v %v", got, err)
	}
	for _, malformed := range [][]byte{append([]byte(" "), requestRaw...), append(append([]byte(nil), requestRaw...), []byte(`{}`)...), bytes.Replace(requestRaw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1), bytes.Replace(requestRaw, []byte(`"version":1`), []byte(`"unknown":1,"version":1`), 1), make([]byte, SourceCaptureMaxRequestBytes+1)} {
		if got, err := DecodeMigrationSourceCaptureRequest(malformed); err == nil || got != (MigrationSourceCaptureRequest{}) {
			t.Fatal("malformed request returned success/nonzero")
		}
	}
	for _, malformed := range [][]byte{append([]byte(" "), raw...), append(append([]byte(nil), raw...), []byte(`{}`)...), bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1), bytes.Replace(raw, []byte(`"version":1`), []byte(`"unknown":1,"version":1`), 1)} {
		if got, err := DecodeMigrationSourceCapture(malformed); err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("malformed capture returned success/nonzero")
		}
	}
	cases := []struct {
		name string
		edit func(*MigrationSourceCapture)
	}{
		{"version", func(v *MigrationSourceCapture) { v.Version++ }}, {"service", func(v *MigrationSourceCapture) { v.AuthorityService = "files" }},
		{"fence binding", func(v *MigrationSourceCapture) { v.SourceFenceID = strings.Repeat("f", 32) }}, {"zero limit", func(v *MigrationSourceCapture) { v.MaxImageBytes = 0 }},
		{"image limit", func(v *MigrationSourceCapture) { v.MaxImageBytes = 1 }}, {"inactive", func(v *MigrationSourceCapture) { v.Live.Active = false }},
		{"term", func(v *MigrationSourceCapture) { v.Live.Term = 0 }}, {"activation", func(v *MigrationSourceCapture) { v.Live.Activation = 0 }},
		{"head", func(v *MigrationSourceCapture) { v.Live.HeadHash = strings.Repeat("0", 32) }}, {"native watermark", func(v *MigrationSourceCapture) { v.Live.DomainApplied["source-native"]++ }},
		{"manifest", func(v *MigrationSourceCapture) { v.Authority.SourceDigest = strings.Repeat("0", 64) }}, {"group", func(v *MigrationSourceCapture) { v.Membership.RaftGroupID = "another-group" }},
		{"hash", func(v *MigrationSourceCapture) { v.Membership.ConfigHash = strings.Repeat("0", 32) }}, {"membership version", func(v *MigrationSourceCapture) { v.Membership.FormatVersion = 3 }},
		{"timestamp", func(v *MigrationSourceCapture) { v.Membership.CreatedAt = "2026-12-04T01:02:04Z" }}, {"image hash", func(v *MigrationSourceCapture) { v.SourceImage[0] ^= 1 }},
		{"null quiesce", func(v *MigrationSourceCapture) { v.QuiesceEvidence = json.RawMessage(`null`) }}, {"duplicate quiesce", func(v *MigrationSourceCapture) { v.QuiesceEvidence = json.RawMessage(`{"a":1,"a":2}`) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, err := DecodeMigrationSourceCapture(raw)
			if err != nil {
				t.Fatal(err)
			}
			tc.edit(&v)
			v.SHA256, err = migrationSourceCaptureDigest(v)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := MarshalMigrationSourceCapture(v); err == nil {
				t.Fatal("self-rehashed invalid capture accepted")
			}
			encoded, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := DecodeMigrationSourceCapture(encoded); err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
				t.Fatal("invalid capture decoded with success/nonzero")
			}
		})
	}
	capture.SourceImage[0] ^= 1
	capture.Live.DomainApplied["source-native"]++
	capture.Membership.Members[0].Weight++
	capture.QuiesceEvidence[0] = '['
	if !bytes.Equal(decoded.SourceImage, rawSourceCaptureImage(t, raw)) || decoded.Membership.Members[0].Weight != 1 {
		t.Fatal("decoded evidence aliases another result")
	}
	fresh, err := a.CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	if err != nil || !bytes.Equal(fresh.SourceImage, decoded.SourceImage) || !reflect.DeepEqual(fresh.Live, decoded.Live) || !reflect.DeepEqual(fresh.Membership, decoded.Membership) {
		t.Fatalf("returned mutation escaped into Authority: %v", err)
	}
}

func rawSourceCaptureImage(t *testing.T, raw []byte) []byte {
	t.Helper()
	v, err := DecodeMigrationSourceCapture(raw)
	if err != nil {
		t.Fatal(err)
	}
	return v.SourceImage
}

func TestMigrationSourceCaptureAdmissionQuiesceLimitsAndHandler(t *testing.T) {
	f := newSourceCaptureTestCluster(t)
	a, request := f.nodes["a"], sourceCaptureTestRequest()
	assertZero := func(name string, got MigrationSourceCapture, err error) {
		t.Helper()
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatalf("%s succeeded/returned nonzero: %v", name, err)
		}
	}
	got, err := f.nodes["b"].CaptureMigrationSource(f.ctx, request, sourceCaptureTestQuiesce)
	assertZero("follower", got, err)
	got, err = a.CaptureMigrationSource(f.ctx, request, nil)
	assertZero("nil quiesce", got, err)
	for _, evidence := range []json.RawMessage{nil, json.RawMessage(`null`), json.RawMessage(`{"broken":`), json.RawMessage(`{"a":1,"a":2}`), json.RawMessage(`"` + strings.Repeat("x", SourceCaptureMaxQuiesceBytes) + `"`)} {
		got, err = a.CaptureMigrationSource(f.ctx, request, func(ctx context.Context, cb func() error) (json.RawMessage, error) {
			if err := cb(); err != nil {
				return nil, err
			}
			return evidence, nil
		})
		assertZero("invalid quiesce", got, err)
	}
	got, err = a.CaptureMigrationSource(f.ctx, request, func(context.Context, func() error) (json.RawMessage, error) { return json.RawMessage(`{}`), nil })
	assertZero("uninvoked callback", got, err)
	got, err = a.CaptureMigrationSource(f.ctx, request, func(ctx context.Context, cb func() error) (json.RawMessage, error) {
		if err := cb(); err != nil {
			return nil, err
		}
		_ = cb()
		return json.RawMessage(`{}`), nil
	})
	assertZero("repeated callback", got, err)
	got, err = a.CaptureMigrationSource(f.ctx, request, func(ctx context.Context, cb func() error) (json.RawMessage, error) {
		if err := cb(); err != nil {
			return nil, err
		}
		return nil, errors.New("quiesce failed after capture")
	})
	assertZero("post callback failure", got, err)
	for _, edit := range []func(*MigrationSourceCaptureRequest){func(v *MigrationSourceCaptureRequest) { v.MaxImageBytes = 0 }, func(v *MigrationSourceCaptureRequest) { v.MaxImageBytes = 1 }, func(v *MigrationSourceCaptureRequest) { v.MaxImageBytes = SourceCaptureMaxImageBytes + 1 }, func(v *MigrationSourceCaptureRequest) { v.CreatedAt = "2026-12-04T01:02:03+00:00" }, func(v *MigrationSourceCaptureRequest) { v.CreatedAt = "" }, func(v *MigrationSourceCaptureRequest) { v.Destination.Engine = EngineWeightedRaft }} {
		bad := request
		edit(&bad)
		got, err = a.CaptureMigrationSource(f.ctx, bad, sourceCaptureTestQuiesce)
		assertZero("bad request/limit", got, err)
	}
	canceled, cancel := context.WithCancel(f.ctx)
	cancel()
	got, err = a.CaptureMigrationSource(canceled, request, sourceCaptureTestQuiesce)
	assertZero("canceled", got, err)
	handler := AdminMigrationSourceCaptureHandler(a, "meta", sourceCaptureTestQuiesce)
	raw, err := MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	for _, tc := range []struct {
		p      cluster.Principal
		method string
		raw    []byte
	}{
		{cluster.Principal{Roles: []string{"client"}}, MethodMigrationCaptureSource, raw},
		{admin, MethodMigrationCaptureSource + "_other", raw},
		{admin, MethodMigrationCaptureSource, append([]byte(" "), raw...)},
	} {
		value, err := handler(f.ctx, tc.p, tc.method, tc.raw)
		typed, ok := value.(MigrationSourceCapture)
		if err == nil || !ok || !reflect.DeepEqual(typed, MigrationSourceCapture{}) {
			t.Fatal("handler accepted unauthorized/inexact/malformed input")
		}
	}
	wrong := request
	wrong.AuthorityService = "auth"
	wrongRaw, _ := MarshalMigrationSourceCaptureRequest(wrong)
	value, err := handler(f.ctx, admin, MethodMigrationCaptureSource, wrongRaw)
	typed, ok := value.(MigrationSourceCapture)
	if err == nil || !ok || !reflect.DeepEqual(typed, MigrationSourceCapture{}) {
		t.Fatal("cross-service capture accepted")
	}
	value, err = handler(f.ctx, admin, MethodMigrationCaptureSource, raw)
	typed, ok = value.(MigrationSourceCapture)
	if err != nil || !ok || typed.AuthorityService != "meta" {
		t.Fatalf("exact handler capture failed: %v", err)
	}
	if _, err := MarshalMigrationSourceCapture(typed); err != nil {
		t.Fatal(err)
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("capture handler fenced source")
	}
	authHandler := AdminMigrationSourceCaptureHandler(a, "auth", sourceCaptureTestQuiesce)
	value, err = authHandler(f.ctx, admin, MethodMigrationCaptureSource, wrongRaw)
	typed, ok = value.(MigrationSourceCapture)
	if err != nil || !ok || typed.AuthorityService != "auth" {
		t.Fatalf("exact scoped Auth handler capture failed: %v", err)
	}
	if _, err := MarshalMigrationSourceCapture(typed); err != nil {
		t.Fatal(err)
	}
	missing := AdminMigrationSourceCaptureHandler(nil, "meta", sourceCaptureTestQuiesce)
	value, err = missing(f.ctx, admin, MethodMigrationCaptureSource, raw)
	typed, ok = value.(MigrationSourceCapture)
	if err == nil || !ok || !reflect.DeepEqual(typed, MigrationSourceCapture{}) {
		t.Fatal("missing owner returned success/nonzero")
	}
}

func TestMigrationSourceCaptureRejectsLostQuorumAndNativeDrift(t *testing.T) {
	t.Run("native watermark", func(t *testing.T) {
		f := newSourceCaptureTestCluster(t)
		a := f.nodes["a"]
		d := f.domains["a"]
		d.mu.Lock()
		d.marker++
		d.mu.Unlock()
		got, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("mismatched native state captured")
		}
	})
	t.Run("missing participant", func(t *testing.T) {
		f := newSourceCaptureTestCluster(t)
		a := f.nodes["a"]
		a.mu.Lock()
		delete(a.snapshots, "source-native")
		a.mu.Unlock()
		got, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("missing participant captured")
		}
	})
	t.Run("missing native reader", func(t *testing.T) {
		f := newSourceCaptureTestCluster(t)
		a := f.nodes["a"]
		a.mu.Lock()
		delete(a.watermarks, "source-native")
		a.mu.Unlock()
		got, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("missing native watermark reader captured")
		}
	})
	t.Run("quorum", func(t *testing.T) {
		f := newSourceCaptureTestCluster(t)
		f.dropLeader.Store(true)
		call, cancel := context.WithTimeout(f.ctx, 300*time.Millisecond)
		defer cancel()
		got, err := f.nodes["a"].CaptureMigrationSource(call, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("minority source captured without fresh quorum")
		}
	})
	t.Run("activation changes inside native capture", func(t *testing.T) {
		f := newSourceCaptureTestCluster(t)
		a := f.nodes["a"]
		a.mu.Lock()
		participant := a.snapshots["source-native"]
		original := participant.Capture
		participant.Capture = func(ctx context.Context, cut SnapshotDomain) ([]byte, error) {
			payload, err := original(ctx, cut)
			a.raft.activation.Add(1)
			return payload, err
		}
		a.snapshots["source-native"] = participant
		a.mu.Unlock()
		got, err := a.CaptureMigrationSource(f.ctx, sourceCaptureTestRequest(), sourceCaptureTestQuiesce)
		if err == nil || !reflect.DeepEqual(got, MigrationSourceCapture{}) {
			t.Fatal("changed activation accepted")
		}
	})
}

func TestWeightedSourceMembershipV2PreservesV1BytesAndRules(t *testing.T) {
	source, manifest, v1 := weightedMembershipEvidenceFixture(t)
	type originalV1 struct {
		Format        string        `json:"format"`
		FormatVersion uint32        `json:"format_version"`
		MigrationID   string        `json:"migration_id"`
		SourceDigest  string        `json:"source_digest"`
		SourceFenceID string        `json:"source_fence_id"`
		ClusterID     string        `json:"cluster_id"`
		NodeID        string        `json:"node_id"`
		ConfigHash    string        `json:"config_hash"`
		Members       []raft.Member `json:"members"`
		CreatedAt     string        `json:"created_at"`
	}
	original := originalV1{v1.Format, v1.FormatVersion, v1.MigrationID, v1.SourceDigest, v1.SourceFenceID, v1.ClusterID, v1.NodeID, v1.ConfigHash, v1.Members, v1.CreatedAt}
	want, _ := json.Marshal(original)
	got, _ := json.Marshal(v1)
	if !bytes.Equal(want, got) || bytes.Contains(got, []byte(`raft_group_id`)) {
		t.Fatal("new field changed v1 canonical bytes")
	}
	if err := ValidateWeightedSourceMembershipEvidence(manifest, v1); err != nil {
		t.Fatal(err)
	}
	v1Path := filepath.Join(t.TempDir(), "original-v1.json")
	if err := os.WriteFile(v1Path, want, 0600); err != nil {
		t.Fatal(err)
	}
	if loaded, err := LoadWeightedSourceMembershipEvidence(v1Path, manifest); err != nil || !reflect.DeepEqual(loaded, v1) {
		t.Fatalf("original v1 bytes no longer load: %v", err)
	}
	if err := ValidateWeightedSourceMembershipEvidenceAtSource(source, manifest, v1); err != nil {
		t.Fatal(err)
	}
	bad := v1
	bad.RaftGroupID = v1.ClusterID
	if err := ValidateWeightedSourceMembershipEvidence(manifest, bad); err == nil {
		t.Fatal("v1 accepted group field")
	}
	bad = v1
	bad.ConfigHash = raft.ConfigHashForMembers("different-group", v1.Members)
	if err := ValidateWeightedSourceMembershipEvidence(manifest, bad); err == nil {
		t.Fatal("v1 relaxed group=cluster rule")
	}
	v2 := v1
	v2.FormatVersion = weightedSourceMembershipEvidenceGroupVersion
	v2.RaftGroupID = "different-group"
	v2.ConfigHash = raft.ConfigHashForMembers(v2.RaftGroupID, v2.Members)
	if err := ValidateWeightedSourceMembershipEvidence(manifest, v2); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*WeightedSourceMembershipEvidence){func(v *WeightedSourceMembershipEvidence) { v.RaftGroupID = "" }, func(v *WeightedSourceMembershipEvidence) { v.RaftGroupID = "changed-group" }, func(v *WeightedSourceMembershipEvidence) { v.FormatVersion = 9 }} {
		bad = v2
		edit(&bad)
		if err := ValidateWeightedSourceMembershipEvidence(manifest, bad); err == nil {
			t.Fatal("bad v2 group/version accepted")
		}
	}
	created, _ := time.Parse(time.RFC3339, manifest.CreatedAt)
	constructed, err := newAuthorityMigrationManifest(manifest.Source, manifest.Destination, created)
	if err != nil || constructed != manifest {
		t.Fatalf("pure constructor differs from v1 manifest: %+v %v", constructed, err)
	}
	zeroTime, err := newAuthorityMigrationManifest(manifest.Source, manifest.Destination, time.Time{})
	if err != nil || zeroTime.CreatedAt != "0001-01-01T00:00:00Z" {
		t.Fatalf("legacy zero timestamp changed: %s %v", zeroTime.CreatedAt, err)
	}
}
