//go:build linux

package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

type hashicorpNativeMapping struct {
	Version string    `json:"version"`
	Size    int64     `json:"size"`
	Index   int       `json:"index"`
	Ref     chunk.Ref `json:"ref"`
}

// This phase uses only existing product RPCs. The same live service retains
// its original session, handle, lease and published object after an admin
// fence. Its rejected commit must therefore pass the RAM ownership checks and
// reach Manager.Validate inside the strict native engine's Authority prepare.
func assertHashiCorpNativeWriterAdmission(t *testing.T, ctx context.Context, endpoint, credentials, root string, httpClient *http.Client) {
	t.Helper()
	evidenceRoot := filepath.Join(root, "native-admission")
	if err := os.Mkdir(evidenceRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	p := prepareNamedHashiCorpPausedWriter(t, ctx, endpoint, credentials, evidenceRoot, httpClient,
		"netns-native-admission.bin", "netns-native-admission")
	call, stop := context.WithDeadline(ctx, p.record.Expires)
	defer stop()
	beforeMapping := p.nativeMapping(t, call)
	if beforeMapping.Ref.Hash != chunk.Hash(p.baseline) || beforeMapping.Size != int64(len(p.baseline)) {
		t.Fatalf("native admission requires the unchanged baseline mapping: %+v", beforeMapping)
	}
	p.evidence(t, "mapping-before.json", beforeMapping)
	p.assertLocalPublishedPlan(t, call, "local-plan-before-fence.json")
	beforeStatus := p.nativeServiceStatus(t, call, endpoint)
	p.evidence(t, "service-before-fence.json", beforeStatus)
	beforeNamespace, ok := beforeStatus.DomainApplied["namespace"]
	if !ok || beforeNamespace == 0 {
		t.Fatalf("missing Authority namespace apply watermark before fence: %+v", beforeStatus)
	}

	admin := p.dial(t, call, endpoint, p.admin)
	defer admin.Close()
	var fenced writerlease.FenceResult
	// One exact-generation mutation, without a retry or a replacement handle.
	if err := admin.Call(call, writerlease.MethodFence, writerlease.FenceRequest{ExpectedFence: p.before.Fence, Reason: "native admission regression"}, &fenced); err != nil {
		t.Fatalf("authenticated native-admission fence: %v", err)
	}
	p.evidence(t, "fence-response.json", fenced)
	if fenced.Fence != p.record.Fence+1 || fenced.Epoch <= p.before.Epoch {
		t.Fatalf("admin fence did not advance the observed generation: before=%+v fence=%+v", p.before, fenced)
	}
	// Take one fresh List after the acknowledged fence, not a TTL/poll loop.
	after := p.list(t, call, endpoint, p.record.SessionID)
	p.evidence(t, "paused-writer-after-admin-fence.json", after)
	if after.Fence != fenced.Fence || after.Epoch != fenced.Epoch || len(after.Leases) != 0 || !time.Now().Before(p.record.Expires) {
		t.Fatalf("admin fence left the old token active before expiry: old=%+v fence=%+v after=%+v", p.record, fenced, after)
	}
	p.assertSameNativeService(t, beforeStatus, p.nativeServiceStatus(t, call, endpoint))
	p.assertLocalPublishedPlan(t, call, "local-plan-after-fence.json")

	// Crucially, this is the original connection, session and handle. The old
	// local plan exists, and both its lease expiry and mapping CAS remain valid.
	reply, commitErr := hashicorpWriterCall(call, p.rpc, "direct.commit", p.request)
	p.evidence(t, "commit-response.json", reply)
	afterMapping := p.nativeMapping(t, call)
	p.evidence(t, "mapping-after-commit.json", afterMapping)
	afterStatus := p.nativeServiceStatus(t, call, endpoint)
	p.evidence(t, "service-after-commit.json", afterStatus)
	if !errors.Is(commitErr, syscall.ESTALE) || !strings.Contains(reply.Message, writerlease.ErrStale.Error()) {
		// A product with the native admission callback disabled reaches here
		// with a successful commit and the changed mapping captured above.
		t.Fatalf("original live plan must fail native lease admission: errno=%d message=%q err=%v before_mapping=%+v after_mapping=%+v", reply.Errno, reply.Message, commitErr, beforeMapping, afterMapping)
	}
	p.assertSameNativeService(t, beforeStatus, afterStatus)
	if afterMapping != beforeMapping || afterStatus.DomainApplied["namespace"] != beforeNamespace {
		t.Fatalf("rejected native commit changed mapping or Authority namespace apply watermark: before=%+v after=%+v namespace=%d/%d", beforeMapping, afterMapping, beforeNamespace, afterStatus.DomainApplied["namespace"])
	}
	client := p.filesClient(t, call, endpoint)
	readMetaRestartFile(t, call, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	p.assertLocalPublishedPlan(t, call, "local-plan-after-rejected-commit.json")
	// A live RAM plan still blocks overlapping begin on this service until it
	// is explicitly aborted. That local conflict is independent of fencing.
	aborted, err := hashicorpWriterCall(call, p.rpc, "direct.abort", p.request)
	if err != nil {
		t.Fatalf("abort the retained fenced local plan: %v", err)
	}
	p.evidence(t, "abort-response.json", aborted)
	if call.Err() != nil || !time.Now().Before(p.record.Expires) {
		t.Fatalf("native admission regression completed after old token expiry: expires=%s now=%s err=%v", p.record.Expires, time.Now(), call.Err())
	}
	t.Logf("native admission rejected original live plan before expiry: inode=%d lease=%s old_fence=%d new_fence=%d term=%d activation=%d expires=%s now=%s; original local lookup survived, mapping/version, Authority namespace apply watermark and baseline body unchanged", p.inode, p.record.ID, p.record.Fence, fenced.Fence, beforeStatus.Term, beforeStatus.Activation, p.record.Expires, time.Now())
}

func (p *hashicorpPausedWriter) assertLocalPublishedPlan(t *testing.T, ctx context.Context, evidenceName string) {
	t.Helper()
	request := p.request
	request.Contents = []hashicorpWriterProbe{{Hash: p.published.Hash, RawSize: p.published.RawSize}}
	reply, err := hashicorpWriterCall(ctx, p.rpc, "direct.lookup", request)
	if err != nil || len(reply.Objects) != 1 || !reply.Objects[0].Existing || reply.Objects[0].Ref != p.published {
		t.Fatalf("original local plan and published object must remain usable: reply=%+v err=%v", reply, err)
	}
	// The RAM published-object fast path deliberately returns an empty ID.
	p.evidence(t, evidenceName, reply)
}

func (p *hashicorpPausedWriter) nativeMapping(t *testing.T, ctx context.Context) hashicorpNativeMapping {
	t.Helper()
	request := p.request
	request.Size = int64(len(p.baseline))
	reply, err := hashicorpWriterCall(ctx, p.rpc, "direct.read", request)
	if err != nil || reply.Direct == nil || reply.Direct.Version == "" {
		t.Fatalf("read native mapping through original handle: reply=%+v err=%v", reply, err)
	}
	plan := reply.Direct
	return hashicorpNativeMapping{Version: plan.Version, Size: plan.Size, Index: plan.Index, Ref: plan.Ref}
}

func (p *hashicorpPausedWriter) nativeServiceStatus(t *testing.T, ctx context.Context, endpoint string) cm.Status {
	t.Helper()
	status, err := readMetaRuntimeStatus(ctx, endpoint, p.http)
	if err != nil {
		t.Fatal(err)
	}
	if status.Consensus != string(cm.EngineHashiCorpRaft) || status.Role != cm.Leader || !status.Active || !status.Ready || status.Pending || status.Term == 0 || status.Activation == 0 {
		t.Fatalf("native admission requires an active HashiCorp service: %+v", status)
	}
	return status
}

func (p *hashicorpPausedWriter) assertSameNativeService(t *testing.T, before, after cm.Status) {
	t.Helper()
	if before.NodeID != after.NodeID || before.Incarnation != after.Incarnation || before.Epoch != after.Epoch || before.Term != after.Term || before.Activation != after.Activation {
		t.Fatalf("native admission must retain the original serving generation: before=%+v after=%+v", before, after)
	}
}
