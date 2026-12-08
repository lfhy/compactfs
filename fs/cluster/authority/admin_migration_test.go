package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminMigrationHandlerRequiresAdminAndStrictRequests(t *testing.T) {
	called := 0
	handler := adminMigrationHandler(
		func(context.Context, MigrationFence) (MigrationAdminResult, error) {
			called++
			return MigrationAdminResult{}, nil
		},
		nil,
		func(context.Context, string) (MigrationAdminResult, error) {
			called++
			return MigrationAdminResult{}, nil
		},
		func() MigrationAdminResult { called++; return MigrationAdminResult{} },
	)
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	validFence := `{"fence":{"format":"compactfs-authority-migration-fence","format_version":1,"migration_id":"11111111111111111111111111111111","authority_migration_id":"22222222222222222222222222222222","native_migration_id":"33333333333333333333333333333333","destination":{"engine":"weighted-raft","engine_version":1},"source":{"engine":"weighted-raft","engine_version":1,"cluster_id":"c","node_id":"n","incarnation":"i","epoch":1,"last":0,"committed":0,"applied":0,"head_hash":""}}}`
	for name, test := range map[string]struct {
		principal cluster.Principal
		method    string
		raw       string
		code      string
	}{
		"non-admin":       {principal: cluster.Principal{ID: "writer", Roles: []string{"client"}}, method: MethodMigrationFence, raw: validFence, code: cluster.CodePermissionDenied},
		"unknown-field":   {principal: admin, method: MethodMigrationFence, raw: `{"fence":{},"extra":1}`, code: cluster.CodeInvalidArgument},
		"duplicate-field": {principal: admin, method: MethodMigrationFence, raw: `{"fence":{},"fence":{}}`, code: cluster.CodeInvalidArgument},
		"null":            {principal: admin, method: MethodMigrationFence, raw: `null`, code: cluster.CodeInvalidArgument},
		"trailing":        {principal: admin, method: MethodMigrationFence, raw: validFence + ` {}`, code: cluster.CodeInvalidArgument},
		"clear-empty":     {principal: admin, method: MethodMigrationClear, raw: `{}`, code: cluster.CodeInvalidArgument},
		"status-nonempty": {principal: admin, method: MethodMigrationStatus, raw: `{"x":1}`, code: cluster.CodeInvalidArgument},
		"wrong-method":    {principal: admin, method: "authority.raft", raw: `{}`, code: cluster.CodeNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := handler(context.Background(), test.principal, test.method, json.RawMessage(test.raw))
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != test.code {
				t.Fatalf("error=%v want code %s", err, test.code)
			}
		})
	}
	if called != 0 {
		t.Fatalf("invalid requests invoked callbacks %d times", called)
	}
}

func TestAdminMigrationHandlerRoutesFenceClearAndStatus(t *testing.T) {
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	fence := MigrationFence{MigrationID: "11111111111111111111111111111111"}
	var gotFence MigrationFence
	var gotID string
	handler := adminMigrationHandler(
		func(_ context.Context, got MigrationFence) (MigrationAdminResult, error) {
			gotFence = got
			return MigrationAdminResult{Fence: &got}, nil
		},
		nil,
		func(_ context.Context, id string) (MigrationAdminResult, error) {
			gotID = id
			return MigrationAdminResult{}, nil
		},
		func() MigrationAdminResult { return MigrationAdminResult{Status: Status{ClusterID: "c"}} },
	)
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = handler(context.Background(), admin, MethodMigrationFence, raw); err != nil {
		t.Fatal(err)
	}
	if gotFence != fence {
		t.Fatalf("fence=%+v want=%+v", gotFence, fence)
	}
	if _, err = handler(context.Background(), admin, MethodMigrationClear, []byte(`{"migration_id":"11111111111111111111111111111111"}`)); err != nil {
		t.Fatal(err)
	}
	if gotID != fence.MigrationID {
		t.Fatalf("migration id=%q want=%q", gotID, fence.MigrationID)
	}
	value, err := handler(context.Background(), admin, MethodMigrationStatus, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok || result.Status.ClusterID != "c" {
		t.Fatalf("status result=%T %+v", value, value)
	}
}

func TestAdminMigrationHandlerRoutesOperationHold(t *testing.T) {
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	operation := MigrationOperation{MigrationID: "11111111111111111111111111111111", Token: token, FenceSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	var gotBegin MigrationOperationBeginRequest
	var gotEnd MigrationOperation
	handler := adminMigrationHandler(nil, nil, nil, nil, migrationOperationHandlers{
		begin: func(_ context.Context, migrationID, token string) (MigrationAdminResult, error) {
			gotBegin = MigrationOperationBeginRequest{MigrationID: migrationID, Token: token}
			return MigrationAdminResult{Operation: &operation}, nil
		},
		end: func(_ context.Context, value MigrationOperation) (MigrationAdminResult, error) {
			gotEnd = value
			return MigrationAdminResult{}, nil
		},
	})
	beginRaw, err := json.Marshal(MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: operation.Token})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), admin, MethodMigrationOperationBegin, beginRaw)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok || result.Operation == nil || *result.Operation != operation || gotBegin.MigrationID != operation.MigrationID || gotBegin.Token != operation.Token {
		t.Fatalf("begin result=%T %+v request=%+v", value, value, gotBegin)
	}
	endRaw, err := json.Marshal(MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationOperationEnd, endRaw); err != nil {
		t.Fatal(err)
	}
	if gotEnd != operation {
		t.Fatalf("end operation=%+v want=%+v", gotEnd, operation)
	}
}

func TestAdminMigrationHandlerWithQuiesceAndOperationsUsesStrictRoute(t *testing.T) {
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	operation := MigrationOperation{MigrationID: "11111111111111111111111111111111", Token: token, FenceSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	var beginCalls, endCalls int
	var gotOperation MigrationOperation
	handler := AdminMigrationHandlerWithQuiesceAndOperations(nil, nil, MigrationOperationHandlers{
		Begin: func(_ context.Context, migrationID, gotToken string) (MigrationAdminResult, error) {
			beginCalls++
			if migrationID != operation.MigrationID || gotToken != operation.Token {
				t.Fatalf("begin request migration=%q token=%q", migrationID, gotToken)
			}
			return MigrationAdminResult{Operation: &operation}, nil
		},
		End: func(_ context.Context, got MigrationOperation) (MigrationAdminResult, error) {
			endCalls++
			gotOperation = got
			return MigrationAdminResult{}, nil
		},
	})
	beginRaw, err := json.Marshal(MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: operation.Token})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationOperationBegin, beginRaw); err != nil {
		t.Fatal(err)
	}
	endRaw, err := json.Marshal(MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationOperationEnd, endRaw); err != nil {
		t.Fatal(err)
	}
	if beginCalls != 1 || endCalls != 1 || gotOperation != operation {
		t.Fatalf("custom callbacks begin=%d end=%d operation=%+v", beginCalls, endCalls, gotOperation)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationOperationBegin, []byte(`{"migration_id":"11111111111111111111111111111111","migration_id":"11111111111111111111111111111111","token":"`+token+`"}`)); err == nil {
		t.Fatal("duplicate operation begin field was accepted")
	}
	if beginCalls != 1 {
		t.Fatalf("strict decode invoked Begin on invalid request: %d", beginCalls)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "writer", Roles: []string{"client"}}, MethodMigrationOperationEnd, endRaw); err == nil {
		t.Fatal("non-admin operation end was accepted")
	}
}

func TestAdminMigrationOperationProofRequiresExactHeldOperationAndEvidence(t *testing.T) {
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion, MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32), Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}, Source: MigrationCut{Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, ClusterID: "proof", NodeID: "node", Incarnation: "inc", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32)}}
	digest, err := MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	op := MigrationOperation{MigrationID: fence.MigrationID, Token: strings.Repeat("b", 64), FenceSHA256: digest}
	fence.OperationToken = op.Token
	proof := func(_ context.Context, got MigrationOperation) (MigrationAdminResult, error) {
		copy := fence
		operation := got
		return MigrationAdminResult{Fence: &copy, Operation: &operation, Quiesced: true, ProofVersion: MigrationProofVersion, QuiesceEvidence: json.RawMessage(`{"owner":"proof"}`)}, nil
	}
	handler := AdminMigrationHandlerWithQuiesceAndOperations(nil, nil, MigrationOperationHandlers{Proof: proof})
	admin := cluster.Principal{ID: "admin", Roles: []string{"admin"}}
	raw, err := json.Marshal(MigrationOperationProofRequest{Operation: op})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), admin, MethodMigrationOperationProof, raw)
	if err != nil {
		t.Fatalf("proof route: %v", err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok {
		t.Fatalf("proof result type=%T", value)
	}
	if err := ValidateMigrationOperationProofResult(result, op); err != nil {
		t.Fatalf("proof result validation: %v", err)
	}
	bad := op
	bad.Token = strings.Repeat("c", 64)
	badRaw, err := json.Marshal(MigrationOperationProofRequest{Operation: bad})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationOperationProof, badRaw); err == nil {
		t.Fatal("mismatched proof operation unexpectedly succeeded")
	}
	missing := AdminMigrationHandlerWithQuiesceAndOperations(nil, nil, MigrationOperationHandlers{Proof: func(context.Context, MigrationOperation) (MigrationAdminResult, error) {
		return MigrationAdminResult{}, nil
	}})
	if _, err := missing(context.Background(), admin, MethodMigrationOperationProof, raw); err == nil {
		t.Fatal("proof without evidence unexpectedly succeeded")
	}
}

func TestValidateMigrationOperationResultsBindLiveFence(t *testing.T) {
	fence := testMigrationFence()
	fence.OperationToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	digest, err := MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	operation := MigrationOperation{MigrationID: fence.MigrationID, Token: fence.OperationToken, FenceSHA256: digest}
	begin := MigrationAdminResult{Fence: &fence, Operation: &operation}
	if err := ValidateMigrationOperationBeginResult(begin, operation); err != nil {
		t.Fatalf("begin result: %v", err)
	}
	endedFence := fence
	endedFence.OperationToken = ""
	ended := MigrationAdminResult{Fence: &endedFence}
	if err := ValidateMigrationOperationEndResult(ended, operation); err != nil {
		t.Fatalf("end result: %v", err)
	}
	bad := begin
	bad.Operation = nil
	if err := ValidateMigrationOperationBeginResult(bad, operation); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing begin operation err=%v", err)
	}
	bad = ended
	bad.Fence = &fence
	if err := ValidateMigrationOperationEndResult(bad, operation); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("live end token err=%v", err)
	}
}

func TestMigrationRPCErrorMapsFenceConflicts(t *testing.T) {
	handler := adminMigrationHandler(func(context.Context, MigrationFence) (MigrationAdminResult, error) {
		return MigrationAdminResult{}, ErrMigrationFenced
	}, nil, nil, nil)
	_, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, MethodMigrationFence, []byte(`{"fence":{}}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("error=%v", err)
	}
}

func TestAdminMigrationHandlerWithQuiesceReturnsPreFenceStableCut(t *testing.T) {
	a := migrationFenceFixture(t, t.TempDir())
	defer a.Close()
	fence := testMigrationFence()
	before := a.Status()
	callbackCalled := false
	evidence := json.RawMessage(`{"version":1,"quiesced":true}`)
	handler := AdminMigrationHandlerWithQuiesce(a, func(ctx context.Context, callback func() error) (json.RawMessage, error) {
		callbackCalled = true
		if err := callback(); err != nil {
			return nil, err
		}
		return evidence, nil
	})
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok {
		t.Fatalf("result type=%T", value)
	}
	if !callbackCalled || !result.Quiesced || result.ProofVersion != MigrationProofVersion {
		t.Fatalf("quiesce proof=%+v callback=%t", result, callbackCalled)
	}
	if result.StableCut != fence.Source {
		t.Fatalf("stable cut=%+v want=%+v", result.StableCut, fence.Source)
	}
	if string(result.QuiesceEvidence) != string(evidence) || !json.Valid(result.QuiesceEvidence) {
		t.Fatalf("quiesce evidence=%s want=%s", result.QuiesceEvidence, evidence)
	}
	if result.AuthorityStatus.Last != before.Last || result.AuthorityStatus.Committed != before.Committed || result.AuthorityStatus.Applied != before.Applied || !result.AuthorityStatus.Active {
		t.Fatalf("authority proof status=%+v before=%+v", result.AuthorityStatus, before)
	}
	if result.Status.Active {
		t.Fatalf("post-fence status was used as stable proof: %+v", result.Status)
	}
	if err := a.Check(context.Background()); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced authority check=%v", err)
	}
}

func TestAdminMigrationHandlerWithQuiesceRetriesExistingFence(t *testing.T) {
	a := migrationFenceFixture(t, t.TempDir())
	defer a.Close()
	fence := testMigrationFence()
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	evidence := json.RawMessage(`{"version":1,"quiesced":true,"retry":true}`)
	callbackCalled := false
	handler := AdminMigrationHandlerWithQuiesce(a, func(ctx context.Context, callback func() error) (json.RawMessage, error) {
		callbackCalled = true
		if err := callback(); err != nil {
			return nil, err
		}
		return evidence, nil
	})
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok || !callbackCalled || !result.Quiesced || result.Fence == nil || *result.Fence != fence {
		t.Fatalf("same-fence retry result=%T %+v callback=%t", value, value, callbackCalled)
	}
	if result.StableCut != fence.Source || result.AuthorityStatus.Active {
		t.Fatalf("same-fence retry proof=%+v", result)
	}
	if string(result.QuiesceEvidence) != string(evidence) {
		t.Fatalf("same-fence retry evidence=%s want=%s", result.QuiesceEvidence, evidence)
	}
	other := fence
	other.MigrationID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	otherRaw, err := json.Marshal(MigrationFenceRequest{Fence: other})
	if err != nil {
		t.Fatal(err)
	}
	_, err = handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, otherRaw)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("different fence retry error=%v", err)
	}
}

func TestAdminMigrationHandlerWithQuiesceRejectsInvalidEvidence(t *testing.T) {
	for name, evidence := range map[string]json.RawMessage{"empty": nil, "null": json.RawMessage(`null`), "invalid": json.RawMessage(`{"broken"`)} {
		t.Run(name, func(t *testing.T) {
			a := migrationFenceFixture(t, t.TempDir())
			defer a.Close()
			handler := AdminMigrationHandlerWithQuiesce(a, func(_ context.Context, callback func() error) (json.RawMessage, error) {
				if err := callback(); err != nil {
					return nil, err
				}
				return evidence, nil
			})
			raw, err := json.Marshal(MigrationFenceRequest{Fence: testMigrationFence()})
			if err != nil {
				t.Fatal(err)
			}
			_, err = handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
				t.Fatalf("evidence=%s error=%v", evidence, err)
			}
			if _, ok := a.MigrationFence(); !ok {
				t.Fatal("invalid evidence unexpectedly prevented durable fence")
			}
		})
	}
}

func TestAdminMigrationHandlerWithQuiesceNilFenceFailsClosedButLifecycleRemainsAvailable(t *testing.T) {
	a := migrationFenceFixture(t, t.TempDir())
	defer a.Close()
	handler := AdminMigrationHandlerWithQuiesce(a, nil)
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	raw, err := json.Marshal(MigrationFenceRequest{Fence: testMigrationFence()})
	if err != nil {
		t.Fatal(err)
	}
	_, err = handler(context.Background(), admin, MethodMigrationFence, raw)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("nil quiesce error=%v", err)
	}
	if _, ok := a.MigrationFence(); ok {
		t.Fatal("nil quiesce installed migration fence")
	}
	status, err := handler(context.Background(), admin, MethodMigrationStatus, []byte(`{}`))
	if err != nil {
		t.Fatalf("nil quiesce status err=%v", err)
	}
	if result, ok := status.(MigrationAdminResult); !ok || result.Status.ClusterID == "" {
		t.Fatalf("nil quiesce status=%T %+v", status, status)
	}
	if _, err := handler(context.Background(), admin, MethodMigrationClear, []byte(`{"migration_id":"11111111111111111111111111111111"}`)); err != nil {
		t.Fatalf("nil quiesce clear err=%v", err)
	}
}

func testNativePreviewRequest(fence MigrationFence) MigrationNativePreviewRequest {
	return MigrationNativePreviewRequest{
		Source: fence.Source, AuthorityDigest: strings.Repeat("a", 64),
		Domains: []MigrationNativePreviewDomain{{
			Name: "namespace", SourcePath: "/source/namespace.db", Target: "namespace.db",
		}},
	}
}

func testNativePreviewResult(t *testing.T, request MigrationNativePreviewRequest, id string) MigrationNativePreviewResult {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"format":         "compactfs-native-migration",
		"format_version": 1,
		"migration_id":   id,
		"source": map[string]any{
			"cluster_id": request.Source.ClusterID, "node_id": request.Source.NodeID,
			"incarnation": request.Source.Incarnation, "epoch": request.Source.Epoch,
			"last": request.Source.Last, "committed": request.Source.Committed,
			"applied": request.Source.Applied, "head_hash": request.Source.HeadHash,
			"authority_digest": request.AuthorityDigest,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return MigrationNativePreviewResult{ManifestID: id, ManifestSHA256: hex.EncodeToString(sum[:]), Manifest: raw}
}

func nativePreviewFence(t *testing.T, a *Authority) MigrationFence {
	t.Helper()
	fence := testMigrationFence()
	fence.NativeMigrationID = ""
	fence.Source = MigrationCut{
		Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID, Incarnation: a.Status().Incarnation,
		Epoch: a.Status().Epoch, Last: a.Status().Last, Committed: a.Status().Committed,
		Applied: a.Status().Applied, HeadHash: a.Status().HeadHash,
	}
	return fence
}

func TestAdminMigrationHandlerNativePreviewInstallsComputedIdentity(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	fence := nativePreviewFence(t, a)
	request := testNativePreviewRequest(fence)
	const previewID = "44444444444444444444444444444444"
	preview := testNativePreviewResult(t, request, previewID)
	var gotRequest MigrationNativePreviewRequest
	previewCalled := false
	handler := AdminMigrationHandlerWithQuiesceAndNativePreview(a, func(_ context.Context, callback func() error) (json.RawMessage, error) {
		if err := callback(); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"quiesced":true}`), nil
	}, func(_ context.Context, got MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
		previewCalled, gotRequest = true, got
		return preview, nil
	})
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence, NativePreview: &request})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(MigrationAdminResult)
	if !ok || !previewCalled || !reflect.DeepEqual(gotRequest, request) {
		t.Fatalf("preview handler result=%T called=%t request=%+v", value, previewCalled, gotRequest)
	}
	if result.Fence == nil || result.Fence.NativeMigrationID != previewID || result.NativePreview == nil || result.NativePreview.ManifestID != previewID {
		t.Fatalf("fence did not carry the computed native identity: %+v", result)
	}
	installed, ok := a.MigrationFence()
	if !ok || installed.NativeMigrationID != previewID || installed != *result.Fence {
		t.Fatalf("installed fence=%+v ok=%t", installed, ok)
	}
}

func TestAdminMigrationHandlerNativePreviewFailureDoesNotInstallFence(t *testing.T) {
	for name, test := range map[string]struct {
		preview func(context.Context, MigrationNativePreviewRequest) (MigrationNativePreviewResult, error)
	}{
		"callback-error": {preview: func(context.Context, MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
			return MigrationNativePreviewResult{}, errors.New("native file changed during preview")
		}},
		"wrong-digest": {preview: func(_ context.Context, request MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
			result := testNativePreviewResult(t, request, "44444444444444444444444444444444")
			result.ManifestSHA256 = strings.Repeat("b", 64)
			return result, nil
		}},
		"wrong-cut": {preview: func(_ context.Context, request MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
			request.Source.Epoch++
			return testNativePreviewResult(t, request, "44444444444444444444444444444444"), nil
		}},
		"wrong-authority-digest": {preview: func(_ context.Context, request MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
			request.AuthorityDigest = strings.Repeat("c", 64)
			return testNativePreviewResult(t, request, "44444444444444444444444444444444"), nil
		}},
		"malformed-manifest": {preview: func(context.Context, MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
			return MigrationNativePreviewResult{ManifestID: "44444444444444444444444444444444", ManifestSHA256: strings.Repeat("d", 64), Manifest: json.RawMessage(`{}`)}, nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
			defer a.Close()
			fence := nativePreviewFence(t, a)
			request := testNativePreviewRequest(fence)
			handler := AdminMigrationHandlerWithQuiesceAndNativePreview(a, func(_ context.Context, callback func() error) (json.RawMessage, error) {
				if err := callback(); err != nil {
					return nil, err
				}
				return json.RawMessage(`{"quiesced":true}`), nil
			}, test.preview)
			raw, err := json.Marshal(MigrationFenceRequest{Fence: fence, NativePreview: &request})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw); err == nil {
				t.Fatal("rejected native preview installed a fence")
			}
			if _, ok := a.MigrationFence(); ok {
				t.Fatal("rejected native preview left a durable fence")
			}
		})
	}
}

func TestAdminMigrationHandlerNativePreviewRequiresServiceAndMatchingCut(t *testing.T) {
	a := migrationFenceFixture(t, filepath.Join(t.TempDir(), "authority"))
	defer a.Close()
	fence := nativePreviewFence(t, a)
	request := testNativePreviewRequest(fence)
	quiesce := func(_ context.Context, callback func() error) (json.RawMessage, error) {
		if err := callback(); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"quiesced":true}`), nil
	}
	raw, err := json.Marshal(MigrationFenceRequest{Fence: fence, NativePreview: &request})
	if err != nil {
		t.Fatal(err)
	}
	withoutService := AdminMigrationHandlerWithQuiesce(a, quiesce)
	_, err = withoutService(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
		t.Fatalf("preview without service err=%v", err)
	}
	if _, ok := a.MigrationFence(); ok {
		t.Fatal("preview without service installed a fence")
	}
	other := testMigrationFence()
	other.NativeMigrationID = ""
	other.Source = fence.Source
	other.Source.Epoch++
	withService := AdminMigrationHandlerWithQuiesceAndNativePreview(a, quiesce, func(_ context.Context, got MigrationNativePreviewRequest) (MigrationNativePreviewResult, error) {
		return testNativePreviewResult(t, got, "44444444444444444444444444444444"), nil
	})
	raw, err = json.Marshal(MigrationFenceRequest{Fence: other, NativePreview: &request})
	if err != nil {
		t.Fatal(err)
	}
	_, err = withService(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodMigrationFence, raw)
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
		t.Fatalf("mismatched fence/request cut err=%v", err)
	}
	if _, ok := a.MigrationFence(); ok {
		t.Fatal("mismatched fence/request cut installed a fence")
	}
}
