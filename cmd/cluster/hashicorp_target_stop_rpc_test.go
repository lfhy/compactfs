package clusterruntime

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestHashiCorpTargetStopRPCValidatesAcceptedResponse(t *testing.T) {
	request := cm.HashiCorpTargetStopRequest{
		IntentPath:   "/srv/compactfs-xfs/disk4/target/" + strings.Repeat("a", 8) + "/hashicorp-target-stop-intent.json",
		IntentSHA256: strings.Repeat("b", 64), MemberID: "node-a", CallerID: "operator-a",
	}
	if err := cm.ValidateHashiCorpTargetStopRequest(request); err != nil {
		t.Fatal(err)
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "target-stop-rpc", NodeID: "target-a", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"operator-ak": {Principal: "operator-a", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != cm.MethodHashiCorpTargetStop {
				t.Fatalf("method=%q", method)
			}
			var got cm.HashiCorpTargetStopRequest
			if err := json.Unmarshal(raw, &got); err != nil {
				return nil, err
			}
			return cm.HashiCorpTargetStopAccepted{
				Format: "compactfs-hashicorp-target-stop-accepted", FormatVersion: 1, Phase: "accepted",
				IntentPath: got.IntentPath, IntentSHA256: got.IntentSHA256, MemberID: got.MemberID,
				CallerID: got.CallerID, AcceptedAt: time.Date(2026, 12, 6, 9, 10, 11, 0, time.UTC).Format(time.RFC3339),
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() { httpServer.Close(); _ = server.Close(context.Background()) })
	client := HashiCorpTargetStopRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: "target-stop-rpc", NodeID: "target-a", AccessKeyID: "operator-ak", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	accepted, err := client.Request(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		t.Fatal(err)
	}
}

func TestHashiCorpTargetStopRPCRejectsInvalidRequestBeforeDial(t *testing.T) {
	client := HashiCorpTargetStopRPC{Endpoint: "http://127.0.0.1:1"}
	_, err := client.Request(context.Background(), cm.HashiCorpTargetStopRequest{IntentPath: "relative", IntentSHA256: strings.Repeat("a", 64), MemberID: "node-a", CallerID: "operator-a"})
	if err == nil || !strings.Contains(err.Error(), "validate target stop request") {
		t.Fatalf("err=%v", err)
	}
}
