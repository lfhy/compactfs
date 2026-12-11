package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func TestMembershipCommandInitValidation(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "missing action", want: "requires status"},
		{name: "bad action", args: []string{"promote"}, want: "action must be"},
		{name: "missing target", args: []string{"status", "--cluster-config", "config.json"}, want: "requires --cluster-config and --server"},
		{name: "status mutation flag", args: []string{"status", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta-2"}, want: "status accepts only"},
		{name: "add missing plan", args: []string{"add", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta-4", "--address", "127.0.0.1:9004"}, want: "requires --plan"},
		{name: "plan rejects id", args: []string{"plan", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta-4", "--plan", "plan.json"}, want: "does not accept --id"},
		{name: "add bad address", args: []string{"add", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta-4", "--address", "missing-port", "--plan", "plan.json"}, want: "host:port"},
		{name: "remove rejects address", args: []string{"remove", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta-3", "--address", "127.0.0.1:9003", "--plan", "plan.json"}, want: "only valid with add"},
		{name: "transfer whitespace id", args: []string{"transfer", "--cluster-config", "config.json", "--server", "http://127.0.0.1:1", "--id", "meta 2", "--plan", "plan.json"}, want: "trimmed token"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := (&membershipCommand{}).Init(test.args...)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Init(%v) err=%v, want %q", test.args, err, test.want)
			}
		})
	}
}

func TestMembershipOperationPlanBinding(t *testing.T) {
	bootstrap := []hashicorpraft.Member{{ID: "meta-1", Address: "127.0.0.1:9001"}, {ID: "meta-2", Address: "127.0.0.1:9002"}, {ID: "meta-3", Address: "127.0.0.1:9003"}}
	withFourth := append(append([]hashicorpraft.Member(nil), bootstrap...), hashicorpraft.Member{ID: "meta-4", Address: "127.0.0.1:9004"})
	addPlan, err := hashicorpraft.BuildMembershipPlan("cluster", "group", 1, nil, bootstrap, withFourth, nil)
	if err != nil {
		t.Fatal(err)
	}
	removePlan, err := hashicorpraft.BuildMembershipPlan("cluster", "group", 2, &addPlan, bootstrap,
		[]hashicorpraft.Member{bootstrap[0], bootstrap[1], withFourth[3]}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateMembershipOperation(&addPlan, "add", "meta-4", "127.0.0.1:9004"); err != nil {
		t.Fatalf("valid add rejected: %v", err)
	}
	if err := validateMembershipOperation(&addPlan, "add", "meta-4", "127.0.0.1:9999"); err == nil {
		t.Fatal("add with wrong address was accepted")
	}
	if err := validateMembershipOperation(&addPlan, "remove", "meta-3", ""); err == nil {
		t.Fatal("removal still present in the plan was accepted")
	}
	if err := validateMembershipOperation(&removePlan, "remove", "meta-3", ""); err != nil {
		t.Fatalf("valid removal rejected: %v", err)
	}
	if err := validateMembershipOperation(&removePlan, "transfer", "meta-3", ""); err == nil {
		t.Fatal("transfer to a removed member was accepted")
	}
	if err := validateMembershipOperation(&removePlan, "transfer", "meta-1", ""); err != nil {
		t.Fatalf("valid transfer target rejected: %v", err)
	}
}

func TestMembershipCommandRPCAndPlanResponseBinding(t *testing.T) {
	secret, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := []hashicorpraft.Member{{ID: "meta-1", Address: "127.0.0.1:9001"}, {ID: "meta-2", Address: "127.0.0.1:9002"}, {ID: "meta-3", Address: "127.0.0.1:9003"}}
	withFourth := append(append([]hashicorpraft.Member(nil), bootstrap...), hashicorpraft.Member{ID: "meta-4", Address: "127.0.0.1:9004"})
	addPlan, err := hashicorpraft.BuildMembershipPlan("membership-cli", "group", 1, nil, bootstrap, withFourth, nil)
	if err != nil {
		t.Fatal(err)
	}
	removePlan, err := hashicorpraft.BuildMembershipPlan("membership-cli", "group", 2, &addPlan, bootstrap,
		[]hashicorpraft.Member{withFourth[0], withFourth[1], withFourth[3]}, nil)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	addPath := filepath.Join(directory, "add.json")
	removePath := filepath.Join(directory, "remove.json")
	if err := hashicorpraft.PublishMembershipPlanFile(addPath, addPlan); err != nil {
		t.Fatal(err)
	}
	if err := hashicorpraft.PublishMembershipPlanFile(removePath, removePlan); err != nil {
		t.Fatal(err)
	}

	handler := func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if len(principal.Roles) != 1 || principal.Roles[0] != "admin" {
			t.Fatalf("principal = %+v, want admin", principal)
		}
		result := metaAuthorityMembershipResult{Members: []hashicorpraft.Member{}}
		switch method {
		case "authority.membership.config":
			if string(bytes.TrimSpace(raw)) != "{}" {
				t.Fatalf("status payload = %s, want {}", raw)
			}
		case "authority.membership.observe":
			if string(bytes.TrimSpace(raw)) != "{}" {
				t.Fatalf("observe payload = %s, want {}", raw)
			}
			result = membershipResultForPlan(addPlan)
			result.NodeID, result.LeaderID, result.Term = "meta-3", "meta-2", 7
		case "authority.membership.plan":
			var request metaAuthorityMembershipPlanRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			if request.Plan.Digest != addPlan.Digest {
				t.Fatalf("plan request digest = %q, want %q", request.Plan.Digest, addPlan.Digest)
			}
			result = membershipResultForPlan(addPlan)
		case "authority.membership.add":
			var request metaAuthorityMembershipRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			if request.ID != "meta-4" || request.Address != "127.0.0.1:9004" {
				t.Fatalf("add request = %+v", request)
			}
			result = membershipResultForPlan(addPlan)
		case "authority.membership.remove":
			var request metaAuthorityMembershipRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			if request.ID != "meta-3" {
				t.Fatalf("remove request = %+v", request)
			}
			result = membershipResultForPlan(removePlan)
		case "authority.membership.transfer":
			var request metaAuthorityMembershipRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			if request.ID != "meta-2" {
				t.Fatalf("transfer request = %+v", request)
			}
			// A leader being removed still runs the predecessor plan while it
			// hands leadership to a successor-plan voter.
			result = membershipResultForPlan(addPlan)
		default:
			t.Fatalf("unexpected method %s", method)
		}
		return result, nil
	}
	rpcServer, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "membership-cli", NodeID: "meta-1",
		Keys:    map[string]cluster.Identity{"admin": {Principal: "admin", Roles: []string{"admin"}, SecretAccessKey: secret}},
		Handler: handler, PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(rpcServer)
	defer httpServer.Close()
	configPath := filepath.Join(directory, "admin.json")
	configRaw, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "membership-cli", Incarnation: "inc",
		MetaNodeID: "meta-1", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, configRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name, action, id, address, plan string
	}{
		{name: "status", action: "status"},
		{name: "plan", action: "plan", plan: addPath},
		{name: "add", action: "add", id: "meta-4", address: "127.0.0.1:9004", plan: addPath},
		{name: "remove", action: "remove", id: "meta-3", plan: removePath},
		{name: "transfer", action: "transfer", id: "meta-2", plan: removePath},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			command := &membershipCommand{action: test.action, config: configPath, server: httpServer.URL, id: test.id, address: test.address, plan: test.plan, timeout: time.Second}
			var output bytes.Buffer
			if err := command.run(t.Context(), &output); err != nil {
				t.Fatal(err)
			}
			var result metaAuthorityMembershipResult
			if err := json.Unmarshal(output.Bytes(), &result); err != nil {
				t.Fatalf("decode output %q: %v", output.String(), err)
			}
			if test.plan != "" && (result.PlanDigest == "" || result.PlanRevision == 0) {
				t.Fatalf("mutation output omitted live plan: %+v", result)
			}
		})
	}
	var adminConfig cluster.Config
	if err := json.Unmarshal(configRaw, &adminConfig); err != nil {
		t.Fatal(err)
	}
	observed, err := recoverMembershipTransfer(t.Context(), httpServer.URL, adminConfig, &removePlan, "meta-2")
	if err != nil {
		t.Fatalf("recover successful transfer: %v", err)
	}
	if observed.LeaderID != "meta-2" || observed.NodeID != "meta-3" || observed.Term != 7 {
		t.Fatalf("recovered transfer observation = %+v", observed)
	}
	shortCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := recoverMembershipTransfer(shortCtx, httpServer.URL, adminConfig, &removePlan, "meta-9"); err == nil {
		t.Fatal("recovery accepted a different leader")
	}
}

func TestMembershipTransferOutcomeClassification(t *testing.T) {
	if membershipTransferOutcomeAmbiguous(context.Background(), cluster.Error(cluster.CodeConflict, "refused")) {
		t.Fatal("typed RPC error was classified as an ambiguous transfer outcome")
	}
	if !membershipTransferOutcomeAmbiguous(context.Background(), io.ErrUnexpectedEOF) {
		t.Fatal("live-context transport loss was not classified as ambiguous")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if membershipTransferOutcomeAmbiguous(ctx, io.ErrUnexpectedEOF) {
		t.Fatal("canceled caller was retried through leader observation")
	}
}

func TestMembershipTransferTypedRPCErrorDoesNotEnterObservation(t *testing.T) {
	secret, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	members := []hashicorpraft.Member{{ID: "meta-1", Address: "127.0.0.1:9001"}, {ID: "meta-2", Address: "127.0.0.1:9002"}}
	plan, err := hashicorpraft.BuildMembershipPlan("typed-transfer", "group", 1, nil, members, members, nil)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	planPath := filepath.Join(directory, "plan.json")
	if err := hashicorpraft.PublishMembershipPlanFile(planPath, plan); err != nil {
		t.Fatal(err)
	}
	var observations atomic.Int32
	rpcServer, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "typed-transfer", NodeID: "meta-1",
		Keys: map[string]cluster.Identity{"admin": {Principal: "admin", Roles: []string{"admin"}, SecretAccessKey: secret}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
			switch method {
			case "authority.membership.transfer":
				return nil, cluster.Error(cluster.CodeConflict, "transfer refused by leader gate")
			case "authority.membership.observe":
				observations.Add(1)
				return metaAuthorityMembershipResult{LeaderID: "meta-2"}, nil
			default:
				return nil, fmt.Errorf("unexpected method %s", method)
			}
		},
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(rpcServer)
	defer httpServer.Close()
	configPath := filepath.Join(directory, "admin.json")
	configRaw, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "typed-transfer", Incarnation: "inc",
		MetaNodeID: "meta-1", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, configRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	command := &membershipCommand{action: "transfer", config: configPath, server: httpServer.URL, id: "meta-2", plan: planPath, timeout: 2 * time.Second}
	started := time.Now()
	err = command.run(t.Context(), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "conflict: transfer refused by leader gate") {
		t.Fatalf("typed transfer error = %v", err)
	}
	if got := observations.Load(); got != 0 {
		t.Fatalf("typed transfer error entered leader observation %d times", got)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("typed transfer error was delayed by %s", elapsed)
	}
}

func TestMembershipResponsePlanAcceptsOnlyTransferPredecessor(t *testing.T) {
	bootstrap := []hashicorpraft.Member{{ID: "meta-1", Address: "127.0.0.1:9001"}, {ID: "meta-2", Address: "127.0.0.1:9002"}, {ID: "meta-3", Address: "127.0.0.1:9003"}}
	plan1, err := hashicorpraft.BuildMembershipPlan("cluster", "group", 1, nil, bootstrap, bootstrap, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := hashicorpraft.BuildMembershipPlan("cluster", "group", 2, &plan1, bootstrap, bootstrap[:2], nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := membershipResponsePlan("transfer", &plan2, membershipResultForPlan(plan1))
	if err != nil {
		t.Fatalf("transfer predecessor rejected: %v", err)
	}
	if got.Revision != plan1.Revision || got.Digest != plan1.Digest || len(got.Members) != len(plan1.Members) {
		t.Fatalf("transfer predecessor projection = %+v, want plan revision %d", got, plan1.Revision)
	}
	if _, err := membershipResponsePlan("add", &plan2, membershipResultForPlan(plan1)); err == nil {
		t.Fatal("add accepted a predecessor plan response")
	}
	if _, err := membershipResponsePlan("transfer", &plan2, metaAuthorityMembershipResult{
		PlanRevision: plan1.Revision, PlanDigest: plan1.Digest, PlanMemberCount: len(plan1.Members) + 1,
	}); err == nil {
		t.Fatal("transfer accepted a predecessor with the wrong member count")
	}
}

func TestMembershipLeaderGateLeavesObservationUnlocked(t *testing.T) {
	for _, method := range []string{"authority.membership.config", "authority.membership.add", "authority.membership.remove", "authority.membership.transfer"} {
		if !authorityMembershipRequiresLeader(method) {
			t.Fatalf("%s bypassed the leader gate", method)
		}
	}
	for _, method := range []string{"authority.membership.plan", "authority.membership.certificate", "authority.membership.approve", "authority.membership.observe"} {
		if authorityMembershipRequiresLeader(method) {
			t.Fatalf("%s unexpectedly required leadership", method)
		}
	}
}

func membershipResultForPlan(plan hashicorpraft.MembershipPlan) metaAuthorityMembershipResult {
	members := make([]hashicorpraft.Member, len(plan.Members))
	for i, member := range plan.Members {
		members[i] = hashicorpraft.Member{ID: member.ID, Address: member.Address}
	}
	return metaAuthorityMembershipResult{Members: members, PlanRevision: plan.Revision, PlanDigest: plan.Digest, PlanMemberCount: len(plan.Members)}
}
