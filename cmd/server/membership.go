package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"

	lfhflag "github.com/lfhy/flag"
)

// membershipCommand exposes the read-only HashiCorp voter view and the exact
// planned add/remove/transfer mutations through the product CLI. The Raft
// configuration log remains membership truth; --plan is an operator safety
// binding that must authorize the requested operation and must still be the
// live plan reported by the contacted leader before success is printed.
type membershipCommand struct {
	action, config, server string
	id, address, plan      string
	approvalToken          string
	timeout                time.Duration
}

func (c *membershipCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server membership requires status, add, remove or transfer")
	}
	c.action, args = args[0], args[1:]
	if c.action != "status" && c.action != "plan" && c.action != "add" && c.action != "remove" && c.action != "transfer" {
		return errors.New("server membership action must be status, plan, add, remove or transfer")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server membership "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "membership", "credentials", "", "admin role JSON")
	f.StringConfigVar(&c.server, "server", "membership", "server", "", "exact Meta control URL")
	f.DurationConfigVar(&c.timeout, "timeout", "membership", "timeout", 2*time.Minute, "whole RPC deadline")
	f.StringConfigVar(&c.id, "id", "membership", "id", "", "exact HashiCorp member id")
	f.StringConfigVar(&c.address, "address", "membership", "address", "", "HashiCorp peer host:port for the added voter")
	f.StringConfigVar(&c.plan, "plan", "membership", "plan", "", "canonical membership-plan.json authorizing this exact mutation")
	f.StringConfigVar(&c.approvalToken, "approval-token", "membership", "approval_token", "", "two-principal approval token when membership approval mode is required")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server membership does not accept positional arguments")
	}
	if strings.TrimSpace(c.config) == "" || strings.TrimSpace(c.server) == "" {
		return errors.New("server membership requires --cluster-config and --server")
	}
	if c.timeout <= 0 {
		return errors.New("server membership requires a positive --timeout")
	}
	if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
		return err
	}
	if c.action == "status" {
		if c.id != "" || c.address != "" || c.plan != "" || c.approvalToken != "" {
			return errors.New("server membership status accepts only --cluster-config, --server and --timeout")
		}
		return nil
	}
	c.id = strings.TrimSpace(c.id)
	c.plan = strings.TrimSpace(c.plan)
	if c.plan == "" {
		return errors.New("server membership plan/add/remove/transfer requires --plan")
	}
	if c.action == "plan" {
		if c.id != "" || c.address != "" {
			return errors.New("server membership plan does not accept --id or --address")
		}
		return nil
	}
	if c.id == "" {
		return errors.New("server membership add/remove/transfer requires --id and --plan")
	}
	if len(c.id) > 256 || strings.ContainsAny(c.id, " \t\r\n") {
		return errors.New("server membership --id must be a trimmed token of at most 256 bytes")
	}
	if c.action == "add" {
		c.address = strings.TrimSpace(c.address)
		if err := validateMembershipPeerAddress(c.address); err != nil {
			return fmt.Errorf("server membership add --address: %w", err)
		}
	} else if c.address != "" {
		return errors.New("server membership --address is only valid with add")
	}
	return nil
}

func (c *membershipCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *membershipCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("HashiCorp membership control requires admin credentials")
	}
	endpoint, err := clusterruntime.ControlEndpoint(c.server)
	if err != nil {
		return err
	}
	var plan *hashicorpraft.MembershipPlan
	if c.action != "status" {
		plan, err = hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(c.plan))
		if err != nil {
			return fmt.Errorf("load membership plan: %w", err)
		}
		if plan == nil {
			return errors.New("membership add/remove/transfer requires an existing --plan file")
		}
		if plan.ClusterID != cfg.ClusterID {
			return fmt.Errorf("membership plan cluster %q does not match identity cluster %q", plan.ClusterID, cfg.ClusterID)
		}
		if cfg.Consensus != nil && cfg.Consensus.GroupID != "" && plan.GroupID != cfg.Consensus.GroupID {
			return fmt.Errorf("membership plan group %q does not match identity group %q", plan.GroupID, cfg.Consensus.GroupID)
		}
		if c.action != "plan" {
			if err := validateMembershipOperation(plan, c.action, c.id, c.address); err != nil {
				return err
			}
		}
	}
	method := "authority.membership.config"
	var request any = struct{}{}
	switch c.action {
	case "plan":
		method = "authority.membership.plan"
		request = metaAuthorityMembershipPlanRequest{Plan: *plan, ApprovalToken: c.approvalToken}
	case "add":
		method = "authority.membership.add"
		request = metaAuthorityMembershipRequest{ID: c.id, Address: c.address, ApprovalToken: c.approvalToken}
	case "remove":
		method = "authority.membership.remove"
		request = metaAuthorityMembershipRequest{ID: c.id, ApprovalToken: c.approvalToken}
	case "transfer":
		method = "authority.membership.transfer"
		request = metaAuthorityMembershipRequest{ID: c.id, ApprovalToken: c.approvalToken}
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return fmt.Errorf("dial Meta control: %w", err)
	}
	defer rpc.Close()
	var result metaAuthorityMembershipResult
	if err := rpc.Call(ctx, method, request, &result); err != nil {
		if c.action != "transfer" || !membershipTransferOutcomeAmbiguous(ctx, err) {
			return err
		}
		fmt.Fprintf(os.Stderr, "membership transfer RPC ended before a response: %v; observing target leader\n", err)
		recovered, recoverErr := recoverMembershipTransfer(ctx, endpoint, cfg, plan, c.id)
		if recoverErr != nil {
			return fmt.Errorf("membership transfer RPC ended before a response: %v; recovery: %w", err, recoverErr)
		}
		result = recovered
	}
	if err := validateMembershipResult(c.action, plan, result); err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}

// membershipTransferOutcomeAmbiguous separates a definite server result from a
// lost response. Once the server returns a typed RPCError, it evaluated the
// transfer and refused it; observing for a new leader would hide that result and
// turn an immediate admission/permission error into a ten-second timeout. A
// malformed or missing response remains ambiguous, but only while the caller's
// own context is still live.
func membershipTransferOutcomeAmbiguous(ctx context.Context, err error) bool {
	var remote *cluster.RPCError
	if errors.As(err, &remote) {
		return false
	}
	return ctx.Err() == nil
}

// A successful leadership transfer can close the old leader's response stream
// after TimeoutNow has already armed the target. Reconnect to the same endpoint
// and require both the bounded successor response and an observed leader id;
// a transport error alone is never treated as success. Other membership
// mutations retain their direct error semantics.
func recoverMembershipTransfer(ctx context.Context, endpoint string, cfg cluster.Config, submitted *hashicorpraft.MembershipPlan, target string) (metaAuthorityMembershipResult, error) {
	recoveryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rpcConfig := cfg.RPCConfig()
	var lastErr error
	for {
		callCtx, callCancel := context.WithTimeout(recoveryCtx, time.Second)
		rpc, err := cluster.DialRPC(callCtx, endpoint, rpcConfig)
		if err == nil {
			var status metaAuthorityMembershipResult
			err = rpc.Call(callCtx, "authority.membership.observe", struct{}{}, &status)
			_ = rpc.Close()
			if err == nil {
				if err = validateMembershipResult("transfer", submitted, status); err == nil && status.LeaderID == target {
					callCancel()
					return status, nil
				}
				if err == nil {
					err = fmt.Errorf("leader id is %q, want %q", status.LeaderID, target)
				}
			}
		}
		callCancel()
		lastErr = err
		select {
		case <-recoveryCtx.Done():
			return metaAuthorityMembershipResult{}, fmt.Errorf("target leader %q was not observed within %s: %v", target, 10*time.Second, lastErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func validateMembershipResult(action string, submitted *hashicorpraft.MembershipPlan, result metaAuthorityMembershipResult) error {
	if submitted == nil {
		return nil
	}
	responsePlan, err := membershipResponsePlan(action, submitted, result)
	if err != nil {
		return err
	}
	if action != "plan" {
		return validateMembershipConfiguration(result.Members, responsePlan)
	}
	return nil
}

// membershipResponsePlan binds the printed committed configuration to the
// operator-supplied plan. Add/remove/plan must report the submitted revision.
// A transfer is executed by the current leader, which may still run the
// immediate predecessor when that leader is itself being removed. That narrow
// case is accepted only when revision, digest and previous-member count match
// the submitted plan's canonical predecessor, so an unrelated older state or
// another cluster's plan cannot pass the postcondition.
func membershipResponsePlan(action string, submitted *hashicorpraft.MembershipPlan, result metaAuthorityMembershipResult) (*hashicorpraft.MembershipPlan, error) {
	if submitted == nil {
		return nil, nil
	}
	if result.PlanDigest == submitted.Digest && result.PlanRevision == submitted.Revision && result.PlanMemberCount == len(submitted.Members) {
		return submitted, nil
	}
	if action == "transfer" && submitted.Revision > 0 && result.PlanRevision+1 == submitted.Revision &&
		result.PlanDigest == submitted.PreviousSHA256 && result.PlanMemberCount == len(submitted.PreviousMembers) {
		previous := &hashicorpraft.MembershipPlan{
			Revision: result.PlanRevision,
			Digest:   result.PlanDigest,
			Members:  append([]hashicorpraft.MembershipMember(nil), submitted.PreviousMembers...),
		}
		return previous, nil
	}
	return nil, fmt.Errorf("membership response plan %d/%s/%d does not match submitted %d/%s/%d",
		result.PlanRevision, result.PlanDigest, result.PlanMemberCount,
		submitted.Revision, submitted.Digest, len(submitted.Members))
}

func validateMembershipPeerAddress(value string) error {
	if value == "" {
		return errors.New("host:port is required")
	}
	if strings.TrimSpace(value) != value || strings.ContainsAny(value, " \t\r\n") {
		return errors.New("host:port must not contain whitespace")
	}
	host, portText, err := net.SplitHostPort(value)
	if err != nil {
		return fmt.Errorf("invalid host:port: %w", err)
	}
	if host == "" {
		return errors.New("host must not be empty")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("port must be between 1 and 65535")
	}
	return nil
}

func validateMembershipOperation(plan *hashicorpraft.MembershipPlan, action, id, address string) error {
	switch action {
	case "add":
		member, ok := plan.EffectiveMember(id)
		if !ok || member.Address != address {
			return fmt.Errorf("plan revision %d does not authorize add of %s@%s", plan.Revision, id, address)
		}
		for _, previous := range plan.PreviousMembers {
			if previous.ID == id {
				return fmt.Errorf("plan revision %d already contains %s in its previous membership", plan.Revision, id)
			}
		}
	case "remove":
		if _, ok := plan.EffectiveMember(id); ok {
			return fmt.Errorf("plan revision %d still contains member %s; publish the successor plan first", plan.Revision, id)
		}
		found := false
		for _, previous := range plan.PreviousMembers {
			found = found || previous.ID == id
		}
		if !found {
			return fmt.Errorf("plan revision %d does not remove existing member %s", plan.Revision, id)
		}
	case "transfer":
		if _, ok := plan.EffectiveMember(id); !ok {
			return fmt.Errorf("plan revision %d does not contain transfer target %s", plan.Revision, id)
		}
	default:
		return fmt.Errorf("unsupported membership action %q", action)
	}
	return nil
}

func validateMembershipConfiguration(members []hashicorpraft.Member, plan *hashicorpraft.MembershipPlan) error {
	if len(members) != len(plan.Members) {
		return fmt.Errorf("committed membership has %d voters, plan revision %d has %d", len(members), plan.Revision, len(plan.Members))
	}
	planned := make(map[string]string, len(plan.Members))
	for _, member := range plan.Members {
		planned[member.ID] = member.Address
	}
	seen := make(map[string]bool, len(members))
	for _, member := range members {
		if seen[member.ID] {
			return fmt.Errorf("committed membership repeats voter %q", member.ID)
		}
		seen[member.ID] = true
		if address, ok := planned[member.ID]; !ok || address != member.Address {
			return fmt.Errorf("committed voter %q at %q does not match plan revision %d", member.ID, member.Address, plan.Revision)
		}
	}
	return nil
}
