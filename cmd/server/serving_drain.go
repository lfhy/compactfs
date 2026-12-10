package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// servingDrainCommand exposes the authenticated per-member serving-drain
// lifecycle. Begin must reach the target member itself because only that
// process owns its Files barrier; end must reach the current Authority leader.
// Begin may additionally name the exact applied migration hold
// (--migration-id with --token) for a member whose serving generation was
// already retired by that fence; the contacted leader resolves the hold from
// applied consensus state and the two flags must be supplied together. The
// command never infers a drain from a timeout or clears one by name alone.
// --expect-node pins the operator's intended member and refuses a silent
// retarget. An active leader is drained through its local Files owner barrier;
// a healthy follower is recorded as a pre-serving exclusion, so it cannot
// publish a Files generation if it later wins leadership. A follower request
// under an active migration hold remains unsupported and fails closed.
// Preflight is a separate read-only action: it probes every seed and emits a
// go/no-go decision over leader uniqueness/stability, cluster identity,
// expected engine and member set, and declared active drains.
type servingDrainCommand struct {
	action, config, server string
	nodeID, id             string
	expectNode             string
	expectMembers          string
	allowDrained           string
	expectEngine           string
	migrationID, token     string
	epoch                  uint64
	timeout                time.Duration
}

func (c *servingDrainCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server drain requires begin, status, end or preflight")
	}
	c.action, args = args[0], args[1:]
	if c.action != "begin" && c.action != "status" && c.action != "end" && c.action != "preflight" {
		return errors.New("server drain action must be begin, status, end or preflight")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server drain "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "serving_drain", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "serving_drain", "server", "", "exact Meta control URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "serving_drain", "timeout", 2*time.Minute, "whole RPC deadline")
	if c.action == "preflight" {
		f.StringConfigVar(&c.expectMembers, "expect-members", "serving_drain", "expect_members", "", "comma-separated exact Authority NodeID set that must answer")
		f.StringConfigVar(&c.allowDrained, "allow-drained", "serving_drain", "allow_drained", "", "comma-separated NodeIDs whose active drain is permitted")
		f.StringConfigVar(&c.expectEngine, "expect-engine", "serving_drain", "expect_engine", "", "weighted-raft or hashicorp-raft")
	}
	if c.action == "begin" {
		f.StringConfigVar(&c.expectNode, "expect-node", "serving_drain", "expect_node", "", "exact serving member NodeID; refuses to retarget a different member")
		f.StringConfigVar(&c.migrationID, "migration-id", "serving_drain", "migration_id", "", "exact applied migration hold that retired this member's serving generation")
		f.StringConfigVar(&c.token, "token", "serving_drain", "token", "", "exact operation token of that applied migration hold")
	}
	if c.action == "end" {
		f.StringConfigVar(&c.nodeID, "node-id", "serving_drain", "node_id", "", "exact drained member NodeID from status")
		f.StringConfigVar(&c.id, "id", "serving_drain", "id", "", "exact active drain ID from status")
		f.Uint64ConfigVar(&c.epoch, "epoch", "serving_drain", "epoch", 0, "exact active drain epoch from status")
		f.StringConfigVar(&c.migrationID, "migration-id", "serving_drain", "migration_id", "", "exact applied migration hold that retired this member's serving generation")
		f.StringConfigVar(&c.token, "token", "serving_drain", "token", "", "exact operation token of that applied migration hold")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server drain does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server drain requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	if (c.action == "begin" || c.action == "end") && (c.migrationID == "") != (c.token == "") {
		return errors.New("server drain begin/end requires both --migration-id and --token, or neither")
	}
	if c.action == "end" && (c.nodeID == "" || c.id == "" || c.epoch == 0) {
		return errors.New("server drain end requires --node-id, --id and --epoch from status")
	}
	if c.action == "begin" && c.expectNode != "" && (strings.TrimSpace(c.expectNode) != c.expectNode || len(c.expectNode) > 128) {
		return errors.New("server drain begin --expect-node must be a trimmed non-empty NodeID of at most 128 bytes")
	}
	if c.action != "begin" && c.expectNode != "" {
		return errors.New("server drain --expect-node is only valid with begin")
	}
	if c.action != "preflight" && (c.expectMembers != "" || c.allowDrained != "" || c.expectEngine != "") {
		return errors.New("server drain --expect-members/--allow-drained/--expect-engine are only valid with preflight")
	}
	if c.action == "preflight" && c.expectEngine != "" && c.expectEngine != "weighted-raft" && c.expectEngine != "hashicorp-raft" {
		return errors.New("server drain preflight --expect-engine must be weighted-raft or hashicorp-raft")
	}
	if c.action == "preflight" {
		if _, err := parseServingDrainNodeSet(c.expectMembers); err != nil {
			return fmt.Errorf("server drain preflight --expect-members: %w", err)
		}
		if _, err := parseServingDrainNodeSet(c.allowDrained); err != nil {
			return fmt.Errorf("server drain preflight --allow-drained: %w", err)
		}
	}
	return nil
}

// servingDrainEndpoints returns the configured Meta control seeds. An explicit
// --server remains the single exact target; otherwise the cluster's MetaServers
// (or MetaServer fallback) are used for leader discovery.
func (c *servingDrainCommand) endpoints(cfg cluster.Config) ([]string, error) {
	seeds := make([]string, 0, len(cfg.MetaServers)+1)
	if c.server != "" {
		seeds = append(seeds, c.server)
	} else if len(cfg.MetaServers) != 0 {
		seeds = append(seeds, cfg.MetaServers...)
	} else {
		seeds = append(seeds, cfg.MetaServer)
	}
	seen := make(map[string]bool, len(seeds))
	endpoints := make([]string, 0, len(seeds))
	for _, seed := range seeds {
		if seed == "" {
			continue
		}
		endpoint, err := clusterruntime.ControlEndpoint(seed)
		if err != nil {
			return nil, err
		}
		if !seen[endpoint] {
			seen[endpoint] = true
			endpoints = append(endpoints, endpoint)
		}
	}
	if len(endpoints) == 0 {
		return nil, errors.New("serving drain requires at least one Meta control endpoint")
	}
	return endpoints, nil
}

func (c *servingDrainCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *servingDrainCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("serving drain control requires admin credentials")
	}
	endpoints, err := c.endpoints(cfg)
	if err != nil {
		return err
	}
	if c.action == "preflight" {
		return c.runPreflight(ctx, cfg, endpoints, output)
	}
	endpoint := endpoints[0]
	var method string
	var request any = struct{}{}
	switch c.action {
	case "begin":
		if c.migrationID != "" {
			method = cm.MethodServingDrainBeginUnderMigration
			request = cm.ServingDrainBeginUnderMigrationRequest{MigrationID: c.migrationID, Token: c.token}
		} else {
			method = cm.MethodServingDrainBegin
		}
	case "status":
		method = cm.MethodServingDrainStatus
	case "end":
		if c.migrationID != "" {
			method = cm.MethodServingDrainEndUnderMigration
			request = cm.ServingDrainEndUnderMigrationRequest{
				MigrationID: c.migrationID, Token: c.token, NodeID: c.nodeID, ID: c.id, Epoch: c.epoch,
			}
		} else {
			method = cm.MethodServingDrainEnd
			request = cm.ServingDrainEndRequest{NodeID: c.nodeID, ID: c.id, Epoch: c.epoch}
		}
	}
	// A follower cannot sample the serving leader's owner barrier or propose a
	// drain mutation, but it can forward the exact request once to the leader
	// named by its applied Authority view. An explicit --server is therefore a
	// single exact target: send the mutation there and let that process forward
	// if it is a follower. Without --server, probe every configured seed with
	// the read-only status method, choose exactly one highest-term leader, and
	// only then send the mutation once. Ambiguous equal-term leaders are
	// refused instead of guessing. Status remains a local view of whichever
	// process answers first.
	//
	// --expect-node pins the member the operator intends to drain; a request
	// that merely names a follower endpoint must not silently retarget the
	// serving leader. The exact member must answer on one unique endpoint.
	// An active leader is drained through its Files owner barrier; a healthy
	// follower is recorded as a pre-serving exclusion. Under an exact applied
	// migration hold, the target follower proves that same hold locally before
	// forwarding its status, while the leader requires a retired stable cut.
	type drainView struct {
		endpoint string
		status   cm.Status
	}
	probe := func(candidates []string) ([]drainView, []string, []error) {
		var views []drainView
		var observed []string
		var probeErrors []error
		for _, candidate := range candidates {
			var result cm.ServingDrainAdminResult
			if err := servingDrainCall(ctx, cfg, candidate, cm.MethodServingDrainStatus, struct{}{}, &result); err != nil {
				probeErrors = append(probeErrors, fmt.Errorf("%s: %w", candidate, err))
				continue
			}
			views = append(views, drainView{endpoint: candidate, status: result.Status})
			observed = append(observed, result.Status.NodeID)
		}
		sort.Strings(observed)
		return views, observed, probeErrors
	}
	if c.action == "begin" && c.expectNode != "" {
		candidates := endpoints
		if c.server != "" {
			candidates = []string{endpoint}
		}
		views, observed, probeErrors := probe(candidates)
		if len(views) == 0 {
			if len(probeErrors) == 0 {
				return fmt.Errorf("%w: no configured Meta endpoint answered the status probe for --expect-node %s", cm.ErrNotReady, c.expectNode)
			}
			return fmt.Errorf("%w: no configured Meta endpoint answered the status probe for --expect-node %s: %w", cm.ErrNotReady, c.expectNode, errors.Join(probeErrors...))
		}
		var matched []drainView
		for _, view := range views {
			if view.status.NodeID == c.expectNode {
				matched = append(matched, view)
			}
		}
		if len(matched) == 0 {
			return fmt.Errorf("%w: --expect-node %s was not observed; reported members: %s", cm.ErrServingDrainMismatch, c.expectNode, strings.Join(observed, ","))
		}
		targetFollower := false
		for _, view := range matched {
			switch view.status.Role {
			case cm.Leader:
				activeRequired := c.migrationID == ""
				if (activeRequired && !view.status.Active) || (!activeRequired && (view.status.Active || view.status.Activation == 0)) || view.status.Pending || view.status.Last != view.status.Committed || view.status.Committed != view.status.Applied {
					return fmt.Errorf("%w: leader %s reports active=%t pending=%t last/committed/applied=%d/%d/%d", cm.ErrNotReady, c.expectNode, view.status.Active, view.status.Pending, view.status.Last, view.status.Committed, view.status.Applied)
				}
			case cm.Follower:
				if !view.status.Ready || view.status.Active || view.status.Pending || !view.status.VotingReady || view.status.Term == 0 || view.status.LeaderID == "" || view.status.Last < view.status.Committed || view.status.Committed < view.status.Applied {
					return fmt.Errorf("%w: follower %s reports ready=%t active=%t pending=%t voting_ready=%t term=%d leader=%q last/committed/applied=%d/%d/%d", cm.ErrNotReady, c.expectNode, view.status.Ready, view.status.Active, view.status.Pending, view.status.VotingReady, view.status.Term, view.status.LeaderID, view.status.Last, view.status.Committed, view.status.Applied)
				}
				targetFollower = true
			default:
				return fmt.Errorf("%w: member %s reports unknown role %q", cm.ErrNotReady, c.expectNode, view.status.Role)
			}
		}
		endpoint = matched[0].endpoint
		for _, view := range matched[1:] {
			if view.endpoint != endpoint {
				return fmt.Errorf("%w: member %s answered on more than one endpoint (%s, %s)", cm.ErrNotReady, c.expectNode, endpoint, view.endpoint)
			}
		}
		if targetFollower {
			if c.migrationID != "" {
				request = cm.ServingDrainBeginUnderMigrationRequest{MigrationID: c.migrationID, Token: c.token, Follower: true}
			} else {
				request = cm.ServingDrainBeginRequest{Follower: true}
			}
		}
	} else if c.action != "status" && c.server == "" {
		leaders, _, probeErrors := probe(endpoints)
		var active []drainView
		for _, view := range leaders {
			if view.status.Role == cm.Leader {
				active = append(active, view)
			}
		}
		if len(active) == 0 {
			if len(probeErrors) == 0 {
				return fmt.Errorf("%w: no configured Meta endpoint reported an active leader", cm.ErrNotReady)
			}
			return fmt.Errorf("%w: no configured Meta endpoint reported an active leader: %w", cm.ErrNotReady, errors.Join(probeErrors...))
		}
		sort.Slice(active, func(i, j int) bool {
			if active[i].status.Term != active[j].status.Term {
				return active[i].status.Term > active[j].status.Term
			}
			return active[i].status.NodeID < active[j].status.NodeID
		})
		if len(active) > 1 && active[0].status.Term == active[1].status.Term && active[0].status.NodeID != active[1].status.NodeID {
			return fmt.Errorf("%w: ambiguous equal-term leaders %s(%d) and %s(%d)", cm.ErrNotReady,
				active[0].status.NodeID, active[0].status.Term, active[1].status.NodeID, active[1].status.Term)
		}
		endpoint = active[0].endpoint
	}
	var result cm.ServingDrainAdminResult
	if err := servingDrainCall(ctx, cfg, endpoint, method, request, &result); err != nil {
		return err
	}
	if c.action == "begin" {
		if result.Drain == nil {
			return errors.New("serving drain begin returned no applied drain record")
		}
		if result.Drain.NodeID == "" || result.Drain.ID == "" || result.Drain.Epoch == 0 {
			return fmt.Errorf("serving drain begin returned an incomplete record: %+v", result.Drain)
		}
		if c.expectNode != "" && result.Drain.NodeID != c.expectNode {
			return fmt.Errorf("serving drain begin returned member %q instead of --expect-node %q", result.Drain.NodeID, c.expectNode)
		}
	}
	if c.action == "end" {
		for _, drain := range result.Drains {
			if drain.NodeID == c.nodeID && drain.ID == c.id && drain.Epoch == c.epoch {
				return fmt.Errorf("serving drain %s epoch %d is still active after end", c.id, c.epoch)
			}
		}
	}
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(output, string(encoded))
	return err
}

func servingDrainCall(ctx context.Context, cfg cluster.Config, endpoint, method string, request, result any) error {
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	return rpc.Call(ctx, method, request, result)
}
