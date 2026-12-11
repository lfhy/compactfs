package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	servingDrainPreflightFormat        = "compactfs-serving-drain-preflight"
	servingDrainPreflightFormatVersion = uint32(1)
)

// servingDrainPreflightCheck is one audited precondition. Detail carries the
// observed values an operator needs to correct a no-go; it never contains
// credentials.
type servingDrainPreflightCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

type servingDrainPreflightResult struct {
	Format        string                       `json:"format"`
	FormatVersion uint32                       `json:"format_version"`
	Decision      string                       `json:"decision"`
	Checks        []servingDrainPreflightCheck `json:"checks"`
	Statuses      []cm.Status                  `json:"statuses"`
	Drains        []cm.ServingDrain            `json:"drains"`
}

type servingDrainPreflightObservation struct {
	Endpoint string
	Result   cm.ServingDrainAdminResult
}

// parseServingDrainNodeSet parses a comma-separated NodeID set. Order is not
// significant, values must be trimmed and non-empty, and duplicates are
// rejected instead of silently collapsing an operator typo.
func parseServingDrainNodeSet(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	seen := make(map[string]struct{})
	var nodes []string
	for _, part := range strings.Split(raw, ",") {
		node := strings.TrimSpace(part)
		if node == "" {
			return nil, errors.New("empty NodeID in set")
		}
		if node != part {
			return nil, fmt.Errorf("NodeID %q is not trimmed", part)
		}
		if _, ok := seen[node]; ok {
			return nil, fmt.Errorf("duplicate NodeID %q", node)
		}
		seen[node] = struct{}{}
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	return nodes, nil
}

// servingDrainPreflightOptions is the read-only policy passed to the shared
// evaluator. The operator-facing drain preflight and the migration rollout
// source gate use the same probes, leader/quorum checks and canonical result.
type servingDrainPreflightOptions struct {
	ExpectedClusterID  string
	ExpectedEngine     string
	ExpectedMembers    []string
	ExpectedMembersSet bool
	AllowedDrained     []string
	// IgnoreDrainPolicy is used by read-only callers that only need the
	// leader/quorum identity gate. Active drains are still returned for
	// evidence, but an expected pre-migration drain is not a quorum failure.
	IgnoreDrainPolicy bool
}

// evaluateServingDrainPreflight probes every configured endpoint with the
// existing serving-drain status method, then confirms the unique candidate
// leader through a fresh quorum barrier. It performs no mutation and writes no
// output; callers decide whether the no-go result is printed or returned.
func evaluateServingDrainPreflight(ctx context.Context, cfg cluster.Config, endpoints []string, opts servingDrainPreflightOptions) servingDrainPreflightResult {
	result := servingDrainPreflightResult{
		Format: servingDrainPreflightFormat, FormatVersion: servingDrainPreflightFormatVersion,
		Checks: []servingDrainPreflightCheck{}, Statuses: []cm.Status{}, Drains: []cm.ServingDrain{},
	}
	check := func(name string, ok bool, detail string) {
		result.Checks = append(result.Checks, servingDrainPreflightCheck{Name: name, OK: ok, Detail: detail})
	}

	var statuses []cm.Status
	var drains []cm.ServingDrain
	var observations []servingDrainPreflightObservation
	var probeErrors []error
	for _, endpoint := range endpoints {
		var observed cm.ServingDrainAdminResult
		if err := servingDrainCall(ctx, cfg, endpoint, cm.MethodServingDrainStatus, struct{}{}, &observed); err != nil {
			probeErrors = append(probeErrors, fmt.Errorf("%s: %w", endpoint, err))
			continue
		}
		statuses = append(statuses, observed.Status)
		drains = append(drains, observed.Drains...)
		observations = append(observations, servingDrainPreflightObservation{Endpoint: endpoint, Result: observed})
	}
	answered := len(endpoints) != 0 && len(probeErrors) == 0 && len(statuses) == len(endpoints)
	check("endpoints_answered", answered,
		fmt.Sprintf("%d/%d endpoints answered; errors=%v", len(statuses), len(endpoints), probeErrors))

	if len(statuses) != 0 {
		result.Statuses = append(result.Statuses, statuses...)
		sort.Slice(result.Statuses, func(i, j int) bool { return result.Statuses[i].NodeID < result.Statuses[j].NodeID })
	}

	// Exactly one highest-term leader must exist.
	var leaders []cm.Status
	for _, status := range statuses {
		if status.Role == cm.Leader {
			leaders = append(leaders, status)
		}
	}
	sort.Slice(leaders, func(i, j int) bool {
		if leaders[i].Term != leaders[j].Term {
			return leaders[i].Term > leaders[j].Term
		}
		return leaders[i].NodeID < leaders[j].NodeID
	})
	var leader cm.Status
	uniqueLeader := len(leaders) == 1
	if len(leaders) != 0 {
		leader = leaders[0]
	}
	var leaderDetail string
	switch {
	case len(leaders) == 0:
		leaderDetail = "no endpoint reported an active leader"
	case !uniqueLeader:
		leaderDetail = fmt.Sprintf("ambiguous equal-term leaders %s(%d) and %s(%d)",
			leaders[0].NodeID, leaders[0].Term, leaders[1].NodeID, leaders[1].Term)
	default:
		leaderDetail = fmt.Sprintf("leader=%s term=%d", leader.NodeID, leader.Term)
	}
	check("unique_leader", uniqueLeader, leaderDetail)

	stable := uniqueLeader && leader.Active && !leader.Pending && leader.NodeID != "" &&
		leader.Last == leader.Committed && leader.Committed == leader.Applied
	check("leader_stable", stable, fmt.Sprintf("active=%t pending=%t last/committed/applied=%d/%d/%d",
		leader.Active, leader.Pending, leader.Last, leader.Committed, leader.Applied))

	// A local status is only a hint. Confirm the candidate leader through a
	// fresh quorum barrier, then require the same identity/term and a stable
	// applied prefix before the operator mutates any serving generation. This
	// deliberately allows Last/Applied to advance beyond the earlier probe: the
	// cluster may serve legitimate writes during preflight, but the identity and
	// term may not change underneath the decision.
	leaderEndpoint := ""
	leaderEndpoints := 0
	if uniqueLeader {
		for _, observation := range observations {
			status := observation.Result.Status
			if status.NodeID == leader.NodeID && status.ClusterID == leader.ClusterID &&
				status.Term == leader.Term && status.Role == cm.Leader {
				leaderEndpoints++
				leaderEndpoint = observation.Endpoint
			}
		}
	}
	quorumOK := false
	var quorumDetail string
	if leaderEndpoints != 1 || leaderEndpoint == "" {
		quorumDetail = fmt.Sprintf("candidate leader endpoints=%d", leaderEndpoints)
	} else {
		var quorum cm.ServingDrainAdminResult
		if err := servingDrainCall(ctx, cfg, leaderEndpoint, cm.MethodServingDrainStatusQuorum, struct{}{}, &quorum); err != nil {
			quorumDetail = fmt.Sprintf("leader=%s quorum read failed: %v", leaderEndpoint, err)
		} else {
			observed := quorum.Status
			quorumOK = observed.NodeID == leader.NodeID && observed.ClusterID == leader.ClusterID &&
				observed.Incarnation == leader.Incarnation && observed.Epoch == leader.Epoch &&
				observed.Consensus == leader.Consensus && observed.Term == leader.Term &&
				observed.Role == cm.Leader && observed.LeaderID == observed.NodeID &&
				observed.Ready && observed.Active && !observed.Pending &&
				observed.Last == observed.Committed && observed.Committed == observed.Applied &&
				observed.Last >= leader.Last && observed.Applied >= leader.Applied
			quorumDetail = fmt.Sprintf("leader=%s term=%d active=%t ready=%t pending=%t last/committed/applied=%d/%d/%d",
				leaderEndpoint, observed.Term, observed.Active, observed.Ready, observed.Pending,
				observed.Last, observed.Committed, observed.Applied)
		}
	}
	check("leader_quorum_read", quorumOK, quorumDetail)

	// All answering processes must belong to one cluster, and when the caller
	// supplies a source cut identity, every answer must match it.
	clusterID := ""
	sameCluster := len(statuses) != 0
	for _, status := range statuses {
		if status.ClusterID == "" {
			sameCluster = false
			continue
		}
		if clusterID == "" {
			clusterID = status.ClusterID
			continue
		}
		if status.ClusterID != clusterID {
			sameCluster = false
		}
	}
	check("cluster_identity", sameCluster, fmt.Sprintf("cluster_id=%q", clusterID))
	if opts.ExpectedClusterID != "" {
		expected := len(statuses) != 0
		for _, status := range statuses {
			if status.ClusterID != opts.ExpectedClusterID {
				expected = false
			}
		}
		check("expected_cluster", expected, fmt.Sprintf("want=%q observed=%q", opts.ExpectedClusterID, clusterID))
	}

	engineOK := true
	if opts.ExpectedEngine != "" {
		for _, status := range statuses {
			if status.Consensus != opts.ExpectedEngine {
				engineOK = false
			}
		}
	}
	var engines []string
	for _, status := range statuses {
		engines = append(engines, status.NodeID+"="+status.Consensus)
	}
	sort.Strings(engines)
	check("expected_engine", engineOK, fmt.Sprintf("want=%q observed=%v", opts.ExpectedEngine, engines))

	memberOK := true
	detail := ""
	if opts.ExpectedMembersSet {
		seen := make(map[string]struct{}, len(statuses))
		var observed []string
		for _, status := range statuses {
			if status.NodeID == "" {
				memberOK = false
				continue
			}
			if _, ok := seen[status.NodeID]; ok {
				continue
			}
			seen[status.NodeID] = struct{}{}
			observed = append(observed, status.NodeID)
		}
		sort.Strings(observed)
		memberOK = memberOK && strings.Join(observed, ",") == strings.Join(opts.ExpectedMembers, ",")
		detail = fmt.Sprintf("want=%v observed=%v", opts.ExpectedMembers, observed)
	}
	check("expected_members", memberOK, detail)

	if !opts.IgnoreDrainPolicy {
		// Every active drain must be declared; every declared drain must be active.
		// When the source-readiness caller opts out, drains remain in result.Drains
		// as evidence but do not decide the gate: a planned cutover may already
		// have drained a source member before Stop is invoked.
		allowed := make(map[string]struct{}, len(opts.AllowedDrained))
		for _, node := range opts.AllowedDrained {
			allowed[node] = struct{}{}
		}
		active := make(map[string]struct{})
		for _, drain := range drains {
			active[drain.NodeID] = struct{}{}
		}
		drainOK := true
		var drainDetail []string
		for node := range active {
			if _, ok := allowed[node]; !ok {
				drainOK = false
				drainDetail = append(drainDetail, "unexpected:"+node)
			}
		}
		for _, node := range opts.AllowedDrained {
			if _, ok := active[node]; !ok {
				drainOK = false
				drainDetail = append(drainDetail, "missing:"+node)
			}
		}
		sort.Strings(drainDetail)
		check("drains_declared", drainOK, fmt.Sprintf("allowed=%v %s", opts.AllowedDrained, strings.Join(drainDetail, " ")))
	}

	result.Drains = append(result.Drains, drains...)
	sort.Slice(result.Drains, func(i, j int) bool { return result.Drains[i].NodeID < result.Drains[j].NodeID })
	result.Decision = "go"
	for _, current := range result.Checks {
		if !current.OK {
			result.Decision = "no-go"
			break
		}
	}
	return result
}

func servingDrainPreflightFailedChecks(result servingDrainPreflightResult) []string {
	var failed []string
	for _, current := range result.Checks {
		if !current.OK {
			failed = append(failed, current.Name)
		}
	}
	return failed
}

// runPreflight is a read-only operator gate before a rolling drain or an
// engine cutover. It probes every configured endpoint with the existing
// serving-drain status method (which also carries the local applied Authority
// Status), then reports a canonical go/no-go decision. It never begins, ends
// or forwards a mutation, and a no-go is returned as an error after the JSON
// decision is written so shell automation stops.
func (c *servingDrainCommand) runPreflight(ctx context.Context, cfg cluster.Config, endpoints []string, output io.Writer) error {
	expectMembers, err := parseServingDrainNodeSet(c.expectMembers)
	if err != nil {
		return fmt.Errorf("--expect-members: %w", err)
	}
	allowDrained, err := parseServingDrainNodeSet(c.allowDrained)
	if err != nil {
		return fmt.Errorf("--allow-drained: %w", err)
	}
	result := evaluateServingDrainPreflight(ctx, cfg, endpoints, servingDrainPreflightOptions{
		ExpectedEngine: c.expectEngine, ExpectedMembers: expectMembers, ExpectedMembersSet: c.expectMembers != "",
		AllowedDrained: allowDrained,
	})
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(output, "%s\n", raw); err != nil {
		return err
	}
	if failed := servingDrainPreflightFailedChecks(result); len(failed) != 0 {
		return fmt.Errorf("%w: serving drain preflight refused: %s", cm.ErrNotReady, strings.Join(failed, ","))
	}
	return nil
}
